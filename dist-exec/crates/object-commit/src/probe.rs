//! Measures which conditional-write semantics a backend actually honours.
//!
//! A store that silently ignores a precondition (overwriting on a create-only put, or ignoring
//! `If-Match`) would break exactly-once without any error, so a backend must pass this probe
//! before the protocol runs on it. [`probe`] works through scratch keys under one prefix and
//! reports each check as honoured, violated or unsupported.
use bytes::Bytes;
use futures::future::join_all;

use crate::store::{CommitStore, ETag, PutIfAbsent, PutIfMatch, StoreError};

/// The read limit the probe uses for its small scratch objects.
const PROBE_READ_LIMIT: u64 = 1 << 10;

/// The result of one check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Honoured,
    /// The backend accepted the operation but broke the semantics.
    Violated(String),
    /// The backend refused the operation as unsupported (fail closed).
    Unsupported(String),
    /// The check could not run (a store error).
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    pub name: &'static str,
    pub outcome: Outcome,
}

/// Every check, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeReport {
    pub backend: String,
    pub checks: Vec<Check>,
}

impl ProbeReport {
    /// True when create-only puts are honoured (enough for writers).
    pub fn create_only(&self) -> bool {
        self.honoured(&["create_only", "create_only_race"])
    }

    /// True when every check needed by the coordinator is honoured.
    pub fn compare_and_swap(&self) -> bool {
        self.honoured(&[
            "if_match_wrong_etag",
            "if_match_current_etag",
            "if_match_stale_etag",
            "if_match_missing_object",
            "if_match_race",
        ])
    }

    /// True when every check is honoured.
    pub fn supports_protocol(&self) -> bool {
        // Every check, including bounded reads.
        self.checks.iter().all(|c| c.outcome == Outcome::Honoured)
    }

    fn honoured(&self, names: &[&str]) -> bool {
        names.iter().all(|name| {
            self.checks
                .iter()
                .any(|c| c.name == *name && c.outcome == Outcome::Honoured)
        })
    }

    /// One line per check.
    pub fn render(&self) -> String {
        let mut out = format!("conditional-write probe: {}\n", self.backend);
        for check in &self.checks {
            let (status, detail) = match &check.outcome {
                Outcome::Honoured => ("honoured", String::new()),
                Outcome::Violated(d) => ("VIOLATED", d.clone()),
                Outcome::Unsupported(d) => ("unsupported", d.clone()),
                Outcome::Error(d) => ("error", d.clone()),
            };
            out.push_str(&format!("  {:<26} {status:<11} {detail}\n", check.name));
        }
        out
    }
}

fn err(e: &StoreError) -> Outcome {
    match e {
        StoreError::Unsupported { message, .. } => Outcome::Unsupported(message.clone()),
        other => Outcome::Error(other.to_string()),
    }
}

/// Probes `store` using scratch keys under `prefix` (which must end in `/`), deleting them
/// afterwards. `racers` concurrent writers are used for the race checks.
pub async fn probe<S: CommitStore + ?Sized>(store: &S, prefix: &str, racers: usize) -> ProbeReport {
    let mut checks = Vec::new();
    let mut check = |name, outcome| checks.push(Check { name, outcome });
    let key = format!("{prefix}probe-object");
    let missing = format!("{prefix}probe-missing");
    let race_create = format!("{prefix}probe-race-create");
    let race_cas = format!("{prefix}probe-race-cas");
    for k in [&key, &missing, &race_create, &race_cas] {
        let _ = store.delete(k).await;
    }
    let a = Bytes::from_static(b"first");

    // Create-only: a second create must not replace the first.
    let created = store.put_if_absent(&key, a.clone()).await;
    check(
        "create_absent",
        match &created {
            Ok(PutIfAbsent::Created) => Outcome::Honoured,
            Ok(PutIfAbsent::AlreadyExists(_)) => {
                Outcome::Violated("fresh key reported existing".into())
            }
            Err(e) => err(e),
        },
    );
    let second = store
        .put_if_absent(&key, Bytes::from_static(b"second"))
        .await;
    let after = store.get(&key, PROBE_READ_LIMIT).await;
    check(
        "create_only",
        match (&second, &after) {
            (Ok(PutIfAbsent::AlreadyExists(_)), Ok(Some(o))) if o.bytes == a => Outcome::Honoured,
            (Ok(PutIfAbsent::AlreadyExists(_)), Ok(other)) => {
                Outcome::Violated(format!("reported existing but holds {other:?}"))
            }
            (Ok(PutIfAbsent::Created), _) => {
                Outcome::Violated("a create-only put over an existing object succeeded".into())
            }
            (Err(e), _) | (_, Err(e)) => err(e),
        },
    );
    let etag = match &after {
        Ok(Some(o)) => Some(o.etag.clone()),
        _ => None,
    };
    check(
        "get_returns_etag",
        match &etag {
            Some(e) if !e.as_str().is_empty() => Outcome::Honoured,
            Some(_) => Outcome::Violated("empty ETag".into()),
            None => Outcome::Error("object unreadable".into()),
        },
    );

    // If-Match.
    // A well-formed but wrong ETag: bare hex, since R2's `etagMatches` refuses quoted values.
    let bogus = ETag::new("00000000000000000000000000000000");
    let wrong = store
        .put_if_match(&key, Bytes::from_static(b"wrong"), &bogus)
        .await;
    check(
        "if_match_wrong_etag",
        match wrong {
            Ok(PutIfMatch::PreconditionFailed) => Outcome::Honoured,
            Ok(PutIfMatch::Updated(_)) => Outcome::Violated("updated despite a wrong ETag".into()),
            Err(e) => err(&e),
        },
    );
    let mut fresh = None;
    match &etag {
        Some(current) => {
            let updated = store
                .put_if_match(&key, Bytes::from_static(b"third"), current)
                .await;
            let reread = store.get(&key, PROBE_READ_LIMIT).await;
            check(
                "if_match_current_etag",
                match (&updated, &reread) {
                    (Ok(PutIfMatch::Updated(new)), Ok(Some(o)))
                        if o.bytes.as_ref() == b"third" && new != current && o.etag == *new =>
                    {
                        fresh = Some(new.clone());
                        Outcome::Honoured
                    }
                    (Ok(PutIfMatch::Updated(new)), Ok(o)) => Outcome::Violated(format!(
                        "updated, new ETag {new:?}, read back {:?}",
                        o.as_ref().map(|o| (&o.etag, o.bytes.len()))
                    )),
                    (Ok(PutIfMatch::PreconditionFailed), _) => {
                        Outcome::Violated("the current ETag was refused".into())
                    }
                    (Err(e), _) | (_, Err(e)) => err(e),
                },
            );
            let stale = store
                .put_if_match(&key, Bytes::from_static(b"stale"), current)
                .await;
            check(
                "if_match_stale_etag",
                match stale {
                    Ok(PutIfMatch::PreconditionFailed) => Outcome::Honoured,
                    Ok(PutIfMatch::Updated(_)) => {
                        Outcome::Violated("updated with a superseded ETag".into())
                    }
                    Err(e) => err(&e),
                },
            );
        }
        None => {
            check("if_match_current_etag", Outcome::Error("no ETag".into()));
            check("if_match_stale_etag", Outcome::Error("no ETag".into()));
        }
    }
    let on_missing = store
        .put_if_match(
            &missing,
            Bytes::from_static(b"x"),
            fresh.as_ref().unwrap_or(&bogus),
        )
        .await;
    let created_missing = store.get(&missing, PROBE_READ_LIMIT).await;
    check(
        "if_match_missing_object",
        match (on_missing, created_missing) {
            (Ok(PutIfMatch::PreconditionFailed), Ok(None)) => Outcome::Honoured,
            (Ok(_), Ok(Some(_))) => Outcome::Violated("If-Match created a missing object".into()),
            (Ok(PutIfMatch::Updated(_)), Ok(None)) => {
                Outcome::Violated("updated a missing object".into())
            }
            (Err(e), _) | (_, Err(e)) => err(&e),
        },
    );

    // Races: of concurrent conditional writes, exactly one may win.
    let racers = racers.max(2);
    let results = join_all((0..racers).map(|i| {
        let body = Bytes::from(format!("racer-{i}"));
        let key = race_create.as_str();
        async move { store.put_if_absent(key, body).await }
    }))
    .await;
    let created = results
        .iter()
        .filter(|r| matches!(r, Ok(PutIfAbsent::Created)))
        .count();
    let failed = results.iter().find_map(|r| r.as_ref().err().cloned());
    check(
        "create_only_race",
        match (created, failed) {
            (_, Some(e)) => err(&e),
            (1, None) => Outcome::Honoured,
            (n, None) => Outcome::Violated(format!("{n} of {racers} concurrent creates succeeded")),
        },
    );
    let base = store
        .put_if_absent(&race_cas, Bytes::from_static(b"base"))
        .await;
    let base = match (base, store.get(&race_cas, PROBE_READ_LIMIT).await) {
        (Ok(_), Ok(Some(o))) => Some(o.etag),
        _ => None,
    };
    match base {
        Some(base) => {
            let results = join_all((0..racers).map(|i| {
                let body = Bytes::from(format!("cas-{i}"));
                let key = race_cas.as_str();
                let base = &base;
                async move { store.put_if_match(key, body, base).await }
            }))
            .await;
            let updated = results
                .iter()
                .filter(|r| matches!(r, Ok(PutIfMatch::Updated(_))))
                .count();
            let failed = results.iter().find_map(|r| r.as_ref().err().cloned());
            check(
                "if_match_race",
                match (updated, failed) {
                    (_, Some(e)) => err(&e),
                    (1, None) => Outcome::Honoured,
                    (n, None) => Outcome::Violated(format!(
                        "{n} of {racers} concurrent compare-and-swaps succeeded"
                    )),
                },
            );
        }
        None => check(
            "if_match_race",
            Outcome::Error("could not create the base".into()),
        ),
    }

    // Bounded reads: an object over the limit is refused before its body is buffered.
    let big = format!("{prefix}probe-big");
    let bounded = match store
        .put_if_absent(&big, Bytes::from(vec![b'x'; 4 * PROBE_READ_LIMIT as usize]))
        .await
    {
        Ok(_) => match store.get(&big, PROBE_READ_LIMIT).await {
            Err(StoreError::TooLarge { .. }) => Outcome::Honoured,
            Ok(other) => Outcome::Violated(format!(
                "an over-limit read returned {:?} bytes",
                other.map(|o| o.bytes.len())
            )),
            Err(e) => err(&e),
        },
        Err(e) => err(&e),
    };
    let _ = store.delete(&big).await;
    check("bounded_read", bounded);

    // Listing (GC only) and deletion.
    let listed = store.list(prefix).await;
    check(
        "list_prefix",
        match &listed {
            Ok(objects)
                if [&key, &race_create, &race_cas]
                    .iter()
                    .all(|k| objects.iter().any(|o| &&o.key == k)) =>
            {
                Outcome::Honoured
            }
            Ok(objects) => Outcome::Violated(format!("listed {} objects", objects.len())),
            Err(e) => err(e),
        },
    );
    let mut deleted = Ok(());
    for k in [&key, &missing, &race_create, &race_cas] {
        if let Err(e) = store.delete(k).await {
            deleted = Err(e);
        }
    }
    let gone = store.get(&key, PROBE_READ_LIMIT).await;
    check(
        "delete",
        match (deleted, gone) {
            (Ok(()), Ok(None)) => Outcome::Honoured,
            (Ok(()), Ok(Some(_))) => Outcome::Violated("object still readable".into()),
            (Err(e), _) | (_, Err(e)) => err(&e),
        },
    );
    ProbeReport {
        backend: store.backend(),
        checks,
    }
}
