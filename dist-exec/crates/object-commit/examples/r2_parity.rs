//! Runs the conditional-write probe and the protocol suite against local R2 through the
//! test-only Worker bridge (`scripts/r2-probe-worker.js`). Driven by
//! `scripts/r2-conditional-parity.sh`; usage: `r2_parity <bridge-url> <secret>`.
use std::process::ExitCode;

use axon_object_commit::clock::{Clock, SystemClock};
use axon_object_commit::conformance::{self, Env, Status};
use axon_object_commit::probe::{probe, ProbeReport};
use axon_object_commit::{
    CommitStore, ETag, ListedObject, ManualClock, PutIfAbsent, PutIfMatch, StoreError, StoreFuture,
    StoredObject,
};
use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;

/// A [`CommitStore`] over the loopback Worker bridge. Transport failures and 5xx responses are
/// ambiguous; other non-success statuses fail.
struct HttpCommitStore {
    client: reqwest::Client,
    base: String,
    secret: String,
    variant: &'static str,
}

fn encode(value: &str) -> String {
    let mut out = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl HttpCommitStore {
    fn url(&self, path: &str, key: &str, extra: &str) -> String {
        format!(
            "{}/{path}?variant={}&key={}{extra}",
            self.base,
            self.variant,
            encode(key)
        )
    }

    async fn send(
        &self,
        op: &'static str,
        key: &str,
        request: reqwest::RequestBuilder,
    ) -> Result<(u16, Option<String>, Bytes), StoreError> {
        let ambiguous = |message: String| StoreError::Ambiguous {
            op,
            key: key.into(),
            message,
        };
        let response = request
            .header("x-probe-secret", &self.secret)
            .send()
            .await
            .map_err(|e| ambiguous(e.to_string()))?;
        let status = response.status().as_u16();
        let etag = response
            .headers()
            .get("x-etag")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body = response
            .bytes()
            .await
            .map_err(|e| ambiguous(e.to_string()))?;
        if status >= 500 {
            return Err(ambiguous(format!(
                "HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            )));
        }
        Ok((status, etag, body))
    }

    fn json(op: &'static str, key: &str, body: &[u8]) -> Result<serde_json::Value, StoreError> {
        serde_json::from_slice(body).map_err(|e| StoreError::Failed {
            op,
            key: key.into(),
            message: e.to_string(),
        })
    }

    fn failed(op: &'static str, key: &str, status: u16, body: &[u8]) -> StoreError {
        StoreError::Failed {
            op,
            key: key.into(),
            message: format!("HTTP {status}: {}", String::from_utf8_lossy(body)),
        }
    }
}

impl CommitStore for HttpCommitStore {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            let op = "put_if_absent";
            let request = self
                .client
                .post(self.url("put-if-absent", key, ""))
                .body(bytes);
            let (status, _, body) = self.send(op, key, request).await?;
            if status != 200 {
                return Err(Self::failed(op, key, status, &body));
            }
            let value = Self::json(op, key, &body)?;
            match (value["status"].as_str(), value["etag"].as_str()) {
                (Some("created"), _) => Ok(PutIfAbsent::Created),
                (Some("exists"), Some(etag)) => Ok(PutIfAbsent::AlreadyExists(ETag::new(etag))),
                (Some("exists"), None) => Err(StoreError::Ambiguous {
                    op,
                    key: key.into(),
                    message: "reported existing, then not found".into(),
                }),
                _ => Err(Self::failed(op, key, status, &body)),
            }
        })
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            let op = "get";
            let url = self.url("get", key, &format!("&max={max_bytes}"));
            let (status, etag, body) = self.send(op, key, self.client.get(url)).await?;
            match (status, etag) {
                (200, Some(_)) if body.len() as u64 > max_bytes => Err(StoreError::TooLarge {
                    op,
                    key: key.into(),
                    limit: max_bytes,
                    size: body.len() as u64,
                }),
                (200, Some(etag)) => Ok(Some(StoredObject {
                    bytes: body,
                    etag: ETag::new(etag),
                })),
                (404, _) => Ok(None),
                (413, _) => Err(StoreError::TooLarge {
                    op,
                    key: key.into(),
                    limit: max_bytes,
                    size: Self::json(op, key, &body)?["size"]
                        .as_u64()
                        .unwrap_or(u64::MAX),
                }),
                _ => Err(Self::failed(op, key, status, &body)),
            }
        })
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            let op = "put_if_match";
            let url = self.url(
                "put-if-match",
                key,
                &format!("&etag={}", encode(etag.as_str())),
            );
            let (status, _, body) = self
                .send(op, key, self.client.post(url).body(bytes))
                .await?;
            if status != 200 {
                return Err(Self::failed(op, key, status, &body));
            }
            let value = Self::json(op, key, &body)?;
            match (value["status"].as_str(), value["etag"].as_str()) {
                (Some("updated"), Some(etag)) => Ok(PutIfMatch::Updated(ETag::new(etag))),
                (Some("precondition_failed"), _) => Ok(PutIfMatch::PreconditionFailed),
                _ => Err(Self::failed(op, key, status, &body)),
            }
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let op = "delete";
            let (status, _, body) = self
                .send(op, key, self.client.post(self.url("delete", key, "")))
                .await?;
            if status == 200 {
                Ok(())
            } else {
                Err(Self::failed(op, key, status, &body))
            }
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        Box::pin(async move {
            let op = "list";
            let url = format!("{}/list?prefix={}", self.base, encode(prefix));
            let (status, _, body) = self.send(op, prefix, self.client.get(url)).await?;
            if status != 200 {
                return Err(Self::failed(op, prefix, status, &body));
            }
            let value = Self::json(op, prefix, &body)?;
            Ok(value["objects"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|o| ListedObject {
                    key: o["key"].as_str().unwrap_or_default().to_string(),
                    size: o["size"].as_u64().unwrap_or(0),
                    last_modified_ms: o["uploaded_ms"].as_u64().unwrap_or(0),
                })
                .collect())
        })
    }

    fn backend(&self) -> String {
        format!(
            "local R2 binding via wrangler dev (onlyIf {})",
            self.variant
        )
    }
}

fn verdict(report: &ProbeReport, names: &[&str]) -> &'static str {
    use axon_object_commit::probe::Outcome;
    let outcomes: Vec<_> = report
        .checks
        .iter()
        .filter(|c| names.contains(&c.name))
        .map(|c| &c.outcome)
        .collect();
    if outcomes.iter().all(|o| **o == Outcome::Honoured) {
        "HONOURED"
    } else if outcomes.iter().any(|o| matches!(o, Outcome::Violated(_))) {
        "VIOLATED"
    } else {
        "NOT AVAILABLE"
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let (Some(base), Some(secret)) = (args.get(1), args.get(2)) else {
        eprintln!("usage: r2_parity <bridge-url> <secret> [--allow-skips]");
        return ExitCode::from(2);
    };
    // Strict by default: any unsupported spelling or skipped scenario fails the run.
    let allow_skips = args.iter().any(|a| a == "--allow-skips");
    let client = reqwest::Client::new();
    let store = |variant| HttpCommitStore {
        client: client.clone(),
        base: base.trim_end_matches('/').to_string(),
        secret: secret.clone(),
        variant,
    };
    let mut reports = Vec::new();
    for variant in ["struct", "headers"] {
        let report = probe(&store(variant), &format!("probe-{variant}/"), 16).await;
        print!("{}", report.render());
        reports.push((variant, report));
    }
    println!();
    println!("local R2 (wrangler dev --local) conditional semantics:");
    for (variant, report) in &reports {
        let spelling = match *variant {
            "struct" => "onlyIf {etagDoesNotMatch:'*'} / {etagMatches}",
            _ => "onlyIf Headers If-None-Match:* / If-Match",
        };
        println!(
            "  {spelling:<48} create-only {:<13} If-Match {:<13} races {}",
            verdict(report, &["create_absent", "create_only"]),
            verdict(
                report,
                &[
                    "if_match_wrong_etag",
                    "if_match_current_etag",
                    "if_match_stale_etag",
                    "if_match_missing_object"
                ]
            ),
            verdict(report, &["create_only_race", "if_match_race"]),
        );
    }
    // The suite runs over every spelling the probe fully supports, or, if none does, over the
    // first create-only one (compare-and-swap scenarios are then skipped, failing closed).
    let mut chosen: Vec<_> = reports
        .iter()
        .filter(|(_, r)| r.supports_protocol())
        .collect();
    if chosen.is_empty() {
        chosen.extend(reports.iter().find(|(_, r)| r.create_only()));
    }
    if chosen.is_empty() {
        chosen.push(&reports[0]);
    }
    let (mut passed, mut failed, mut skipped) = (0, 0, 0);
    for (variant, report) in chosen {
        let cas = report.compare_and_swap();
        let store = store(variant);
        let clock = ManualClock::new(SystemClock.now_ms());
        let run = format!("parity-{variant}-{}", SystemClock.now_ms());
        let env = Env {
            store: &store,
            root: OutputRootV3::parse(&format!("r2://exchange/{run}/")).unwrap(),
            clock: &clock,
            cas,
        };
        println!();
        println!(
            "protocol suite over {} (compare-and-swap: {cas}):",
            store.backend()
        );
        let outcomes = conformance::run_all(&env).await;
        print!("{}", conformance::render(&outcomes));
        for o in &outcomes {
            match o.status {
                Status::Passed => passed += 1,
                Status::Failed(_) => failed += 1,
                Status::Skipped(_) => skipped += 1,
            }
        }
    }
    println!();
    println!(
        "summary: {passed} passed, {failed} failed, {skipped} skipped; hosted R2 parity (S3 API and Workers binding, ambiguous writes) is NOT verified here: it is a later gate"
    );
    let unsupported: Vec<_> = reports
        .iter()
        .filter(|(_, r)| !r.supports_protocol())
        .map(|(v, _)| *v)
        .collect();
    if !unsupported.is_empty() {
        println!("onlyIf spellings without full support: {unsupported:?}");
    }
    let strict_failure = !allow_skips && (skipped > 0 || !unsupported.is_empty());
    if strict_failure {
        println!(
            "strict mode: skipped scenarios or unsupported spellings fail the run (--allow-skips relaxes it)"
        );
    }
    if failed == 0 && !strict_failure {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
