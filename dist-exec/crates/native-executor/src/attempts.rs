//! Charge every authenticated V3 delivery, including a replay of the exact
//! same envelope. The worker ledger is independent of coordinator grants.
//! Dropping a client or timing out a request must not cancel a pending CAS.
use crate::metadata::Cache;
use axon_object_commit::{CommitStore, CountingStore, ETag, OpCounts, PutIfAbsent, PutIfMatch};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    sync::{oneshot, Semaphore},
    task::JoinHandle,
    time::timeout,
};

const INVALID: &str = "invalid AXON_WORKER_TENANTS policy";
// Allow 512 tokens with JSON-escaped 128-byte execution IDs plus metadata.
const MAX_BYTES: u64 = 192 << 10;
const ROUNDS: u32 = 16;
const IO_LIMIT: Duration = Duration::from_secs(5);

#[derive(Deserialize, Serialize, Clone, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct Policy {
    id: String,
    max_cpu_slots: usize,
    max_memory_bytes: u64,
}

// Only a successful update supplies both a version and its exact ledger.
// Never share a hint across tenant policies or backing stores.
struct Hint {
    ledger: Ledger,
    etag: ETag,
    from_release: bool,
}

#[derive(Default)]
struct Hints {
    latest: Option<Hint>,
    read_before_claim: bool,
}

impl Hints {
    // Avoid a failed conditional write on every migration. A worker that
    // lost a claim race must read before claiming again. Its last release
    // version can help detect renewed locality, never decide admission.
    fn take(&mut self, claim: bool) -> (Option<Hint>, Option<ETag>) {
        let hint = self.latest.take();
        if claim && self.read_before_claim {
            (None, hint.filter(|h| h.from_release).map(|h| h.etag))
        } else {
            (hint, None)
        }
    }
}

struct Tenant {
    documents: Option<Arc<Cache>>,
    hints: Mutex<Hints>,
    policy: Policy,
    slots: Arc<Semaphore>,
    refused: AtomicU64,
    unavailable: AtomicU64,
    claim_unknown: AtomicU64,
    release_unknown: AtomicU64,
}

pub(super) struct Tenants {
    tenants: Vec<Arc<Tenant>>,
    pub(super) ops: Arc<OpCounts>,
    store: Arc<dyn CommitStore>,
    capacity: usize,
    buffered: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Refusal {
    Unknown,
    Busy,
    Unavailable,
}

/// A caller owns only the signal to release. The actor owns the actual
/// reservation until task execution ends, even on timeout or disconnect.
pub(super) struct Permit {
    pub(super) documents: Option<Arc<Cache>>,
    finish: oneshot::Sender<()>,
    actor: JoinHandle<()>,
    pub(super) bytes: u64,
}

impl Permit {
    pub(super) async fn release(self, wait: Duration) {
        drop(self.finish);
        // On a normal response, let the next stage see our released slots.
        // On dropped HTTP futures the same actor finishes independently.
        // Dropping the JoinHandle detaches the actor without aborting its
        // release. Never extend the caller's execution deadline for cleanup.
        if !wait.is_zero() {
            let _ = timeout(wait, self.actor).await;
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Charge {
    token: String,
    execution: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Ledger {
    version: u8,
    revision: u64,
    policy: Policy,
    active: Vec<Charge>,
}

impl Ledger {
    fn validate(&self, policy: &Policy) -> Result<(), Refusal> {
        let mut seen = BTreeSet::new();
        if self.policy != *policy
            || self.version != 1
            || self.revision == 0
            || self.active.len() > policy.max_cpu_slots
            || self.active.iter().any(|a| {
                a.token.len() != 32
                    || !a
                        .token
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                    || !seen.insert(&a.token)
                    || !policy.owns(&a.execution)
                    || axon_scan_task::v3::validate_id("execution_id", &a.execution).is_err()
            })
        {
            return Err(Refusal::Unavailable);
        }
        Ok(())
    }

    // None means the requested state is already present. Only a fresh read
    // can establish this, a refusal, or a policy mismatch.
    fn prepare(&mut self, charge: &Charge, claim: bool) -> Result<Option<Bytes>, Refusal> {
        use Refusal::Unavailable;
        let found = self.active.iter().position(|c| c.token == charge.token);
        if found.is_some_and(|i| self.active[i].execution != charge.execution) {
            return Err(Unavailable);
        }
        match (claim, found) {
            (true, Some(_)) | (false, None) => return Ok(None),
            (true, None) => {
                if self.active.len() >= self.policy.max_cpu_slots {
                    return Err(Refusal::Busy);
                }
                self.active.push(Charge {
                    token: charge.token.clone(),
                    execution: charge.execution.clone(),
                });
            }
            (false, Some(i)) => {
                self.active.swap_remove(i);
            }
        }
        self.revision = self.revision.checked_add(1).ok_or(Unavailable)?;
        let body = Bytes::from(serde_json::to_vec(self).map_err(|_| Unavailable)?);
        if body.len() as u64 > MAX_BYTES {
            return Err(Unavailable);
        }
        Ok(Some(body))
    }
}

impl Policy {
    fn owns(&self, execution: &str) -> bool {
        execution
            .split_once('_')
            .is_some_and(|(id, suffix)| id == self.id && !suffix.is_empty())
    }

    fn share(&self, per_worker_slot: u64) -> u64 {
        per_worker_slot.min(self.max_memory_bytes / self.max_cpu_slots as u64)
    }
}

impl Tenants {
    pub(super) fn parse(
        json: &str,
        capacity: usize,
        buffered: u64,
        store: Arc<dyn CommitStore>,
    ) -> Result<Self, &'static str> {
        // Do not include credentials from a mistakenly supplied ingress policy.
        if json.len() > 64 << 10 || capacity == 0 || buffered / (capacity as u64) < 4 {
            return Err(INVALID);
        }
        let policies: Vec<Policy> = serde_json::from_str(json).map_err(|_| INVALID)?;
        if !(1..=256).contains(&policies.len()) {
            return Err(INVALID);
        }
        let mut tenants = Vec::<Arc<Tenant>>::new();
        let spare = policies.iter().try_fold(buffered, |left, p| {
            left.checked_sub(p.max_memory_bytes).ok_or(INVALID)
        })?;
        let allowance = spare / policies.len() as u64;
        let mut slots = capacity;
        for p in policies {
            if !(1..=32).contains(&p.id.len())
                || !p.id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
                || tenants.iter().any(|t| t.policy.id == p.id)
                || !(1..=512).contains(&p.max_cpu_slots)
                || p.max_memory_bytes / (p.max_cpu_slots as u64) < 4
            {
                return Err(INVALID);
            }
            slots = slots.checked_sub(p.max_cpu_slots).ok_or(INVALID)?;
            tenants.push(Arc::new(Tenant {
                documents: Cache::new(allowance),
                hints: Mutex::default(),
                slots: Arc::new(Semaphore::new(p.max_cpu_slots)),
                policy: p,
                refused: AtomicU64::default(),
                unavailable: AtomicU64::default(),
                claim_unknown: AtomicU64::default(),
                release_unknown: AtomicU64::default(),
            }));
        }
        let ops = Arc::new(OpCounts::default());
        Ok(Self {
            tenants,
            store: Arc::new(CountingStore::new(store, ops.clone())),
            ops,
            capacity,
            buffered,
        })
    }

    pub(super) fn metrics(&self) -> Vec<Value> {
        self.tenants
            .iter()
            .map(|t| {
                let p = &t.policy;
                let slots = p.max_cpu_slots - t.slots.available_permits();
                let bytes = p.share(self.buffered / self.capacity as u64);
                json!({"id": p.id, "cpu_slots": slots, "slot_bytes": bytes,
                "reserved_bytes": bytes * slots as u64, "max_cpu_slots": p.max_cpu_slots,
                "max_memory_bytes": p.max_memory_bytes, "refused_busy": t.refused.load(Relaxed),
                "unavailable": t.unavailable.load(Relaxed),
                "claim_unconfirmed": t.claim_unknown.load(Relaxed),
                "release_unconfirmed": t.release_unknown.load(Relaxed)})
            })
            .collect()
    }

    pub(super) async fn acquire(
        &self,
        execution: &str,
        capacity: usize,
        buffered: u64,
    ) -> Result<Permit, Refusal> {
        if capacity != self.capacity || buffered != self.buffered {
            return Err(Refusal::Unavailable);
        }
        let tenant = self
            .tenants
            .iter()
            .find(|t| t.policy.owns(execution))
            .ok_or(Refusal::Unknown)?
            .clone();
        // Bound background mutations even if callers keep disconnecting.
        let slot = tenant.slots.clone().try_acquire_owned().map_err(|_| {
            tenant.refused.fetch_add(1, Relaxed);
            Refusal::Busy
        })?;
        let bytes = tenant.policy.share(buffered / capacity as u64);
        let documents = tenant.documents.clone();
        let mut random = [0u8; 16];
        getrandom::fill(&mut random).map_err(|_| Refusal::Unavailable)?;
        let charge = Charge {
            token: format!("{:032x}", u128::from_be_bytes(random)),
            execution: execution.to_owned(),
        };
        let store = self.store.clone();
        let (ready, received) = oneshot::channel();
        let (finish, finished) = oneshot::channel();
        let actor = tokio::spawn(async move {
            let _slot = slot;
            let result = tenant.update(store.as_ref(), &charge, true).await;
            if let Err(reason) = result {
                match reason {
                    Refusal::Busy => tenant.refused.fetch_add(1, Relaxed),
                    _ => tenant.unavailable.fetch_add(1, Relaxed),
                };
                let _ = ready.send(Err(reason));
                return;
            }
            if ready.send(Ok(())).is_ok() {
                let _ = finished.await;
            }
            if tenant.update(store.as_ref(), &charge, false).await.is_err() {
                tenant.release_unknown.fetch_add(1, Relaxed);
            }
        });
        received.await.map_err(|_| Refusal::Unavailable)??;
        Ok(Permit {
            documents,
            finish,
            actor,
            bytes,
        })
    }
}

impl Tenant {
    async fn update(
        &self,
        store: &dyn CommitStore,
        charge: &Charge,
        claim: bool,
    ) -> Result<(), Refusal> {
        let mut uncertain = false;
        let result = timeout(IO_LIMIT, self.cas(store, charge, claim, &mut uncertain))
            .await
            .unwrap_or(Err(Refusal::Unavailable));
        if claim && uncertain && result.is_err() {
            self.claim_unknown.fetch_add(1, Relaxed);
        }
        result
    }

    // One fresh token per HTTP delivery. Retries of an uncertain write reuse
    // only that token. Keep an empty record to prevent stale ETags recurring.
    async fn cas(
        &self,
        store: &dyn CommitStore,
        charge: &Charge,
        claim: bool,
        uncertain: &mut bool,
    ) -> Result<(), Refusal> {
        use Refusal::Unavailable;
        let key = format!("worker-attempts/v1/{}.json", self.policy.id);
        // Move, don't clone, the one bounded hint. No lock over network I/O.
        // It can propose one If-Match, never a create, admission or refusal.
        // Taking it also discards it on timeout or a lost acknowledgement.
        let (mut hint, mut last_release) = self.hints.lock().unwrap().take(claim);
        // One optional speculative round, then all ROUNDS fresh reads. Both
        // paths still share the same IO_LIMIT deadline in update().
        let rounds = ROUNDS + u32::from(hint.is_some());
        for _ in 0..rounds {
            let speculative = hint.is_some();
            let (mut ledger, prior) = if let Some(h) = hint.take() {
                (h.ledger, Some(h.etag))
            } else {
                match store.get(&key, MAX_BYTES).await.map_err(|_| Unavailable)? {
                    Some(old) => {
                        let state: Ledger =
                            serde_json::from_slice(&old.bytes).map_err(|_| Unavailable)?;
                        state.validate(&self.policy)?;
                        (state, Some(old.etag))
                    }
                    None if claim => (
                        Ledger {
                            version: 1,
                            revision: 0,
                            policy: self.policy.clone(),
                            active: Vec::new(),
                        },
                        None,
                    ),
                    None => return Err(Unavailable),
                }
            };
            let body = match ledger.prepare(charge, claim) {
                Ok(Some(body)) => body,
                _ if speculative => continue, // recheck even a busy or idempotent result
                Ok(None) => return Ok(()),
                Err(reason) => return Err(reason),
            };
            // A timeout in either write may leave a durable token behind.
            // Preserve earlier ambiguous outcomes across subsequent retries.
            let earlier = *uncertain;
            *uncertain = true;
            // Only a validated fresh read followed by a successful claim
            // against that exact local release can resume speculative claims.
            let local = last_release
                .take()
                .is_some_and(|etag| prior.as_ref() == Some(&etag));
            let saved = match prior {
                None => match store.put_if_absent(&key, body).await {
                    Ok(PutIfAbsent::Created) => return Ok(()), // no ETag on create
                    Ok(PutIfAbsent::AlreadyExists(_)) => Ok(PutIfMatch::PreconditionFailed),
                    Err(e) => Err(e),
                },
                Some(etag) => store.put_if_match(&key, body, &etag).await,
            };
            match saved {
                Ok(PutIfMatch::Updated(etag)) => {
                    // Out-of-order completions must not replace a newer hint.
                    // Skip unusually large versions and invalid local input.
                    if etag.as_str().len() <= 1024 && ledger.validate(&self.policy).is_ok() {
                        let mut hints = self.hints.lock().unwrap();
                        if hints
                            .latest
                            .as_ref()
                            .is_none_or(|h| h.ledger.revision < ledger.revision)
                        {
                            if local {
                                hints.read_before_claim = false;
                            }
                            hints.latest = Some(Hint {
                                ledger,
                                etag,
                                from_release: !claim,
                            });
                        }
                    }
                    return Ok(());
                }
                Ok(PutIfMatch::PreconditionFailed) => {
                    *uncertain = earlier;
                    if claim && speculative {
                        self.hints.lock().unwrap().read_before_claim = true;
                    }
                }
                Err(e) if e.is_ambiguous() => continue,
                Err(_) => {
                    *uncertain = earlier;
                    return Err(Unavailable);
                }
            }
        }
        Err(Unavailable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_object_commit::{Fault, FaultRule, FaultyStore, ManualClock, MemoryCommitStore, Op};

    const POLICY: &str = r#"[{"id":"alpha","max_cpu_slots":1,"max_memory_bytes":64},
        {"id":"beta","max_cpu_slots":1,"max_memory_bytes":128}]"#;
    const KEY: &str = "worker-attempts/v1/alpha.json";
    fn memory() -> Arc<dyn CommitStore> {
        Arc::new(MemoryCommitStore::new(Arc::new(ManualClock::new(1))))
    }
    fn pool(store: Arc<dyn CommitStore>) -> Tenants {
        Tenants::parse(POLICY, 2, 256, store).unwrap()
    }
    #[tokio::test]
    async fn only_unassigned_bytes_supply_isolated_tenant_document_caches() {
        let full = Tenants::parse(POLICY, 2, 192, memory()).unwrap();
        assert!(full.tenants.iter().all(|t| t.documents.is_none()));
        let buffered = 192 + (64 << 10);
        let pool = Tenants::parse(POLICY, 2, buffered, memory()).unwrap();
        let alpha = pool.acquire("alpha_q", 2, buffered).await.unwrap();
        let beta = pool.acquire("beta_q", 2, buffered).await.unwrap();
        assert_eq!((alpha.bytes, beta.bytes), (64, 128));
        let owner = alpha.documents.clone().unwrap();
        assert!(!Arc::ptr_eq(&owner, beta.documents.as_ref().unwrap()));
        alpha.release(IO_LIMIT).await;
        beta.release(IO_LIMIT).await;
        let next = pool.acquire("alpha_q", 2, buffered).await.unwrap();
        assert!(Arc::ptr_eq(&owner, next.documents.as_ref().unwrap()));
        next.release(IO_LIMIT).await;
    }

    async fn ledger(store: &dyn CommitStore) -> Ledger {
        let raw = store.get(KEY, MAX_BYTES).await.unwrap().unwrap();
        serde_json::from_slice(&raw.bytes).unwrap()
    }
    async fn active(store: &dyn CommitStore) -> usize {
        ledger(store).await.active.len()
    }

    async fn warm(worker: &Tenants) {
        worker
            .acquire("alpha_warm", 2, 256)
            .await
            .unwrap()
            .release(IO_LIMIT)
            .await;
    }

    #[tokio::test]
    async fn only_confirmed_updates_seed_the_next_claim_and_release() {
        let store = memory();
        let worker = pool(store.clone());
        warm(&worker).await;
        let cold = worker.ops.snapshot();
        assert_eq!((cold.get, cold.put), (2, 2)); // create returns no version
        let permit = worker.acquire("alpha_q", 2, 256).await.unwrap();
        assert_eq!(active(store.as_ref()).await, 1);
        permit.release(IO_LIMIT).await;
        let ops = worker.ops.snapshot().since(&cold);
        assert_eq!((ops.get, ops.put, ops.put_rejected), (0, 2, 0));
        let state = ledger(store.as_ref()).await;
        assert_eq!(state.revision, 4);
        assert!(state.active.is_empty());
    }

    #[tokio::test]
    async fn migrating_workers_pause_speculative_claims_until_local_release_is_confirmed() {
        let store = memory();
        let a = pool(store.clone());
        let b = pool(store.clone());
        warm(&a).await;
        warm(&b).await;

        for round in 0..4 {
            for worker in [&a, &b] {
                let before = worker.ops.snapshot();
                warm(worker).await;
                let ops = worker.ops.snapshot().since(&before);
                let expected = if round == 0 { (1, 3, 1) } else { (1, 2, 0) };
                assert_eq!((ops.get, ops.put, ops.put_rejected), expected);
                assert_eq!(active(store.as_ref()).await, 0);
            }
        }
        // b stayed local. Its verification GET and successful conditional
        // claim restore the fast path for the following task.
        for reads in [1, 0, 0] {
            let before = b.ops.snapshot();
            warm(&b).await;
            let ops = b.ops.snapshot().since(&before);
            assert_eq!((ops.get, ops.put, ops.put_rejected), (reads, 2, 0));
        }
        let state = ledger(store.as_ref()).await;
        assert_eq!(state.revision, 26);
        assert!(state.active.is_empty());
    }

    #[tokio::test]
    async fn failed_locality_check_cannot_admit_from_a_release_hint() {
        let store = memory();
        let faulty = Arc::new(FaultyStore::new(store.clone()));
        let a = pool(faulty.clone());
        let b = pool(store.clone());
        warm(&a).await;
        warm(&b).await;
        warm(&a).await; // stale claim, then a successful local release
        let before = a.ops.snapshot();
        faulty.add_rule(FaultRule::new(Op::Get, KEY, Fault::FailBefore));
        assert_eq!(
            a.acquire("alpha_q", 2, 256).await.err(),
            Some(Refusal::Unavailable)
        );
        let ops = a.ops.snapshot().since(&before);
        assert_eq!((ops.get, ops.put), (1, 0));
        let state = ledger(store.as_ref()).await;
        assert_eq!(state.revision, 6);
        assert!(state.active.is_empty());
    }

    #[tokio::test]
    async fn stale_claim_cannot_overwrite_another_workers_slot_or_policy() {
        let store = memory();
        let a = pool(store.clone());
        let b = pool(store.clone());
        warm(&a).await;
        let p = b.acquire("alpha_b", 2, 256).await.unwrap();
        let before = a.ops.snapshot();
        assert_eq!(
            a.acquire("alpha_a", 2, 256).await.err(),
            Some(Refusal::Busy)
        );
        let ops = a.ops.snapshot().since(&before);
        assert_eq!((ops.get, ops.put, ops.put_rejected), (1, 1, 1));
        assert_eq!(ledger(store.as_ref()).await.active[0].execution, "alpha_b");
        p.release(IO_LIMIT).await;

        // b's hint now contains an empty record. Another writer changes policy.
        let mut state = ledger(store.as_ref()).await;
        let old = store.get(KEY, MAX_BYTES).await.unwrap().unwrap();
        state.revision += 1;
        state.policy.max_memory_bytes += 1;
        let bytes = Bytes::from(serde_json::to_vec(&state).unwrap());
        assert!(matches!(
            store.put_if_match(KEY, bytes, &old.etag).await.unwrap(),
            PutIfMatch::Updated(_)
        ));
        assert_eq!(
            b.acquire("alpha_b", 2, 256).await.err(),
            Some(Refusal::Unavailable)
        );
        assert_eq!(ledger(store.as_ref()).await.revision, 5);
    }

    #[tokio::test]
    async fn stale_full_or_idempotent_hint_requires_a_fresh_read() {
        let store = memory();
        let a = pool(store.clone());
        let b = pool(store.clone());
        warm(&a).await;
        // Exercise the exact token used in reconciliation on two actors.
        let charge = Charge {
            token: "a".repeat(32),
            execution: "alpha_q".into(),
        };
        let other = Charge {
            token: "b".repeat(32),
            execution: "alpha_r".into(),
        };
        let left = &a.tenants[0];
        let right = &b.tenants[0];
        left.update(a.store.as_ref(), &charge, true).await.unwrap();
        right
            .update(b.store.as_ref(), &charge, false)
            .await
            .unwrap();
        let before_a = a.ops.snapshot();
        let before_b = b.ops.snapshot();

        // Left thinks this token already exists. Right thinks it is absent.
        left.update(a.store.as_ref(), &charge, true).await.unwrap();
        assert_eq!(active(store.as_ref()).await, 1);
        right
            .update(b.store.as_ref(), &charge, false)
            .await
            .unwrap();
        assert_eq!(active(store.as_ref()).await, 0);
        // Left also thinks there is no capacity for a different token.
        left.update(a.store.as_ref(), &other, true).await.unwrap();
        let x = a.ops.snapshot().since(&before_a);
        let y = b.ops.snapshot().since(&before_b);
        assert_eq!((x.get, x.put, y.get, y.put), (2, 2, 1, 1));
        let state = ledger(store.as_ref()).await;
        assert_eq!(state.revision, 7);
        assert_eq!(state.active[0].execution, other.execution);
        left.update(a.store.as_ref(), &other, false).await.unwrap();
    }

    fn two_slots(store: Arc<dyn CommitStore>) -> Tenants {
        Tenants::parse(
            r#"[{"id":"alpha","max_cpu_slots":2,"max_memory_bytes":128}]"#,
            2,
            256,
            store,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn stale_release_preserves_the_other_workers_live_charge() {
        let store = memory();
        let a = two_slots(store.clone());
        let b = two_slots(store.clone());
        warm(&a).await;
        let x = a.acquire("alpha_a", 2, 256).await.unwrap();
        let y = b.acquire("alpha_b", 2, 256).await.unwrap();
        let before = a.ops.snapshot();
        x.release(IO_LIMIT).await;
        let ops = a.ops.snapshot().since(&before);
        assert_eq!((ops.get, ops.put, ops.put_rejected), (1, 2, 1));
        let state = ledger(store.as_ref()).await;
        assert_eq!(state.revision, 5);
        assert_eq!(state.active.len(), 1);
        assert_eq!(state.active[0].execution, "alpha_b");
        y.release(IO_LIMIT).await;
        let state = ledger(store.as_ref()).await;
        assert_eq!(state.revision, 6);
        assert!(state.active.is_empty());
    }

    #[tokio::test]
    async fn stale_release_retains_all_sixteen_fresh_attempts() {
        let store = Arc::new(MemoryCommitStore::new(Arc::new(ManualClock::new(1))));
        let writer = store.clone();
        let mut attempts = 0;
        let contested = FaultyStore::new(store.clone()).with_injector(Box::new(move |op, key| {
            if op == Op::PutIfMatch && key == KEY {
                let mut state: Ledger = serde_json::from_slice(&writer.peek(KEY).unwrap()).unwrap();
                if state.active.len() == 2 {
                    attempts += 1;
                    // b already invalidated the hint. Advance the version
                    // between GET and PUT on the next 15 fresh attempts.
                    if (2..=ROUNDS).contains(&attempts) {
                        state.revision += 1;
                        writer.overwrite(KEY, Bytes::from(serde_json::to_vec(&state).unwrap()));
                    }
                }
            }
            None
        }));
        let a = two_slots(Arc::new(contested));
        let b = two_slots(store.clone());
        warm(&a).await;
        let x = a.acquire("alpha_a", 2, 256).await.unwrap();
        let y = b.acquire("alpha_b", 2, 256).await.unwrap();
        let before = a.ops.snapshot();
        x.release(IO_LIMIT).await;
        let ops = a.ops.snapshot().since(&before);
        assert_eq!((ops.get, ops.put, ops.put_rejected), (16, 17, 16));
        assert_eq!(a.metrics()[0]["release_unconfirmed"], 0);
        let state = ledger(store.as_ref()).await;
        assert_eq!(state.revision, 20);
        assert_eq!(state.active.len(), 1);
        assert_eq!(state.active[0].execution, "alpha_b");
        y.release(IO_LIMIT).await;
        assert_eq!(active(store.as_ref()).await, 0);
    }

    #[tokio::test]
    async fn warm_workers_never_leak_or_overbook_slots_under_contention() {
        let store = Arc::new(FaultyStore::new(memory()).with_yields(1));
        let workers = [
            two_slots(store.clone()),
            two_slots(store.clone()),
            two_slots(store.clone()),
        ];
        for worker in &workers {
            warm(worker).await;
        }
        for round in 1..=16 {
            let (x, y, z) = tokio::join!(
                workers[0].acquire("alpha_a", 2, 256),
                workers[1].acquire("alpha_b", 2, 256),
                workers[2].acquire("alpha_c", 2, 256)
            );
            let mut permits = Vec::new();
            for result in [x, y, z] {
                match result {
                    Ok(p) => permits.push(p),
                    Err(reason) => assert_eq!(reason, Refusal::Busy),
                }
            }
            assert_eq!(permits.len(), 2);
            assert_eq!(active(store.as_ref()).await, 2);
            let [a, b]: [Permit; 2] = permits.try_into().ok().unwrap();
            tokio::join!(a.release(IO_LIMIT), b.release(IO_LIMIT));
            let state = ledger(store.as_ref()).await;
            assert_eq!(state.revision, 6 + 4 * round);
            assert!(state.active.is_empty());
            for worker in &workers {
                let metrics = worker.metrics();
                assert_eq!(metrics[0]["cpu_slots"], 0);
                assert_eq!(metrics[0]["reserved_bytes"], 0);
                assert_eq!(metrics[0]["release_unconfirmed"], 0);
            }
        }
    }

    #[tokio::test]
    async fn lost_speculative_ack_requires_a_read_before_reuse() {
        let store = memory();
        let faulty = Arc::new(FaultyStore::new(store.clone()));
        let worker = pool(faulty.clone());
        warm(&worker).await;
        let before = worker.ops.snapshot();
        faulty.add_rule(FaultRule::new(Op::PutIfMatch, KEY, Fault::FailAfter));
        let p = worker.acquire("alpha_q", 2, 256).await.unwrap();
        let ops = worker.ops.snapshot().since(&before);
        assert_eq!((ops.get, ops.put, ops.put_ambiguous), (1, 1, 1));
        assert_eq!(active(store.as_ref()).await, 1);
        p.release(IO_LIMIT).await;
        let p = worker.acquire("alpha_r", 2, 256).await.unwrap();
        let before = worker.ops.snapshot();
        faulty.add_rule(FaultRule::new(Op::PutIfMatch, KEY, Fault::FailAfter));
        p.release(IO_LIMIT).await;
        let ops = worker.ops.snapshot().since(&before);
        assert_eq!((ops.get, ops.put, ops.put_ambiguous), (1, 1, 1));
        assert_eq!(worker.metrics()[0]["release_unconfirmed"], 0);
        let state = ledger(store.as_ref()).await;
        assert_eq!(state.revision, 6);
        assert!(state.active.is_empty());
    }

    #[tokio::test]
    async fn failed_reconciliation_never_recycles_a_speculative_claim() {
        let store = memory();
        let faulty = Arc::new(FaultyStore::new(store.clone()));
        let worker = pool(faulty.clone());
        warm(&worker).await;
        faulty.add_rule(FaultRule::new(Op::PutIfMatch, KEY, Fault::FailAfter));
        faulty.add_rule(FaultRule::new(Op::Get, KEY, Fault::FailBefore));
        assert_eq!(
            worker.acquire("alpha_q", 2, 256).await.err(),
            Some(Refusal::Unavailable)
        );
        assert_eq!(worker.metrics()[0]["claim_unconfirmed"], 1);
        let before = worker.ops.snapshot();
        assert_eq!(
            worker.acquire("alpha_again", 2, 256).await.err(),
            Some(Refusal::Busy)
        );
        let ops = worker.ops.snapshot().since(&before);
        assert_eq!((ops.get, ops.put), (1, 0));
        assert_eq!(ledger(store.as_ref()).await.active[0].execution, "alpha_q");
    }

    #[test]
    fn invalid_or_overcommitted_policy_never_echoes_input() {
        for policy in [
            "[]".into(),
            POLICY.replace("beta", "alpha"),
            POLICY.replace("beta", "b_"),
            POLICY.replace("128", "200"),
            POLICY.replace("64", "3"),
            POLICY.replace(":1,", ":2,"),
            POLICY.replace("{\"id\"", "{\"secret\":\"private\",\"id\""),
        ] {
            assert_eq!(
                Tenants::parse(&policy, 2, 256, memory()).err(),
                Some(INVALID)
            );
        }
    }

    #[tokio::test]
    async fn same_delivery_racing_at_independent_workers_can_only_take_one_slot() {
        let store = memory();
        let a = pool(store.clone());
        let b = pool(store.clone());
        let (x, y) = tokio::join!(
            a.acquire("alpha_same", 2, 256),
            b.acquire("alpha_same", 2, 256)
        );
        let winner = match (x, y) {
            (Ok(p), Err(Refusal::Busy)) | (Err(Refusal::Busy), Ok(p)) => p,
            _ => panic!("expected a single admission"),
        };
        assert_eq!(winner.bytes, 64);
        assert_eq!(active(store.as_ref()).await, 1);
        let beta = a.acquire("beta_other", 2, 256).await.unwrap();
        assert_eq!(beta.bytes, 128);
        assert_eq!(
            b.acquire("alpha_new", 2, 256).await.err(),
            Some(Refusal::Busy)
        );
        beta.release(IO_LIMIT).await;
        drop(winner); // HTTP cancellation after admission
        timeout(Duration::from_secs(2), async {
            while active(store.as_ref()).await != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let fresh = pool(store.clone());
        fresh
            .acquire("alpha_new", 2, 256)
            .await
            .unwrap()
            .release(IO_LIMIT)
            .await;
        assert_eq!(active(store.as_ref()).await, 0);
    }

    #[tokio::test]
    async fn disconnect_during_conditional_create_still_releases_the_confirmed_token() {
        let store = memory();
        let delayed = Arc::new(FaultyStore::new(store.clone()).with_rule(FaultRule::new(
            Op::PutIfAbsent,
            KEY,
            Fault::Delay(100),
        )));
        let worker = pool(delayed.clone());
        let mut claim = Box::pin(worker.acquire("alpha_abandoned", 2, 256));
        assert!(futures::poll!(&mut claim).is_pending());
        timeout(Duration::from_secs(2), async {
            while !delayed
                .log()
                .iter()
                .any(|record| record.op == Op::PutIfAbsent)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(claim);
        timeout(Duration::from_secs(2), async {
            while worker.metrics()[0]["cpu_slots"] != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(active(store.as_ref()).await, 0);
        let ops = worker.ops.snapshot();
        assert_eq!((ops.get, ops.put), (2, 2));
    }

    #[tokio::test]
    async fn exhausted_response_budget_detaches_release_without_recycling_the_slot() {
        let store = memory();
        let worker = pool(store.clone());
        let permit = worker.acquire("alpha_q", 2, 256).await.unwrap();
        permit.release(Duration::ZERO).await;
        // On this single-thread runtime the detached actor cannot have run yet.
        assert_eq!(worker.metrics()[0]["cpu_slots"], 1);
        timeout(Duration::from_secs(2), async {
            while worker.metrics()[0]["cpu_slots"] != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(active(store.as_ref()).await, 0);
    }

    #[tokio::test]
    async fn lost_claim_ack_and_failed_reread_alert_without_recycling_capacity() {
        let store = memory();
        let faulty = Arc::new(
            FaultyStore::new(store.clone())
                .with_rule(FaultRule::new(Op::PutIfAbsent, KEY, Fault::FailAfter))
                .with_rule(FaultRule::new(Op::Get, KEY, Fault::FailBefore).skip(1)),
        );
        let a = pool(faulty);
        assert_eq!(
            a.acquire("alpha_q", 2, 256).await.err(),
            Some(Refusal::Unavailable)
        );
        assert_eq!(a.metrics()[0]["claim_unconfirmed"], 1);
        assert_eq!(a.metrics()[0]["release_unconfirmed"], 0);
        assert_eq!(active(store.as_ref()).await, 1);
        let b = pool(store);
        assert_eq!(
            b.acquire("alpha_retry", 2, 256).await.err(),
            Some(Refusal::Busy)
        );
    }

    #[tokio::test]
    async fn unknown_release_and_policy_drift_deny_admission_even_after_restart() {
        let store = memory();
        let faulty = Arc::new(
            FaultyStore::new(store.clone())
                .with_rule(FaultRule::new(Op::PutIfMatch, KEY, Fault::FailBefore).times(ROUNDS)),
        );
        let a = pool(faulty);
        a.acquire("alpha_q", 2, 256)
            .await
            .unwrap()
            .release(IO_LIMIT)
            .await;
        assert_eq!(a.metrics()[0]["release_unconfirmed"], 1);
        assert_eq!(active(store.as_ref()).await, 1);
        let b = pool(store.clone());
        assert_eq!(
            b.acquire("alpha_retry", 2, 256).await.err(),
            Some(Refusal::Busy)
        );
        let changed = Tenants::parse(&POLICY.replace("64", "96"), 2, 256, store.clone()).unwrap();
        assert_eq!(
            changed.acquire("alpha_q", 2, 256).await.err(),
            Some(Refusal::Unavailable)
        );
        assert_eq!(
            b.acquire("alpha_q", 4, 256).await.err(),
            Some(Refusal::Unavailable)
        );
        assert_eq!(active(store.as_ref()).await, 1);
    }

    #[tokio::test]
    async fn lost_acknowledgements_reconcile_only_the_original_token() {
        let store = memory();
        let faulty = Arc::new(
            FaultyStore::new(store.clone())
                .with_rule(FaultRule::new(Op::PutIfAbsent, KEY, Fault::FailAfter))
                .with_rule(FaultRule::new(Op::PutIfMatch, KEY, Fault::FailAfter)),
        );
        let a = pool(faulty);
        let permit = a.acquire("alpha_q", 2, 256).await.unwrap();
        assert_eq!(active(store.as_ref()).await, 1);
        permit.release(IO_LIMIT).await;
        assert_eq!(active(store.as_ref()).await, 0);
        assert_eq!(a.metrics()[0]["release_unconfirmed"], 0);
    }

    #[tokio::test]
    async fn unreadable_or_malformed_state_does_not_create_new_capacity() {
        let store = memory();
        let faulty = Arc::new(FaultyStore::new(store.clone()).with_rule(FaultRule::new(
            Op::Get,
            KEY,
            Fault::FailBefore,
        )));
        let a = pool(faulty);
        assert_eq!(
            a.acquire("alpha_q", 2, 256).await.err(),
            Some(Refusal::Unavailable)
        );
        assert!(store.get(KEY, MAX_BYTES).await.unwrap().is_none());
        store
            .put_if_absent(KEY, Bytes::from_static(b"{}"))
            .await
            .unwrap();
        assert_eq!(
            a.acquire("alpha_q", 2, 256).await.err(),
            Some(Refusal::Unavailable)
        );
        assert_eq!(a.metrics()[0]["unavailable"], 2);
        assert_eq!(a.metrics()[0]["claim_unconfirmed"], 0);
    }
}
