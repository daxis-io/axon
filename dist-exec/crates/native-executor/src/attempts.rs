//! Charge every authenticated V3 delivery, including a replay of the exact
//! same envelope. The worker ledger is independent of coordinator grants.
//! Dropping a client or timing out a request must not cancel a pending CAS.
use axon_object_commit::{CommitStore, CountingStore, OpCounts, PutIfAbsent, PutIfMatch};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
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

struct Tenant {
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
        let (mut slots, mut bytes) = (capacity, buffered);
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
            bytes = bytes.checked_sub(p.max_memory_bytes).ok_or(INVALID)?;
            tenants.push(Arc::new(Tenant {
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
        for _ in 0..ROUNDS {
            let prior = store.get(&key, MAX_BYTES).await.map_err(|_| Unavailable)?;
            let mut ledger = match &prior {
                Some(old) => {
                    let state: Ledger =
                        serde_json::from_slice(&old.bytes).map_err(|_| Unavailable)?;
                    state.validate(&self.policy)?;
                    state
                }
                None if claim => Ledger {
                    version: 1,
                    revision: 0,
                    policy: self.policy.clone(),
                    active: Vec::new(),
                },
                None => return Err(Unavailable),
            };
            let found = ledger.active.iter().position(|c| c.token == charge.token);
            if found.is_some_and(|i| ledger.active[i].execution != charge.execution) {
                return Err(Unavailable);
            }
            match (claim, found) {
                (true, Some(_)) | (false, None) => return Ok(()),
                (true, None) => {
                    if ledger.active.len() >= self.policy.max_cpu_slots {
                        return Err(Refusal::Busy);
                    }
                    ledger.active.push(Charge {
                        token: charge.token.clone(),
                        execution: charge.execution.clone(),
                    });
                }
                (false, Some(i)) => {
                    ledger.active.swap_remove(i);
                }
            }
            ledger.revision = ledger.revision.checked_add(1).ok_or(Unavailable)?;
            let body = Bytes::from(serde_json::to_vec(&ledger).map_err(|_| Unavailable)?);
            if body.len() as u64 > MAX_BYTES {
                return Err(Unavailable);
            }
            // A timeout in either write may leave a durable token behind.
            // Preserve earlier ambiguous outcomes across subsequent retries.
            let earlier = *uncertain;
            *uncertain = true;
            let saved = match prior {
                None => store
                    .put_if_absent(&key, body)
                    .await
                    .map(|v| matches!(v, PutIfAbsent::Created)),
                Some(old) => store
                    .put_if_match(&key, body, &old.etag)
                    .await
                    .map(|v| matches!(v, PutIfMatch::Updated(_))),
            };
            match saved {
                Ok(true) => return Ok(()),
                Ok(false) => *uncertain = earlier,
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
    async fn active(store: &dyn CommitStore) -> usize {
        let raw = store.get(KEY, MAX_BYTES).await.unwrap().unwrap();
        let ledger: Ledger = serde_json::from_slice(&raw.bytes).unwrap();
        ledger.active.len()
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
