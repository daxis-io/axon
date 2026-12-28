//! Shared admission for ordinary authenticated tenants. Each mutation replaces a
//! whole tenant record under the same control prefix used by the spend ledger.
//! The ledger rolls independently. Admission never expires by elapsed time.
use super::{RequestShare, Tenant};
use crate::run::RunContext;
use axon_object_commit::{CommitStore, PutIfAbsent, PutIfMatch};
use axon_scan_task::v3::{ExecutionRecordV3, OutputRootV3};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, sync::Arc, time::Duration};

mod control;
pub(crate) use control::Monitors;

const MAX_BYTES: u64 = 256 << 10;
const ROUNDS: usize = 16;
const IO_LIMIT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    Busy,
    Cancelled,
    NotRunning,
    Unavailable,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    op: String,
    execution: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    cancel_requested: bool,
    slots: usize,
    bytes: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    revision: u64,
    tenant: String,
    max_outstanding: usize,
    max_cpu_slots: usize,
    max_memory_bytes: u64,
    grants: Vec<Grant>,
}

impl Record {
    fn empty(t: &Tenant) -> Self {
        let p = &t.policy;
        Self {
            version: 1,
            revision: 0,
            tenant: p.id.clone(),
            max_outstanding: p.max_outstanding,
            max_cpu_slots: p.max_cpu_slots,
            max_memory_bytes: p.max_memory_bytes,
            grants: Vec::new(),
        }
    }

    fn available(&self, t: &Tenant) -> Result<(usize, u64), Failure> {
        let p = &t.policy;
        if self.version != 1
            || self.tenant != p.id
            || self.max_outstanding != p.max_outstanding
            || self.max_cpu_slots != p.max_cpu_slots
            || self.max_memory_bytes != p.max_memory_bytes
            || self.grants.len() > p.max_outstanding
        {
            return Err(Failure::Unavailable);
        }
        let (mut slots, mut bytes) = (p.max_cpu_slots, p.max_memory_bytes);
        let mut seen = BTreeSet::new();
        let mut executions = BTreeSet::new();
        for g in &self.grants {
            if g.op.len() != 33
                || !g.op.starts_with('r')
                || !g.op[1..].bytes().all(|c| c.is_ascii_hexdigit())
                || !seen.insert(&g.op)
                || (g.slots == 0) != (g.bytes == 0)
                || g.execution.is_none() && (g.slots != 0 || g.cancel_requested)
                || g.execution
                    .as_ref()
                    .is_some_and(|id| !executions.insert(id))
                || g.execution
                    .as_ref()
                    .is_some_and(|id| !t.owns(id) || !crate::api::valid_execution_id(id))
            {
                return Err(Failure::Unavailable);
            }
            slots = slots.checked_sub(g.slots).ok_or(Failure::Unavailable)?;
            bytes = bytes.checked_sub(g.bytes).ok_or(Failure::Unavailable)?;
        }
        Ok((slots, bytes))
    }
}

#[derive(Clone, Copy)]
enum Change {
    Arrive,
    Dispatch { width: usize, per_slot: u64 },
    Release,
    Cancel,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    NeverStarted,
    Settled,
}

// Trusted, irrevocable evidence from an independent supervisor. The supervisor
// must fence the coordinator and drain every issued attempt before writing.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Confirmation {
    version: u8,
    tenant: String,
    op: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    execution: Option<String>,
    slots: usize,
    bytes: u64,
    owner_fenced: bool,
    workers_drained: bool,
    outcome: Outcome,
}

pub(crate) struct Fleet {
    recovery: Option<OutputRootV3>,
    store: Arc<dyn CommitStore>,
    key: String,
    tenant: Arc<Tenant>,
    grant: Grant,
    pub(crate) retain: bool,
}

impl Fleet {
    pub(crate) async fn enter(
        share: Option<&RequestShare>,
        recover: bool,
        ctx: &RunContext,
        execution: Option<&str>,
        remaining: Duration,
    ) -> Result<Option<Self>, Failure> {
        let Some(share) = share else { return Ok(None) };
        let tenant = share.tenant.clone();
        let me = Self {
            recovery: recover.then(|| ctx.authorized.clone()),
            store: ctx.output.clone(),
            key: Self::tenant_key(ctx, &tenant),
            tenant,
            grant: Grant {
                op: axon_leaf_client::fresh_invocation_id().map_err(|_| Failure::Unavailable)?,
                execution: execution.map(str::to_owned),
                cancel_requested: false,
                slots: 0,
                bytes: 0,
            },
            retain: false,
        };
        me.update(Change::Arrive, remaining).await?;
        Ok(Some(me))
    }

    pub(crate) async fn dispatch(
        &self,
        share: &mut RequestShare,
        ctx: &mut RunContext,
        remaining: Duration,
    ) -> Result<(), Failure> {
        let per_slot = share
            .bytes
            .checked_div(share.slots as u64)
            .filter(|n| *n > 0)
            .ok_or(Failure::Unavailable)?;
        let width = self
            .update(
                Change::Dispatch {
                    width: share.slots,
                    per_slot,
                },
                remaining,
            )
            .await?;
        // The local grant is an upper bound. Give back any difference while
        // preserving both driver limits, including the native task limit.
        let mut used = share.tenant.used.lock().unwrap_or_else(|e| e.into_inner());
        let bytes = per_slot * width as u64;
        used.bytes -= share.bytes - bytes;
        used.slots -= share.slots - width;
        share.bytes = bytes;
        share.slots = width;
        ctx.max_concurrency = ctx.max_concurrency.min(width);
        ctx.task_concurrency = ctx.task_concurrency.min(width);
        Ok(())
    }

    pub(crate) async fn release(self) -> Result<(), Failure> {
        if self.retain {
            return Err(Failure::Unavailable);
        }
        self.update(Change::Release, IO_LIMIT).await.map(|_| ())
    }

    async fn update(&self, change: Change, remaining: Duration) -> Result<usize, Failure> {
        if remaining.is_zero() {
            return Err(Failure::Unavailable);
        }
        // An unconfirmed write can strand this exact operation. No work
        // starts after an unconfirmed dispatch and no timer frees a slot.
        let result = tokio::time::timeout(remaining.min(IO_LIMIT), self.cas(change))
            .await
            .map_err(|_| Failure::Unavailable)?;
        if result == Err(Failure::Busy) {
            self.tenant
                .refused
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        result
    }

    pub(crate) fn owner(&self) -> &str {
        &self.grant.op
    }

    // Only called on pressure, under the existing control I/O deadline. Edit the
    // private snapshot; the caller must commit removal and replacement together.
    async fn recover_one(&self, state: &mut Record) -> Result<bool, Failure> {
        use Failure::Unavailable;
        let Some(root) = &self.recovery else {
            return Ok(false);
        };
        let prefix = root.object_prefix();
        let key = format!("{prefix}_ops/tenant-fences/{}.json", state.tenant);
        let Some(raw) = self.store.get(&key, 4096).await.map_err(|_| Unavailable)? else {
            return Ok(false);
        };
        let proof: Confirmation = serde_json::from_slice(&raw.bytes).map_err(|_| Unavailable)?;
        if proof.version != 1
            || proof.tenant != state.tenant
            || !proof.owner_fenced
            || !proof.workers_drained
            || proof.op == self.grant.op
        {
            return Ok(false);
        }
        let Some(index) = state.grants.iter().position(|g| {
            g.op == proof.op
                && g.execution == proof.execution
                && g.slots == proof.slots
                && g.bytes == proof.bytes
        }) else {
            return Ok(false);
        };
        if let Some(id) = proof.execution.as_deref() {
            let legacy = axon_object_commit::running_marker_key(root, id);
            let marker = format!("{legacy}~{}", proof.op);
            for key in [&legacy, &marker] {
                if self
                    .store
                    .get(key, 4096)
                    .await
                    .map_err(|_| Unavailable)?
                    .is_some()
                {
                    return Ok(false);
                }
            }
            let owner_key = format!("{prefix}_ops/owners/{id}");
            let owner = self
                .store
                .get(&owner_key, 4096)
                .await
                .map_err(|_| Unavailable)?;
            let key = crate::run::execution_root(root, id)
                .map_err(|_| Unavailable)?
                .execution_record(id)
                .map_err(|_| Unavailable)?;
            let record = self
                .store
                .get(&key.object_key, 1 << 20)
                .await
                .map_err(|_| Unavailable)?;
            match proof.outcome {
                Outcome::NeverStarted => {
                    if owner.is_some() || record.is_some() {
                        return Ok(false);
                    }
                }
                Outcome::Settled => {
                    let (Some(owner), Some(raw)) = (owner, record) else {
                        return Ok(false);
                    };
                    if proof.slots == 0
                        || owner.bytes.as_ref() != format!("released:{}", proof.op).as_bytes()
                    {
                        return Ok(false);
                    }
                    let run: ExecutionRecordV3 =
                        serde_json::from_slice(&raw.bytes).map_err(|_| Unavailable)?;
                    run.validate().map_err(|_| Unavailable)?;
                    if run.execution_id != id || !run.state.is_settled() {
                        return Ok(false);
                    }
                }
            }
        } else if proof.outcome != Outcome::NeverStarted {
            return Ok(false);
        }
        state.grants.swap_remove(index);
        Ok(true)
    }

    async fn cas(&self, change: Change) -> Result<usize, Failure> {
        use Failure::{Busy, Unavailable};
        for _ in 0..ROUNDS {
            let stored = self
                .store
                .get(&self.key, MAX_BYTES)
                .await
                .map_err(|_| Unavailable)?;
            let mut state = match &stored {
                Some(s) => {
                    let record: Record =
                        serde_json::from_slice(&s.bytes).map_err(|_| Unavailable)?;
                    if record.revision == 0 {
                        return Err(Unavailable);
                    }
                    record
                }
                None if matches!(change, Change::Arrive) => Record::empty(&self.tenant),
                None => return Err(Unavailable),
            };
            let (mut slots, mut bytes) = state.available(&self.tenant)?;
            let mut pos = state.grants.iter().position(|g| g.op == self.grant.op);
            if pos.is_some_and(|i| state.grants[i].execution != self.grant.execution) {
                return Err(Unavailable);
            }
            if matches!(change, Change::Dispatch { .. })
                && pos.is_some_and(|i| state.grants[i].cancel_requested)
            {
                return Err(Failure::Cancelled);
            }
            let pressure = match change {
                Change::Arrive => pos.is_none() && state.grants.len() >= state.max_outstanding,
                Change::Dispatch { per_slot, .. } => {
                    pos.is_some_and(|i| state.grants[i].slots == 0)
                        && (slots == 0 || bytes < per_slot)
                }
                Change::Release | Change::Cancel => false,
            };
            if pressure {
                if !self.recover_one(&mut state).await? {
                    return Err(Busy);
                }
                (slots, bytes) = state.available(&self.tenant)?;
                pos = state.grants.iter().position(|g| g.op == self.grant.op);
            }
            let answer = match change {
                Change::Arrive => {
                    if let Some(i) = pos {
                        return if state.grants[i].slots == 0 {
                            Ok(0)
                        } else {
                            Err(Unavailable)
                        };
                    }
                    // A remote cancel must resolve to exactly one generation.
                    if state.grants.len() >= state.max_outstanding
                        || (self.grant.execution.is_some()
                            && state
                                .grants
                                .iter()
                                .any(|g| g.execution == self.grant.execution))
                    {
                        return Err(Busy);
                    }
                    state.grants.push(self.grant.clone());
                    0
                }
                Change::Dispatch { width, per_slot } => {
                    let g = &mut state.grants[pos.ok_or(Unavailable)?];
                    if g.execution.is_none() || per_slot == 0 || width == 0 {
                        return Err(Unavailable);
                    }
                    if g.slots > 0 {
                        return if g.slots <= width
                            && per_slot.checked_mul(g.slots as u64) == Some(g.bytes)
                        {
                            Ok(g.slots)
                        } else {
                            Err(Unavailable)
                        };
                    }
                    let granted = width
                        .min(slots)
                        .min(usize::try_from(bytes / per_slot).unwrap_or(usize::MAX));
                    if granted == 0 {
                        return Err(Busy);
                    }
                    g.slots = granted;
                    g.bytes = per_slot * granted as u64;
                    granted
                }
                Change::Cancel => {
                    // Pin retries to the operation resolved on the initial read.
                    // A replacement with the same client id is a different query.
                    let g = &mut state.grants[pos.ok_or(Failure::NotRunning)?];
                    if g.execution.is_none() {
                        return Err(Unavailable);
                    }
                    if g.cancel_requested {
                        return Ok(0);
                    }
                    g.cancel_requested = true;
                    0
                }
                Change::Release => {
                    let Some(i) = pos else { return Ok(0) };
                    state.grants.swap_remove(i);
                    0
                }
            };
            // Keep an empty record and advance the revision on every mutation.
            // An old conditional write must never match a recycled ETag.
            state.revision = state.revision.checked_add(1).ok_or(Unavailable)?;
            let body = Bytes::from(serde_json::to_vec(&state).map_err(|_| Unavailable)?);
            if body.len() as u64 > MAX_BYTES {
                return Err(Unavailable);
            }
            let written = match stored {
                None => self
                    .store
                    .put_if_absent(&self.key, body)
                    .await
                    .map(|r| matches!(r, PutIfAbsent::Created)),
                Some(old) => self
                    .store
                    .put_if_match(&self.key, body, &old.etag)
                    .await
                    .map(|r| matches!(r, PutIfMatch::Updated(_))),
            };
            match written {
                Ok(true) => return Ok(answer),
                Ok(false) => continue,
                Err(e) if e.is_ambiguous() => continue,
                Err(_) => return Err(Unavailable),
            }
        }
        Err(Unavailable)
    }
}

#[cfg(test)]
mod tests {
    use super::super::Tenants;
    use super::*;
    use axon_object_commit::{Fault, FaultRule, FaultyStore, ManualClock, MemoryCommitStore, Op};
    use Change::{Arrive, Dispatch, Release};
    use Failure::{Busy, Unavailable};

    fn memory() -> Arc<dyn CommitStore> {
        Arc::new(MemoryCommitStore::new(Arc::new(ManualClock::new(1))))
    }
    fn actor(store: Arc<dyn CommitStore>, n: usize) -> Fleet {
        let secret = "x".repeat(32);
        let policy = serde_json::json!([{"id":"alpha","secret":secret,"max_outstanding":n,"max_cpu_slots":3,"max_memory_bytes":200}]);
        let tenant = Tenants::parse(&policy.to_string(), "operator", "leaf", n)
            .unwrap()
            .authenticate(secret.as_bytes())
            .unwrap();
        Fleet {
            recovery: None,
            store,
            tenant,
            key: "out/_ops/tenants/alpha.json".into(),
            grant: Grant {
                op: axon_leaf_client::fresh_invocation_id().unwrap(),
                execution: Some("alpha_request".into()),
                cancel_requested: false,
                slots: 0,
                bytes: 0,
            },
            retain: false,
        }
    }

    async fn read(f: &Fleet) -> Record {
        let s = f.store.get(&f.key, MAX_BYTES).await.unwrap().unwrap();
        assert!(!String::from_utf8_lossy(&s.bytes).contains(&"x".repeat(32)));
        serde_json::from_slice(&s.bytes).unwrap()
    }

    #[test]
    fn saturated_queries_leave_bounded_capacity_for_remote_controls() {
        let tenant = actor(memory(), 1).tenant;
        let _query = tenant.arrive().unwrap();
        assert!(tenant.arrive().is_none());
        let permit = tenant.try_control().unwrap();
        assert!(tenant.try_control().is_none());
        assert!(actor(memory(), 1).tenant.try_control().is_some());
        drop(permit);
        assert!(tenant.try_control().is_some());
    }

    #[tokio::test]
    async fn unconfirmed_grant_blocks_publication_and_leaves_reservation_intact() {
        let store = memory();
        let mut owner = actor(store.clone(), 1);
        owner.cas(Arrive).await.unwrap();
        let unreliable = FaultyStore::new(store.clone()).with_rule(FaultRule::new(
            Op::Get,
            "",
            Fault::FailBefore,
        ));
        owner.store = Arc::new(unreliable);
        assert!(owner
            .publication_check()
            .unwrap()
            .before_publish()
            .await
            .is_err());
        assert_eq!(actor(store, 1).cas(Arrive).await, Err(Busy));
    }

    #[tokio::test]
    async fn cancel_is_bound_to_the_generation_even_on_lost_ack_and_id_reuse() {
        let store = Arc::new(FaultyStore::new(memory()).with_rule(FaultRule::new(
            Op::PutIfMatch,
            "",
            Fault::FailAfter,
        )));
        let a = actor(store.clone(), 2);
        let next = actor(store, 2);
        a.cas(Arrive).await.unwrap();
        assert_eq!(next.cas(Arrive).await, Err(Busy));
        let gate = a.publication_check().unwrap();
        assert!(gate.before_publish().await.is_ok());
        a.request_cancel().await.unwrap();
        a.request_cancel().await.unwrap();
        assert_eq!(read(&a).await.revision, 2);
        assert!(gate.before_publish().await.is_err());
        assert_eq!(
            a.cas(Dispatch {
                width: 1,
                per_slot: 10
            })
            .await,
            Err(Failure::Cancelled)
        );
        a.cas(Release).await.unwrap();
        next.cas(Arrive).await.unwrap();
        assert_eq!(a.request_cancel().await, Err(Failure::NotRunning));
        assert!(gate.before_publish().await.is_err());
        assert!(next
            .publication_check()
            .unwrap()
            .before_publish()
            .await
            .is_ok());
        assert!(!read(&next).await.grants[0].cancel_requested);
    }

    #[tokio::test]
    async fn cancellation_does_not_refund_a_running_grant_or_cancel_a_peer() {
        use axon_dist_harness::RunControl;
        let a = actor(memory(), 2);
        let mut b = actor(a.store.clone(), 2);
        b.tenant = a.tenant.clone();
        b.grant.execution = Some("alpha_other".into());
        let c1 = RunControl::new();
        let c2 = RunControl::new();
        for f in [&a, &b] {
            f.cas(Arrive).await.unwrap();
            f.cas(Dispatch {
                width: 1,
                per_slot: 50,
            })
            .await
            .unwrap();
        }
        let r1 = a.monitor(c1.clone(), Duration::from_millis(50)).unwrap();
        let r2 = b.monitor(c2.clone(), Duration::from_millis(50)).unwrap();
        a.request_cancel().await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), c1.cancelled())
            .await
            .unwrap();
        assert!(!c2.is_cancelled());
        assert_eq!(read(&a).await.available(&a.tenant), Ok((1, 100)));
        drop(r1);
        assert!(a.tenant.monitors.lock().unwrap().task.is_some());
        drop(r2);
        assert!(a.tenant.monitors.lock().unwrap().task.is_none());
    }

    #[tokio::test]
    async fn acknowledgements_lost_after_each_write_are_idempotent() {
        let store = FaultyStore::new(memory())
            .with_rule(FaultRule::new(Op::PutIfAbsent, "", Fault::FailAfter))
            .with_rule(FaultRule::new(Op::PutIfMatch, "", Fault::FailAfter).times(2));
        let a = actor(Arc::new(store), 1);
        assert_eq!(a.cas(Arrive).await, Ok(0));
        let d = Dispatch {
            width: 3,
            per_slot: 75,
        };
        assert_eq!(a.cas(d).await, Ok(2));
        assert_eq!(a.cas(d).await, Ok(2));
        assert_eq!(read(&a).await.grants[0].bytes, 150);
        assert_eq!(a.cas(Release).await, Ok(0));
        let r = read(&a).await;
        assert!(r.grants.is_empty());
        assert_eq!(r.revision, 3);
    }

    #[tokio::test]
    async fn estimates_count_but_cannot_dispatch_and_late_releases_cannot_steal() {
        let s = memory();
        let mut a = actor(s.clone(), 1);
        a.grant.execution = None;
        let b = actor(s.clone(), 1);
        a.cas(Arrive).await.unwrap();
        assert_eq!(b.cas(Arrive).await, Err(Busy));
        assert_eq!(
            a.cas(Dispatch {
                width: 1,
                per_slot: 1
            })
            .await,
            Err(Unavailable)
        );
        a.cas(Release).await.unwrap();
        b.cas(Arrive).await.unwrap();
        a.cas(Release).await.unwrap();
        let r = read(&a).await;
        assert_eq!(r.grants.len(), 1);
        assert_eq!(r.grants[0].op, b.grant.op);
        assert_eq!(r.revision, 3);
        assert_eq!(actor(s, 1).cas(Arrive).await, Err(Busy));
    }

    #[tokio::test]
    async fn independent_coordinators_narrow_their_grant_before_dispatch() {
        let s = memory();
        let a = actor(s.clone(), 3);
        let mut b = actor(s.clone(), 3);
        let mut c = actor(s, 3);
        b.grant.execution = Some("alpha_second".into());
        c.grant.execution = Some("alpha_third".into());
        for f in [&a, &b, &c] {
            f.cas(Arrive).await.unwrap();
        }
        assert_eq!(
            a.cas(Dispatch {
                width: 2,
                per_slot: 75
            })
            .await,
            Ok(2)
        );
        assert_eq!(
            b.cas(Dispatch {
                width: 2,
                per_slot: 60
            })
            .await,
            Err(Busy)
        );
        assert_eq!(
            b.cas(Dispatch {
                width: 2,
                per_slot: 50
            })
            .await,
            Ok(1)
        );
        assert_eq!(
            c.cas(Dispatch {
                width: 1,
                per_slot: 1
            })
            .await,
            Err(Busy)
        );
        a.cas(Release).await.unwrap();
        a.cas(Release).await.unwrap();
        assert_eq!(
            c.cas(Dispatch {
                width: 3,
                per_slot: 25
            })
            .await,
            Ok(2)
        );
        assert_eq!(read(&c).await.available(&c.tenant), Ok((0, 100)));
    }

    #[tokio::test]
    async fn unknown_settlement_stays_charged_across_actor_restart() {
        let s = memory();
        let mut a = actor(s.clone(), 1);
        a.cas(Arrive).await.unwrap();
        a.cas(Dispatch {
            width: 3,
            per_slot: 60,
        })
        .await
        .unwrap();
        a.retain = true;
        assert_eq!(a.release().await, Err(Unavailable));
        assert_eq!(actor(s.clone(), 1).cas(Arrive).await, Err(Busy));
        assert_eq!(actor(s, 2).cas(Arrive).await, Err(Unavailable));
    }

    #[tokio::test]
    async fn invalid_records_and_failed_reads_never_initialize_new_capacity() {
        let s = memory();
        let a = actor(s.clone(), 2);
        s.put_if_absent(&a.key, Bytes::from_static(b"{}"))
            .await
            .unwrap();
        assert_eq!(a.cas(Arrive).await, Err(Unavailable));
        let b = actor(
            Arc::new(FaultyStore::new(memory()).with_rule(FaultRule::new(
                Op::Get,
                "",
                Fault::FailBefore,
            ))),
            2,
        );
        assert_eq!(b.cas(Arrive).await, Err(Unavailable));
        assert_eq!(b.update(Arrive, Duration::ZERO).await, Err(Unavailable));
        assert!(b.store.get(&b.key, MAX_BYTES).await.unwrap().is_none());
    }

    const PROOF: &str = "out/_ops/tenant-fences/alpha.json";

    fn recovering(store: Arc<dyn CommitStore>, n: usize) -> Fleet {
        let mut f = actor(store, n);
        f.recovery = Some(OutputRootV3::parse("s3://exchange/out/").unwrap());
        f.grant.execution = Some("alpha_peer".into());
        f
    }

    fn confirmation(g: &Grant, outcome: &str) -> serde_json::Value {
        serde_json::json!({
            "version":1, "tenant":"alpha", "op":g.op, "execution":g.execution,
            "slots":g.slots, "bytes":g.bytes, "owner_fenced":true,
            "workers_drained":true, "outcome":outcome
        })
    }

    async fn install(s: &dyn CommitStore, key: &str, value: impl Into<Bytes>) {
        let body = value.into();
        if let Some(previous) = s.get(key, MAX_BYTES).await.unwrap() {
            assert!(matches!(
                s.put_if_match(key, body, &previous.etag).await.unwrap(),
                PutIfMatch::Updated(_)
            ));
        } else {
            assert!(matches!(
                s.put_if_absent(key, body).await.unwrap(),
                PutIfAbsent::Created
            ));
        }
    }

    #[tokio::test]
    async fn exact_confirmation_required_and_replay_cannot_steal_the_next_grant() {
        let s = memory();
        let mut a = actor(s.clone(), 1);
        a.grant.execution = None;
        a.cas(Arrive).await.unwrap();
        let b = recovering(s.clone(), 1);
        assert_eq!(b.cas(Arrive).await, Err(Busy));
        let valid = confirmation(&a.grant, "never_started");
        for (field, value) in [
            ("owner_fenced", serde_json::json!(false)),
            ("workers_drained", serde_json::json!(false)),
            ("tenant", serde_json::json!("beta")),
            ("execution", serde_json::json!("alpha_peer")),
            ("op", serde_json::json!(b.owner())),
            ("version", serde_json::json!(2)),
            ("slots", serde_json::json!(1)),
            ("bytes", serde_json::json!(1)),
            ("outcome", serde_json::json!("settled")),
        ] {
            let mut wrong = valid.clone();
            wrong[field] = value;
            install(s.as_ref(), PROOF, wrong.to_string()).await;
            assert_eq!(b.cas(Arrive).await, Err(Busy), "{field}");
        }
        let mut missing = valid.clone();
        missing.as_object_mut().unwrap().remove("execution");
        install(s.as_ref(), PROOF, missing.to_string()).await;
        assert_eq!(b.cas(Arrive).await, Err(Unavailable));
        install(s.as_ref(), PROOF, valid.to_string()).await;
        assert_eq!(actor(s.clone(), 1).cas(Arrive).await, Err(Busy));
        let faulty = Arc::new(FaultyStore::new(s.clone()).with_rule(FaultRule::new(
            Op::PutIfMatch,
            "tenants/",
            Fault::FailAfter,
        )));
        let b = recovering(faulty.clone(), 1);
        assert_eq!(b.cas(Arrive).await, Ok(0));
        assert_eq!(faulty.faults_fired(), 1);
        assert_eq!(a.cas(Release).await, Ok(0));
        assert_eq!(recovering(s.clone(), 1).cas(Arrive).await, Err(Busy));
        let r = read(&b).await;
        assert_eq!(r.revision, 2);
        assert_eq!(r.grants[0].op, b.owner());
    }

    #[tokio::test]
    async fn dispatch_rechecks_swapped_position_and_both_capacity_limits() {
        let s = memory();
        let a = actor(s.clone(), 2);
        let b = recovering(s.clone(), 2);
        let d = Dispatch {
            width: 3,
            per_slot: 75,
        };
        a.cas(Arrive).await.unwrap();
        assert_eq!(a.cas(d).await, Ok(2));
        b.cas(Arrive).await.unwrap();
        assert_eq!(b.cas(d).await, Err(Busy));
        let proof = confirmation(&read(&a).await.grants[0], "never_started");
        install(s.as_ref(), PROOF, proof.to_string()).await;
        for key in [
            "out/_ops/running/alpha_request".to_string(),
            format!("out/_ops/running/alpha_request~{}", a.owner()),
            "out/_ops/owners/alpha_request".to_string(),
        ] {
            install(s.as_ref(), &key, "active").await;
            assert_eq!(b.cas(d).await, Err(Busy));
            s.delete(&key).await.unwrap();
        }
        assert_eq!(b.cas(d).await, Ok(2));
        assert_eq!(a.cas(d).await, Err(Unavailable));
        let r = read(&b).await;
        assert_eq!(r.revision, 4);
        assert_eq!(r.grants.len(), 1);
        assert_eq!(r.grants[0].op, b.owner());
        assert_eq!(r.available(&b.tenant), Ok((1, 50)));
    }

    #[tokio::test]
    async fn require_matching_released_owner_and_valid_fenced_execution() {
        use axon_scan_task::v3::ExecutionStateV3;
        let s = memory();
        let a = actor(s.clone(), 1);
        let b = recovering(s.clone(), 1);
        a.cas(Arrive).await.unwrap();
        a.cas(Dispatch {
            width: 1,
            per_slot: 50,
        })
        .await
        .unwrap();
        let id = a.grant.execution.as_deref().unwrap();
        let key = crate::run::execution_root(b.recovery.as_ref().unwrap(), id)
            .unwrap()
            .execution_record(id)
            .unwrap()
            .object_key;
        let grant = &read(&a).await.grants[0];
        install(
            s.as_ref(),
            PROOF,
            confirmation(grant, "settled").to_string(),
        )
        .await;
        assert_eq!(b.cas(Arrive).await, Err(Busy));
        let mut run = ExecutionRecordV3 {
            contract_version: 3,
            execution_id: id.into(),
            plan_digest: "a".repeat(64),
            deadline_at_ms: 2,
            stages: Vec::new(),
            state: ExecutionStateV3::DeadlineExceeded {
                at_ms: 3,
                fenced: true,
            },
        };
        install(s.as_ref(), &key, serde_json::to_vec(&run).unwrap()).await;
        install(
            s.as_ref(),
            PROOF,
            confirmation(grant, "never_started").to_string(),
        )
        .await;
        assert_eq!(b.cas(Arrive).await, Err(Busy));
        install(
            s.as_ref(),
            PROOF,
            confirmation(grant, "settled").to_string(),
        )
        .await;
        let owner = "out/_ops/owners/alpha_request";
        install(s.as_ref(), owner, format!("released:{}", b.owner())).await;
        assert_eq!(b.cas(Arrive).await, Err(Busy));
        install(s.as_ref(), owner, format!("released:{}", a.owner())).await;
        run.deadline_at_ms = 0;
        install(s.as_ref(), &key, serde_json::to_vec(&run).unwrap()).await;
        assert_eq!(b.cas(Arrive).await, Err(Unavailable));
        run.deadline_at_ms = 2;
        for state in [
            ExecutionStateV3::Running,
            ExecutionStateV3::DeadlineExceeded {
                at_ms: 3,
                fenced: false,
            },
            ExecutionStateV3::Cancelled {
                reason: "cancel".into(),
                at_ms: 1,
                fenced: false,
            },
        ] {
            run.state = state;
            install(s.as_ref(), &key, serde_json::to_vec(&run).unwrap()).await;
            assert_eq!(b.cas(Arrive).await, Err(Busy));
        }
        run.state = ExecutionStateV3::Cancelled {
            reason: "cancel".into(),
            at_ms: 1,
            fenced: true,
        };
        install(s.as_ref(), &key, serde_json::to_vec(&run).unwrap()).await;
        assert_eq!(b.cas(Arrive).await, Ok(0));
        assert_eq!(
            s.get(&key, MAX_BYTES)
                .await
                .unwrap()
                .unwrap()
                .bytes
                .as_ref(),
            serde_json::to_vec(&run).unwrap()
        );
    }

    #[tokio::test]
    async fn competing_replacements_commit_once_or_fail_closed() {
        let s = Arc::new(FaultyStore::new(memory()).with_yields(1));
        let b = recovering(s.clone(), 1);
        let c = recovering(s.clone(), 1);
        install(s.as_ref(), PROOF, "{").await;
        assert_eq!(recovering(s.clone(), 1).cas(Arrive).await, Ok(0));
        let existing = read(&b).await.grants.remove(0);
        assert_eq!(b.cas(Arrive).await, Err(Unavailable));
        install(
            s.as_ref(),
            PROOF,
            confirmation(&existing, "never_started").to_string(),
        )
        .await;
        s.add_rule(FaultRule::new(Op::Get, "tenant-fences/", Fault::FailBefore));
        assert_eq!(b.cas(Arrive).await, Err(Unavailable));
        assert_eq!(read(&b).await.revision, 1);
        let (x, y) = tokio::join!(b.cas(Arrive), c.cas(Arrive));
        assert!(matches!((x, y), (Ok(0), Err(Busy)) | (Err(Busy), Ok(0))));
        assert_eq!(read(&b).await.revision, 2);
    }
}
