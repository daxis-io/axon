//! Local admission shares backed by fleet-wide grants on the control store. The
//! credential chooses a share. No client-selected weight or tenant header.
//! A slot is one concurrent task dispatched by a driver, not a core or CPU ms.
pub(crate) mod fleet;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axon_scan_coordinator::{
    default_sort_limits, JoinRoute, JoinSpec, DEFAULT_REDUCER_BUFFERED_BYTES,
};
use serde::Deserialize;
use subtle::ConstantTimeEq;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::plan::Planned;
use crate::run::RunContext;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    id: String,
    secret: String,
    max_outstanding: usize,
    max_cpu_slots: usize,
    max_memory_bytes: u64,
}

#[derive(Default)]
struct Used {
    slots: usize,
    bytes: u64,
    peak_slots: usize,
    peak_bytes: u64,
}

pub(crate) enum Principal {
    Shared,
    Tenant(Arc<Tenant>),
}

impl Principal {
    pub fn owns(&self, id: &str) -> bool {
        match self {
            Self::Shared => true,
            Self::Tenant(t) => t.owns(id),
        }
    }
    pub fn arrive(self) -> Result<Option<RequestShare>, Refused> {
        match self {
            Self::Shared => Ok(None),
            Self::Tenant(t) => t.arrive().map(Some).ok_or(Refused::Busy),
        }
    }
}

pub(crate) struct Tenant {
    policy: Policy,
    requests: Arc<Semaphore>,
    monitors: Mutex<fleet::Monitors>,
    controls: Arc<Semaphore>,
    used: Mutex<Used>,
    refused: AtomicU64,
}

pub(crate) struct Tenants(Vec<Arc<Tenant>>);

impl Tenants {
    pub fn parse(
        json: &str,
        coordinator: &str,
        leaf: &str,
        capacity: usize,
    ) -> Result<Self, String> {
        // Do not surface parse errors containing the supplied secrets.
        const INVALID: &str = "invalid AXON_TENANTS policy";
        if json.len() > 64 * 1024 || coordinator.is_empty() || leaf.is_empty() {
            return Err(INVALID.into());
        }
        let entries: Vec<Policy> = serde_json::from_str(json).map_err(|_| INVALID)?;
        if entries.is_empty() || entries.len() > 256 {
            return Err(INVALID.into());
        }
        let mut tenants = Vec::<Arc<Tenant>>::new();
        let mut outstanding = 0usize;
        let valid = |v: &str| v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
        for policy in entries {
            // '_' separates the tenant from the client-generated execution suffix.
            if !(1..=32).contains(&policy.id.len())
                || !valid(&policy.id)
                || !(32..=128).contains(&policy.secret.len())
                || !policy.secret.split('_').all(valid)
                || policy.secret == coordinator
                || policy.secret == leaf
                || tenants
                    .iter()
                    .any(|t| t.policy.id == policy.id || t.policy.secret == policy.secret)
                || !(1..=Semaphore::MAX_PERMITS).contains(&policy.max_outstanding)
                || policy.max_cpu_slots == 0
                || policy.max_cpu_slots as u64 > (1 << 53) - 1
                || policy.max_memory_bytes == 0
                || policy.max_memory_bytes > (1 << 53) - 1
            {
                return Err(INVALID.into());
            }
            outstanding = outstanding
                .checked_add(policy.max_outstanding)
                .ok_or(INVALID)?;
            if outstanding > capacity {
                return Err(
                    "AXON_TENANTS shares must fit both MAX_PLANNING and MAX_CONCURRENT_EXECUTIONS"
                        .into(),
                );
            }
            tenants.push(Arc::new(Tenant {
                requests: Arc::new(Semaphore::new(policy.max_outstanding)),
                monitors: Mutex::default(),
                controls: Arc::new(Semaphore::new(policy.max_outstanding.min(8))),
                policy,
                used: Mutex::default(),
                refused: AtomicU64::new(0),
            }));
        }
        Ok(Self(tenants))
    }

    // Any admitted query may need either pool. A policy that fits the
    // coordinator, but can monopolize all HTTP client permits, is unsafe.
    pub fn validate_dispatch(&self, capacity: usize) -> Result<(), String> {
        let total = self
            .0
            .iter()
            .try_fold(0usize, |n, t| n.checked_add(t.policy.max_cpu_slots));
        if total.is_none_or(|n| n > capacity) {
            return Err("AXON_TENANTS CPU slots must fit both leaf and native client pools".into());
        }
        Ok(())
    }

    pub fn authenticate(&self, supplied: &[u8]) -> Option<Arc<Tenant>> {
        let mut matched = None;
        for tenant in &self.0 {
            if bool::from(tenant.policy.secret.as_bytes().ct_eq(supplied)) {
                matched = Some(tenant.clone());
            }
        }
        matched
    }

    pub fn metrics(&self) -> Vec<serde_json::Value> {
        self.0
            .iter()
            .map(|t| {
                let used = t.used.lock().unwrap_or_else(|e| e.into_inner());
                serde_json::json!({
                    "id": t.policy.id,
                    "outstanding": t.policy.max_outstanding - t.requests.available_permits(),
                    "max_outstanding": t.policy.max_outstanding,
                    "cpu_slots": used.slots, "max_cpu_slots": t.policy.max_cpu_slots,
                    "reserved_bytes": used.bytes, "max_memory_bytes": t.policy.max_memory_bytes,
                    "peak_cpu_slots": used.peak_slots, "peak_reserved_bytes": used.peak_bytes,
                    "refused": t.refused.load(Ordering::Relaxed),
                })
            })
            .collect()
    }
}

pub(crate) struct RequestShare {
    tenant: Arc<Tenant>,
    _request: OwnedSemaphorePermit,
    slots: usize,
    bytes: u64,
}

impl Tenant {
    // Keep a control path available when every request slot is occupied.
    // Do not allow unbounded remote lookups for arbitrary client ids.
    pub(crate) fn try_control(&self) -> Option<OwnedSemaphorePermit> {
        self.controls
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                self.refused.fetch_add(1, Ordering::Relaxed);
            })
            .ok()
    }

    pub fn owns(&self, id: &str) -> bool {
        id.split_once('_')
            .is_some_and(|(name, suffix)| name == self.policy.id && !suffix.is_empty())
    }

    pub fn arrive(self: &Arc<Self>) -> Option<RequestShare> {
        let Ok(permit) = self.requests.clone().try_acquire_owned() else {
            self.refused.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        Some(RequestShare {
            tenant: self.clone(),
            _request: permit,
            slots: 0,
            bytes: 0,
        })
    }
}

pub(crate) enum Refused {
    Oversize,
    Busy,
}

impl RequestShare {
    pub fn owns(&self, id: &str) -> bool {
        self.tenant.owns(id)
    }

    /// The estimate reports only permanent refusals. It neither reserves
    /// driver capacity nor depends on how many slots are currently busy.
    pub fn estimate_refusal(
        &self,
        ctx: &RunContext,
        planned: &Planned,
    ) -> Option<crate::budget::BudgetRefusalV1> {
        let cost = worker_bytes(ctx, planned).unwrap_or(u64::MAX);
        (cost > self.tenant.policy.max_memory_bytes).then(|| crate::budget::BudgetRefusalV1 {
            dimension: "tenant_memory_bytes".into(),
            estimated: cost as f64,
            cap: self.tenant.policy.max_memory_bytes as f64,
        })
    }

    /// The drivers run one stage at a time. Reserve enough for a slot in
    /// the heaviest possible stage, including either join route. Keep both
    /// driver concurrency bounds at or below the granted width.
    pub fn dispatch(&mut self, ctx: &mut RunContext, planned: &Planned) -> Result<(), Refused> {
        let bytes = worker_bytes(ctx, planned).ok_or(Refused::Oversize)?;
        let granted = self.reserve(bytes, ctx.max_concurrency.max(ctx.task_concurrency))?;
        ctx.max_concurrency = ctx.max_concurrency.min(granted);
        ctx.task_concurrency = ctx.task_concurrency.min(granted);
        Ok(())
    }

    fn reserve(&mut self, bytes: u64, width: usize) -> Result<usize, Refused> {
        assert_eq!(self.slots, 0, "one reservation per execution");
        let t = &self.tenant;
        let mut used = t.used.lock().unwrap_or_else(|e| e.into_inner());
        if bytes == 0 || bytes > t.policy.max_memory_bytes {
            t.refused.fetch_add(1, Ordering::Relaxed);
            return Err(Refused::Oversize);
        }
        let fit = (t.policy.max_memory_bytes - used.bytes) / bytes;
        let slots = width
            .min(t.policy.max_cpu_slots - used.slots)
            .min(usize::try_from(fit).unwrap_or(usize::MAX));
        if slots == 0 {
            t.refused.fetch_add(1, Ordering::Relaxed);
            return Err(Refused::Busy);
        }
        self.slots = slots;
        self.bytes = slots as u64 * bytes; // slots <= remaining / bytes
        used.slots += slots;
        used.bytes += self.bytes;
        used.peak_slots = used.peak_slots.max(used.slots);
        used.peak_bytes = used.peak_bytes.max(used.bytes);
        Ok(slots)
    }
}

impl Drop for RequestShare {
    fn drop(&mut self) {
        let mut used = self.tenant.used.lock().unwrap_or_else(|e| e.into_inner());
        used.slots -= self.slots;
        used.bytes -= self.bytes;
    }
}

/// Driver limits are a reservation model. Decoder allocations and worker RSS
/// are enforced separately at the container boundary.
fn worker_bytes(ctx: &RunContext, planned: &Planned) -> Option<u64> {
    let scan = |request: &axon_scan_coordinator::ScanRequest| request.limits.max_buffered_bytes;
    let sort = |exchange: u64, limits: &Option<axon_scan_task::v3::SortLimitsV3>| {
        let limits = limits.clone().unwrap_or_else(default_sort_limits);
        Some(
            exchange.max(
                limits
                    .max_pool_bytes
                    .checked_add(limits.max_buffered_bytes)?,
            ),
        )
    };
    match planned {
        Planned::Export { request, .. } => Some(scan(request).max(ctx.native_max_buffered_bytes)),
        Planned::Aggregate { request, spec, .. } => Some(
            scan(request).max(ctx.native_max_buffered_bytes).max(
                spec.reducer
                    .as_ref()
                    .map_or(DEFAULT_REDUCER_BUFFERED_BYTES, |r| r.max_buffered_bytes),
            ),
        ),
        Planned::Join { left, right, spec } => {
            join_worker_bytes(spec, scan(&left.1).max(scan(&right.1)))
        }
        Planned::OrderBy { request, spec, .. } => sort(
            scan(request).max(spec.native_max_buffered_bytes),
            &spec.sort,
        ),
        Planned::RowNumber { request, spec, .. } => sort(
            scan(request).max(spec.native_max_buffered_bytes),
            &spec.window,
        ),
    }
}

/// Bound either side as the possible build. Only standalone exchanges get
/// the native buffer floor (scan-coordinator's exchange_stage). A broadcast
/// task embeds an original ScannedSide::scans() probe, so that scan's own
/// buffer coexists with the join pool and output buffer. A hash task reads
/// sealed exchanges and has no fused scan. Auto can select either route.
fn join_worker_bytes(spec: &JoinSpec, probe: u64) -> Option<u64> {
    let exchange = probe.max(spec.native_max_buffered_bytes);
    let join = spec
        .join
        .clone()
        .unwrap_or_else(JoinSpec::default_join_limits);
    let hash = join.max_pool_bytes.checked_add(join.max_buffered_bytes);
    let broadcast = || {
        let buffers = match &spec.broadcast.limits {
            Some(b) => b.max_buffered_bytes.checked_add(b.max_pool_bytes)?,
            None => hash?,
        };
        probe.checked_add(buffers)
    };
    let task = match spec.route {
        JoinRoute::Hash => hash?,
        JoinRoute::Broadcast => broadcast()?,
        JoinRoute::Auto => hash?.max(broadcast()?),
    };
    Some(exchange.max(task))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn entry(name: &str, token: char) -> serde_json::Value {
        serde_json::json!({"id": name, "secret": token.to_string().repeat(32), "max_outstanding": 2,
            "max_cpu_slots": 3, "max_memory_bytes": 200})
    }
    #[test]
    fn malformed_or_ambiguous_policies_fail_closed_without_echo() {
        let first = entry("alpha", 'a');
        for json in [
            serde_json::json!([]),
            serde_json::json!([first, entry("alpha", 'b')]),
            serde_json::json!([first, entry("beta", 'a')]),
            serde_json::json!([entry("a_b", 'b')]),
            serde_json::json!([first, entry("beta", 'b')]),
        ] {
            let error = Tenants::parse(&json.to_string(), "operator", "leaf", 3)
                .err()
                .unwrap();
            assert!(!error.contains(&"a".repeat(32)));
        }
        assert!(Tenants::parse("", "operator", "leaf", 4).is_err());
        assert!(Tenants::parse(
            &serde_json::json!([first]).to_string(),
            &"a".repeat(32),
            "leaf",
            4
        )
        .is_err());
    }

    #[test]
    fn join_reserves_only_applicable_stages_and_checks_overflow() {
        let mut spec = JoinSpec::new("s3://exports/out/", 1, &["id"], &["id"]);
        let probe = 16 << 20;
        spec.route = JoinRoute::Hash;
        assert_eq!(join_worker_bytes(&spec, probe), Some(768 << 20));
        spec.route = JoinRoute::Broadcast;
        assert_eq!(join_worker_bytes(&spec, probe), Some(784 << 20));
        spec.route = JoinRoute::Auto;
        assert_eq!(join_worker_bytes(&spec, probe), Some(784 << 20));

        // A custom broadcast can be smaller than the native build exchange.
        // The larger hash route still matters to Auto.
        spec.broadcast.limits = Some(axon_scan_task::v3::BroadcastJoinLimitsV3 {
            max_part_bytes: 1 << 20,
            max_build_bytes: 16 << 20,
            max_pool_bytes: 64 << 20,
            batch_rows: 8192,
            max_output_rows: 1000,
            max_output_bytes: 32 << 20,
            max_buffered_bytes: 32 << 20,
        });
        assert_eq!(join_worker_bytes(&spec, probe), Some(768 << 20));
        spec.route = JoinRoute::Broadcast;
        assert_eq!(join_worker_bytes(&spec, probe), Some(128 << 20));
        assert_eq!(join_worker_bytes(&spec, 256 << 20), Some(352 << 20));
        spec.broadcast.limits.as_mut().unwrap().max_pool_bytes = u64::MAX;
        assert_eq!(join_worker_bytes(&spec, probe), None);
        spec.route = JoinRoute::Auto;
        assert_eq!(join_worker_bytes(&spec, probe), None);
        spec.route = JoinRoute::Hash;
        assert_eq!(join_worker_bytes(&spec, probe), Some(768 << 20));
        spec.native_max_buffered_bytes = 1 << 30;
        assert_eq!(join_worker_bytes(&spec, probe), Some(1 << 30));
    }

    #[test]
    fn simultaneous_reservations_share_both_limits_and_restore_on_drop() {
        let tenants = Tenants::parse(
            &serde_json::json!([entry("alpha", 'a'), entry("beta", 'b')]).to_string(),
            "operator",
            "leaf",
            4,
        )
        .unwrap();
        assert!(tenants.validate_dispatch(5).is_err());
        assert!(tenants.validate_dispatch(6).is_ok());
        assert!(tenants.authenticate(b"operator").is_none());
        let alpha = tenants.authenticate(&[b'a'; 32]).unwrap();
        assert!(alpha.owns("alpha_q"));
        assert!(!alpha.owns("alpha2_q"));
        let mut a = alpha.arrive().unwrap();
        let mut b = alpha.arrive().unwrap();
        assert!(alpha.arrive().is_none());
        assert!(matches!(a.reserve(201, 4), Err(Refused::Oversize)));
        assert!(matches!(a.reserve(70, 4), Ok(2)));
        assert!(matches!(b.reserve(61, 4), Err(Refused::Busy)));
        assert!(matches!(b.reserve(20, 4), Ok(1)));
        assert_eq!(tenants.metrics()[0]["reserved_bytes"], 160);
        assert_eq!(tenants.metrics()[0]["cpu_slots"], 3);
        let beta = tenants.authenticate(&[b'b'; 32]).unwrap();
        assert!(matches!(beta.arrive().unwrap().reserve(20, 4), Ok(3)));
        drop(a);
        drop(b);
        assert_eq!(tenants.metrics()[0]["reserved_bytes"], 0);
        assert_eq!(tenants.metrics()[0]["outstanding"], 0);
    }
}
