//! Spend guards, evaluated **before admission**.
//!
//! A query is planned (metadata only: the Delta log and Parquet footers), its plan becomes an
//! [`EstimateV1`] (bytes to scan, planned tasks, parts, object operations, worst-case retries,
//! CPU and wall seconds, and USD from a [`PricingV1`] file), and the estimate is checked against
//! the per-execution [`BudgetLimitsV1`] (lowered, never raised, by the request) and reserved
//! against the global caps of a [`Ledger`] window. Only then does the query wait for an
//! admission slot. Every refusal is typed (`budget_exceeded` / `global_budget_exhausted`, with
//! the dimension, the estimate and the cap).
//!
//! **Rates are inputs, not truths.** [`PricingV1`] is read from an editable JSON file
//! (`crates/front-door/config/pricing.json`); the estimate model's throughput constants live in
//! the same file. The scorecard prices measured usage with the same file.
pub(crate) mod ledger_store;

use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;

use axon_object_commit::{Clock, CommitStore, ETag, PutIfAbsent, PutIfMatch};
use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Semaphore};
use tokio::time::{sleep_until, timeout_at, Instant};

/// Rates (USD) and the estimate model's throughput inputs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PricingV1 {
    pub version: u32,
    pub currency: String,
    /// Where the rates came from and when; free text, reviewed by a human.
    pub source: String,
    pub as_of: String,
    pub workers: WorkersRatesV1,
    pub durable_objects: DurableObjectRatesV1,
    pub r2: R2RatesV1,
    pub containers: ContainerRatesV1,
    pub model: EstimateModelV1,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkersRatesV1 {
    pub per_million_requests: f64,
    pub per_million_cpu_ms: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableObjectRatesV1 {
    pub per_million_requests: f64,
    pub per_million_gb_seconds: f64,
    /// Memory billed per active object (GB) while it is awake.
    pub gb_per_object: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct R2RatesV1 {
    /// Class A: PUT, LIST, multipart and similar writes.
    pub class_a_per_million: f64,
    /// Class B: GET, HEAD.
    pub class_b_per_million: f64,
    pub storage_gb_month: f64,
    /// How long written objects are kept before deletion, for the storage line.
    pub retention_days: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContainerRatesV1 {
    pub vcpu_per_second: f64,
    pub memory_gib_per_second: f64,
    pub disk_gb_per_second: f64,
    /// One native executor instance's shape (billed while awake).
    pub vcpu_per_instance: f64,
    pub memory_gib_per_instance: f64,
    pub disk_gb_per_instance: f64,
}

/// The estimate model's inputs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EstimateModelV1 {
    /// Bytes a Worker leaf scans per CPU millisecond.
    pub leaf_bytes_per_cpu_ms: f64,
    /// Bytes a native task processes per CPU second (scan, reduce, join, sort).
    pub native_bytes_per_cpu_second: f64,
    /// Output bytes as a fraction of projected uncompressed input for an aggregate stage.
    pub aggregate_output_fraction: f64,
    /// Expected part size (bytes) for the part count estimate.
    pub part_bytes: f64,
    /// Coordinator object operations per task (fence grant, acceptance, reads) and per stage.
    pub control_ops_per_task: f64,
    pub control_ops_per_stage: f64,
    /// How long an idle container stays awake after its last request before it sleeps (the
    /// deployment's `CONTAINER_IDLE_TIMEOUT_MS`): billed once per container a query wakes.
    #[serde(default = "default_idle_tail_seconds")]
    pub container_idle_tail_seconds: f64,
    /// The native executor containers a query can wake at most (`max_instances`): one idle tail
    /// each, up to this many.
    #[serde(default = "default_native_instances")]
    pub native_instances_max: f64,
}

fn default_native_instances() -> f64 {
    2.0
}

fn default_idle_tail_seconds() -> f64 {
    60.0
}

impl PricingV1 {
    pub fn from_json(text: &str) -> Result<Self, String> {
        let pricing: PricingV1 = serde_json::from_str(text).map_err(|e| e.to_string())?;
        pricing.validate()?;
        Ok(pricing)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.version != 1 {
            return Err(format!("unsupported pricing version {}", self.version));
        }
        if self.currency != "USD" {
            return Err("pricing currency must be USD".into());
        }
        let rates = [
            self.workers.per_million_requests,
            self.workers.per_million_cpu_ms,
            self.durable_objects.per_million_requests,
            self.durable_objects.per_million_gb_seconds,
            self.durable_objects.gb_per_object,
            self.r2.class_a_per_million,
            self.r2.class_b_per_million,
            self.r2.storage_gb_month,
            self.r2.retention_days,
            self.containers.vcpu_per_second,
            self.containers.memory_gib_per_second,
            self.containers.disk_gb_per_second,
            self.containers.vcpu_per_instance,
            self.containers.memory_gib_per_instance,
            self.containers.disk_gb_per_instance,
            self.model.aggregate_output_fraction,
            self.model.control_ops_per_task,
            self.model.control_ops_per_stage,
            self.model.container_idle_tail_seconds,
            self.model.native_instances_max,
        ];
        if rates.iter().any(|r| !r.is_finite() || *r < 0.0) {
            return Err("every rate must be a finite, non-negative number".into());
        }
        let positive = [
            self.model.leaf_bytes_per_cpu_ms,
            self.model.native_bytes_per_cpu_second,
            self.model.part_bytes,
        ];
        if positive.iter().any(|r| !r.is_finite() || *r <= 0.0) {
            return Err("throughput and part size inputs must be positive".into());
        }
        Ok(())
    }

    /// Prices `usage` line by line.
    pub fn cost(&self, usage: &UsageV1) -> CostV1 {
        let m = 1_000_000.0;
        let workers = usage.worker_requests / m * self.workers.per_million_requests
            + usage.worker_cpu_ms / m * self.workers.per_million_cpu_ms;
        let durable_objects = usage.do_requests / m * self.durable_objects.per_million_requests
            + usage.do_seconds * self.durable_objects.gb_per_object / m
                * self.durable_objects.per_million_gb_seconds;
        let gb = 1e9;
        let r2 = usage.r2_class_a / m * self.r2.class_a_per_million
            + usage.r2_class_b / m * self.r2.class_b_per_million
            + usage.r2_bytes_stored / gb * self.r2.storage_gb_month * self.r2.retention_days / 30.0;
        let c = &self.containers;
        let containers = usage.container_seconds
            * (c.vcpu_per_instance * c.vcpu_per_second
                + c.memory_gib_per_instance * c.memory_gib_per_second
                + c.disk_gb_per_instance * c.disk_gb_per_second);
        CostV1 {
            workers,
            durable_objects,
            r2,
            containers,
            total: workers + durable_objects + r2 + containers,
        }
    }
}

/// Billable usage of one execution (estimated or measured).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageV1 {
    pub worker_requests: f64,
    pub worker_cpu_ms: f64,
    pub do_requests: f64,
    /// Seconds the execution's Durable Object (and the coordinator) is awake.
    pub do_seconds: f64,
    pub r2_class_a: f64,
    pub r2_class_b: f64,
    /// Bytes written and kept for `retention_days`.
    pub r2_bytes_stored: f64,
    /// Native executor (Container) instance-seconds.
    pub container_seconds: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CostV1 {
    pub workers: f64,
    pub durable_objects: f64,
    pub r2: f64,
    pub containers: f64,
    pub total: f64,
}

/// Per-execution caps.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetLimitsV1 {
    pub max_scan_bytes: u64,
    pub max_tasks: u64,
    pub max_parts: u64,
    pub max_object_ops: u64,
    /// New attempts per task after a retryable failure (passed to the drivers).
    pub max_retries: u32,
    pub max_cpu_seconds: f64,
    /// The longest deadline a query may ask for.
    pub max_wall_seconds: f64,
    /// Worst case (every retry used).
    pub max_usd: f64,
}

impl From<&BudgetLimitsV1> for RequestBudgetV1 {
    fn from(l: &BudgetLimitsV1) -> Self {
        Self {
            max_scan_bytes: Some(l.max_scan_bytes),
            max_tasks: Some(l.max_tasks),
            max_parts: Some(l.max_parts),
            max_object_ops: Some(l.max_object_ops),
            max_retries: Some(l.max_retries),
            max_cpu_seconds: Some(l.max_cpu_seconds),
            max_wall_seconds: Some(l.max_wall_seconds),
            max_usd: Some(l.max_usd),
        }
    }
}

/// A request's own caps: each one only lowers the deployment's.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestBudgetV1 {
    pub max_scan_bytes: Option<u64>,
    pub max_tasks: Option<u64>,
    pub max_parts: Option<u64>,
    pub max_object_ops: Option<u64>,
    pub max_retries: Option<u32>,
    pub max_cpu_seconds: Option<f64>,
    pub max_wall_seconds: Option<f64>,
    pub max_usd: Option<f64>,
}

impl BudgetLimitsV1 {
    /// The effective caps: the deployment's, lowered by the request's.
    pub fn lowered_by(&self, request: Option<&RequestBudgetV1>) -> BudgetLimitsV1 {
        let Some(r) = request else {
            return self.clone();
        };
        let min_f = |a: f64, b: Option<f64>| b.filter(|b| b.is_finite()).map_or(a, |b| a.min(b));
        BudgetLimitsV1 {
            max_scan_bytes: r
                .max_scan_bytes
                .map_or(self.max_scan_bytes, |v| v.min(self.max_scan_bytes)),
            max_tasks: r
                .max_tasks
                .map_or(self.max_tasks, |v| v.min(self.max_tasks)),
            max_parts: r
                .max_parts
                .map_or(self.max_parts, |v| v.min(self.max_parts)),
            max_object_ops: r
                .max_object_ops
                .map_or(self.max_object_ops, |v| v.min(self.max_object_ops)),
            max_retries: r
                .max_retries
                .map_or(self.max_retries, |v| v.min(self.max_retries)),
            max_cpu_seconds: min_f(self.max_cpu_seconds, r.max_cpu_seconds),
            max_wall_seconds: min_f(self.max_wall_seconds, r.max_wall_seconds),
            max_usd: min_f(self.max_usd, r.max_usd),
        }
    }
}

/// Global caps over a ledger window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GlobalCapsV1 {
    pub window_ms: u64,
    pub max_usd: f64,
    pub max_scan_bytes: u64,
    pub max_executions: u64,
}

/// The deployment's spend-guard file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpendGuardV1 {
    pub version: u32,
    pub per_execution: BudgetLimitsV1,
    pub global: GlobalCapsV1,
}

impl SpendGuardV1 {
    pub fn from_json(text: &str) -> Result<Self, String> {
        let guard: SpendGuardV1 = serde_json::from_str(text).map_err(|e| e.to_string())?;
        if guard.version != 1 {
            return Err(format!("unsupported spend guard version {}", guard.version));
        }
        let p = &guard.per_execution;
        let g = &guard.global;
        let finite = [p.max_cpu_seconds, p.max_wall_seconds, p.max_usd, g.max_usd];
        if finite.iter().any(|v| !v.is_finite() || *v <= 0.0)
            || g.window_ms == 0
            || g.max_executions == 0
        {
            return Err("every cap must be positive and finite".into());
        }
        Ok(guard)
    }
}

/// What a plan is expected to cost, before anything runs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EstimateV1 {
    pub snapshot_versions: Vec<u64>,
    pub scan_bytes: u64,
    pub scan_uncompressed_bytes: u64,
    pub leaf_tasks: u64,
    pub native_scan_tasks: u64,
    /// Reducers, joins, sorts, merges and windows (native).
    pub native_run_tasks: u64,
    pub tasks: u64,
    pub stages: u64,
    pub parts: u64,
    pub object_ops: u64,
    pub get_ops: u64,
    pub put_ops: u64,
    /// Worst-case attempts beyond the first (every task retried `max_retries` times).
    pub max_retries: u32,
    pub worst_case_attempts: u64,
    pub cpu_seconds: f64,
    pub wall_seconds: f64,
    pub usage: UsageV1,
    /// Every retry used.
    pub worst_case_usage: UsageV1,
    pub usd: f64,
    pub worst_case_usd: f64,
}

/// The shape of a planned query, as the estimate needs it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlanShape {
    pub snapshot_versions: Vec<u64>,
    /// Per scan stage: (compressed bytes, uncompressed bytes, leaf tasks, native tasks, row
    /// groups, projected columns, aggregate?).
    pub scans: Vec<ScanShape>,
    /// Native run tasks after the scans (reducers, joins, sorts, merges, windows), and the
    /// stages they form.
    pub run_tasks: u64,
    pub run_stages: u64,
    /// Bytes the run tasks read and write (an upper bound: their input).
    pub run_bytes: u64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ScanShape {
    pub compressed_bytes: u64,
    pub uncompressed_bytes: u64,
    pub leaf_tasks: u64,
    pub native_tasks: u64,
    pub row_groups: u64,
    pub files: u64,
    pub columns: u64,
    pub aggregate: bool,
}

/// The estimate of `shape` under `pricing`, with `max_retries` attempts beyond the first per
/// task in the worst case and `wall_seconds` the deadline.
pub fn estimate(
    shape: &PlanShape,
    pricing: &PricingV1,
    max_retries: u32,
    wall_seconds: f64,
) -> EstimateV1 {
    estimate_with_native_resends(shape, pricing, max_retries, wall_seconds, 0)
}

pub(crate) fn estimate_with_native_resends(
    shape: &PlanShape,
    pricing: &PricingV1,
    max_retries: u32,
    wall_seconds: f64,
    max_native_resends: u32,
) -> EstimateV1 {
    let model = &pricing.model;
    let mut e = EstimateV1 {
        snapshot_versions: shape.snapshot_versions.clone(),
        max_retries,
        wall_seconds,
        ..EstimateV1::default()
    };
    let mut leaf_bytes = 0u64;
    let mut native_bytes = shape.run_bytes;
    let mut written = 0f64;
    let mut gets = 0f64;
    for scan in &shape.scans {
        e.scan_bytes += scan.compressed_bytes;
        e.scan_uncompressed_bytes += scan.uncompressed_bytes;
        e.leaf_tasks += scan.leaf_tasks;
        e.native_scan_tasks += scan.native_tasks;
        let tasks = (scan.leaf_tasks + scan.native_tasks).max(1);
        let leaf_share = scan.leaf_tasks as f64 / tasks as f64;
        leaf_bytes += (scan.compressed_bytes as f64 * leaf_share) as u64;
        native_bytes += (scan.compressed_bytes as f64 * (1.0 - leaf_share)) as u64;
        let out = if scan.aggregate {
            scan.uncompressed_bytes as f64 * model.aggregate_output_fraction
        } else {
            scan.uncompressed_bytes as f64
        };
        written += out;
        // One footer read per file, one ranged GET per projected column chunk per row group.
        gets += scan.files as f64 + (scan.row_groups * scan.columns.max(1)) as f64;
        e.parts += ((out / model.part_bytes).ceil() as u64).max(tasks);
    }
    written += shape.run_bytes as f64;
    e.native_run_tasks = shape.run_tasks;
    e.parts += ((shape.run_bytes as f64 / model.part_bytes).ceil() as u64).max(shape.run_tasks);
    e.tasks = e.leaf_tasks + e.native_scan_tasks + e.native_run_tasks;
    e.stages = shape.scans.len() as u64 + shape.run_stages;
    // Run tasks read every input part, its manifest pages and receipts.
    gets += 2.0 * e.parts as f64;
    let control =
        model.control_ops_per_task * e.tasks as f64 + model.control_ops_per_stage * e.stages as f64;
    // Parts, one manifest page and one receipt per task, half the control operations writes.
    let puts = e.parts as f64 + 2.0 * e.tasks as f64 + control / 2.0;
    gets += control / 2.0;
    e.get_ops = gets.ceil() as u64;
    e.put_ops = puts.ceil() as u64;
    e.object_ops = e.get_ops + e.put_ops;
    let leaf_cpu_ms = leaf_bytes as f64 / model.leaf_bytes_per_cpu_ms;
    let native_cpu_s = native_bytes as f64 / model.native_bytes_per_cpu_second;
    e.cpu_seconds = leaf_cpu_ms / 1000.0 + native_cpu_s;
    let native_tasks = (e.native_scan_tasks + e.native_run_tasks) as f64;
    e.usage = UsageV1 {
        worker_requests: e.leaf_tasks as f64,
        worker_cpu_ms: leaf_cpu_ms,
        // The execution's object: the query, its cancel/status calls; awake for the run.
        do_requests: 2.0 + native_tasks,
        do_seconds: (e.cpu_seconds).max(1.0),
        r2_class_a: e.put_ops as f64,
        r2_class_b: e.get_ops as f64,
        r2_bytes_stored: written,
        // The native executors' work, the coordinator container awake for the run, and the
        // idle tail of each container the query wakes (the coordinator; a native executor when
        // the plan has native tasks).
        container_seconds: native_cpu_s.max(if native_tasks > 0.0 { 1.0 } else { 0.0 })
            + e.cpu_seconds.max(1.0)
            + idle_tails(model, native_tasks),
    };
    let factor = 1.0 + f64::from(max_retries);
    e.worst_case_attempts = e.tasks * (1 + u64::from(max_retries));
    e.worst_case_usage = UsageV1 {
        worker_requests: e.usage.worker_requests * factor,
        worker_cpu_ms: e.usage.worker_cpu_ms * factor,
        do_requests: e.usage.do_requests * factor,
        do_seconds: wall_seconds.max(e.usage.do_seconds),
        r2_class_a: e.usage.r2_class_a * factor,
        r2_class_b: e.usage.r2_class_b * factor,
        r2_bytes_stored: e.usage.r2_bytes_stored * factor,
        // Every retry's native work, the coordinator awake until the deadline, and the tails.
        container_seconds: native_cpu_s.max(if native_tasks > 0.0 { 1.0 } else { 0.0 }) * factor
            + wall_seconds.max(e.cpu_seconds.max(1.0))
            + idle_tails(
                model,
                native_tasks * factor * (1.0 + f64::from(max_native_resends)),
            ),
    };
    e.usd = pricing.cost(&e.usage).total;
    e.worst_case_usd = pricing.cost(&e.worst_case_usage).total;
    e
}

/// The idle tails a query pays for: the coordinator's, and one per native executor instance it
/// wakes (one per native task, up to `native_instances_max`).
fn idle_tails(model: &EstimateModelV1, native_tasks: f64) -> f64 {
    let natives = native_tasks
        .max(0.0)
        .min(model.native_instances_max.max(0.0));
    (1.0 + natives) * model.container_idle_tail_seconds
}

/// A refused budget: which dimension, the estimate and the cap.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BudgetRefusalV1 {
    pub dimension: String,
    pub estimated: f64,
    pub cap: f64,
}

/// Keep integer precision through admission, including overflows. The f64
/// fields on a refusal are diagnostics only.
fn checked_scan_total(
    current: u64,
    requested: u64,
    cap: u64,
    dimension: &str,
) -> Result<u64, BudgetRefusalV1> {
    current
        .checked_add(requested)
        .filter(|total| *total <= cap)
        .ok_or_else(|| BudgetRefusalV1 {
            dimension: dimension.into(),
            estimated: current as f64 + requested as f64,
            cap: cap as f64,
        })
}

/// Checks `estimate` against the per-execution `limits`.
pub fn check(estimate: &EstimateV1, limits: &BudgetLimitsV1) -> Result<(), BudgetRefusalV1> {
    checked_scan_total(0, estimate.scan_bytes, limits.max_scan_bytes, "scan_bytes")?;
    let checks: [(&str, f64, f64); 6] = [
        ("tasks", estimate.tasks as f64, limits.max_tasks as f64),
        ("parts", estimate.parts as f64, limits.max_parts as f64),
        (
            "object_ops",
            estimate.object_ops as f64,
            limits.max_object_ops as f64,
        ),
        ("cpu_seconds", estimate.cpu_seconds, limits.max_cpu_seconds),
        (
            "wall_seconds",
            estimate.wall_seconds,
            limits.max_wall_seconds,
        ),
        ("usd", estimate.worst_case_usd, limits.max_usd),
    ];
    for (dimension, estimated, cap) in checks {
        if estimated > cap {
            return Err(BudgetRefusalV1 {
                dimension: dimension.into(),
                estimated,
                cap,
            });
        }
    }
    Ok(())
}

/// The global ledger's record: the current window, what it holds, and its open reservations.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerStateV1 {
    pub version: u32,
    pub window_start_ms: u64,
    pub usd: f64,
    pub scan_bytes: u64,
    pub executions: u64,
    /// Reservations whose execution has not started yet, by operation id: a refund releases only
    /// an entry that is here (so it applies at most once), a reservation whose id is here is
    /// already applied, and consuming a reservation to start removes the entry and keeps the
    /// spend.
    #[serde(default)]
    pub open: std::collections::BTreeMap<String, OpenReservationV1>,
}

/// One open reservation.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenReservationV1 {
    pub usd: f64,
    pub scan_bytes: u64,
}

/// A reservation against the ledger: refunded while open, consumed (its spend kept) to start.
#[derive(Debug, Clone, PartialEq)]
pub struct Reservation {
    /// The operation id recorded in the ledger (unique per reservation).
    pub op_id: String,
    pub window_start_ms: u64,
    pub usd: f64,
    pub scan_bytes: u64,
    /// A reserve or start PUT for this reservation had an uncertain result, so it may still
    /// land. A refund can restore the bytes, and so the ETag, that a late PUT expects. The
    /// charge could then return after `Released`, so its refusal is never retryable.
    pub(crate) uncertain: bool,
    /// The query's deadline: when a refund stops retrying.
    pub(crate) settle_by: Instant,
}

impl Reservation {
    fn is_open_in(&self, state: &LedgerStateV1) -> bool {
        self.window_start_ms == state.window_start_ms
            && state
                .open
                .get(&self.op_id)
                .is_some_and(|open| open.usd == self.usd && open.scan_bytes == self.scan_bytes)
    }
}

/// The ledger record's path below the authorized root (a reserved `_ops` segment: in the
/// control bucket when control records are split from data).
pub const LEDGER_RECORD: &str = "_ops/ledger.json";
const MAX_LEDGER_BYTES: u64 = 256 << 10;
const LEDGER_CAS_ROUNDS: usize = 32;
/// At most this many reservations may be open (unsettled) at once; beyond it, refused.
pub const MAX_OPEN_RESERVATIONS: usize = 1024;

// Different coordinators still race on the ETag. Spread confirmed conflict retries
// over 1..32ms, keeping both the retry count and cumulative delay bounded.
async fn conflict_delay(round: usize, until: Instant) {
    if round + 1 < LEDGER_CAS_ROUNDS {
        let jitter = RandomState::new().hash_one(round) % (1 << round.min(5));
        sleep_until(until.min(Instant::now() + Duration::from_millis(1 + jitter))).await;
    }
}

/// R2 documents one write per second to a key, and 429 above that.
const WRITE_INTERVAL: Duration = Duration::from_secs(1);
/// A refund that begins with less than this left before the deadline, or after it, is late. It
/// gets this long for a single conditional write.
const LATE_REFUND: Duration = Duration::from_secs(1);

/// Waits before another write after a throttled or uncertain one: `WRITE_INTERVAL` plus jitter
/// below 250, 500, then 1000 ms. Each wait outlasts the limit by itself. Returns false at once
/// when the wait would not end before `until`.
async fn write_delay(attempt: u32, until: Instant) -> bool {
    let jitter = RandomState::new().hash_one(attempt) % (250 << attempt.min(2));
    let at = Instant::now() + WRITE_INTERVAL + Duration::from_millis(jitter);
    if at >= until {
        return false;
    }
    sleep_until(at).await;
    true
}

/// A new reservation's operation id: 128 random bits (never derived from an execution id, a
/// clock or a counter), so no two reservation attempts, on any coordinator, share one.
pub fn new_reservation_id() -> Result<String, String> {
    axon_leaf_client::fresh_invocation_id()
        .map(|token| format!("res-{token}"))
        .map_err(|e| format!("no randomness for a reservation id: {e}"))
}

/// Why the ledger refused.
#[derive(Debug, Clone, PartialEq)]
pub enum LedgerError {
    /// A global cap would be passed.
    Refused(BudgetRefusalV1),
    /// The record cannot be read or written (fail closed: nothing is admitted).
    Unavailable(String),
    /// A write may have landed and reconciliation did not confirm its outcome.
    Ambiguous(String),
}

impl LedgerError {
    fn unsettled(may_land: bool, message: String) -> Self {
        if may_land {
            Self::Ambiguous(message)
        } else {
            Self::Unavailable(message)
        }
    }
}

/// Only a successful release proves the charge was removed from this window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refund {
    Released,
    NotOpen,
    WindowExpired,
    /// The refund ran, but an earlier uncertain PUT can still land. Never permits a retry.
    Unresolved,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StartError {
    Deadline,
    Window,
    Unavailable(String),
    Ambiguous(String),
}

async fn start_io<T>(until: Instant, io: impl std::future::Future<Output = T>) -> Option<T> {
    if Instant::now() >= until {
        return None;
    }
    tokio::select! {
        biased;
        _ = sleep_until(until) => None,
        result = io => (Instant::now() < until).then_some(result),
    }
}

/// The global caps' ledger, **durable**: one record (`<authorized root>_ops/ledger.json`)
/// updated by compare-and-swap like the commit protocol's records, so a restarted coordinator
/// (or a second one) continues the same window instead of resetting the budget. Reservations
/// are the worst-case estimate. The charge stays once its reservation is consumed, even if the
/// acknowledgement was lost and the execution never starts. An invalid record fails closed.
///
/// Reserve, start and refund write again only after re-reading the operation id. They back off
/// after a throttled or uncertain write, within the query's deadline. A refund whose
/// acknowledgement was lost cannot release another execution's spend. Start consumption requires
/// positive acknowledgement: a read never stands in for one.
pub struct Ledger {
    caps: GlobalCapsV1,
    store: Arc<dyn CommitStore>,
    key: String,
    // FIFO per coordinator. Hold the writer across the read and conditional
    // write. Dropping a caller removes its waiter or releases its guard, with
    // no detached work. Finalization capacity is independent of new requests.
    writer: Mutex<()>,
    reservations: Semaphore,
    finalizations: Semaphore,
}

impl Ledger {
    pub fn new(caps: GlobalCapsV1, store: Arc<dyn CommitStore>, root: &OutputRootV3) -> Self {
        Self {
            caps,
            store,
            key: format!("{}{LEDGER_RECORD}", root.object_prefix()),
            writer: Mutex::new(()),
            reservations: Semaphore::new(MAX_OPEN_RESERVATIONS),
            finalizations: Semaphore::new(MAX_OPEN_RESERVATIONS),
        }
    }

    pub fn caps(&self) -> &GlobalCapsV1 {
        &self.caps
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    fn rolled(&self, mut state: LedgerStateV1, now_ms: u64) -> LedgerStateV1 {
        if state.window_start_ms == 0
            || now_ms >= state.window_start_ms.saturating_add(self.caps.window_ms)
        {
            state = LedgerStateV1 {
                version: 1,
                window_start_ms: now_ms,
                ..LedgerStateV1::default()
            };
        }
        state
    }

    async fn read(&self) -> Result<(Option<ETag>, LedgerStateV1), String> {
        match self.store.get(&self.key, MAX_LEDGER_BYTES).await {
            Ok(None) => Ok((None, LedgerStateV1::default())),
            Ok(Some(stored)) => {
                let state: LedgerStateV1 = serde_json::from_slice(&stored.bytes)
                    .map_err(|e| format!("the ledger record is invalid: {e}"))?;
                let valid = |usd: f64| usd.is_finite() && usd >= 0.0;
                if state.version != 1
                    || !valid(state.usd)
                    || state.open.values().any(|r| !valid(r.usd))
                {
                    return Err("the ledger record is invalid".into());
                }
                Ok((Some(stored.etag), state))
            }
            Err(e) => Err(format!("reading the ledger: {e}")),
        }
    }

    /// Applies `change` (idempotent by operation id) to the current window by compare-and-swap.
    /// Reads, waits and new writes stop at `retry_by`. A write already sent may settle until
    /// `settle_by`. Sends at most `writes` PUTs. Also returns whether any PUT had an uncertain result.
    async fn update<R>(
        &self,
        roll_at: Option<u64>,
        retry_by: Instant,
        settle_by: Instant,
        writes: usize,
        change: impl Fn(&mut LedgerStateV1) -> Result<R, BudgetRefusalV1>,
    ) -> Result<(R, bool), LedgerError> {
        let _writer = timeout_at(retry_by, self.writer.lock())
            .await
            .map_err(|_| LedgerError::Unavailable("no time left for a ledger write".into()))?;
        let mut uncertain = false;
        // A 412 whose reread is still outstanding.
        let mut conflicted = false;
        let mut delays = 0;
        let mut last = String::new();
        for round in 0..=writes {
            // A later failure cannot disprove an earlier PUT that may still land.
            let failure = |message| LedgerError::unsettled(uncertain || conflicted, message);
            let (etag, state) = start_io(retry_by, self.read())
                .await
                .unwrap_or_else(|| Err("no time left to read the ledger".into()))
                .map_err(failure)?;
            // Only a reservation advances the window. A refund must inspect the stored entry
            // even if this coordinator's clock has already crossed the boundary.
            let mut next = match roll_at {
                Some(now) => self.rolled(state, now),
                None => state,
            };
            let before = next.clone();
            let out = match change(&mut next) {
                Ok(out) => out,
                Err(refusal) if uncertain => {
                    return Err(LedgerError::Ambiguous(format!(
                        "{} is exhausted, but an earlier ledger write is unconfirmed",
                        refusal.dimension
                    )))
                }
                Err(refusal) => return Err(LedgerError::Refused(refusal)),
            };
            if next == before {
                return Ok((out, uncertain));
            }
            conflicted = false;
            // Read back the last PUT without granting an extra write attempt.
            if round == writes {
                break;
            }
            let body = serde_json::to_vec(&next)
                .map_err(|e| LedgerError::unsettled(uncertain, e.to_string()))?;
            let written = start_io(settle_by, async {
                match &etag {
                    None => self
                        .store
                        .put_if_absent(&self.key, body.into())
                        .await
                        .map(|r| matches!(r, PutIfAbsent::Created)),
                    Some(etag) => self
                        .store
                        .put_if_match(&self.key, body.into(), etag)
                        .await
                        .map(|r| matches!(r, PutIfMatch::Updated(_))),
                }
            })
            .await;
            match written {
                Some(Ok(true)) => return Ok((out, uncertain)),
                Some(Ok(false)) => {
                    conflicted = true;
                    conflict_delay(round, retry_by).await;
                    continue;
                }
                None => {
                    return Err(LedgerError::Ambiguous(
                        "the ledger write timed out at the deadline".into(),
                    ))
                }
                Some(Err(e)) => {
                    last = format!("writing the ledger: {e}");
                    uncertain |= e.is_ambiguous() && !e.is_throttled();
                    // A permission or other definite failure does not pass with time.
                    if !e.is_ambiguous() || !write_delay(delays, retry_by).await {
                        break;
                    }
                    delays += 1;
                }
            }
        }
        if last.is_empty() {
            last = "ledger write unconfirmed".into();
        }
        Err(LedgerError::unsettled(uncertain, last))
    }

    /// The current window (read only).
    pub async fn state(&self, now_ms: u64) -> Result<LedgerStateV1, String> {
        Ok(self.rolled(self.read().await?.1, now_ms))
    }

    /// Reserves `estimate` (worst case) under operation id `op_id`, or refuses with the
    /// exhausted dimension. Re-reserving an id that is already open returns that reservation,
    /// marked uncertain because its write history is unknown.
    /// For callers without a query deadline: gives up after a minute.
    pub async fn reserve(
        &self,
        op_id: &str,
        estimate: &EstimateV1,
        now_ms: u64,
    ) -> Result<Reservation, LedgerError> {
        let by = Instant::now() + Duration::from_secs(60);
        self.reserve_by(op_id, estimate, now_ms, by, by).await
    }

    /// [`Self::reserve`] for a query that must start before `start_before` and be answered by
    /// `settle_by`.
    pub(crate) async fn reserve_by(
        &self,
        op_id: &str,
        estimate: &EstimateV1,
        now_ms: u64,
        start_before: Instant,
        settle_by: Instant,
    ) -> Result<Reservation, LedgerError> {
        let _capacity = self
            .reservations
            .try_acquire()
            .map_err(|_| LedgerError::Unavailable("ledger reservation queue full".into()))?;
        let caps = &self.caps;
        let rounds = LEDGER_CAS_ROUNDS;
        let reserved = self.update(Some(now_ms), start_before, settle_by, rounds, |state| {
            if let Some(open) = state.open.get(op_id) {
                return Ok(Reservation {
                    op_id: op_id.into(),
                    window_start_ms: state.window_start_ms,
                    usd: open.usd,
                    scan_bytes: open.scan_bytes,
                    // Whoever wrote it may have another PUT in flight.
                    uncertain: true,
                    settle_by,
                });
            }
            let scan_bytes = checked_scan_total(
                state.scan_bytes,
                estimate.scan_bytes,
                caps.max_scan_bytes,
                "global_scan_bytes",
            )?;
            let checks = [
                (
                    "global_usd",
                    state.usd + estimate.worst_case_usd,
                    caps.max_usd,
                ),
                (
                    "global_executions",
                    (state.executions + 1) as f64,
                    caps.max_executions as f64,
                ),
                (
                    "open_reservations",
                    (state.open.len() + 1) as f64,
                    MAX_OPEN_RESERVATIONS as f64,
                ),
            ];
            for (dimension, estimated, cap) in checks {
                if estimated > cap {
                    return Err(BudgetRefusalV1 {
                        dimension: dimension.into(),
                        estimated,
                        cap,
                    });
                }
            }
            state.usd += estimate.worst_case_usd;
            state.scan_bytes = scan_bytes;
            state.executions += 1;
            state.open.insert(
                op_id.into(),
                OpenReservationV1 {
                    usd: estimate.worst_case_usd,
                    scan_bytes: estimate.scan_bytes,
                },
            );
            Ok(Reservation {
                op_id: op_id.into(),
                window_start_ms: state.window_start_ms,
                usd: estimate.worst_case_usd,
                scan_bytes: estimate.scan_bytes,
                uncertain: false,
                settle_by,
            })
        });
        let (reservation, uncertain) = reserved.await?;
        Ok(Reservation {
            uncertain: uncertain || reservation.uncertain,
            ..reservation
        })
    }

    /// Refunds a reservation whose execution never started (refused at admission): releases its
    /// open entry, at most once. A refund of an id no longer open (already refunded or consumed,
    /// or from an older window) changes nothing. Its own uncertain PUTs do not matter once a
    /// later one is acknowledged: they expect a record with this entry open, and only an
    /// uncertain reserve PUT could bring that back.
    pub async fn refund(&self, reservation: &Reservation) -> Result<Refund, LedgerError> {
        let _capacity = self
            .finalizations
            .try_acquire()
            .map_err(|_| LedgerError::Unavailable("ledger finalization queue full".into()))?;
        let late = Instant::now() + LATE_REFUND;
        let (until, writes) = if reservation.settle_by < late {
            (late, 1)
        } else {
            (reservation.settle_by, LEDGER_CAS_ROUNDS)
        };
        let refunded = self.update(None, until, until, writes, |state| {
            if reservation.is_open_in(state) {
                state.open.remove(&reservation.op_id);
                state.usd = (state.usd - reservation.usd).max(0.0);
                state.scan_bytes = state.scan_bytes.saturating_sub(reservation.scan_bytes);
                state.executions = state.executions.saturating_sub(1);
                return Ok(Refund::Released);
            }
            if state.window_start_ms
                >= reservation
                    .window_start_ms
                    .saturating_add(self.caps.window_ms)
            {
                return Ok(Refund::WindowExpired);
            }
            Ok(Refund::NotOpen)
        });
        let (refund, _) = refunded.await?;
        Ok(if reservation.uncertain {
            Refund::Unresolved
        } else {
            refund
        })
    }

    /// [`Self::refund`] beside `cleanup`, which is cut at the query's deadline (`None`). The two
    /// touch different keys and neither permits a retry by itself, so a stalled cleanup cannot
    /// skip the refund. The caller must wait for both before it answers.
    pub(crate) async fn refund_with<T>(
        &self,
        reservation: &Reservation,
        cleanup: impl std::future::Future<Output = T>,
    ) -> (Result<Refund, LedgerError>, Option<T>) {
        // `start_io` checks the deadline before each poll, so expired cleanup sends nothing more.
        tokio::join!(
            self.refund(reservation),
            start_io(reservation.settle_by, cleanup)
        )
    }

    /// Consumes the exact open reservation before handoff. Only the open entry is removed.
    /// A throttled or uncertain write is repeated only after a wait and a read that still shows
    /// the entry open, before the cutoff. `Ok` always means an acknowledged write.
    pub(crate) async fn consume_start(
        &self,
        reservation: &mut Reservation,
        start_before_ms: u64,
        start_before: Instant,
        clock: &dyn Clock,
    ) -> Result<(), StartError> {
        let window_end_ms = reservation
            .window_start_ms
            .saturating_add(self.caps.window_ms);
        let wall_cutoff_ms = start_before_ms.min(window_end_ms);
        let mut cutoff = (start_before, StartError::Deadline);
        let mut check_time = || {
            let instant = Instant::now();
            let now = clock.now_ms();
            if now >= start_before_ms {
                return Err(StartError::Deadline);
            }
            if now < reservation.window_start_ms || now >= window_end_ms {
                return Err(StartError::Window);
            }
            // Wall-clock readings can shorten the monotonic budget, but cannot give it back.
            if let Some(at) = instant.checked_add(Duration::from_millis(wall_cutoff_ms - now)) {
                if at < cutoff.0 {
                    let reason = if start_before_ms <= window_end_ms {
                        StartError::Deadline
                    } else {
                        StartError::Window
                    };
                    cutoff = (at, reason);
                }
            }
            if instant >= cutoff.0 {
                return Err(cutoff.1.clone());
            }
            Ok(cutoff.clone())
        };
        // Waiting locally spends the same absolute budget as reading the
        // store. A timeout here is a definite non-start, never an ambiguous PUT.
        let (until, reason) = check_time()?;
        let _capacity = self
            .finalizations
            .try_acquire()
            .map_err(|_| StartError::Unavailable("ledger finalization queue full".into()))?;
        let _writer = start_io(until, self.writer.lock()).await.ok_or(reason)?;
        let unresolved =
            || StartError::Ambiguous("ledger start PUT could not be reconciled".into());
        let mut delays = 0;
        // What an earlier write leaves to report if this start cannot go on.
        let mut blocked: Option<StartError> = None;
        for round in 0..LEDGER_CAS_ROUNDS {
            let classify = |reason| blocked.clone().unwrap_or(reason);
            let (until, reason) = check_time().map_err(classify)?;
            let read = start_io(until, self.read())
                .await
                .ok_or_else(|| classify(reason))?;
            check_time().map_err(classify)?;
            let (etag, mut state) =
                read.map_err(|message| classify(StartError::Unavailable(message)))?;
            let Some(etag) = etag.filter(|_| reservation.is_open_in(&state)) else {
                return Err(classify(StartError::Unavailable(
                    "the spend reservation is not open in the current ledger window".into(),
                )));
            };
            state.open.remove(&reservation.op_id);
            let body = Bytes::from(
                serde_json::to_vec(&state)
                    .map_err(|e| classify(StartError::Unavailable(e.to_string())))?,
            );
            let (until, _) = check_time().map_err(classify)?;
            let written = start_io(until, async {
                self.store.put_if_match(&self.key, body, &etag).await
            })
            .await;
            let error = match written {
                Some(Ok(PutIfMatch::Updated(_))) => {
                    check_time().map_err(|_| {
                        StartError::Ambiguous("ledger start acknowledged after cutoff".into())
                    })?;
                    return Ok(());
                }
                Some(Ok(PutIfMatch::PreconditionFailed)) => {
                    blocked = Some(unresolved());
                    let (until, _) = check_time().map_err(|_| unresolved())?;
                    start_io(until, conflict_delay(round, until))
                        .await
                        .ok_or_else(unresolved)?;
                    continue;
                }
                None => {
                    reservation.uncertain = true;
                    return Err(StartError::Ambiguous(
                        "the ledger start write timed out".into(),
                    ));
                }
                Some(Err(e)) => e,
            };
            reservation.uncertain |= error.is_ambiguous() && !error.is_throttled();
            let message = format!("consuming the reservation: {error}");
            let stopped = if reservation.uncertain {
                StartError::Ambiguous(message)
            } else {
                StartError::Unavailable(message)
            };
            if !error.is_ambiguous() || !write_delay(delays, until).await {
                return Err(stopped);
            }
            blocked = Some(stopped);
            delays += 1;
        }
        Err(blocked.unwrap_or_else(unresolved))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_object_commit::{Fault, FaultRule, FaultyStore, ManualClock, Op};

    pub(crate) fn pricing() -> PricingV1 {
        PricingV1::from_json(include_str!("../config/pricing.json")).unwrap()
    }

    fn shape() -> PlanShape {
        PlanShape {
            snapshot_versions: vec![0],
            scans: vec![ScanShape {
                compressed_bytes: 1 << 30,
                uncompressed_bytes: 2 << 30,
                leaf_tasks: 30,
                native_tasks: 2,
                row_groups: 64,
                files: 32,
                columns: 4,
                aggregate: false,
            }],
            run_tasks: 8,
            run_stages: 1,
            run_bytes: 2 << 30,
        }
    }

    #[test]
    fn the_shipped_pricing_and_spend_guard_files_parse() {
        let p = pricing();
        assert!(p.workers.per_million_requests > 0.0);
        SpendGuardV1::from_json(include_str!("../config/spend-guard.local.json")).unwrap();
        let mut bad = p.clone();
        bad.r2.class_a_per_million = f64::NAN;
        assert!(bad.validate().is_err());
        bad = p;
        bad.model.part_bytes = 0.0;
        assert!(bad.validate().is_err());
    }

    #[test]
    fn one_native_task_can_wake_another_instance_on_retry() {
        let mut p = pricing();
        let mut shape = shape();
        shape.scans.clear();
        shape.run_tasks = 1;
        let with_tails = estimate(&shape, &p, 4, 600.0);
        let resent = estimate_with_native_resends(&shape, &p, 0, 600.0, 1);
        let no_resend = estimate(&shape, &p, 0, 600.0);
        assert!(
            (resent.worst_case_usage.container_seconds
                - no_resend.worst_case_usage.container_seconds
                - p.model.container_idle_tail_seconds)
                .abs()
                < 1e-8
        );
        let tail = p.model.container_idle_tail_seconds;
        p.model.container_idle_tail_seconds = 0.0;
        let baseline = estimate(&shape, &p, 4, 600.0);
        assert!(
            (with_tails.worst_case_usage.container_seconds
                - baseline.worst_case_usage.container_seconds
                - 3.0 * tail)
                .abs()
                < 1e-8
        );
    }

    #[test]
    fn container_time_includes_the_coordinator_and_the_idle_tails() {
        let p = pricing();
        let e = estimate(&shape(), &p, 2, 600.0);
        let native_cpu_s = (shape().scans[0].uncompressed_bytes as f64 + shape().run_bytes as f64)
            / p.model.native_bytes_per_cpu_second;
        // Two native tasks or more wake both native instances (max_instances 2): three tails.
        let tails = 3.0 * p.model.container_idle_tail_seconds;
        assert_eq!(
            idle_tails(&p.model, 0.0),
            p.model.container_idle_tail_seconds
        );
        assert_eq!(
            idle_tails(&p.model, 1.0),
            2.0 * p.model.container_idle_tail_seconds
        );
        assert_eq!(idle_tails(&p.model, 40.0), tails);
        let mut wide = p.model.clone();
        wide.native_instances_max = 8.0;
        assert_eq!(
            idle_tails(&wide, 40.0),
            9.0 * p.model.container_idle_tail_seconds
        );
        // At least the coordinator (awake for the run) and two idle tails beyond native work.
        assert!(
            e.usage.container_seconds >= e.cpu_seconds.max(1.0) + tails,
            "{:?}",
            e.usage
        );
        // The worst case keeps the coordinator awake until the deadline.
        assert!(e.worst_case_usage.container_seconds >= 600.0 + tails);
        assert!(native_cpu_s > 0.0);
        assert_eq!(p.model.container_idle_tail_seconds, 60.0);
    }

    #[test]
    fn the_estimate_counts_tasks_bytes_retries_and_prices_them() {
        let e = estimate(&shape(), &pricing(), 2, 600.0);
        assert_eq!(e.scan_bytes, 1 << 30);
        assert_eq!(
            (e.leaf_tasks, e.native_scan_tasks, e.native_run_tasks),
            (30, 2, 8)
        );
        assert_eq!(e.tasks, 40);
        assert_eq!(e.worst_case_attempts, 120);
        assert!(e.parts >= 40 && e.object_ops > e.parts);
        assert!(e.usd > 0.0 && e.worst_case_usd > e.usd);
        let cost = pricing().cost(&e.usage);
        assert!((cost.total - e.usd).abs() < 1e-12);
        assert!(cost.workers > 0.0 && cost.r2 > 0.0 && cost.containers > 0.0);
    }

    #[test]
    fn scan_caps_do_not_round_away_a_byte_or_wrap() {
        let cap = 1 << 53;
        assert_eq!(checked_scan_total(0, cap, cap, "scan_bytes"), Ok(cap));
        assert!(checked_scan_total(0, cap + 1, cap, "scan_bytes").is_err());
        assert!(checked_scan_total(u64::MAX, 1, u64::MAX, "global_scan_bytes").is_err());
    }

    #[test]
    fn caps_refuse_by_dimension_and_requests_only_lower_them() {
        let e = estimate(&shape(), &pricing(), 2, 600.0);
        let deployment = SpendGuardV1::from_json(include_str!("../config/spend-guard.local.json"))
            .unwrap()
            .per_execution;
        check(&e, &deployment).unwrap();
        let lowered = deployment.lowered_by(Some(&RequestBudgetV1 {
            max_scan_bytes: Some(1 << 20),
            max_usd: Some(1e9),
            ..RequestBudgetV1::default()
        }));
        assert_eq!(lowered.max_scan_bytes, 1 << 20);
        assert_eq!(lowered.max_usd, deployment.max_usd, "never raised");
        let refusal = check(&e, &lowered).unwrap_err();
        assert_eq!(refusal.dimension, "scan_bytes");
        let mut tight = deployment.clone();
        tight.max_usd = e.worst_case_usd / 2.0;
        assert_eq!(check(&e, &tight).unwrap_err().dimension, "usd");
        tight = deployment;
        tight.max_wall_seconds = 10.0;
        assert_eq!(check(&e, &tight).unwrap_err().dimension, "wall_seconds");
    }

    fn ledger(caps: GlobalCapsV1, store: Arc<dyn CommitStore>) -> Ledger {
        Ledger::new(
            caps,
            store,
            &OutputRootV3::parse("s3://control/bench/").unwrap(),
        )
    }

    fn memory() -> Arc<dyn CommitStore> {
        Arc::new(axon_object_commit::MemoryCommitStore::new(Arc::new(
            axon_object_commit::ManualClock::new(1),
        )))
    }

    fn stress_caps() -> GlobalCapsV1 {
        GlobalCapsV1 {
            window_ms: 86_400_000,
            max_usd: 1e9,
            max_scan_bytes: u64::MAX,
            max_executions: 96,
        }
    }

    #[tokio::test]
    async fn concurrent_writers_share_the_cap_without_local_cas_amplification() {
        use futures::future::join_all;
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        for replicas in [1, 2] {
            // Yield on every GET and PUT so concurrent clients can observe the
            // same ETag. Each coordinator owns a distinct queue and writer.
            let store = Arc::new(FaultyStore::new(memory()).with_yields(2));
            let writers: Vec<_> = (0..replicas)
                .map(|_| ledger(stress_caps(), store.clone()))
                .collect();
            let attempts = join_all((0..128).map(|n| {
                let owner = &writers[n % replicas];
                let estimate = &e;
                async move { owner.reserve(&format!("request-{n}"), estimate, 10).await }
            }))
            .await;
            let mut admitted = Vec::new();
            for result in attempts {
                match result {
                    Ok(open) => admitted.push(open),
                    Err(LedgerError::Refused(r)) => assert_eq!(r.dimension, "global_executions"),
                    Err(error) => panic!("lost progress: {error:?}"),
                }
            }
            assert_eq!(admitted.len(), 96);
            let writes = store
                .log()
                .iter()
                .filter(|r| matches!(r.op, Op::PutIfMatch | Op::PutIfAbsent))
                .count();
            if replicas == 1 {
                assert_eq!(writes, 96);
            } else {
                assert!(writes > 96, "exercise actual concurrent ETag conflicts");
            }
            let state = writers[0].state(11).await.unwrap();
            assert_eq!((state.executions, state.open.len()), (96, 96));
            assert_eq!(state.scan_bytes, 96 * e.scan_bytes);
            let clock = ManualClock::new(12);
            join_all(admitted.iter_mut().enumerate().map(|(n, open)| {
                let owner = &writers[n % replicas];
                let peer = &writers[(n + 1) % replicas];
                let clock = &clock;
                async move {
                    if n % 3 != 0 {
                        owner
                            .consume_start(
                                open,
                                60_000,
                                Instant::now() + Duration::from_secs(30),
                                clock,
                            )
                            .await
                            .unwrap();
                    }
                    // Refund twice, including after consumption and across coordinators.
                    peer.refund(open).await.unwrap();
                    owner.refund(open).await.unwrap();
                }
            }))
            .await;
            let restarted = ledger(stress_caps(), store);
            let state = restarted.state(15).await.unwrap();
            assert!(state.open.is_empty());
            assert_eq!(state.executions, 64);
            assert_eq!(state.scan_bytes, 64 * e.scan_bytes);
            assert!((state.usd - 64.0 * e.worst_case_usd).abs() < 1e-8);
        }
    }

    #[tokio::test]
    async fn cancellation_queue_pressure_and_start_deadline_do_not_issue_writes() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let store = Arc::new(FaultyStore::new(memory()));
        let owner = ledger(stress_caps(), store.clone());
        let mut mine = owner.reserve("mine", &e, 10).await.unwrap();
        let before = store.log();
        let writer = owner.writer.lock().await;
        let mut waiting = Box::pin(owner.reserve("cancelled", &e, 11));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        assert_eq!(
            owner.reservations.available_permits(),
            MAX_OPEN_RESERVATIONS - 1
        );
        drop(waiting);
        let saturated = owner
            .reservations
            .try_acquire_many(MAX_OPEN_RESERVATIONS as u32)
            .unwrap();
        assert!(matches!(
            owner.reserve("denied", &e, 11).await,
            Err(LedgerError::Unavailable(_))
        ));
        let result = owner
            .consume_start(
                &mut mine,
                60_000,
                Instant::now() + Duration::from_millis(10),
                &ManualClock::new(11),
            )
            .await;
        assert_eq!(result, Err(StartError::Deadline));
        assert_eq!(
            owner.finalizations.available_permits(),
            MAX_OPEN_RESERVATIONS
        );
        assert_eq!(store.log(), before);
        drop(writer);
        owner.refund(&mine).await.unwrap();
        assert_eq!(owner.state(13).await.unwrap().executions, 0);
        drop(saturated);
        owner.reserve("new", &e, 14).await.unwrap();
        assert_eq!(owner.state(15).await.unwrap().executions, 1);
    }

    #[tokio::test]
    async fn applied_start_with_a_lost_ack_does_not_run_or_allow_a_second_start_after_restart() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let store = Arc::new(FaultyStore::new(memory()).with_rule(FaultRule::new(
            Op::PutIfMatch,
            LEDGER_RECORD,
            Fault::FailAfter,
        )));
        let owner = ledger(stress_caps(), store.clone());
        let mut mine = owner.reserve("mine", &e, 10).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let clock = ManualClock::new(11);
        assert!(matches!(
            owner
                .consume_start(&mut mine, 60_000, deadline, &clock)
                .await,
            Err(StartError::Ambiguous(_))
        ));
        assert_eq!(
            store
                .log()
                .iter()
                .filter(|r| r.op == Op::PutIfMatch)
                .count(),
            1
        );
        let restarted = ledger(stress_caps(), store);
        assert!(matches!(
            restarted
                .consume_start(&mut mine, 60_000, deadline, &clock)
                .await,
            Err(StartError::Unavailable(_))
        ));
        assert_eq!(restarted.refund(&mine).await.unwrap(), Refund::Unresolved);
        let state = restarted.state(13).await.unwrap();
        assert!(state.open.is_empty());
        assert_eq!(state.executions, 1);
        assert_eq!(state.scan_bytes, e.scan_bytes);
    }

    #[tokio::test]
    async fn the_ledger_reserves_refunds_and_rolls_its_window() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let caps = GlobalCapsV1 {
            window_ms: 1_000,
            max_usd: e.worst_case_usd * 2.5,
            max_scan_bytes: u64::MAX,
            max_executions: 10,
        };
        let ledger = ledger(caps, memory());
        assert_eq!(ledger.key(), "bench/_ops/ledger.json");
        let first = ledger.reserve("a", &e, 10).await.unwrap();
        ledger.reserve("b", &e, 20).await.unwrap();
        let refusal = ledger.reserve("c", &e, 30).await.unwrap_err();
        assert!(matches!(&refusal, LedgerError::Refused(r) if r.dimension == "global_usd"));
        assert_eq!(ledger.refund(&first).await.unwrap(), Refund::Released);
        // Refunding it again changes nothing.
        assert_eq!(ledger.refund(&first).await.unwrap(), Refund::NotOpen);
        ledger.reserve("d", &e, 40).await.unwrap();
        assert_eq!(ledger.state(50).await.unwrap().executions, 2);
        // A new window starts empty.
        assert_eq!(ledger.state(2_000).await.unwrap().executions, 0);
        ledger.reserve("e", &e, 2_001).await.unwrap();
    }

    #[tokio::test]
    async fn consume_start_does_not_poll_the_store_after_its_monotonic_deadline() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let store = Arc::new(FaultyStore::new(memory()));
        let ledger = ledger(
            GlobalCapsV1 {
                window_ms: 1_000,
                max_usd: 1e9,
                max_scan_bytes: u64::MAX,
                max_executions: 2,
            },
            store.clone(),
        );
        let mut mine = ledger.reserve("mine", &e, 10).await.unwrap();
        let ops = store.log();
        assert_eq!(
            ledger
                .consume_start(&mut mine, 1_000, Instant::now(), &ManualClock::new(11))
                .await,
            Err(StartError::Deadline)
        );
        assert_eq!(store.log(), ops);
    }

    #[tokio::test]
    async fn consume_start_rechecks_time_on_conflict_and_charges_exactly_once() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let caps = GlobalCapsV1 {
            window_ms: 100_000,
            max_usd: 1e9,
            max_scan_bytes: u64::MAX,
            max_executions: 2,
        };
        for (after_conflict, start_before) in [(12, 5_000), (5_000, 5_000), (100_010, 200_000)] {
            let inner = memory();
            let racing = ledger(caps.clone(), inner.clone());
            let store = Arc::new(FaultyStore::new(inner).with_rule(FaultRule::new(
                Op::PutIfMatch,
                LEDGER_RECORD,
                Fault::Delay(1),
            )));
            let ledger = ledger(caps.clone(), store.clone());
            let mut mine = ledger.reserve("mine", &e, 10).await.unwrap();
            let clock = ManualClock::new(11);
            let monotonic = Instant::now() + Duration::from_secs(10);
            let (started, other) = futures::join!(
                ledger.consume_start(&mut mine, start_before, monotonic, &clock),
                async {
                    let other = racing.reserve("other", &e, 11).await.unwrap();
                    clock.set(after_conflict);
                    other
                },
            );
            let expected_writes = match after_conflict {
                12 => {
                    assert_eq!(started, Ok(()));
                    assert!(matches!(
                        ledger
                            .consume_start(&mut mine, start_before, monotonic, &clock)
                            .await,
                        Err(StartError::Unavailable(_))
                    ));
                    ledger.refund(&mine).await.unwrap();
                    2
                }
                _ => {
                    assert!(matches!(started, Err(StartError::Ambiguous(_))));
                    1
                }
            };
            assert_eq!(
                store
                    .log()
                    .iter()
                    .filter(|r| r.op == Op::PutIfMatch)
                    .count(),
                expected_writes
            );
            let state = ledger.state(12).await.unwrap();
            assert_eq!(state.executions, 2);
            assert_eq!(state.usd, 2.0 * e.worst_case_usd);
            assert_eq!(state.scan_bytes, 2 * e.scan_bytes);
            assert!(other.is_open_in(&state));
            assert_eq!(mine.is_open_in(&state), expected_writes == 1);
            assert!(matches!(
                ledger.reserve("too-many", &e, 13).await,
                Err(LedgerError::Refused(r)) if r.dimension == "global_executions"
            ));
        }
    }

    #[tokio::test]
    async fn consume_start_rejects_a_late_ack_even_when_the_write_committed() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let caps = GlobalCapsV1 {
            window_ms: 100_000,
            max_usd: 1e9,
            max_scan_bytes: u64::MAX,
            max_executions: 2,
        };
        for (ack_at, start_before) in [(5_000, 5_000), (100_010, 200_000)] {
            let clock = Arc::new(ManualClock::new(11));
            let store = FaultyStore::new(memory()).with_injector(Box::new({
                let clock = clock.clone();
                move |op, _| {
                    if op == Op::PutIfMatch {
                        clock.set(ack_at);
                    }
                    None
                }
            }));
            let ledger = ledger(caps.clone(), Arc::new(store));
            let mut mine = ledger.reserve("mine", &e, 10).await.unwrap();
            let start = ledger
                .consume_start(
                    &mut mine,
                    start_before,
                    Instant::now() + Duration::from_secs(10),
                    clock.as_ref(),
                )
                .await;
            assert!(matches!(start, Err(StartError::Ambiguous(_))));
            ledger.refund(&mine).await.unwrap();
            let state = ledger.state(12).await.unwrap();
            assert_eq!(state.executions, 1);
            assert!(state.open.is_empty());
        }
    }

    #[tokio::test]
    async fn stale_or_non_matching_reservations_cannot_consume_or_refund_a_charge() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let ledger = ledger(
            GlobalCapsV1 {
                window_ms: 1_000,
                max_usd: 1e9,
                max_scan_bytes: u64::MAX,
                max_executions: 2,
            },
            memory(),
        );
        let mut stale = ledger.reserve("same-id", &e, 10).await.unwrap();
        let fresh = ledger.reserve("same-id", &e, 1_010).await.unwrap();
        let mut wrong_amount = Reservation {
            scan_bytes: fresh.scan_bytes + 1,
            ..fresh.clone()
        };
        let before = ledger.state(1_010).await.unwrap();
        for (reservation, outcome) in [
            (&mut stale, Refund::WindowExpired),
            (&mut wrong_amount, Refund::NotOpen),
        ] {
            assert!(matches!(
                ledger
                    .consume_start(
                        reservation,
                        2_000,
                        Instant::now() + Duration::from_secs(1),
                        &ManualClock::new(1_010),
                    )
                    .await,
                Err(StartError::Window | StartError::Unavailable(_))
            ));
            assert_eq!(ledger.refund(reservation).await.unwrap(), outcome);
            assert_eq!(ledger.state(1_010).await.unwrap(), before);
        }
        // A missing ledger initializes its window to now, even inside the original window.
        ledger.store.delete(ledger.key()).await.unwrap();
        assert_eq!(ledger.refund(&fresh).await.unwrap(), Refund::NotOpen);
    }

    #[tokio::test]
    async fn a_restart_continues_the_durable_window_and_a_bad_record_fails_closed() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let caps = GlobalCapsV1 {
            window_ms: 86_400_000,
            max_usd: e.worst_case_usd * 1.5,
            max_scan_bytes: u64::MAX,
            max_executions: 100,
        };
        let store = memory();
        ledger(caps.clone(), store.clone())
            .reserve("a", &e, 10)
            .await
            .unwrap();
        // A restarted coordinator (a new ledger over the same record) cannot spend it again.
        let restarted = ledger(caps.clone(), store.clone());
        assert_eq!(restarted.state(20).await.unwrap().executions, 1);
        assert!(matches!(
            restarted.reserve("b", &e, 20).await,
            Err(LedgerError::Refused(_))
        ));
        // Concurrent coordinators: compare-and-swap keeps every reservation.
        let wide = GlobalCapsV1 {
            max_usd: 1e9,
            ..caps.clone()
        };
        let (a, b) = (
            ledger(wide.clone(), store.clone()),
            ledger(wide.clone(), store.clone()),
        );
        let (x, y) = futures::join!(a.reserve("c", &e, 30), b.reserve("d", &e, 30));
        x.unwrap();
        y.unwrap();
        assert_eq!(a.state(40).await.unwrap().executions, 3);
        // An invalid record refuses everything (fail closed).
        store.delete("bench/_ops/ledger.json").await.unwrap();
        store
            .put_if_absent("bench/_ops/ledger.json", Bytes::from_static(b"{}"))
            .await
            .unwrap();
        assert!(matches!(
            a.reserve("e", &e, 50).await,
            Err(LedgerError::Unavailable(_))
        ));
    }

    // Model a store client retrying the same conditional PUT after losing a successful response.
    struct RetriedPut {
        inner: Arc<dyn CommitStore>,
        late: Option<std::sync::Mutex<Option<(Bytes, ETag)>>>,
    }

    impl CommitStore for RetriedPut {
        fn put_if_absent<'a>(
            &'a self,
            key: &'a str,
            bytes: Bytes,
        ) -> axon_object_commit::StoreFuture<'a, PutIfAbsent> {
            self.inner.put_if_absent(key, bytes)
        }
        fn get<'a>(
            &'a self,
            key: &'a str,
            max: u64,
        ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
            self.inner.get(key, max)
        }
        fn put_if_match<'a>(
            &'a self,
            key: &'a str,
            bytes: Bytes,
            etag: &'a ETag,
        ) -> axon_object_commit::StoreFuture<'a, PutIfMatch> {
            Box::pin(async move {
                if let Some(late) = &self.late {
                    let mut pending = late.lock().unwrap();
                    if pending.is_none() {
                        *pending = Some((bytes, etag.clone()));
                        return Err(axon_object_commit::StoreError::Ambiguous {
                            op: "put_if_match",
                            key: key.into(),
                            message: "timeout".into(),
                        });
                    }
                    return Err(axon_object_commit::StoreError::Failed {
                        op: "put_if_match",
                        key: key.into(),
                        message: "access denied".into(),
                    });
                }
                self.inner.put_if_match(key, bytes.clone(), etag).await?;
                self.inner.put_if_match(key, bytes, etag).await
            })
        }
        fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
            self.inner.delete(key)
        }
        fn list<'a>(
            &'a self,
            prefix: &'a str,
        ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
            self.inner.list(prefix)
        }
        fn backend(&self) -> String {
            "retrying".into()
        }
    }

    #[tokio::test]
    async fn reservation_412_requires_reconciliation_of_the_exact_operation() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        for fail_read in [false, true] {
            let store = Arc::new(FaultyStore::new(Arc::new(RetriedPut {
                inner: memory(),
                late: None,
            })));
            let owner = ledger(stress_caps(), store.clone());
            owner.reserve("other", &e, 10).await.unwrap();
            if fail_read {
                store.add_rule(FaultRule::new(Op::Get, LEDGER_RECORD, Fault::FailBefore).skip(1));
            }
            let result = owner.reserve("mine", &e, 11).await;
            if fail_read {
                assert!(
                    matches!(result, Err(LedgerError::Ambiguous(_))),
                    "{result:?}"
                );
            } else {
                assert_eq!(result.unwrap().op_id, "mine");
            }
            let state = owner.state(12).await.unwrap();
            assert_eq!(state.executions, 2);
            assert!(state.open.contains_key("mine"));
        }
    }

    #[tokio::test]
    async fn late_reservation_can_land_after_a_definite_retry_failure() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let store = Arc::new(RetriedPut {
            inner: memory(),
            late: Some(Default::default()),
        });
        let owner = ledger(stress_caps(), store.clone());
        owner.reserve("other", &e, 10).await.unwrap();
        let result = owner.reserve("mine", &e, 11).await;
        let (bytes, etag) = store.late.as_ref().unwrap().lock().unwrap().take().unwrap();
        store
            .inner
            .put_if_match(owner.key(), bytes, &etag)
            .await
            .unwrap();
        assert!(owner.state(12).await.unwrap().open.contains_key("mine"));
        assert!(
            matches!(result, Err(LedgerError::Ambiguous(_))),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn refund_and_late_start_cannot_both_win() {
        for start_first in [true, false] {
            let store = Arc::new(RetriedPut {
                inner: memory(),
                late: Some(Default::default()),
            });
            let owner = ledger(stress_caps(), store.clone());
            let mut mine = owner
                .reserve("mine", &EstimateV1::default(), 10)
                .await
                .unwrap();
            let result = owner
                .consume_start(
                    &mut mine,
                    1000,
                    Instant::now() + Duration::from_secs(1),
                    &ManualClock::new(11),
                )
                .await;
            assert!(matches!(result, Err(StartError::Ambiguous(_))));
            let (bytes, etag) = store.late.as_ref().unwrap().lock().unwrap().take().unwrap();
            let late = store.inner.put_if_match(owner.key(), bytes, &etag);
            let peer = ledger(stress_caps(), store.inner.clone());
            // This store never repeats an ETag, so the late PUT loses to a refund here. S3 can
            // repeat one, so neither order permits a retry.
            if start_first {
                assert!(matches!(late.await.unwrap(), PutIfMatch::Updated(_)));
                assert_eq!(peer.refund(&mine).await.unwrap(), Refund::Unresolved);
            } else {
                assert_eq!(peer.refund(&mine).await.unwrap(), Refund::Unresolved);
                assert_eq!(late.await.unwrap(), PutIfMatch::PreconditionFailed);
            }
            let state = peer.state(13).await.unwrap();
            assert_eq!(state.executions, u64::from(start_first));
            assert!(state.open.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn last_reservation_write_gets_a_readback_without_an_extra_put() {
        let store = Arc::new(
            FaultyStore::new(memory())
                .with_rule(
                    FaultRule::new(Op::PutIfAbsent, LEDGER_RECORD, Fault::FailBefore)
                        .times(LEDGER_CAS_ROUNDS as u32 - 1),
                )
                .with_rule(FaultRule::new(
                    Op::PutIfAbsent,
                    LEDGER_RECORD,
                    Fault::FailAfter,
                )),
        );
        let owner = ledger(stress_caps(), store.clone());
        // Paused time. The waits total at least 32 s and less than 1.25 + 1.5 + 30 * 2 s,
        // whatever the jitter, so this deadline never cuts them.
        let began = Instant::now();
        let by = began + Duration::from_secs(120);
        let mine = owner
            .reserve_by("mine", &EstimateV1::default(), 10, by, by)
            .await
            .unwrap();
        assert_eq!(mine.op_id, "mine");
        assert!(mine.uncertain);
        assert_eq!(store.faults_fired(), LEDGER_CAS_ROUNDS);
        let waited = began.elapsed().as_millis();
        assert!((32_000..62_800).contains(&waited), "{waited} ms");
    }

    #[tokio::test]
    async fn start_412_cannot_authorize_another_charge() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        for (after, deadline, fail_read) in [
            (11, 5000, false),
            (11, 5000, true),
            (5000, 5000, false),
            (100_010, 200_000, false),
        ] {
            let clock = Arc::new(ManualClock::new(11));
            let store = Arc::new(
                FaultyStore::new(Arc::new(RetriedPut {
                    inner: memory(),
                    late: None,
                }))
                .with_injector(Box::new({
                    let clock = clock.clone();
                    move |op, _| {
                        if op == Op::PutIfMatch {
                            clock.set(after);
                        }
                        None
                    }
                })),
            );
            let owner = ledger(
                GlobalCapsV1 {
                    window_ms: 100_000,
                    ..stress_caps()
                },
                store.clone(),
            );
            let mut mine = owner.reserve("mine", &e, 10).await.unwrap();
            if fail_read {
                store.add_rule(FaultRule::new(Op::Get, LEDGER_RECORD, Fault::FailBefore).skip(1));
            }
            let result = owner
                .consume_start(
                    &mut mine,
                    deadline,
                    Instant::now() + Duration::from_secs(5),
                    clock.as_ref(),
                )
                .await;
            let state = owner.state(12).await.unwrap();
            assert_eq!(state.executions, 1);
            assert!(state.open.is_empty());
            assert!(
                matches!(result, Err(StartError::Ambiguous(_))),
                "{result:?}"
            );
        }
    }

    /// A store whose next write of the ledger is applied, then answered ambiguously (the
    /// acknowledgement lost) after another coordinator reserved concurrently.
    struct LostAck {
        inner: Arc<dyn CommitStore>,
        armed: std::sync::atomic::AtomicBool,
        concurrent: Ledger,
        estimate: EstimateV1,
    }

    impl CommitStore for LostAck {
        fn put_if_absent<'a>(
            &'a self,
            key: &'a str,
            bytes: Bytes,
        ) -> axon_object_commit::StoreFuture<'a, PutIfAbsent> {
            self.inner.put_if_absent(key, bytes)
        }
        fn get<'a>(
            &'a self,
            key: &'a str,
            max: u64,
        ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
            self.inner.get(key, max)
        }
        fn put_if_match<'a>(
            &'a self,
            key: &'a str,
            bytes: Bytes,
            etag: &'a ETag,
        ) -> axon_object_commit::StoreFuture<'a, PutIfMatch> {
            Box::pin(async move {
                let applied = self.inner.put_if_match(key, bytes, etag).await?;
                if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    // Applied; meanwhile another execution reserves; the ack is lost.
                    self.concurrent
                        .reserve("other", &self.estimate, 12)
                        .await
                        .unwrap();
                    return Err(axon_object_commit::StoreError::Ambiguous {
                        op: "put_if_match",
                        key: key.into(),
                        message: "connection reset after the write".into(),
                    });
                }
                Ok(applied)
            })
        }
        fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
            self.inner.delete(key)
        }
        fn list<'a>(
            &'a self,
            prefix: &'a str,
        ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
            self.inner.list(prefix)
        }
        fn backend(&self) -> String {
            "lost-ack".into()
        }
    }

    #[tokio::test]
    async fn a_refund_whose_ack_was_lost_never_releases_another_executions_spend() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let caps = GlobalCapsV1 {
            window_ms: 86_400_000,
            max_usd: 1e9,
            max_scan_bytes: u64::MAX,
            max_executions: 100,
        };
        let inner = memory();
        let store = Arc::new(LostAck {
            inner: inner.clone(),
            armed: std::sync::atomic::AtomicBool::new(false),
            concurrent: ledger(caps.clone(), inner.clone()),
            estimate: e.clone(),
        });
        let ours = ledger(caps.clone(), store.clone());
        let mine = ours.reserve("mine", &e, 10).await.unwrap();
        store.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        ours.refund(&mine).await.unwrap();
        let state = ours.state(20).await.unwrap();
        // Exactly the other execution's reservation remains: the refund applied once.
        assert_eq!(state.executions, 1, "{state:?}");
        assert!((state.usd - e.worst_case_usd).abs() < 1e-9, "{state:?}");
        assert_eq!(state.scan_bytes, e.scan_bytes);
        assert_eq!(state.open.keys().collect::<Vec<_>>(), vec!["other"]);
        // A reservation retried after an ambiguous write is not applied twice either.
        store.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        // (the armed write is the reservation's own; "other" is already open, so the concurrent
        // re-reservation is a no-op)
        ours.reserve("again", &e, 13).await.unwrap();
        let state = ours.state(20).await.unwrap();
        assert_eq!(state.executions, 2, "{state:?}");
        // Consuming keeps the spend and closes the entry; a refund after it changes nothing.
        let mut again = Reservation {
            op_id: "again".into(),
            window_start_ms: state.window_start_ms,
            usd: e.worst_case_usd,
            scan_bytes: e.scan_bytes,
            uncertain: false,
            settle_by: Instant::now() + Duration::from_secs(1),
        };
        ours.consume_start(
            &mut again,
            1_000,
            Instant::now() + Duration::from_secs(1),
            &ManualClock::new(14),
        )
        .await
        .unwrap();
        ours.refund(&again).await.unwrap();
        let state = ours.state(20).await.unwrap();
        assert_eq!(state.executions, 2);
        assert!(!state.open.contains_key("again"));
    }

    #[tokio::test]
    async fn a_definite_write_failure_is_not_retried() {
        struct Refusing(Arc<dyn CommitStore>, std::sync::atomic::AtomicU32);
        impl CommitStore for Refusing {
            fn put_if_absent<'a>(
                &'a self,
                key: &'a str,
                _bytes: Bytes,
            ) -> axon_object_commit::StoreFuture<'a, PutIfAbsent> {
                self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    Err(axon_object_commit::StoreError::Failed {
                        op: "put_if_absent",
                        key: key.into(),
                        message: "access denied".into(),
                    })
                })
            }
            fn get<'a>(
                &'a self,
                key: &'a str,
                max: u64,
            ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>>
            {
                self.0.get(key, max)
            }
            fn put_if_match<'a>(
                &'a self,
                key: &'a str,
                bytes: Bytes,
                etag: &'a ETag,
            ) -> axon_object_commit::StoreFuture<'a, PutIfMatch> {
                self.0.put_if_match(key, bytes, etag)
            }
            fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
                self.0.delete(key)
            }
            fn list<'a>(
                &'a self,
                prefix: &'a str,
            ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>>
            {
                self.0.list(prefix)
            }
            fn backend(&self) -> String {
                "refusing".into()
            }
        }
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let store = Arc::new(Refusing(memory(), std::sync::atomic::AtomicU32::new(0)));
        let caps = GlobalCapsV1 {
            window_ms: 1_000,
            max_usd: 1e9,
            max_scan_bytes: u64::MAX,
            max_executions: 10,
        };
        let error = ledger(caps, store.clone())
            .reserve("a", &e, 10)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, LedgerError::Unavailable(m) if m.contains("access denied")),
            "{error:?}"
        );
        assert_eq!(store.1.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn two_coordinators_with_one_execution_id_in_one_millisecond_never_share_a_charge() {
        let e = estimate(&shape(), &pricing(), 0, 60.0);
        let caps = GlobalCapsV1 {
            window_ms: 86_400_000,
            max_usd: 1e9,
            max_scan_bytes: u64::MAX,
            max_executions: 100,
        };
        let store = memory();
        let (a, b) = (ledger(caps.clone(), store.clone()), ledger(caps, store));
        // Each coordinator draws its own random id for the same execution at the same instant.
        let (id_a, id_b) = (new_reservation_id().unwrap(), new_reservation_id().unwrap());
        assert_ne!(id_a, id_b);
        assert!(
            id_a.starts_with("res-r") && id_a.len() == "res-".len() + 33,
            "{id_a}"
        );
        a.reserve(&id_a, &e, 10).await.unwrap();
        b.reserve(&id_b, &e, 10).await.unwrap();
        let state = a.state(10).await.unwrap();
        assert_eq!(
            state.executions, 2,
            "two charges, not one shared: {state:?}"
        );
        assert_eq!(state.open.len(), 2);
        // The id is kept across that attempt's retries: re-reserving it is the same charge.
        a.reserve(&id_a, &e, 11).await.unwrap();
        assert_eq!(a.state(11).await.unwrap().executions, 2);
    }
}

#[cfg(test)]
mod ledger_s3_tests;
