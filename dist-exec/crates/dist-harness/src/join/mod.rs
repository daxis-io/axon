//! Distributed inner equijoin over object storage (contract version 3, Milestone 3 PRs 4 and 5).
//!
//! [`run_join`] plans the join on the route the planner chooses ([`plan_equijoin`]; the request
//! can force one): the **broadcast route** ([`broadcast`]: the dimension scanned and sealed once,
//! one fused probe scan + join per probe scan task) or the **hash route** below. It starts one
//! execution in the output store once it confirms it owns it.
//!
//! 1. **Exchange (`left`, `right`).** Both exchange stages are registered, then every scan task
//!    of each input runs as a `ScanToObjects` task with a row exchange sink on its planned
//!    placement (in process, or over HTTP to the Worker or native pool), writing its filtered
//!    rows per hash partition as `axon-row-exchange-v1` Arrow IPC parts. Each task gets a fence,
//!    one invocation (more under fault injection), and its receipt is offered for acceptance,
//!    which decodes every part and checks every row's partition; `Io`, `Internal` and transient
//!    HTTP failures retry at a new fence. Both stages are then **sealed** (not published).
//! 2. **Admission and skew controls.** A build stage whose sealed bytes exceed
//!    `P × max_build_bytes` is declined with a typed `LimitExceeded`. Otherwise both stages'
//!    per-partition histogram is read from their manifests (every document reserved before it is
//!    read): a partition whose build side exceeds `max_build_bytes` is a typed `LimitExceeded`
//!    before any join starts, and a partition whose probe side exceeds the skew target is split
//!    into probe sub-tasks. Only then is the join stage registered, with that layout.
//! 3. **Join (`join`).** One `RunPartition` `HashJoin` per partition (or `HashJoinProbeSplit`
//!    per sub-task), native placement only, each reading only its partition of both seals and
//!    joining them in DataFusion 56. A failed or lost join is rerun alone, at a new fence, from
//!    the same sealed inputs: the exchanges never run again. The stage is sealed, every stage's
//!    totals are read back and verified, and only then is the join stage **published** as the
//!    execution's result.
//!
//! The coordinator holds receipt references and bounded counters, never rows. [`run_join`]
//! returns only the sealed reference ([`SealedJoin`]) and a [`JoinSummary`]; [`read_join`] reads
//! the published result back, verifying every document and part.
//!
//! Commits go through the export's adapter (`export/commit.rs`, shared with the reduce driver),
//! with its semantics: the run commits under its own digest (the plan's bound to a random owner
//! token), so only the run that created the execution record grants fences, cancels or
//! publishes (another run's record is [`JoinRunError::Conflict`]); publication is settled
//! (reconciled, else cancelled unless terminal) and is [`JoinRunError::OutcomeUnknown`] only
//! when storage prevents establishing either outcome. Any other failure after this run created
//! the execution cancels it, so a failed run publishes nothing.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use axon_join_task::{JoinFault, JoinMetrics};
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{
    plan_equijoin, EmptyExportTask, JoinPlan, JoinRoute, JoinSpec, JoinUnit, PartitionLoad,
    Placement, PlanError, RouteChoice, RoutedPlan, ScanCoordinator, ScanRequest,
};
use axon_scan_leaf::{EpochClock, ObjectStoreRangeReader, RangeReader};
use axon_scan_task::v3::{
    HashJoinSpecV3, JoinSideV3, ObjectRefV3, OutputRootV3, PartitioningSpecV3, ProbeSplitV3,
    SinkSpecV3, StagePlanV3, TaskEnvelopeV3, TaskIdentityV3, TaskKindV3, TaskOutputV3,
    TaskResultV3,
};
use axon_scan_task::LeafErrorKindV1;
use bytes::Bytes;
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::{stream, StreamExt};
use object_store::ObjectStore;

// The export's commit adapter (#162): run-owned digest, creator-only start, settled publication.
use crate::export::commit::{Commit as Stages, Offer};
use crate::export::readback::ReadbackTotals;
use crate::export::{ExportError, SealedExport, MAX_EXPORT_DEADLINE_MS};
use crate::reduce::StageSummary;
use crate::{Executor, PlacementCounts};

pub mod broadcast;
mod skew;

/// One input of a join: its table, scan request (rows, no aggregate) and store.
#[derive(Debug, Clone)]
pub struct JoinInput {
    pub table_uri: String,
    pub request: ScanRequest,
    pub store: Arc<dyn ObjectStore>,
}

/// Injected faults of one exchange stage, by scan task id.
#[derive(Debug, Clone, Default)]
pub struct ExchangeFaults {
    /// Dispatch a second invocation of the same attempt concurrently.
    pub duplicate_invocation: BTreeSet<String>,
    /// Deliver an accepted result a second time.
    pub duplicate_delivery: BTreeSet<String>,
    /// Drop the first attempt's answer (the task reruns at a new fence).
    pub lose_first_answer: BTreeSet<String>,
    /// Dispatch a second invocation of the same attempt concurrently on the other placement
    /// (a leaf-planned task also on the native executor, and the reverse), so both write the
    /// attempt's parts under their own invocation prefixes: the envelope is the plan's, so the
    /// parts must be byte-identical.
    pub cross_placement_invocation: BTreeSet<String>,
}

/// Injected faults. Exchange stages by scan task id; the join stage by partition (every task of
/// the partition) or by task id.
#[derive(Debug, Clone, Default)]
pub struct JoinFaults {
    pub left: ExchangeFaults,
    pub right: ExchangeFaults,
    /// The broadcast route's build stage, by scan task id.
    pub broadcast: ExchangeFaults,
    /// In process only: kill the join-stage task's first attempt mid-run (a hash join
    /// `join-00003`, a probe split `join-00003-s01`, or a broadcast join, named by its probe scan
    /// task id). Only that task reruns, at a new fence.
    pub kill_task: BTreeSet<String>,
    /// Drop the join-stage task's first answer (its receipt exists but is never accepted).
    pub lose_first_task_answer: BTreeSet<String>,
    /// In process only: kill the partition's first attempt mid-run (after its first output
    /// part, before its receipt). Only that partition reruns, at a new fence.
    pub kill_join: BTreeSet<u32>,
    /// Drop the partition's first answer (its receipt exists but is never accepted).
    pub lose_first_join_answer: BTreeSet<u32>,
    /// Dispatch a second invocation of the partition's attempt concurrently.
    pub duplicate_join_invocation: BTreeSet<u32>,
    /// Deliver the partition's accepted result a second time.
    pub duplicate_join_delivery: BTreeSet<u32>,
    /// After both exchanges are sealed, flip one byte of the left exchange's first part (the
    /// stored object is replaced, its manifest checksum is not): every join reading it must
    /// fail closed and nothing is published.
    pub corrupt_left_part: bool,
    /// The broadcast route's: after the build is sealed, flip one byte of its first part.
    pub corrupt_build_part: bool,
    /// After both exchanges are sealed, flip one byte of the left exchange's first winner's
    /// receipt: the skew histogram, which walks every receipt, must fail closed (`Corrupt`).
    pub corrupt_left_receipt: bool,
    /// Flip one byte of this stage's seal right after it is sealed, before its first read
    /// (any route's stage: `broadcast`, `left`, `right`, `join`).
    pub corrupt_seal: Option<String>,
    /// Append one byte to this stage's seal right after it is sealed, before its first read
    /// (the store then refuses the read as over the referenced size).
    pub append_to_seal: Option<String>,
}

#[derive(Debug, Clone)]
pub struct JoinOptions {
    pub executor: Executor,
    /// Exchange tasks in flight (both inputs together).
    pub max_concurrency: usize,
    /// Joins in flight.
    pub join_concurrency: usize,
    /// New attempts (fences) after a retryable failure, per task.
    pub max_retries: u32,
    /// The execution deadline, from the start of the run: 1 ms through
    /// [`MAX_EXPORT_DEADLINE_MS`] (seven days), as for an export.
    pub deadline_ms: u64,
    /// The execution's absolute deadline (Unix ms), used unchanged when given (the front door
    /// passes the instant it fixed at admission); `deadline_ms` is then ignored.
    pub deadline_at_ms: Option<u64>,
    pub lease_ms: u64,
    pub faults: JoinFaults,
    /// Test-only placement override for the exchanges: every `n`-th task of each input in plan
    /// order (1-based) goes to the native pool whatever its planned placement.
    pub native_every: Option<usize>,
    /// External cancellation ([`crate::control`]): cancelling it closes the execution through
    /// the commit adapter, so nothing of it is published.
    pub control: crate::RunControl,
}

impl Default for JoinOptions {
    fn default() -> Self {
        Self {
            executor: Executor::InProcess,
            max_concurrency: 8,
            join_concurrency: 4,
            max_retries: 2,
            deadline_ms: 600_000,
            deadline_at_ms: None,
            lease_ms: 120_000,
            faults: JoinFaults::default(),
            native_every: None,
            control: crate::RunControl::default(),
        }
    }
}

/// What a consumer needs to read the published result ([`read_join`]).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SealedJoin {
    pub execution_id: String,
    pub plan_digest: String,
    pub output_root: String,
    /// The route that ran (`Hash` or `Broadcast`).
    pub route: JoinRoute,
    /// The joins' only inputs: the hash route's left and right exchanges, or the broadcast
    /// build; each stage id with its seal.
    pub inputs: Vec<(String, ObjectRefV3)>,
    pub join_stage_id: String,
    /// The join (both exchange specs, the build side and the output names).
    pub spec: HashJoinSpecV3,
    pub output_fingerprint: String,
    /// The output's partitions: `P` (hash route), 1 (broadcast route: `Single`).
    pub num_partitions: u32,
    pub partitioning: PartitioningSpecV3,
    /// The join stage's seal: the published result.
    pub seal: ObjectRefV3,
}

/// One join task: its fences and its accepted invocation's metrics.
#[derive(Debug, Clone, Default)]
pub struct JoinTaskSummary {
    pub partition: u32,
    pub task_id: String,
    /// A probe split sub-task's share.
    pub split: Option<ProbeSplitV3>,
    /// Fences granted (1 unless the partition was rerun).
    pub attempts: u64,
    /// The accepted invocation's fence.
    pub fence: u64,
    pub metrics: JoinMetrics,
    /// The `/v3/tasks` URL that answered (HTTP).
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct JoinSummary {
    /// The route the planner chose (or the request forced) and why.
    pub route: Option<JoinRoute>,
    pub choice: Option<RouteChoice>,
    /// The hash route's exchanges.
    pub left: StageSummary,
    pub right: StageSummary,
    /// The broadcast route's build stage.
    pub broadcast_stage: StageSummary,
    pub join_stage: StageSummary,
    /// In join-stage order: partitions (a split partition's sub-tasks together) or, on the
    /// broadcast route, probe tasks.
    pub joins: Vec<JoinTaskSummary>,
    /// The hash route's per-partition histogram of the sealed exchanges (build and probe
    /// sides by the plan's build side), read from their manifests before any join started.
    pub build_loads: Vec<PartitionLoad>,
    pub probe_loads: Vec<PartitionLoad>,
    /// Partitions whose probe side exceeded the skew target, and the split ones' sub-tasks.
    pub hot_probe: Vec<u32>,
    pub probe_splits: BTreeMap<u32, u32>,
    /// The broadcast route's admitted build (sealed manifest bytes) and its replication
    /// (bytes × probe tasks).
    pub broadcast_build_bytes: u64,
    pub broadcast_replicated_bytes: u64,
    /// The build side the plan chose.
    pub build_side: Option<JoinSideV3>,
    /// Exchange answers per `/v3/tasks` endpoint (HTTP).
    pub endpoints: BTreeMap<String, u64>,
    pub wall: Duration,
}

impl JoinSummary {
    /// The largest DataFusion pool peak of any join (its build side and hash table).
    pub fn max_pool_bytes(&self) -> u64 {
        self.joins
            .iter()
            .map(|j| j.metrics.peak_pool_bytes)
            .max()
            .unwrap_or(0)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum JoinRunError {
    /// Planning refused the join (typed: for example mismatched or unsupported key types).
    #[error("planning: {0}")]
    Plan(PlanError),
    #[error("invalid join: {0}")]
    Invalid(String),
    #[error("plan requires native placement but no native HTTP pool is configured")]
    MissingNativePool,
    #[error("killing a join mid-run is an in-process fault; over HTTP use lose_first_join_answer")]
    HttpKill,
    #[error("{stage} task {task_id} failed ({kind:?}): {message}")]
    Task {
        stage: String,
        task_id: String,
        kind: LeafErrorKindV1,
        message: String,
    },
    #[error("commit protocol: {0}")]
    Commit(String),
    /// The execution id is taken by another run (live, published or closed; even one of the
    /// identical plan and deadline, whose run digest differs): this run never touched it.
    #[error("execution conflict: {0}")]
    Conflict(String),
    /// The join stage was sealed and its publication attempted, but storage prevented
    /// establishing whether it took effect (neither the publication nor a settling cancellation
    /// could be confirmed). Nothing more is cancelled: read the execution record later
    /// (`read_join` with `sealed`) to learn the outcome.
    #[error("publication outcome unknown: {reason}")]
    OutcomeUnknown {
        sealed: Box<SealedJoin>,
        reason: String,
    },
    #[error(transparent)]
    Http(#[from] axon_leaf_client::ClientError),
    #[error("{0}")]
    Execution(String),
    /// The run was cancelled ([`crate::RunControl`]) before publication; the execution was
    /// closed `Cancelled` and nothing of it is published.
    #[error("cancelled: {0}")]
    Cancelled(String),
    /// The execution's absolute deadline passed before publication; it was closed
    /// (`DeadlineExceeded`) and nothing of it is published.
    #[error("deadline exceeded at {deadline_at_ms} ms")]
    DeadlineExceeded { deadline_at_ms: u64 },
    /// Interrupted (or cancelled after sealing), but the closure failed and the record does not
    /// show the execution closed: its state is not established (never claimed `Cancelled`).
    #[error("the execution could not be closed: {0}")]
    CloseFailed(String),
}

impl From<crate::control::Interrupt> for JoinRunError {
    fn from(interrupt: crate::control::Interrupt) -> Self {
        match interrupt {
            crate::control::Interrupt::Cancelled(reason) => JoinRunError::Cancelled(reason),
            crate::control::Interrupt::DeadlineExceeded { deadline_at_ms } => {
                JoinRunError::DeadlineExceeded { deadline_at_ms }
            }
        }
    }
}

impl JoinRunError {
    /// The run-level error of the shared commit adapter's failures.
    fn from_commit(e: ExportError) -> Self {
        match e {
            ExportError::Conflict(m) => JoinRunError::Conflict(m),
            ExportError::Commit(m) => JoinRunError::Commit(m),
            ExportError::Cancelled(m) => JoinRunError::Cancelled(m),
            ExportError::DeadlineExceeded { deadline_at_ms } => {
                JoinRunError::DeadlineExceeded { deadline_at_ms }
            }
            other => JoinRunError::Commit(other.to_string()),
        }
    }

    /// The typed leaf failure kind, when a task failed (or the run was declined).
    pub fn task_kind(&self) -> Option<&LeafErrorKindV1> {
        match self {
            JoinRunError::Task { kind, .. } => Some(kind),
            _ => None,
        }
    }
}

/// One invocation's answer, as the coordinator receives it.
struct Answer {
    result: TaskResultV3,
    http_requests: u64,
    payload_bytes: u64,
    endpoint: Option<String>,
    metrics: Option<String>,
}

fn counter(metrics: &Option<String>, name: &str) -> u64 {
    metrics
        .as_deref()
        .and_then(|m| serde_json::from_str::<serde_json::Value>(m).ok())
        .and_then(|m| m.get(name).and_then(serde_json::Value::as_u64))
        .unwrap_or(0)
}

/// Faults applied to one task.
#[derive(Default, Clone, Copy)]
struct TaskFaults {
    copies: usize,
    deliveries: usize,
    lose_first: bool,
    kill_first: bool,
    /// The second copy runs on the other placement.
    cross: bool,
}

#[derive(Default)]
struct TaskReport {
    attempts: u64,
    invocations: u64,
    refused: u64,
    dropped: u64,
    redelivered: u64,
    failed: u64,
    http_resends: u64,
    payload_bytes: u64,
    max_result_bytes: u64,
    peak_sink_bytes: u64,
    max_part_bytes: u64,
    peak_task_buffered: u64,
    fence: u64,
    metrics: Option<String>,
    endpoint: Option<String>,
    endpoints: BTreeMap<String, u64>,
}

impl TaskReport {
    fn note(&mut self, answer: &Answer) {
        self.invocations += 1;
        self.http_resends += answer.http_requests.saturating_sub(1);
        self.payload_bytes += answer.payload_bytes;
        self.max_result_bytes = self.max_result_bytes.max(answer.payload_bytes);
        let m = &answer.metrics;
        self.peak_sink_bytes = self.peak_sink_bytes.max(counter(m, "peak_sink_bytes"));
        self.max_part_bytes = self.max_part_bytes.max(counter(m, "max_part_bytes"));
        self.peak_task_buffered = self
            .peak_task_buffered
            .max(counter(m, "peak_buffered_bytes"));
        if let (Some(url), Ok(_)) = (&answer.endpoint, &answer.result.outcome) {
            *self.endpoints.entry(url.clone()).or_default() += 1;
        }
    }
}

fn add(stage: &mut StageSummary, report: &TaskReport) {
    stage.attempts += report.attempts;
    stage.retries += report.attempts.saturating_sub(1);
    stage.invocations += report.invocations;
    stage.refused += report.refused;
    stage.dropped += report.dropped;
    stage.redelivered += report.redelivered;
    stage.failed += report.failed;
    stage.http_resends += report.http_resends;
    stage.coordinator_payload_bytes += report.payload_bytes;
    stage.max_result_bytes = stage.max_result_bytes.max(report.max_result_bytes);
    stage.peak_sink_bytes = stage.peak_sink_bytes.max(report.peak_sink_bytes);
    stage.max_part_bytes = stage.max_part_bytes.max(report.max_part_bytes);
    stage.peak_task_buffered = stage.peak_task_buffered.max(report.peak_task_buffered);
}

/// Client errors worth a new attempt: no complete answer, the call deadline, or a 503 that says
/// the executor was busy or its lease ran out. Structured 503s for configuration do not change
/// at a new fence.
fn transient(e: &axon_leaf_client::ClientError) -> bool {
    use axon_leaf_client::ClientError;
    match e {
        ClientError::Transport(_) | ClientError::Deadline => true,
        ClientError::Http { status: 503, code } => {
            matches!(code.as_str(), "busy" | "lease_expired")
        }
        _ => false,
    }
}

pub(crate) struct Run<'a> {
    execution_id: &'a str,
    plan_digest: &'a str,
    options: &'a JoinOptions,
    stages: &'a Stages<'a>,
    output: &'a dyn CommitStore,
    authorized: &'a OutputRootV3,
    left_reader: &'a ObjectStoreRangeReader,
    right_reader: &'a ObjectStoreRangeReader,
    deadline_at_ms: u64,
}

impl Run<'_> {
    /// A task's placement: as planned, unless the test-only override sends every `n`-th task
    /// (1-based, in plan order) to the native pool.
    fn placement(&self, planned: Placement, index: usize) -> Placement {
        match self.options.native_every {
            Some(n) if n > 0 && (index + 1).is_multiple_of(n) => Placement::Native,
            _ => planned,
        }
    }

    fn reader(&self, side: JoinSideV3) -> &ObjectStoreRangeReader {
        match side {
            JoinSideV3::Left => self.left_reader,
            JoinSideV3::Right => self.right_reader,
        }
    }

    /// Dispatches one invocation. `side` names the table a task reads: an exchange's scan, or a
    /// broadcast join's fused probe scan (`None` for a hash join, which reads sealed inputs
    /// only).
    async fn dispatch(
        &self,
        envelope: TaskEnvelopeV3,
        placement: Placement,
        side: Option<JoinSideV3>,
        kill: bool,
    ) -> Result<Answer, JoinRunError> {
        match &self.options.executor {
            Executor::InProcess => {
                let (result, metrics) = match (&envelope.task, side) {
                    (TaskKindV3::ScanToObjects { .. }, Some(side)) => {
                        let outcome = axon_scan_leaf::execute_scan_to_objects(
                            &envelope,
                            self.reader(side),
                            self.output,
                            self.authorized,
                            &EpochClock,
                            axon_scan_leaf::ExportOptions::default(),
                        )
                        .await
                        .map_err(|e| JoinRunError::Execution(e.to_string()))?;
                        (outcome.result, outcome.metrics.header_json(&[]))
                    }
                    _ => {
                        let table = side.map(|s| self.reader(s) as &dyn RangeReader);
                        let outcome = axon_join_task::execute_join_task(
                            &envelope,
                            table,
                            self.output,
                            self.authorized,
                            &EpochClock,
                            axon_join_task::JoinOptions {
                                fault: kill.then_some(JoinFault::KillAfterOutputParts(1)),
                                ..axon_join_task::JoinOptions::default()
                            },
                        )
                        .await
                        .map_err(|e| JoinRunError::Execution(e.to_string()))?;
                        (outcome.result, outcome.metrics.header_json())
                    }
                };
                let payload = serde_json::to_vec(&result)
                    .map_err(|e| JoinRunError::Execution(e.to_string()))?;
                Ok(Answer {
                    result,
                    http_requests: 0,
                    payload_bytes: payload.len() as u64,
                    endpoint: None,
                    metrics: Some(metrics),
                })
            }
            Executor::Http {
                leaf_pool,
                native_pool,
            } => {
                if kill {
                    return Err(JoinRunError::HttpKill);
                }
                let pool = match placement {
                    Placement::Leaf => leaf_pool,
                    Placement::Native => native_pool
                        .as_ref()
                        .ok_or(JoinRunError::MissingNativePool)?,
                };
                let _slot = pool.acquire_call_slot().await;
                let (response, dispatches) = pool.execute_v3(&envelope).await?;
                Ok(Answer {
                    http_requests: dispatches.len() as u64,
                    metrics: response.export_metrics,
                    result: response.result,
                    payload_bytes: response.response_bytes as u64,
                    endpoint: Some(response.endpoint),
                })
            }
        }
    }

    /// Drives one task of `stage_id` to exactly one accepted invocation: grant a fence (only
    /// after the execution is confirmed owned), build the envelope, dispatch `faults.copies`
    /// invocations, offer each receipt, retry retryable failures at a new fence.
    async fn drive(
        &self,
        stage_id: &str,
        task_id: &str,
        placement: Placement,
        side: Option<JoinSideV3>,
        faults: TaskFaults,
        envelope: impl Fn(u64, &str) -> Result<TaskEnvelopeV3, JoinRunError>,
    ) -> Result<TaskReport, JoinRunError> {
        let mut report = TaskReport::default();
        let mut last_error = None;
        for attempt in 0..=self.options.max_retries {
            let Some(fence) = self
                .stages
                .begin(self.execution_id, stage_id, task_id)
                .await
                .map_err(JoinRunError::Commit)?
            else {
                return Ok(report);
            };
            report.attempts += 1;
            let base = envelope(fence, &format!("f{fence}-i1"))?;
            let kill = attempt == 0 && faults.kill_first;
            let answers = futures::future::join_all((1..=faults.copies.max(1)).map(|i| {
                let mut copy = base.clone();
                copy.identity.invocation_id = format!("f{fence}-i{i}");
                let placement = match (faults.cross && i == 2, placement) {
                    (false, placement) => placement,
                    (true, Placement::Leaf) => Placement::Native,
                    (true, Placement::Native) => Placement::Leaf,
                };
                self.dispatch(copy, placement, side, kill)
            }))
            .await;
            let mut won = false;
            for answer in answers {
                let answer = match answer {
                    Ok(answer) => answer,
                    Err(JoinRunError::Http(e)) if transient(&e) => {
                        report.failed += 1;
                        last_error = Some(e.to_string());
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                report.note(&answer);
                if attempt == 0 && faults.lose_first {
                    report.dropped += 1;
                    last_error = Some("answer dropped by fault injection".into());
                    continue;
                }
                match &answer.result.outcome {
                    Ok(TaskOutputV3::ObjectsWritten { receipt }) => {
                        let identity = &answer.result.identity;
                        for _ in 0..faults.deliveries.max(1) {
                            match self
                                .stages
                                .offer(identity, receipt)
                                .await
                                .map_err(JoinRunError::Commit)?
                            {
                                Offer::Accepted { newly, .. } => {
                                    if newly {
                                        report.fence = identity.fence;
                                        report.metrics = answer.metrics.clone();
                                        report.endpoint = answer.endpoint.clone();
                                    } else {
                                        report.redelivered += 1;
                                    }
                                    won = true;
                                }
                                Offer::Lost(_) => report.refused += 1,
                            }
                        }
                    }
                    Err(e) if matches!(e.kind, LeafErrorKindV1::Io | LeafErrorKindV1::Internal) => {
                        report.failed += 1;
                        last_error = Some(format!("{:?}: {}", e.kind, e.message));
                    }
                    Err(e) => {
                        return Err(JoinRunError::Task {
                            stage: stage_id.into(),
                            task_id: task_id.into(),
                            kind: e.kind.clone(),
                            message: e.message.clone(),
                        })
                    }
                }
            }
            if won {
                return Ok(report);
            }
        }
        Err(JoinRunError::Execution(format!(
            "{stage_id} task {task_id} has no accepted receipt after {} attempts: {}",
            report.attempts,
            last_error.unwrap_or_default()
        )))
    }

    /// The faults of one exchange task (`faults` by scan task id).
    fn exchange_faults(faults: &ExchangeFaults, task_id: &str) -> TaskFaults {
        let cross = faults.cross_placement_invocation.contains(task_id);
        TaskFaults {
            copies: if cross || faults.duplicate_invocation.contains(task_id) {
                2
            } else {
                1
            },
            deliveries: if faults.duplicate_delivery.contains(task_id) {
                2
            } else {
                1
            },
            lose_first: faults.lose_first_answer.contains(task_id),
            kill_first: false,
            cross,
        }
    }

    /// The faults of one join-stage task: by its partition (`None` on the broadcast route) or
    /// by its task id.
    fn join_faults(&self, partition: Option<u32>, task_id: &str) -> TaskFaults {
        let f = &self.options.faults;
        let by = |set: &BTreeSet<u32>| partition.is_some_and(|p| set.contains(&p));
        TaskFaults {
            copies: if by(&f.duplicate_join_invocation) {
                2
            } else {
                1
            },
            deliveries: if by(&f.duplicate_join_delivery) { 2 } else { 1 },
            lose_first: by(&f.lose_first_join_answer) || f.lose_first_task_answer.contains(task_id),
            kill_first: by(&f.kill_join) || f.kill_task.contains(task_id),
            cross: false,
        }
    }

    async fn exchange_task(
        &self,
        plan: &JoinPlan,
        side: JoinSideV3,
        index: usize,
    ) -> Result<(JoinSideV3, TaskReport), JoinRunError> {
        let stage = plan.stage(side);
        let task = &stage.tasks[index];
        let task_id = task.task_id().to_string();
        let f = match side {
            JoinSideV3::Left => &self.options.faults.left,
            JoinSideV3::Right => &self.options.faults.right,
        };
        let placement = self.placement(task.placement, index);
        // The envelope is the plan's, unchanged: its buffer is fixed by placement at planning,
        // so every attempt (on any executor) writes the same bytes.
        let report = self
            .drive(
                &stage.stage_id,
                &task_id,
                placement,
                Some(side),
                Self::exchange_faults(f, &task_id),
                |fence, invocation| {
                    plan.exchange_envelope(side, index, fence, invocation, self.deadline_at_ms)
                        .map_err(|e| JoinRunError::Invalid(e.to_string()))
                },
            )
            .await?;
        Ok((side, report))
    }

    /// One task of the hash route's join stage: a partition's `HashJoin`, or one of its probe
    /// split sub-tasks.
    async fn join_unit(
        &self,
        plan: &JoinPlan,
        index: usize,
        unit: &JoinUnit,
        left_seal: &ObjectRefV3,
        right_seal: &ObjectRefV3,
    ) -> Result<(usize, TaskReport), JoinRunError> {
        let report = self
            .drive(
                &plan.join_stage_id,
                &unit.task_id,
                Placement::Native,
                None,
                self.join_faults(Some(unit.partition), &unit.task_id),
                |fence, invocation| {
                    plan.unit_envelope(
                        unit,
                        fence,
                        invocation,
                        self.deadline_at_ms,
                        left_seal,
                        right_seal,
                    )
                    .map_err(|e| JoinRunError::Invalid(e.to_string()))
                },
            )
            .await?;
        Ok((index, report))
    }

    /// Completes a known-empty task (an exchange or broadcast build whose snapshot selects no
    /// files, or the broadcast join stage of an empty probe side) with an empty receipt written
    /// and accepted by the coordinator.
    async fn empty_task(
        &self,
        stage_id: &str,
        empty: &EmptyExportTask,
    ) -> Result<(), JoinRunError> {
        let Some(fence) = self
            .stages
            .begin(self.execution_id, stage_id, &empty.task_id)
            .await
            .map_err(JoinRunError::Commit)?
        else {
            return Ok(());
        };
        let identity = TaskIdentityV3 {
            execution_id: self.execution_id.into(),
            plan_digest: self.plan_digest.into(),
            stage_id: stage_id.into(),
            task_id: empty.task_id.clone(),
            fence,
            invocation_id: format!("f{fence}-i1"),
        };
        let receipt = self
            .stages
            .write_empty_receipt(self.output, identity.clone(), &empty.sink, self.authorized)
            .await
            .map_err(JoinRunError::Commit)?;
        match self
            .stages
            .offer(&identity, &receipt)
            .await
            .map_err(JoinRunError::Commit)?
        {
            Offer::Accepted { .. } => Ok(()),
            Offer::Lost(_) => Err(JoinRunError::Commit(
                "the empty task's receipt was not accepted".into(),
            )),
        }
    }

    /// Fault injection: replaces the first part of a sealed stage (`partitions` partitions,
    /// under `output_root`) with a copy that differs in one byte (the manifest's size and
    /// SHA-256 are unchanged, so every reader must refuse it).
    async fn corrupt_first_part(
        &self,
        output_root: &str,
        (stage_id, fingerprint): (&str, &str),
        partitions: u32,
        seal: &ObjectRefV3,
    ) -> Result<(), JoinRunError> {
        let root =
            OutputRootV3::parse(output_root).map_err(|e| JoinRunError::Execution(e.to_string()))?;
        let mut input = None;
        for partition in 0..partitions {
            let reference = axon_scan_task::v3::SealedInputRefV3 {
                port: 0,
                input_root: output_root.into(),
                stage_id: stage_id.into(),
                partition,
                schema_fingerprint: fingerprint.into(),
                seal: seal.clone(),
            };
            let sealed = axon_object_commit::SealedInput::open(
                self.output,
                &reference,
                self.execution_id,
                self.plan_digest,
                &root,
            )
            .await
            .map_err(|e| JoinRunError::Execution(e.to_string()))?;
            let mut cursor = sealed.parts();
            if let Some(part) = cursor
                .next()
                .await
                .map_err(|e| JoinRunError::Execution(e.to_string()))?
            {
                input = Some(part.entry().key.clone());
                break;
            }
        }
        let key = input.ok_or_else(|| {
            JoinRunError::Execution(format!("the {stage_id} stage has no part to corrupt"))
        })?;
        self.flip_byte(&key).await
    }

    /// Fault injection: replaces the sealed stage's first winner's receipt with a copy that
    /// differs in one byte (the seal's size and SHA-256 for it are unchanged).
    async fn corrupt_first_receipt(&self, seal: &ObjectRefV3) -> Result<(), JoinRunError> {
        let stored = self
            .output
            .get(&seal.key, seal.bytes)
            .await
            .map_err(|e| JoinRunError::Execution(e.to_string()))?
            .ok_or_else(|| JoinRunError::Execution(format!("{} is missing", seal.key)))?;
        let text = std::str::from_utf8(&stored.bytes)
            .map_err(|e| JoinRunError::Execution(e.to_string()))?;
        let sealed = axon_scan_task::v3::StageSealV3::from_json(text)
            .map_err(|e| JoinRunError::Execution(e.to_string()))?;
        let winner = sealed
            .winners
            .first()
            .ok_or_else(|| JoinRunError::Execution("the stage has no winner".into()))?;
        self.flip_byte(&winner.receipt.receipt.key).await
    }

    /// Replaces object `key` with a copy that differs in its middle byte.
    async fn flip_byte(&self, key: &str) -> Result<(), JoinRunError> {
        self.rewrite(key, |bytes| {
            let middle = bytes.len() / 2;
            bytes[middle] ^= 0x5a;
        })
        .await
    }

    /// Replaces object `key` with its bytes changed by `change`.
    async fn rewrite(
        &self,
        key: &str,
        change: impl FnOnce(&mut Vec<u8>),
    ) -> Result<(), JoinRunError> {
        let key = key.to_string();
        let stored = self
            .output
            .get(&key, 1 << 30)
            .await
            .map_err(|e| JoinRunError::Execution(e.to_string()))?
            .ok_or_else(|| JoinRunError::Execution(format!("{key} is missing")))?;
        let mut bytes = stored.bytes.to_vec();
        change(&mut bytes);
        self.output
            .delete(&key)
            .await
            .map_err(|e| JoinRunError::Execution(e.to_string()))?;
        self.output
            .put_if_absent(&key, Bytes::from(bytes))
            .await
            .map_err(|e| JoinRunError::Execution(e.to_string()))?;
        Ok(())
    }

    /// Registers a stage of this run's execution.
    async fn register(&self, plan: &StagePlanV3) -> Result<(), JoinRunError> {
        self.stages
            .register(plan)
            .await
            .map_err(JoinRunError::Commit)
    }

    /// Seals a stage and reads its totals back (verified) into `summary`.
    async fn seal_into(
        &self,
        stage_id: &str,
        summary: &mut StageSummary,
    ) -> Result<ObjectRefV3, JoinRunError> {
        let seal = self
            .stages
            .seal(self.execution_id, stage_id)
            .await
            .map_err(JoinRunError::Commit)?;
        if self.options.faults.corrupt_seal.as_deref() == Some(stage_id) {
            self.flip_byte(&seal.key).await?;
        }
        if self.options.faults.append_to_seal.as_deref() == Some(stage_id) {
            self.rewrite(&seal.key, |bytes| bytes.push(b'\n')).await?;
        }
        // The seal's first read after it is persisted keeps the failure's kind: a seal that
        // fails its checksum is a typed `Corrupt`, as a consumer's read of it would be.
        let (totals, winners) = self
            .stages
            .sealed_totals_typed(self.output, &seal)
            .await
            .map_err(|e| JoinRunError::Task {
                stage: stage_id.into(),
                task_id: "*".into(),
                kind: e.kind,
                message: e.message,
            })?;
        summary.accepted = winners;
        summary.parts = totals.parts;
        summary.rows = totals.rows;
        summary.bytes = totals.bytes;
        Ok(seal)
    }

    /// The hash route: both exchanges, their histogram and the skew layout, then the joins.
    /// Returns the exchanges' seals and the join stage's.
    async fn hash_route(
        &self,
        plan: &JoinPlan,
        summary: &mut JoinSummary,
    ) -> Result<(Vec<(String, ObjectRefV3)>, ObjectRefV3), JoinRunError> {
        let options = self.options;
        // The exchanges are registered now; the join stage once its layout is known (the skew
        // controls split hot partitions from the sealed exchanges' histogram).
        for side in [JoinSideV3::Left, JoinSideV3::Right] {
            self.register(&plan.exchange_stage_plan(side)).await?;
        }
        // Stage 1: both exchanges, tasks of both inputs in flight together.
        let stage_started = Instant::now();
        for side in [JoinSideV3::Left, JoinSideV3::Right] {
            let stage = plan.stage(side);
            if let Some(empty) = &stage.empty {
                self.empty_task(&stage.stage_id, empty).await?;
            }
        }
        let tasks: Vec<(JoinSideV3, usize)> = [JoinSideV3::Left, JoinSideV3::Right]
            .into_iter()
            .flat_map(|side| (0..plan.stage(side).tasks.len()).map(move |i| (side, i)))
            .collect();
        let mut reports = stream::iter(tasks)
            .map(|(side, index)| self.exchange_task(plan, side, index))
            .buffer_unordered(options.max_concurrency);
        while let Some(report) = reports.next().await {
            let (side, report) = report?;
            let stage = match side {
                JoinSideV3::Left => &mut summary.left,
                JoinSideV3::Right => &mut summary.right,
            };
            add(stage, &report);
            for (url, n) in report.endpoints {
                *summary.endpoints.entry(url).or_default() += n;
            }
        }
        drop(reports);
        let left_seal = self
            .seal_into(&plan.left.stage_id, &mut summary.left)
            .await?;
        let right_seal = self
            .seal_into(&plan.right.stage_id, &mut summary.right)
            .await?;
        let exchange_wall = stage_started.elapsed();
        summary.left.wall = exchange_wall;
        summary.right.wall = exchange_wall;
        if options.faults.corrupt_left_receipt {
            self.corrupt_first_receipt(&left_seal).await?;
        }
        if options.faults.corrupt_left_part {
            self.corrupt_first_part(
                &plan.output_root,
                (&plan.left.stage_id, &plan.left.fingerprint),
                plan.num_partitions,
                &left_seal,
            )
            .await?;
        }
        // Admission: a build stage over P x max_build_bytes has a partition over the budget.
        let build = match plan.spec.build_side {
            JoinSideV3::Left => &summary.left,
            JoinSideV3::Right => &summary.right,
        };
        let budget =
            u64::from(plan.num_partitions).saturating_mul(plan.join_limits.max_build_bytes);
        if build.bytes > budget {
            return Err(JoinRunError::Task {
                stage: plan.join_stage_id.clone(),
                task_id: "*".into(),
                kind: LeafErrorKindV1::LimitExceeded,
                message: format!(
                    "declined at admission: the sealed build side holds {} bytes, over {} \
                     partitions x max_build_bytes {} (raise the partition count)",
                    build.bytes, plan.num_partitions, plan.join_limits.max_build_bytes
                ),
            });
        }
        // Skew controls: the sealed exchanges' per-partition histogram (manifests only, every
        // document reserved before it is read), before any join starts.
        let (left_loads, right_loads) = (
            skew::histogram(self, plan, JoinSideV3::Left, &left_seal).await?,
            skew::histogram(self, plan, JoinSideV3::Right, &right_seal).await?,
        );
        let (build_loads, probe_loads) = match plan.spec.build_side {
            JoinSideV3::Left => (left_loads, right_loads),
            JoinSideV3::Right => (right_loads, left_loads),
        };
        let layout = match plan.skew_layout(&build_loads, &probe_loads) {
            Ok(layout) => layout,
            Err(hot) => {
                let first = &hot[0];
                return Err(JoinRunError::Task {
                    stage: plan.join_stage_id.clone(),
                    task_id: plan.joins[first.partition as usize].task_id.clone(),
                    kind: LeafErrorKindV1::LimitExceeded,
                    message: format!(
                        "declined before any join started: the build side of partition {} \
                         holds {} bytes, over max_build_bytes {} ({} hot partition(s): {:?}). \
                         More partitions spread colliding keys, not one hot key; a hot key's \
                         build rows must fit one join (salting is out of scope)",
                        first.partition,
                        first.bytes,
                        first.max_build_bytes,
                        hot.len(),
                        hot.iter().map(|h| h.partition).collect::<Vec<_>>()
                    ),
                });
            }
        };
        summary.build_loads = build_loads;
        summary.probe_loads = probe_loads;
        summary.hot_probe = layout.hot_probe.clone();
        summary.probe_splits = layout.splits.clone();
        summary.join_stage.tasks = layout.units.len() as u64;
        summary.join_stage.placement.native = layout.units.len() as u64;
        self.register(&plan.join_stage_plan_for(&layout.units))
            .await?;
        // Stage 2: one join per partition (a hot partition's probe split into sub-tasks), from
        // the sealed inputs only.
        let stage_started = Instant::now();
        let mut joins = vec![JoinTaskSummary::default(); layout.units.len()];
        let mut reports = stream::iter(layout.units.iter().enumerate())
            .map(|(index, unit)| self.join_unit(plan, index, unit, &left_seal, &right_seal))
            .buffer_unordered(options.join_concurrency);
        while let Some(report) = reports.next().await {
            let (index, report) = report?;
            add(&mut summary.join_stage, &report);
            let unit = &layout.units[index];
            joins[index] = JoinTaskSummary {
                partition: unit.partition,
                task_id: unit.task_id.clone(),
                split: unit.split,
                attempts: report.attempts,
                fence: report.fence,
                metrics: report
                    .metrics
                    .as_deref()
                    .and_then(JoinMetrics::from_header_json)
                    .unwrap_or_default(),
                endpoint: report.endpoint,
            };
        }
        drop(reports);
        // The join stage's totals are the frozen winners', read back from the verified seal
        // **before** publication, so nothing after a successful publish can fail.
        let seal = self
            .seal_into(&plan.join_stage_id, &mut summary.join_stage)
            .await?;
        summary.join_stage.wall = stage_started.elapsed();
        summary.joins = joins;
        Ok((
            vec![
                (plan.left.stage_id.clone(), left_seal),
                (plan.right.stage_id.clone(), right_seal),
            ],
            seal,
        ))
    }
}

fn reader_for(
    store: Arc<dyn ObjectStore>,
    table_root: &str,
) -> Result<ObjectStoreRangeReader, JoinRunError> {
    let mut url = delta_kernel::try_parse_uri(table_root)
        .map_err(|e| JoinRunError::Invalid(e.to_string()))?;
    url.set_path("/");
    url.set_query(None);
    url.set_fragment(None);
    Ok(ObjectStoreRangeReader::new(store, url.as_str()))
}

/// Plans and runs an inner equijoin of `left` and `right` over object storage on the route the
/// planner chooses ([`plan_equijoin`]; `spec.route` forces one): the hash route's three stages
/// (see the module docs) or the broadcast route's two ([`broadcast`]). Commits through
/// `output`, whose keys address `authorized` (which must contain `spec.output_root`).
pub async fn run_join(
    left: JoinInput,
    right: JoinInput,
    spec: JoinSpec,
    options: JoinOptions,
    output: Arc<dyn CommitStore>,
    authorized: OutputRootV3,
) -> Result<(SealedJoin, JoinSummary), JoinRunError> {
    let started = Instant::now();
    if options.max_concurrency == 0 || options.join_concurrency == 0 {
        return Err(JoinRunError::Invalid(
            "max_concurrency and join_concurrency must be positive".into(),
        ));
    }
    if matches!(options.executor, Executor::Http { .. })
        && (!options.faults.kill_join.is_empty() || !options.faults.kill_task.is_empty())
    {
        return Err(JoinRunError::HttpKill);
    }
    let coordinator = |input: &JoinInput| {
        let engine = Arc::new(DefaultEngineBuilder::new(input.store.clone()).build());
        ScanCoordinator::new(&input.table_uri, engine, input.store.clone())
    };
    let (left_coordinator, right_coordinator) = (coordinator(&left), coordinator(&right));
    let planned = plan_equijoin(
        (&left_coordinator, left.request.clone()),
        (&right_coordinator, right.request.clone()),
        spec,
    )
    .await
    .map_err(JoinRunError::Plan)?;
    // The deadline: the caller's absolute instant, or one derived from `deadline_ms`.
    crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(JoinRunError::Invalid)?;
    let mut routed = planned.plan;
    let (execution_id, output_root, left_root, right_root) = match &routed {
        RoutedPlan::Hash(plan) => (
            plan.execution_id.clone(),
            plan.output_root.clone(),
            plan.left.table_root.clone(),
            plan.right.table_root.clone(),
        ),
        RoutedPlan::Broadcast(plan) => {
            let (build, probe) = (plan.build.table_root.clone(), plan.probe_table_root.clone());
            let (left_root, right_root) = match plan.build_side() {
                JoinSideV3::Left => (build, probe),
                JoinSideV3::Right => (probe, build),
            };
            (
                plan.execution_id.clone(),
                plan.output_root.clone(),
                left_root,
                right_root,
            )
        }
    };
    let root = OutputRootV3::parse(&output_root)
        .map_err(|e| JoinRunError::Invalid(format!("output root: {e}")))?;
    // Before anything is registered: every sink root is authorized, has no reserved segment
    // below the authorized root and shares no objects with either table.
    let sinks: Vec<&SinkSpecV3> = match &routed {
        RoutedPlan::Hash(plan) => [JoinSideV3::Left, JoinSideV3::Right]
            .into_iter()
            .flat_map(|side| {
                let stage = plan.stage(side);
                stage
                    .tasks
                    .iter()
                    .map(|t| &t.sink)
                    .chain(stage.empty.iter().map(|e| &e.sink))
            })
            .chain(plan.joins.iter().map(|j| &j.sink))
            .collect(),
        RoutedPlan::Broadcast(plan) => plan
            .build
            .tasks
            .iter()
            .map(|t| &t.sink)
            .chain(plan.build.empty.iter().map(|e| &e.sink))
            .chain(std::iter::once(&plan.join_sink))
            .collect(),
    };
    for sink in sinks {
        for table_root in [&left_root, &right_root] {
            axon_scan_leaf::export::check_sink_root(sink, &authorized, table_root)
                .map_err(|e| JoinRunError::Invalid(e.to_string()))?;
        }
    }
    // Joins are native: an HTTP run always needs the native pool.
    if let Executor::Http {
        native_pool: None, ..
    } = &options.executor
    {
        return Err(JoinRunError::MissingNativePool);
    }
    let left_reader = reader_for(left.store.clone(), &left_root)?;
    let right_reader = reader_for(right.store.clone(), &right_root)?;
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = axon_scan_leaf::export::ExchangePartInspector;
    let stages = Stages::new(output.as_ref(), root, &clock, &inspector, options.lease_ms);
    // The run commits under its own digest (the plan's, bound to this run's owner token), as an
    // export does: the execution record it creates is provably this run's, so only this run
    // grants fences, cancels or publishes; every stage plan, envelope and seal carries it.
    let first_stage = match &mut routed {
        RoutedPlan::Hash(plan) => {
            plan.plan_digest = stages.run_digest(&plan.plan_digest);
            plan.exchange_stage_plan(JoinSideV3::Left)
        }
        RoutedPlan::Broadcast(plan) => {
            plan.plan_digest = stages.run_digest(&plan.plan_digest);
            plan.build_stage_plan()
        }
    };
    let plan_digest = first_stage.plan_digest.clone();
    // The caller's absolute instant unchanged (the front door's, fixed at admission), else
    // now + `deadline_ms`.
    let deadline_at_ms = crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(JoinRunError::Invalid)?;
    let run = Run {
        execution_id: &execution_id,
        plan_digest: &plan_digest,
        options: &options,
        stages: &stages,
        output: output.as_ref(),
        authorized: &authorized,
        left_reader: &left_reader,
        right_reader: &right_reader,
        deadline_at_ms,
    };
    let mut summary = JoinSummary {
        route: Some(planned.choice.route),
        choice: Some(planned.choice.clone()),
        ..JoinSummary::default()
    };
    match &routed {
        RoutedPlan::Hash(plan) => {
            summary.build_side = Some(plan.spec.build_side);
            for side in [JoinSideV3::Left, JoinSideV3::Right] {
                let stage = plan.stage(side);
                let mut placement = PlacementCounts::default();
                for (index, task) in stage.tasks.iter().enumerate() {
                    match run.placement(task.placement, index) {
                        Placement::Leaf => placement.leaf += 1,
                        Placement::Native => placement.native += 1,
                    }
                }
                let s = match side {
                    JoinSideV3::Left => &mut summary.left,
                    JoinSideV3::Right => &mut summary.right,
                };
                s.tasks = (stage.tasks.len() + usize::from(stage.empty.is_some())) as u64;
                s.placement = placement;
            }
            summary.join_stage.tasks = plan.joins.len() as u64;
            summary.join_stage.placement.native = plan.joins.len() as u64;
        }
        RoutedPlan::Broadcast(plan) => {
            summary.build_side = Some(plan.build_side());
            let mut placement = PlacementCounts::default();
            for (index, task) in plan.build.tasks.iter().enumerate() {
                match run.placement(task.placement, index) {
                    Placement::Leaf => placement.leaf += 1,
                    Placement::Native => placement.native += 1,
                }
            }
            summary.broadcast_stage.tasks =
                (plan.build.tasks.len() + usize::from(plan.build.empty.is_some())) as u64;
            summary.broadcast_stage.placement = placement;
            let joins = plan.join_task_ids().len() as u64;
            summary.join_stage.tasks = joins;
            summary.join_stage.placement.native = joins;
        }
    }
    // The execution is this run's only if its record carries this run's digest: any other record
    // under the id (another caller's, even of the identical plan and deadline) is a conflict,
    // returned without touching it, so only the creating run grants fences or cancels.
    stages
        .start_owned(&first_stage, deadline_at_ms)
        .await
        .map_err(JoinRunError::from_commit)?;
    let outcome = crate::control::guard(&options.control, deadline_at_ms, async {
        match &routed {
            RoutedPlan::Hash(plan) => run.hash_route(plan, &mut summary).await,
            RoutedPlan::Broadcast(plan) => run.broadcast_route(plan, &mut summary).await,
        }
    })
    .await;
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(interrupt) => {
            // Interrupted (a cancellation or the deadline): close the execution through the
            // adapter so nothing of it can be published. The terminal state is claimed only once
            // the closure (or the record) confirms it.
            // The terminal state the durable record establishes (not the interrupt's own
            // view); `CloseFailed` only when no closure is established.
            return Err(
                match stages
                    .close_interrupted(&execution_id, &interrupt, deadline_at_ms)
                    .await
                {
                    Ok(closed) => closed.into(),
                    Err(reason) => JoinRunError::CloseFailed(format!("{interrupt}: {reason}")),
                },
            );
        }
    };
    // A cancellation that arrived after sealing, or a refusal of the publication gate (the
    // front door's durable STOP read), still wins over publication.
    let outcome = match outcome {
        Ok(sealed) => match options.control.admit_publication().await {
            Ok(()) => Ok(sealed),
            Err(reason) => Err(JoinRunError::Cancelled(reason)),
        },
        failed => failed,
    };
    let (inputs, seal) = match outcome {
        Ok(seals) => seals,
        Err(e) => {
            // This run created the execution and nothing of it was published: cancel it so
            // nothing of it can become visible.
            let reason = match &e {
                JoinRunError::Cancelled(reason) => reason.clone(),
                _ => format!("join failed: {e}"),
            };
            let closed = stages
                .cancel_confirmed(&execution_id, &reason, deadline_at_ms)
                .await;
            // A cancellation is reported as the durable record establishes it: `Cancelled`
            // (with its own reason), the deadline's `DeadlineExceeded` if that closed it first,
            // or `CloseFailed` when no closure is established.
            return Err(match (e, closed) {
                (_, Ok(crate::control::Interrupt::Cancelled(durable))) if durable != reason => {
                    JoinRunError::Cancelled(durable)
                }
                (JoinRunError::Cancelled(_), Ok(closed)) => closed.into(),
                (JoinRunError::Cancelled(reason), Err(why)) => {
                    JoinRunError::CloseFailed(format!("cancelled ({reason}): {why}"))
                }
                (e, _) => e,
            });
        }
    };
    let sealed = match &routed {
        RoutedPlan::Hash(plan) => SealedJoin {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            output_root: plan.output_root.clone(),
            route: JoinRoute::Hash,
            inputs,
            join_stage_id: plan.join_stage_id.clone(),
            spec: plan.spec.clone(),
            output_fingerprint: plan.output_fingerprint.clone(),
            num_partitions: plan.num_partitions,
            partitioning: plan.output_partitioning.clone(),
            seal,
        },
        RoutedPlan::Broadcast(plan) => SealedJoin {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            output_root: plan.output_root.clone(),
            route: JoinRoute::Broadcast,
            inputs,
            join_stage_id: plan.join_stage_id.clone(),
            spec: plan.spec.clone(),
            output_fingerprint: plan.output_fingerprint.clone(),
            num_partitions: 1,
            partitioning: plan.output_partitioning.clone(),
            seal,
        },
    };
    // Publication settles its own outcome, as an export's does: a failed or unacknowledged
    // publish is reconciled against the record (this seal published is success; any other
    // terminal state is a definitive failure, with no cancellation attempt), and only while the
    // record reads `Running` or cannot be read is it settled by cancelling; if neither outcome
    // can be established it is `OutcomeUnknown`. Nothing after it cancels.
    match stages
        .publish(&execution_id, &sealed.join_stage_id, &sealed.seal)
        .await
    {
        Ok(()) => {}
        Err(ExportError::OutcomeUnknown(reason)) => {
            return Err(JoinRunError::OutcomeUnknown {
                sealed: Box::new(sealed),
                reason,
            })
        }
        Err(e) => return Err(JoinRunError::from_commit(e)),
    }
    summary.wall = started.elapsed();
    Ok((sealed, summary))
}

/// Why [`read_join`] refused a published join.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadJoinError {
    /// The caller's join spec derives another output fingerprint than the one the reference
    /// records: the reference does not describe this join's result.
    #[error(
        "the join spec derives output fingerprint {computed}, the sealed reference records \
         {sealed}"
    )]
    FingerprintMismatch { computed: String, sealed: String },
    /// The spec has no valid output schema.
    #[error("invalid join spec: {0}")]
    InvalidSpec(String),
    /// The execution record, seal, a receipt, page or part failed verification or could not be
    /// read or decoded.
    #[error("{0}")]
    Read(String),
}

/// One verified result part: the join task that wrote it, its output partition and rows.
#[derive(Debug, Clone)]
pub struct JoinedPart {
    pub task_id: String,
    pub partition: u32,
    pub batches: Vec<RecordBatch>,
}

/// Reads a published join back through the execution record (it must be `Published` with
/// exactly this join stage and seal), verifying the seal, every receipt, page and part
/// ([`crate::read_export`]: size, SHA-256, derived keys, schema fingerprint, footer rows), and
/// decodes every part. Returns the concatenated rows (the joined schema even when empty), the
/// visited parts in seal order, and the readback totals.
///
/// The output schema and fingerprint are derived from the caller's `sealed.spec` and must be
/// the reference's `output_fingerprint` ([`ReadJoinError::FingerprintMismatch`] otherwise), so
/// the parts are checked against the schema the caller expects, not one the reference claims.
pub async fn read_join(
    store: &dyn CommitStore,
    sealed: &SealedJoin,
    authorized: &OutputRootV3,
) -> Result<(RecordBatch, Vec<JoinedPart>, ReadbackTotals), ReadJoinError> {
    let (schema, computed) = axon_scan_leaf::export::join_output_schema(&sealed.spec)
        .map_err(|e| ReadJoinError::InvalidSpec(e.to_string()))?;
    if computed != sealed.output_fingerprint {
        return Err(ReadJoinError::FingerprintMismatch {
            computed,
            sealed: sealed.output_fingerprint.clone(),
        });
    }
    let export = SealedExport {
        execution_id: sealed.execution_id.clone(),
        plan_digest: sealed.plan_digest.clone(),
        stage_id: sealed.join_stage_id.clone(),
        output_root: sealed.output_root.clone(),
        schema_fingerprint: sealed.output_fingerprint.clone(),
        seal: sealed.seal.clone(),
    };
    let mut parts = Vec::new();
    let totals = crate::read_export(store, &export, authorized, |part| {
        let (_, batches) =
            axon_scan_leaf::export::decode_part(part.bytes, None).map_err(|e| e.to_string())?;
        parts.push(JoinedPart {
            task_id: part.task_id,
            partition: part.entry.partition,
            batches,
        });
        Ok(())
    })
    .await
    .map_err(ReadJoinError::Read)?;
    let batches: Vec<RecordBatch> = parts.iter().flat_map(|p| p.batches.clone()).collect();
    let batch = axon_scan_reducer::concatenate_partitions(schema, &batches)
        .map_err(|e| ReadJoinError::Read(e.to_string()))?;
    Ok((batch, parts, totals))
}
