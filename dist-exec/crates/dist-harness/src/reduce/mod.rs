//! Workload 3 over object storage: remote partitioned reducers (contract version 3).
//!
//! [`run_reduce`] plans a two-stage aggregation ([`ScanCoordinator::plan_reduce`]), starts one
//! execution in the output store and registers both stages before any attempt:
//!
//! 1. **Stage 1 (`partial`).** Every scan task runs as a `ScanToObjects` task with an
//!    aggregate-state sink on its planned placement (in process, or over HTTP to the Worker or
//!    native pool), writing its partial states per hash partition. Each task gets a fence, one
//!    invocation (more under fault injection), and its receipt is offered for acceptance; `Io`,
//!    `Internal` and transient HTTP failures retry at a new fence. The stage is then **sealed**
//!    (not published): its seal names exactly one winner per task.
//! 2. **Stage 2 (`final`).** One `RunPartition` `FinalAggregate` reducer per partition, native
//!    placement only, each reading only its partition of stage 1's seal. A failed or lost
//!    reducer is rerun alone, at a new fence, from the same sealed inputs: stage 1 never runs
//!    again. The stage is sealed and **published** as the execution's result.
//!
//! The coordinator holds receipt references and bounded counters, never rows or states.
//! [`run_reduce`] returns only the sealed reference ([`SealedReduce`]) and a [`ReduceSummary`];
//! [`read_reduce`] reads the published result back, verifying every document and part.
//!
//! Commits go through the export's adapter (`export/commit.rs`), with its semantics: the run
//! commits under its own digest (the plan's bound to a random owner token), so only the run that
//! created the execution record grants fences, cancels or publishes (another run's record is
//! [`ReduceRunError::Conflict`]); publication is settled (reconciled, else cancelled unless
//! terminal) and is [`ReduceRunError::OutcomeUnknown`] only when storage prevents establishing
//! either outcome. Any other failure after this run created the execution cancels it, so a
//! failed run publishes nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use axon_object_commit::CommitStore;
use axon_reduce_task::{ReduceFault, ReduceMetrics};
use axon_scan_coordinator::{Placement, ReducePlan, ReduceSpec, ScanCoordinator, ScanRequest};
use axon_scan_leaf::{EpochClock, ObjectStoreRangeReader};
use axon_scan_task::v3::{
    AggStateSpecV3, ObjectRefV3, OutputRootV3, PartitioningSpecV3, TaskEnvelopeV3, TaskOutputV3,
    TaskResultV3,
};
use axon_scan_task::LeafErrorKindV1;
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::{stream, StreamExt};
use object_store::ObjectStore;

use crate::export::readback::ReadbackTotals;
use crate::export::SealedExport;
use crate::{Executor, PlacementCounts};
// The export's commit adapter (#162): run-owned digest, creator-only start, settled publication.
use crate::export::commit::{Commit as Stages, Offer};
use crate::export::{ExportError, MAX_EXPORT_DEADLINE_MS};

/// Injected faults. Stage 1 by scan task id; stage 2 by partition.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReduceFaults {
    /// Stage 1: dispatch a second invocation of the same attempt concurrently.
    pub duplicate_invocation: BTreeSet<String>,
    /// Stage 1: deliver an accepted result a second time.
    pub duplicate_delivery: BTreeSet<String>,
    /// Stage 1: drop the first attempt's answer (the task reruns at a new fence).
    pub lose_first_answer: BTreeSet<String>,
    /// Stage 2, in process only: kill the partition's first attempt mid-run (after its first
    /// output part, before its receipt). Only that partition reruns, at a new fence.
    pub kill_reducer: BTreeSet<u32>,
    /// Stage 2: drop the partition's first answer (its receipt exists but is never accepted).
    pub lose_first_reducer_answer: BTreeSet<u32>,
    /// Stage 2: dispatch a second invocation of the partition's attempt concurrently.
    pub duplicate_reducer_invocation: BTreeSet<u32>,
    /// Stage 2: deliver the partition's accepted result a second time.
    pub duplicate_reducer_delivery: BTreeSet<u32>,
}

#[derive(Debug, Clone)]
pub struct ReduceOptions {
    pub executor: Executor,
    /// Stage 1 tasks in flight.
    pub max_concurrency: usize,
    /// Stage 2 reducers in flight.
    pub reducer_concurrency: usize,
    /// New attempts (fences) after a retryable failure, per task.
    pub max_retries: u32,
    /// Native stage 1 tasks run with at least this `max_buffered_bytes`.
    pub native_max_buffered_bytes: u64,
    /// The execution deadline, from the start of the run: 1 ms through
    /// [`MAX_EXPORT_DEADLINE_MS`] (seven days), as for an export.
    pub deadline_ms: u64,
    /// The execution's absolute deadline (Unix ms), used unchanged when given (the front door
    /// passes the instant it fixed at admission); `deadline_ms` is then ignored.
    pub deadline_at_ms: Option<u64>,
    pub lease_ms: u64,
    pub faults: ReduceFaults,
    /// Test-only placement override for stage 1: every `n`-th task in plan order (1-based)
    /// goes to the native pool whatever its planned placement.
    pub native_every: Option<usize>,
    /// External cancellation ([`crate::control`]): cancelling it closes the execution through
    /// the commit adapter, so nothing of it is published.
    pub control: crate::RunControl,
}

impl Default for ReduceOptions {
    fn default() -> Self {
        Self {
            executor: Executor::InProcess,
            max_concurrency: 8,
            reducer_concurrency: 4,
            max_retries: 2,
            native_max_buffered_bytes: 256 << 20,
            deadline_ms: 600_000,
            deadline_at_ms: None,
            lease_ms: 120_000,
            faults: ReduceFaults::default(),
            native_every: None,
            control: crate::RunControl::default(),
        }
    }
}

/// What a consumer needs to read the published result ([`read_reduce`]).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SealedReduce {
    pub execution_id: String,
    pub plan_digest: String,
    pub output_root: String,
    pub partial_stage_id: String,
    pub final_stage_id: String,
    /// The aggregate and its input types (the finalized schema derives from it).
    pub spec: AggStateSpecV3,
    pub state_fingerprint: String,
    pub output_fingerprint: String,
    pub num_partitions: u32,
    pub partitioning: PartitioningSpecV3,
    /// Stage 1's seal (the reducers' only input).
    pub partial_seal: ObjectRefV3,
    /// Stage 2's seal: the published result.
    pub seal: ObjectRefV3,
}

/// Counters of one stage. Bounded: nothing here grows with the data.
#[derive(Debug, Clone, Default)]
pub struct StageSummary {
    pub tasks: u64,
    pub placement: PlacementCounts,
    /// Fences granted.
    pub attempts: u64,
    /// Invocations dispatched (duplicates included).
    pub invocations: u64,
    /// Winners in the stage's seal (exactly one per planned task).
    pub accepted: u64,
    /// Receipts offered and refused: losing duplicates and stale fences.
    pub refused: u64,
    /// Answers dropped by fault injection.
    pub dropped: u64,
    /// Repeated deliveries acknowledged as already accepted.
    pub redelivered: u64,
    /// Failed invocations (killed, `Io`, `Internal`, transient HTTP) that were retried.
    pub failed: u64,
    /// Attempts after the first.
    pub retries: u64,
    pub http_resends: u64,
    /// Sealed totals.
    pub parts: u64,
    pub rows: u64,
    pub bytes: u64,
    /// Bytes of every task result the coordinator received, and the largest one.
    pub coordinator_payload_bytes: u64,
    pub max_result_bytes: u64,
    /// The largest sink peak and part of any invocation (stage 1) or reducer (stage 2).
    pub peak_sink_bytes: u64,
    pub max_part_bytes: u64,
    pub peak_task_buffered: u64,
    pub wall: Duration,
}

/// One reducer: its fences and its accepted invocation's metrics.
#[derive(Debug, Clone, Default)]
pub struct ReducerSummary {
    pub partition: u32,
    pub task_id: String,
    /// Fences granted (1 unless the partition was rerun).
    pub attempts: u64,
    /// The accepted invocation's fence.
    pub fence: u64,
    pub metrics: ReduceMetrics,
    /// The `/v3/tasks` URL that answered (HTTP).
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ReduceSummary {
    pub partial: StageSummary,
    pub final_stage: StageSummary,
    /// In partition order.
    pub reducers: Vec<ReducerSummary>,
    /// Stage 1 answers per `/v3/tasks` endpoint (HTTP).
    pub endpoints: BTreeMap<String, u64>,
    pub wall: Duration,
}

impl ReduceSummary {
    /// The largest merged state any reducer held (`group_state_bytes` units).
    pub fn max_reducer_state_bytes(&self) -> u64 {
        self.reducers
            .iter()
            .map(|r| r.metrics.peak_state_bytes)
            .max()
            .unwrap_or(0)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ReduceRunError {
    #[error("planning: {0}")]
    Plan(String),
    #[error("plan requires native placement but no native HTTP pool is configured")]
    MissingNativePool,
    #[error(
        "killing a reducer mid-run is an in-process fault; over HTTP use lose_first_reducer_answer"
    )]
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
    /// The final stage was sealed and its publication attempted, but storage prevented
    /// establishing whether it took effect (neither the publication nor a settling cancellation
    /// could be confirmed). Nothing more is cancelled: read the execution record later
    /// (`read_reduce` with `sealed`) to learn the outcome.
    #[error("publication outcome unknown: {reason}")]
    OutcomeUnknown {
        sealed: Box<SealedReduce>,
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

impl From<crate::control::Interrupt> for ReduceRunError {
    fn from(interrupt: crate::control::Interrupt) -> Self {
        match interrupt {
            crate::control::Interrupt::Cancelled(reason) => ReduceRunError::Cancelled(reason),
            crate::control::Interrupt::DeadlineExceeded { deadline_at_ms } => {
                ReduceRunError::DeadlineExceeded { deadline_at_ms }
            }
        }
    }
}

impl ReduceRunError {
    /// The run-level error of the shared commit adapter's failures.
    fn from_commit(e: ExportError) -> Self {
        match e {
            ExportError::Conflict(m) => ReduceRunError::Conflict(m),
            ExportError::Commit(m) => ReduceRunError::Commit(m),
            ExportError::Cancelled(m) => ReduceRunError::Cancelled(m),
            ExportError::DeadlineExceeded { deadline_at_ms } => {
                ReduceRunError::DeadlineExceeded { deadline_at_ms }
            }
            other => ReduceRunError::Commit(other.to_string()),
        }
    }

    /// The typed leaf failure kind, when a task failed.
    pub fn task_kind(&self) -> Option<&LeafErrorKindV1> {
        match self {
            ReduceRunError::Task { kind, .. } => Some(kind),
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
    /// The winning answer: its fence, metrics and endpoint.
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

impl StageSummary {
    fn add(&mut self, report: &TaskReport) {
        self.attempts += report.attempts;
        self.retries += report.attempts.saturating_sub(1);
        self.invocations += report.invocations;
        self.refused += report.refused;
        self.dropped += report.dropped;
        self.redelivered += report.redelivered;
        self.failed += report.failed;
        self.http_resends += report.http_resends;
        self.coordinator_payload_bytes += report.payload_bytes;
        self.max_result_bytes = self.max_result_bytes.max(report.max_result_bytes);
        self.peak_sink_bytes = self.peak_sink_bytes.max(report.peak_sink_bytes);
        self.max_part_bytes = self.max_part_bytes.max(report.max_part_bytes);
        self.peak_task_buffered = self.peak_task_buffered.max(report.peak_task_buffered);
    }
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

struct Run<'a> {
    plan: &'a ReducePlan,
    options: &'a ReduceOptions,
    stages: &'a Stages<'a>,
    output: &'a dyn CommitStore,
    authorized: &'a OutputRootV3,
    reader: &'a ObjectStoreRangeReader,
    deadline_at_ms: u64,
}

impl Run<'_> {
    fn partial_placement(&self, index: usize) -> Placement {
        match self.options.native_every {
            Some(n) if n > 0 && (index + 1).is_multiple_of(n) => Placement::Native,
            _ => self.plan.partial[index].placement,
        }
    }

    async fn dispatch(
        &self,
        envelope: TaskEnvelopeV3,
        placement: Placement,
        kill: bool,
    ) -> Result<Answer, ReduceRunError> {
        match &self.options.executor {
            Executor::InProcess => {
                let (result, metrics) = match &envelope.task {
                    axon_scan_task::v3::TaskKindV3::ScanToObjects { .. } => {
                        let outcome = axon_scan_leaf::execute_scan_to_objects(
                            &envelope,
                            self.reader,
                            self.output,
                            self.authorized,
                            &EpochClock,
                            axon_scan_leaf::ExportOptions::default(),
                        )
                        .await
                        .map_err(|e| ReduceRunError::Execution(e.to_string()))?;
                        (outcome.result, outcome.metrics.header_json(&[]))
                    }
                    axon_scan_task::v3::TaskKindV3::RunPartition { .. } => {
                        let outcome = axon_reduce_task::execute_run_partition(
                            &envelope,
                            self.output,
                            self.authorized,
                            &EpochClock,
                            axon_reduce_task::ReduceOptions {
                                fault: kill.then_some(ReduceFault::KillAfterOutputParts(1)),
                                ..axon_reduce_task::ReduceOptions::default()
                            },
                        )
                        .await
                        .map_err(|e| ReduceRunError::Execution(e.to_string()))?;
                        (outcome.result, outcome.metrics.header_json())
                    }
                };
                let payload = serde_json::to_vec(&result)
                    .map_err(|e| ReduceRunError::Execution(e.to_string()))?;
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
                    return Err(ReduceRunError::HttpKill);
                }
                let pool = match placement {
                    Placement::Leaf => leaf_pool,
                    Placement::Native => native_pool
                        .as_ref()
                        .ok_or(ReduceRunError::MissingNativePool)?,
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

    /// Drives one task of `stage_id` to exactly one accepted invocation: grant a fence, build
    /// the envelope, dispatch `faults.copies` invocations, offer each receipt, retry retryable
    /// failures at a new fence.
    async fn drive(
        &self,
        stage_id: &str,
        task_id: &str,
        placement: Placement,
        faults: TaskFaults,
        envelope: impl Fn(u64, &str) -> Result<TaskEnvelopeV3, ReduceRunError>,
    ) -> Result<TaskReport, ReduceRunError> {
        let plan = self.plan;
        let mut report = TaskReport::default();
        let mut last_error = None;
        for attempt in 0..=self.options.max_retries {
            let Some(fence) = self
                .stages
                .begin(&plan.execution_id, stage_id, task_id)
                .await
                .map_err(ReduceRunError::Commit)?
            else {
                return Ok(report);
            };
            report.attempts += 1;
            let base = envelope(fence, &format!("f{fence}-i1"))?;
            let kill = attempt == 0 && faults.kill_first;
            let answers = futures::future::join_all((1..=faults.copies.max(1)).map(|i| {
                let mut copy = base.clone();
                copy.identity.invocation_id = format!("f{fence}-i{i}");
                self.dispatch(copy, placement, kill)
            }))
            .await;
            let mut won = false;
            for answer in answers {
                let answer = match answer {
                    Ok(answer) => answer,
                    Err(ReduceRunError::Http(e)) if transient(&e) => {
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
                                .map_err(ReduceRunError::Commit)?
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
                        return Err(ReduceRunError::Task {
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
        Err(ReduceRunError::Execution(format!(
            "{stage_id} task {task_id} has no accepted receipt after {} attempts: {}",
            report.attempts,
            last_error.unwrap_or_default()
        )))
    }

    async fn partial_task(&self, index: usize) -> Result<TaskReport, ReduceRunError> {
        let plan = self.plan;
        let task_id = plan.partial[index].task_id().to_string();
        let f = &self.options.faults;
        let placement = self.partial_placement(index);
        let faults = TaskFaults {
            copies: if f.duplicate_invocation.contains(&task_id) {
                2
            } else {
                1
            },
            deliveries: if f.duplicate_delivery.contains(&task_id) {
                2
            } else {
                1
            },
            lose_first: f.lose_first_answer.contains(&task_id),
            kill_first: false,
        };
        let native_floor = self.options.native_max_buffered_bytes;
        self.drive(
            &plan.partial_stage_id,
            &task_id,
            placement,
            faults,
            |fence, invocation| {
                let mut envelope = plan
                    .partial_envelope(index, fence, invocation, self.deadline_at_ms)
                    .map_err(|e| ReduceRunError::Plan(e.to_string()))?;
                if placement == Placement::Native {
                    if let axon_scan_task::v3::TaskKindV3::ScanToObjects { scan, .. } =
                        &mut envelope.task
                    {
                        scan.limits.max_buffered_bytes =
                            scan.limits.max_buffered_bytes.max(native_floor);
                    }
                }
                Ok(envelope)
            },
        )
        .await
    }

    async fn reducer_task(
        &self,
        index: usize,
        partial_seal: &ObjectRefV3,
    ) -> Result<(usize, TaskReport), ReduceRunError> {
        let plan = self.plan;
        let reducer = &plan.reducers[index];
        let f = &self.options.faults;
        let p = reducer.partition;
        let faults = TaskFaults {
            copies: if f.duplicate_reducer_invocation.contains(&p) {
                2
            } else {
                1
            },
            deliveries: if f.duplicate_reducer_delivery.contains(&p) {
                2
            } else {
                1
            },
            lose_first: f.lose_first_reducer_answer.contains(&p),
            kill_first: f.kill_reducer.contains(&p),
        };
        let report = self
            .drive(
                &plan.final_stage_id,
                &reducer.task_id,
                Placement::Native,
                faults,
                |fence, invocation| {
                    plan.final_envelope(index, fence, invocation, self.deadline_at_ms, partial_seal)
                        .map_err(|e| ReduceRunError::Plan(e.to_string()))
                },
            )
            .await?;
        Ok((index, report))
    }

    /// Completes stage 1's known-empty task (the snapshot selects no files) with an empty
    /// receipt written and accepted by the coordinator.
    async fn empty_task(
        &self,
        empty: &axon_scan_coordinator::EmptyExportTask,
    ) -> Result<(), ReduceRunError> {
        let plan = self.plan;
        let Some(fence) = self
            .stages
            .begin(&plan.execution_id, &plan.partial_stage_id, &empty.task_id)
            .await
            .map_err(ReduceRunError::Commit)?
        else {
            return Ok(());
        };
        let identity = axon_scan_task::v3::TaskIdentityV3 {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            stage_id: plan.partial_stage_id.clone(),
            task_id: empty.task_id.clone(),
            fence,
            invocation_id: format!("f{fence}-i1"),
        };
        let receipt = self
            .stages
            .write_empty_receipt(self.output, identity.clone(), &empty.sink, self.authorized)
            .await
            .map_err(ReduceRunError::Commit)?;
        match self
            .stages
            .offer(&identity, &receipt)
            .await
            .map_err(ReduceRunError::Commit)?
        {
            Offer::Accepted { .. } => Ok(()),
            Offer::Lost(_) => Err(ReduceRunError::Commit(
                "the empty task's receipt was not accepted".into(),
            )),
        }
    }
}

// Single-slot reductions have no task-level overlap. Allow two independent
// storage requests inside that one task, without increasing either task limit.
// Explicit settings retain their previous concurrency cap and serial fallback.
fn reduction_io(scan: usize, reducers: usize, configured: Option<&str>) -> (usize, bool) {
    if scan == 1 && reducers == 1 && configured.is_none() {
        return (2, true);
    }
    let width = configured
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        .clamp(1, 4)
        .min(reducers);
    (width, false)
}

#[test]
fn reduction_io_keeps_existing_explicit_limits() {
    assert_eq!(reduction_io(1, 1, None), (2, true));
    assert_eq!(reduction_io(1, 2, None), (1, false));
    assert_eq!(reduction_io(2, 1, None), (1, false));
    assert_eq!(reduction_io(1, 1, Some("1")), (1, false));
    assert_eq!(reduction_io(1, 1, Some("bad")), (1, false));
    assert_eq!(reduction_io(2, 2, Some("4")), (2, false));
    assert_eq!(reduction_io(4, 8, Some("8")), (4, false));
}

/// Plans and runs `request`'s aggregate as two stages over object storage (see the module
/// docs), reading the table through `table_store` and committing through `output`, whose keys
/// address `authorized` (which must contain `spec.output_root`).
pub async fn run_reduce(
    table_uri: &str,
    request: ScanRequest,
    spec: ReduceSpec,
    options: ReduceOptions,
    table_store: Arc<dyn ObjectStore>,
    output: Arc<dyn CommitStore>,
    authorized: OutputRootV3,
) -> Result<(SealedReduce, ReduceSummary), ReduceRunError> {
    let started = Instant::now();
    if options.max_concurrency == 0 || options.reducer_concurrency == 0 {
        return Err(ReduceRunError::Execution(
            "max_concurrency and reducer_concurrency must be positive".into(),
        ));
    }
    if matches!(options.executor, Executor::Http { .. }) && !options.faults.kill_reducer.is_empty()
    {
        return Err(ReduceRunError::HttpKill);
    }
    let engine = Arc::new(DefaultEngineBuilder::new(table_store.clone()).build());
    let coordinator = ScanCoordinator::new(table_uri, engine, table_store.clone());
    let mut plan = coordinator
        .plan_reduce(request, spec)
        .await
        .map_err(|e| ReduceRunError::Plan(e.to_string()))?;
    if let Executor::Http {
        leaf_pool,
        native_pool,
    } = &options.executor
    {
        if let Some(allowance) = leaf_pool.count_read_bytes() {
            let single_count = matches!(plan.partial.as_slice(), [partial] if
                partial.placement == Placement::Leaf
                && matches!(partial.scan.files.as_slice(), [file] if
                    file.deletion_vector.is_none()
                    && file.size.checked_add(axon_object_commit::synthetic::MAX_MANIFEST as u64) == Some(allowance))
                && partial.scan.physical_predicate.is_none()
                && partial.scan.residual_filter.is_none()
                && partial.scan.aggregate.as_ref().is_some_and(|agg| agg.group_by.is_empty()
                    && matches!(agg.aggs.as_slice(), [a] if
                        a.func == axon_scan_task::AggFuncV2::CountStar && a.alias == "row_count")));
            if !single_count
                || plan.empty.is_some()
                || plan.num_partitions != 1
                || plan.reducers.len() != 1
                || options.max_retries != 0
                || options.native_every.is_some()
                || !native_pool
                    .as_ref()
                    .is_some_and(|pool| pool.max_retries == 0 && pool.count_read_bytes().is_none())
                || options.faults != ReduceFaults::default()
            {
                return Err(ReduceRunError::Plan(
                    "unsupported dedicated COUNT plan".into(),
                ));
            }
        }
    }
    // The deadline: the caller's absolute instant, or one derived from `deadline_ms`.
    crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(ReduceRunError::Execution)?;
    let root = OutputRootV3::parse(&plan.output_root)
        .map_err(|e| ReduceRunError::Plan(format!("output root: {e}")))?;
    // Before anything is registered: every sink root is authorized, has no reserved segment
    // below the authorized root and shares no objects with the table.
    for sink in plan
        .partial
        .iter()
        .map(|t| &t.sink)
        .chain(plan.empty.iter().map(|e| &e.sink))
        .chain(plan.reducers.iter().map(|r| &r.sink))
    {
        axon_scan_leaf::export::check_sink_root(sink, &authorized, &plan.table_root)
            .map_err(|e| ReduceRunError::Plan(e.to_string()))?;
    }
    // Reducers are native: an HTTP run always needs the native pool.
    if let Executor::Http {
        native_pool: None, ..
    } = &options.executor
    {
        return Err(ReduceRunError::MissingNativePool);
    }
    let mut url = delta_kernel::try_parse_uri(&plan.table_root)
        .map_err(|e| ReduceRunError::Plan(e.to_string()))?;
    url.set_path("/");
    url.set_query(None);
    url.set_fragment(None);
    let reader = ObjectStoreRangeReader::new(table_store, url.as_str());
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = axon_scan_leaf::export::ExchangePartInspector;
    let (seal_reads, paired) = reduction_io(
        options.max_concurrency,
        options.reducer_concurrency,
        std::env::var("AXON_REDUCE_SEAL_READS").ok().as_deref(),
    );
    let stages = Stages::new(output.as_ref(), root, &clock, &inspector, options.lease_ms)
        .with_reduction_io(seal_reads, paired);
    // The run commits under its own digest (the plan's, bound to this run's owner token), as an
    // export does: the execution record it creates is provably this run's, so only this run
    // grants fences, cancels or publishes; every stage plan, envelope and seal carries it.
    plan.plan_digest = stages.run_digest(&plan.plan_digest);
    // The caller's absolute instant unchanged (the front door's, fixed at admission), else
    // now + `deadline_ms`.
    let deadline_at_ms = crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(ReduceRunError::Execution)?;
    let run = Run {
        plan: &plan,
        options: &options,
        stages: &stages,
        output: output.as_ref(),
        authorized: &authorized,
        reader: &reader,
        deadline_at_ms,
    };
    let mut summary = ReduceSummary::default();
    summary.partial.tasks = (plan.partial.len() + usize::from(plan.empty.is_some())) as u64;
    for index in 0..plan.partial.len() {
        match run.partial_placement(index) {
            Placement::Leaf => summary.partial.placement.leaf += 1,
            Placement::Native => summary.partial.placement.native += 1,
        }
    }
    summary.final_stage.tasks = plan.reducers.len() as u64;
    summary.final_stage.placement.native = plan.reducers.len() as u64;
    // The execution is this run's only if its record carries this run's digest: any other record
    // under the id (another caller's, even of the identical plan and deadline) is a conflict,
    // returned without touching it, so only the creating run grants fences or cancels.
    stages
        .start_owned(&plan.partial_stage_plan(), deadline_at_ms)
        .await
        .map_err(ReduceRunError::from_commit)?;
    let sealed_reference = |partial_seal: ObjectRefV3, seal: ObjectRefV3| SealedReduce {
        execution_id: plan.execution_id.clone(),
        plan_digest: plan.plan_digest.clone(),
        output_root: plan.output_root.clone(),
        partial_stage_id: plan.partial_stage_id.clone(),
        final_stage_id: plan.final_stage_id.clone(),
        spec: plan.spec.clone(),
        state_fingerprint: plan.state_fingerprint.clone(),
        output_fingerprint: plan.output_fingerprint.clone(),
        num_partitions: plan.num_partitions,
        partitioning: plan.partitioning.clone(),
        partial_seal,
        seal,
    };
    let outcome = crate::control::guard(&options.control, deadline_at_ms, async {
        stages
            .register_pair(&plan.partial_stage_plan(), &plan.final_stage_plan())
            .await
            .map_err(ReduceRunError::Commit)?;
        // Stage 1: partial aggregate states.
        let stage_started = Instant::now();
        if let Some(empty) = &plan.empty {
            run.empty_task(empty).await?;
        }
        let mut reports = stream::iter(0..plan.partial.len())
            .map(|index| run.partial_task(index))
            .buffer_unordered(options.max_concurrency);
        while let Some(report) = reports.next().await {
            let report = report?;
            summary.partial.add(&report);
            for (url, n) in report.endpoints {
                *summary.endpoints.entry(url).or_default() += n;
            }
        }
        drop(reports);
        let partial_seal = stages
            .seal(&plan.execution_id, &plan.partial_stage_id)
            .await
            .map_err(ReduceRunError::Commit)?;
        summary.partial.wall = stage_started.elapsed();
        // Stage 2: one reducer per partition, from the sealed inputs only.
        let stage_started = Instant::now();
        let mut reducers = vec![ReducerSummary::default(); plan.reducers.len()];
        let mut reports = stream::iter(0..plan.reducers.len())
            .map(|index| run.reducer_task(index, &partial_seal))
            .buffer_unordered(options.reducer_concurrency);
        while let Some(report) = reports.next().await {
            let (index, report) = report?;
            summary.final_stage.add(&report);
            let reducer = &plan.reducers[index];
            reducers[index] = ReducerSummary {
                partition: reducer.partition,
                task_id: reducer.task_id.clone(),
                attempts: report.attempts,
                fence: report.fence,
                metrics: report
                    .metrics
                    .as_deref()
                    .and_then(ReduceMetrics::from_header_json)
                    .unwrap_or_default(),
                endpoint: report.endpoint,
            };
        }
        drop(reports);
        let seal = stages
            .seal(&plan.execution_id, &plan.final_stage_id)
            .await
            .map_err(ReduceRunError::Commit)?;
        // Both stages' totals are the frozen winners', read back from the verified seals
        // **before** publication, so nothing after a successful publish can fail.
        let verified = stages
            .reduction_totals(output.as_ref(), &partial_seal, &seal, seal_reads > 1)
            .await
            .map_err(ReduceRunError::Commit)?;
        for (stage, (totals, winners)) in [&mut summary.partial, &mut summary.final_stage]
            .into_iter()
            .zip(verified)
        {
            stage.accepted = winners;
            stage.parts = totals.parts;
            stage.rows = totals.rows;
            stage.bytes = totals.bytes;
        }
        summary.final_stage.wall = stage_started.elapsed();
        summary.reducers = reducers;
        Ok::<_, ReduceRunError>((partial_seal, seal))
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
                    .close_interrupted(&plan.execution_id, &interrupt, deadline_at_ms)
                    .await
                {
                    Ok(closed) => closed.into(),
                    Err(reason) => ReduceRunError::CloseFailed(format!("{interrupt}: {reason}")),
                },
            );
        }
    };
    // A cancellation that arrived after sealing, or a refusal of the publication gate (the
    // front door's durable STOP read), still wins over publication.
    let outcome = match outcome {
        Ok(sealed) => match options.control.admit_publication().await {
            Ok(()) => Ok(sealed),
            Err(reason) => Err(ReduceRunError::Cancelled(reason)),
        },
        failed => failed,
    };
    let (partial_seal, seal) = match outcome {
        Ok(seals) => seals,
        Err(e) => {
            // This run created the execution and nothing of it was published: cancel it so
            // nothing of it can become visible.
            let reason = match &e {
                ReduceRunError::Cancelled(reason) => reason.clone(),
                _ => format!("reduce failed: {e}"),
            };
            let closed = stages
                .cancel_confirmed(&plan.execution_id, &reason, deadline_at_ms)
                .await;
            // A cancellation is reported as the durable record establishes it: `Cancelled`
            // (with its own reason), the deadline's `DeadlineExceeded` if that closed it first,
            // or `CloseFailed` when no closure is established.
            return Err(match (e, closed) {
                (_, Ok(crate::control::Interrupt::Cancelled(durable))) if durable != reason => {
                    ReduceRunError::Cancelled(durable)
                }
                (ReduceRunError::Cancelled(_), Ok(closed)) => closed.into(),
                (ReduceRunError::Cancelled(reason), Err(why)) => {
                    ReduceRunError::CloseFailed(format!("cancelled ({reason}): {why}"))
                }
                (e, _) => e,
            });
        }
    };
    // Publication settles its own outcome, as an export's does: a failed or unacknowledged
    // publish is reconciled against the record (this seal published is success; any other
    // terminal state is a definitive failure, with no cancellation attempt), and only while the
    // record reads `Running` or cannot be read is it settled by cancelling; if neither outcome
    // can be established it is `OutcomeUnknown`. Nothing after it cancels.
    match stages
        .publish(&plan.execution_id, &plan.final_stage_id, &seal)
        .await
    {
        Ok(()) => {}
        Err(ExportError::OutcomeUnknown(reason)) => {
            return Err(ReduceRunError::OutcomeUnknown {
                sealed: Box::new(sealed_reference(partial_seal, seal)),
                reason,
            })
        }
        Err(e) => return Err(ReduceRunError::from_commit(e)),
    }
    summary.wall = started.elapsed();
    Ok((sealed_reference(partial_seal, seal), summary))
}

/// One verified result part: the reducer task that wrote it, its output partition and rows.
#[derive(Debug, Clone)]
pub struct ReducedPart {
    pub task_id: String,
    /// The part's object key (under its winning attempt's prefix).
    pub key: String,
    pub partition: u32,
    pub batches: Vec<RecordBatch>,
}

/// Reads a published two-stage result back through the execution record (it must be
/// `Published` with exactly this final stage and seal), verifying the seal, every receipt,
/// page and part ([`crate::read_export`]: size, SHA-256, derived keys, schema fingerprint,
/// footer rows), and decodes every part. Returns the concatenated rows (the finalized schema
/// even when empty), the visited parts in seal order, and the readback totals.
pub async fn read_reduce(
    store: &dyn CommitStore,
    sealed: &SealedReduce,
    authorized: &OutputRootV3,
) -> Result<(RecordBatch, Vec<ReducedPart>, ReadbackTotals), String> {
    read_reduce_bounded(store, sealed, authorized, 256 << 20).await
}

/// Reads the published reducer result with a caller-supplied maximum Parquet part size.
pub async fn read_reduce_bounded(
    store: &dyn CommitStore,
    sealed: &SealedReduce,
    authorized: &OutputRootV3,
    max_part_bytes: u64,
) -> Result<(RecordBatch, Vec<ReducedPart>, ReadbackTotals), String> {
    let export = SealedExport {
        execution_id: sealed.execution_id.clone(),
        plan_digest: sealed.plan_digest.clone(),
        stage_id: sealed.final_stage_id.clone(),
        output_root: sealed.output_root.clone(),
        schema_fingerprint: sealed.output_fingerprint.clone(),
        seal: sealed.seal.clone(),
    };
    let (schema, _) = axon_reduce_task::output_schema(&sealed.spec).map_err(|e| e.to_string())?;
    let mut parts = Vec::new();
    let totals = crate::export::readback::read_export_bounded(
        store,
        &export,
        authorized,
        max_part_bytes,
        &mut |part: crate::export::VerifiedExportPart| {
            let (_, batches) =
                axon_scan_leaf::export::decode_part(part.bytes, None).map_err(|e| e.to_string())?;
            parts.push(ReducedPart {
                task_id: part.task_id,
                key: part.entry.key.clone(),
                partition: part.entry.partition,
                batches,
            });
            Ok(())
        },
    )
    .await?;
    let batches: Vec<RecordBatch> = parts.iter().flat_map(|p| p.batches.clone()).collect();
    let batch = arrow_select_concat(&schema, &batches)?;
    Ok((batch, parts, totals))
}

fn arrow_select_concat(
    schema: &arrow_schema::SchemaRef,
    batches: &[RecordBatch],
) -> Result<RecordBatch, String> {
    axon_scan_reducer::concatenate_partitions(schema.clone(), batches).map_err(|e| e.to_string())
}
