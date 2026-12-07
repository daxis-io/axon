//! Distributed `ORDER BY`, top-k and `ROW_NUMBER()` over object storage (contract version 3,
//! Milestone 3 PR 6).
//!
//! [`run_order_by`] plans ([`axon_scan_coordinator::plan_order_by`]) and runs
//! `exchange → sort → merge passes → result`; [`run_row_number`] plans
//! ([`axon_scan_coordinator::plan_row_number`]) and runs `exchange → window`. Both start one
//! execution in the output store once they confirm they own it and register every stage before
//! any attempt:
//!
//! 1. **Exchange.** Every scan task runs as a `ScanToObjects` task with a row exchange sink on its
//!    planned placement (in process, or over HTTP to the Worker or native pool), writing its
//!    filtered rows as `axon-row-exchange-v1` parts: one partition for `ORDER BY` (unsorted),
//!    hash-partitioned by the `PARTITION BY` keys for a window. Acceptance decodes every part.
//!    The stage is **sealed** (not published).
//! 2. **Sort** (`ORDER BY`). `P` native `SortRun` tasks, each sorting a disjoint group of the
//!    exchange's tasks into one run (top-k keeps `offset + k`), then **merge passes** of fan-in
//!    `F`, each stage sealed before the next reads it; the last pass is one `MergeRuns` task that
//!    writes the ordered result (part sequence = global order, the order declared by the stage's
//!    ordered fingerprint).
//!    **Window** (`ROW_NUMBER`). One native `RowNumber` task per partition.
//! 3. Every stage's totals are read back and verified, and only then is the last stage
//!    **published**.
//!
//! A failed or lost task reruns alone, at a higher fence, from the same sealed input: no earlier
//! stage ever reruns. The coordinator holds receipt references and bounded counters, never rows.
//! Commits go through the export's adapter (`export/commit.rs`) with its semantics: run-owned
//! digest, creator-only start, fences and cancellation, settled publication outside the cancel
//! path ([`SortRunError::OutcomeUnknown`] only when storage prevents establishing either
//! outcome), and any earlier failure cancels the execution so nothing is published.
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{
    plan_order_by, plan_row_number, EmptyExportTask, ExchangeStage, OrderBySpec, Placement,
    PlanError, RowNumberSpec, ScanCoordinator,
};
use axon_scan_leaf::export::{
    ordered_output, row_number_output, OrderedParquetInspector, RunOrder,
};
use axon_scan_leaf::{EpochClock, ObjectStoreRangeReader};
use axon_scan_task::v3::{
    ObjectRefV3, OutputRootV3, RowNumberSpecV3, SortedRunSpecV3, TaskEnvelopeV3, TaskIdentityV3,
    TaskKindV3, TaskOutputV3, TaskResultV3,
};
use axon_scan_task::LeafErrorKindV1;
use axon_sort_task::{SortFault, SortMetrics};
use bytes::Bytes;
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::{stream, StreamExt};

use crate::export::commit::{Commit as Stages, Offer};
use crate::export::readback::{read_export_inspected, ReadbackTotals};
use crate::export::{ExportError, SealedExport, MAX_EXPORT_DEADLINE_MS};
use crate::join::{ExchangeFaults, JoinInput};
use crate::reduce::StageSummary;
use crate::{Executor, PlacementCounts};

/// The input of a sort or window: its table, scan request (rows, no aggregate) and store.
pub type SortInput = JoinInput;

/// Injected faults. The exchange by scan task id; every later task (`sort-00001`,
/// `merge-1-00000`, `result-00000`, `window-00003`, ...) by its task id.
#[derive(Debug, Clone, Default)]
pub struct SortFaults {
    pub exchange: ExchangeFaults,
    /// In process only: kill the task's first attempt mid-run (after its first output part,
    /// before its receipt). Only that task reruns, at a new fence.
    pub kill: BTreeSet<String>,
    /// Drop the task's first answer (its receipt exists but is never accepted).
    pub lose_first_answer: BTreeSet<String>,
    /// Dispatch a second invocation of the task's attempt concurrently.
    pub duplicate_invocation: BTreeSet<String>,
    /// Deliver the task's accepted result a second time.
    pub duplicate_delivery: BTreeSet<String>,
    /// After the sort stage is sealed, flip one byte of a run part (its manifest checksum is
    /// unchanged): the merge reading it must fail closed and nothing is published.
    pub corrupt_run_part: bool,
}

#[derive(Debug, Clone)]
pub struct SortRunOptions {
    pub executor: Executor,
    /// Exchange tasks in flight.
    pub max_concurrency: usize,
    /// Sort, merge or window tasks in flight.
    pub task_concurrency: usize,
    /// New attempts (fences) after a retryable failure, per task.
    pub max_retries: u32,
    /// The execution deadline, from the start of the run: 1 ms through seven days.
    pub deadline_ms: u64,
    /// The execution's absolute deadline (Unix ms), used unchanged when given (the front door
    /// passes the instant it fixed at admission); `deadline_ms` is then ignored.
    pub deadline_at_ms: Option<u64>,
    pub lease_ms: u64,
    /// In-process sort tasks: where their scratch directories go (`None`: the OS temporary
    /// directory).
    pub scratch_root: Option<PathBuf>,
    pub faults: SortFaults,
    /// Test-only placement override for the exchange: every `n`-th task (1-based) goes to the
    /// native pool whatever its planned placement.
    pub native_every: Option<usize>,
    /// External cancellation ([`crate::control`]): cancelling it closes the execution through
    /// the commit adapter, so nothing of it is published.
    pub control: crate::RunControl,
}

impl Default for SortRunOptions {
    fn default() -> Self {
        Self {
            executor: Executor::InProcess,
            max_concurrency: 8,
            task_concurrency: 4,
            max_retries: 2,
            deadline_ms: 600_000,
            deadline_at_ms: None,
            lease_ms: 120_000,
            scratch_root: None,
            faults: SortFaults::default(),
            native_every: None,
            control: crate::RunControl::default(),
        }
    }
}

/// What a consumer needs to read a published `ORDER BY` result ([`read_sorted`]).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SealedSort {
    pub execution_id: String,
    pub plan_digest: String,
    pub output_root: String,
    /// Every stage in run order (exchange, sort, merge passes) and its seal.
    pub stages: Vec<(String, ObjectRefV3)>,
    pub result_stage_id: String,
    /// The rows' fields and the order the result is in.
    pub run: SortedRunSpecV3,
    pub offset: u64,
    pub limit: Option<u64>,
    /// The result stage's ordered fingerprint.
    pub output_fingerprint: String,
    /// The result stage's seal: the published result.
    pub seal: ObjectRefV3,
}

/// What a consumer needs to read a published window ([`read_row_number`]).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SealedWindow {
    pub execution_id: String,
    pub plan_digest: String,
    pub output_root: String,
    pub exchange_stage_id: String,
    pub window_stage_id: String,
    pub spec: RowNumberSpecV3,
    pub output_fingerprint: String,
    pub num_partitions: u32,
    pub exchange_seal: ObjectRefV3,
    pub seal: ObjectRefV3,
}

/// One sort, merge or window task: its fences and its accepted invocation's metrics.
#[derive(Debug, Clone, Default)]
pub struct SortTaskSummary {
    pub stage_id: String,
    pub task_id: String,
    /// Fences granted (1 unless the task was rerun).
    pub attempts: u64,
    /// The accepted invocation's fence.
    pub fence: u64,
    pub metrics: SortMetrics,
    /// The `/v3/tasks` URL that answered (HTTP).
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct SortSummary {
    pub exchange: StageSummary,
    /// Every later stage in run order (sort, merge passes; or the window), and its counters.
    pub stages: Vec<(String, StageSummary)>,
    /// Every later task, stage by stage in plan order.
    pub tasks: Vec<SortTaskSummary>,
    /// Sorted runs (sort tasks) and merge passes (the final merge included); 0 for a window.
    pub runs: usize,
    pub merge_passes: usize,
    /// Exchange answers per `/v3/tasks` endpoint (HTTP).
    pub endpoints: BTreeMap<String, u64>,
    pub wall: Duration,
}

impl SortSummary {
    /// The counters of stage `stage_id`.
    pub fn stage(&self, stage_id: &str) -> Option<&StageSummary> {
        self.stages
            .iter()
            .find(|(id, _)| id == stage_id)
            .map(|(_, s)| s)
    }

    /// The tasks of stage `stage_id`.
    pub fn tasks_of<'a>(&'a self, stage_id: &'a str) -> impl Iterator<Item = &'a SortTaskSummary> {
        self.tasks.iter().filter(move |t| t.stage_id == stage_id)
    }

    /// Bytes every accepted task's sort spilled to its scratch directory.
    pub fn spilled_bytes(&self) -> u64 {
        self.tasks.iter().map(|t| t.metrics.spilled_bytes).sum()
    }

    /// Spill files every accepted task wrote.
    pub fn spill_count(&self) -> u64 {
        self.tasks.iter().map(|t| t.metrics.spill_count).sum()
    }

    /// The largest DataFusion pool peak of any task.
    pub fn max_pool_bytes(&self) -> u64 {
        self.tasks
            .iter()
            .map(|t| t.metrics.peak_pool_bytes)
            .max()
            .unwrap_or(0)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SortRunError {
    /// Planning refused the request (typed: an unsupported key, a window without tie keys, an
    /// out-of-bounds top-k, ...).
    #[error("planning: {0}")]
    Plan(PlanError),
    #[error("invalid run: {0}")]
    Invalid(String),
    #[error("plan requires native placement but no native HTTP pool is configured")]
    MissingNativePool,
    #[error("killing a task mid-run is an in-process fault; over HTTP use lose_first_answer")]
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
    /// The execution id is taken by another run: this run never touched it.
    #[error("execution conflict: {0}")]
    Conflict(String),
    /// The last stage was sealed and its publication attempted, but storage prevented
    /// establishing whether it took effect. Nothing more is cancelled: read the execution record
    /// later to learn the outcome.
    #[error("publication outcome unknown (stage {stage_id}): {reason}")]
    OutcomeUnknown {
        stage_id: String,
        seal: ObjectRefV3,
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

impl From<crate::control::Interrupt> for SortRunError {
    fn from(interrupt: crate::control::Interrupt) -> Self {
        match interrupt {
            crate::control::Interrupt::Cancelled(reason) => SortRunError::Cancelled(reason),
            crate::control::Interrupt::DeadlineExceeded { deadline_at_ms } => {
                SortRunError::DeadlineExceeded { deadline_at_ms }
            }
        }
    }
}

impl SortRunError {
    fn from_commit(e: ExportError) -> Self {
        match e {
            ExportError::Conflict(m) => SortRunError::Conflict(m),
            ExportError::Commit(m) => SortRunError::Commit(m),
            ExportError::Cancelled(m) => SortRunError::Cancelled(m),
            ExportError::DeadlineExceeded { deadline_at_ms } => {
                SortRunError::DeadlineExceeded { deadline_at_ms }
            }
            other => SortRunError::Commit(other.to_string()),
        }
    }

    /// The typed leaf failure kind, when a task failed.
    pub fn task_kind(&self) -> Option<&LeafErrorKindV1> {
        match self {
            SortRunError::Task { kind, .. } => Some(kind),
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
/// the executor was busy or its lease ran out.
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

/// Drives the tasks of one execution.
struct Driver<'a> {
    execution_id: &'a str,
    plan_digest: &'a str,
    options: &'a SortRunOptions,
    stages: &'a Stages<'a>,
    output: &'a dyn CommitStore,
    authorized: &'a OutputRootV3,
    reader: &'a ObjectStoreRangeReader,
    exchange: &'a ExchangeStage,
}

impl Driver<'_> {
    fn placement(&self, index: usize) -> Placement {
        match self.options.native_every {
            Some(n) if n > 0 && (index + 1).is_multiple_of(n) => Placement::Native,
            _ => self.exchange.tasks[index].placement,
        }
    }

    async fn dispatch(
        &self,
        envelope: TaskEnvelopeV3,
        placement: Placement,
        kill: bool,
    ) -> Result<Answer, SortRunError> {
        match &self.options.executor {
            Executor::InProcess => {
                let (result, metrics) = match &envelope.task {
                    TaskKindV3::ScanToObjects { .. } => {
                        let outcome = axon_scan_leaf::execute_scan_to_objects(
                            &envelope,
                            self.reader,
                            self.output,
                            self.authorized,
                            &EpochClock,
                            axon_scan_leaf::ExportOptions::default(),
                        )
                        .await
                        .map_err(|e| SortRunError::Execution(e.to_string()))?;
                        (outcome.result, outcome.metrics.header_json(&[]))
                    }
                    TaskKindV3::RunPartition { .. } => {
                        let outcome = axon_sort_task::execute_run_partition(
                            &envelope,
                            self.output,
                            self.authorized,
                            &EpochClock,
                            axon_sort_task::SortOptions {
                                fault: kill.then_some(SortFault::KillAfterOutputParts(1)),
                                scratch_root: self.options.scratch_root.clone(),
                                ..axon_sort_task::SortOptions::default()
                            },
                        )
                        .await
                        .map_err(|e| SortRunError::Execution(e.to_string()))?;
                        (outcome.result, outcome.metrics.header_json())
                    }
                };
                let payload = serde_json::to_vec(&result)
                    .map_err(|e| SortRunError::Execution(e.to_string()))?;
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
                    return Err(SortRunError::HttpKill);
                }
                let pool = match placement {
                    Placement::Leaf => leaf_pool,
                    Placement::Native => native_pool
                        .as_ref()
                        .ok_or(SortRunError::MissingNativePool)?,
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

    /// Drives one task to exactly one accepted invocation: grant a fence, build the envelope,
    /// dispatch `faults.copies` invocations, offer each receipt, retry retryable failures at a
    /// new fence.
    async fn drive(
        &self,
        stage_id: &str,
        task_id: &str,
        placement: Placement,
        faults: TaskFaults,
        envelope: impl Fn(u64, &str) -> Result<TaskEnvelopeV3, SortRunError>,
    ) -> Result<TaskReport, SortRunError> {
        let mut report = TaskReport::default();
        let mut last_error = None;
        for attempt in 0..=self.options.max_retries {
            let Some(fence) = self
                .stages
                .begin(self.execution_id, stage_id, task_id)
                .await
                .map_err(SortRunError::Commit)?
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
                self.dispatch(copy, placement, kill)
            }))
            .await;
            let mut won = false;
            for answer in answers {
                let answer = match answer {
                    Ok(answer) => answer,
                    Err(SortRunError::Http(e)) if transient(&e) => {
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
                                .map_err(SortRunError::Commit)?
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
                        return Err(SortRunError::Task {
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
        Err(SortRunError::Execution(format!(
            "{stage_id} task {task_id} has no accepted receipt after {} attempts: {}",
            report.attempts,
            last_error.unwrap_or_default()
        )))
    }

    fn faults(&self, task_id: &str) -> TaskFaults {
        let f = &self.options.faults;
        TaskFaults {
            copies: if f.duplicate_invocation.contains(task_id) {
                2
            } else {
                1
            },
            deliveries: if f.duplicate_delivery.contains(task_id) {
                2
            } else {
                1
            },
            lose_first: f.lose_first_answer.contains(task_id),
            kill_first: f.kill.contains(task_id),
            cross: false,
        }
    }

    /// Completes the exchange's known-empty task with an empty receipt written and accepted by
    /// the coordinator.
    async fn empty_task(&self, empty: &EmptyExportTask) -> Result<(), SortRunError> {
        let stage_id = &self.exchange.stage_id;
        let Some(fence) = self
            .stages
            .begin(self.execution_id, stage_id, &empty.task_id)
            .await
            .map_err(SortRunError::Commit)?
        else {
            return Ok(());
        };
        let identity = TaskIdentityV3 {
            execution_id: self.execution_id.into(),
            plan_digest: self.plan_digest.into(),
            stage_id: stage_id.clone(),
            task_id: empty.task_id.clone(),
            fence,
            invocation_id: format!("f{fence}-i1"),
        };
        let receipt = self
            .stages
            .write_empty_receipt(self.output, identity.clone(), &empty.sink, self.authorized)
            .await
            .map_err(SortRunError::Commit)?;
        match self
            .stages
            .offer(&identity, &receipt)
            .await
            .map_err(SortRunError::Commit)?
        {
            Offer::Accepted { .. } => Ok(()),
            Offer::Lost(_) => Err(SortRunError::Commit(
                "the empty task's receipt was not accepted".into(),
            )),
        }
    }

    /// Runs the exchange stage to one accepted winner per task and seals it.
    async fn exchange_stage(
        &self,
        envelope: impl Fn(usize, u64, &str) -> Result<TaskEnvelopeV3, PlanError> + Sync,
        summary: &mut SortSummary,
    ) -> Result<ObjectRefV3, SortRunError> {
        let started = Instant::now();
        if let Some(empty) = &self.exchange.empty {
            self.empty_task(empty).await?;
        }
        let f = &self.options.faults.exchange;
        let stage_id = &self.exchange.stage_id;
        let envelope = &envelope;
        let mut reports = stream::iter(0..self.exchange.tasks.len())
            .map(|index| async move {
                let task_id = self.exchange.tasks[index].task_id().to_string();
                let cross = f.cross_placement_invocation.contains(&task_id);
                let faults = TaskFaults {
                    copies: if cross || f.duplicate_invocation.contains(&task_id) {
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
                    cross,
                };
                // The envelope is the plan's, unchanged: its buffer is fixed by placement at
                // planning, so every attempt (on any executor) writes the same bytes.
                self.drive(
                    stage_id,
                    &task_id,
                    self.placement(index),
                    faults,
                    |fence, invocation| {
                        envelope(index, fence, invocation)
                            .map_err(|e| SortRunError::Invalid(e.to_string()))
                    },
                )
                .await
            })
            .buffer_unordered(self.options.max_concurrency);
        while let Some(report) = reports.next().await {
            let report = report?;
            add(&mut summary.exchange, &report);
            for (url, n) in report.endpoints {
                *summary.endpoints.entry(url).or_default() += n;
            }
        }
        drop(reports);
        let seal = self.seal_stage(stage_id, &mut summary.exchange).await?;
        summary.exchange.wall = started.elapsed();
        Ok(seal)
    }

    /// Seals `stage_id` and reads its totals back into `stage`.
    async fn seal_stage(
        &self,
        stage_id: &str,
        stage: &mut StageSummary,
    ) -> Result<ObjectRefV3, SortRunError> {
        let seal = self
            .stages
            .seal(self.execution_id, stage_id)
            .await
            .map_err(SortRunError::Commit)?;
        let (totals, winners) = self
            .stages
            .sealed_totals(self.output, &seal)
            .await
            .map_err(SortRunError::Commit)?;
        stage.accepted = winners;
        stage.parts = totals.parts;
        stage.rows = totals.rows;
        stage.bytes = totals.bytes;
        Ok(seal)
    }

    /// Runs one native stage (`task_ids` with their envelopes) to one accepted winner per task
    /// and seals it.
    async fn native_stage(
        &self,
        stage_id: &str,
        task_ids: &[String],
        envelope: impl Fn(usize, u64, &str) -> Result<TaskEnvelopeV3, PlanError> + Sync,
        summary: &mut SortSummary,
    ) -> Result<ObjectRefV3, SortRunError> {
        let started = Instant::now();
        let mut stage = StageSummary {
            tasks: task_ids.len() as u64,
            placement: PlacementCounts {
                leaf: 0,
                native: task_ids.len() as u64,
            },
            ..StageSummary::default()
        };
        let envelope = &envelope;
        let mut tasks = vec![SortTaskSummary::default(); task_ids.len()];
        let mut reports = stream::iter(0..task_ids.len())
            .map(|index| async move {
                let task_id = &task_ids[index];
                let report = self
                    .drive(
                        stage_id,
                        task_id,
                        Placement::Native,
                        self.faults(task_id),
                        |fence, invocation| {
                            envelope(index, fence, invocation)
                                .map_err(|e| SortRunError::Invalid(e.to_string()))
                        },
                    )
                    .await?;
                Ok::<_, SortRunError>((index, report))
            })
            .buffer_unordered(self.options.task_concurrency);
        while let Some(report) = reports.next().await {
            let (index, report) = report?;
            add(&mut stage, &report);
            tasks[index] = SortTaskSummary {
                stage_id: stage_id.into(),
                task_id: task_ids[index].clone(),
                attempts: report.attempts,
                fence: report.fence,
                metrics: report
                    .metrics
                    .as_deref()
                    .and_then(SortMetrics::from_header_json)
                    .unwrap_or_default(),
                endpoint: report.endpoint,
            };
        }
        drop(reports);
        let seal = self.seal_stage(stage_id, &mut stage).await?;
        stage.wall = started.elapsed();
        summary.stages.push((stage_id.into(), stage));
        summary.tasks.extend(tasks);
        Ok(seal)
    }

    /// Fault injection: replaces one run part of `stage_id` with a copy that differs in one
    /// byte (the manifest's size and SHA-256 are unchanged, so every reader must refuse it).
    async fn corrupt_part(
        &self,
        root: &OutputRootV3,
        stage_id: &str,
        seal: &ObjectRefV3,
        fingerprint: &str,
    ) -> Result<(), SortRunError> {
        let reference = axon_scan_task::v3::SealedInputRefV3 {
            port: 0,
            input_root: root.url(),
            stage_id: stage_id.into(),
            partition: 0,
            schema_fingerprint: fingerprint.into(),
            seal: seal.clone(),
        };
        let sealed = axon_object_commit::SealedInput::open(
            self.output,
            &reference,
            self.execution_id,
            self.plan_digest,
            root,
        )
        .await
        .map_err(|e| SortRunError::Execution(e.to_string()))?;
        let key = sealed
            .parts()
            .next()
            .await
            .map_err(|e| SortRunError::Execution(e.to_string()))?
            .map(|p| p.entry().key.clone())
            .ok_or_else(|| SortRunError::Execution("no run part to corrupt".into()))?;
        let stored = self
            .output
            .get(&key, 1 << 30)
            .await
            .map_err(|e| SortRunError::Execution(e.to_string()))?
            .ok_or_else(|| SortRunError::Execution(format!("{key} is missing")))?;
        let mut bytes = stored.bytes.to_vec();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0x5a;
        self.output
            .delete(&key)
            .await
            .map_err(|e| SortRunError::Execution(e.to_string()))?;
        self.output
            .put_if_absent(&key, Bytes::from(bytes))
            .await
            .map_err(|e| SortRunError::Execution(e.to_string()))?;
        Ok(())
    }
}

fn reader_for(
    store: Arc<dyn object_store::ObjectStore>,
    table_root: &str,
) -> Result<ObjectStoreRangeReader, SortRunError> {
    let mut url = delta_kernel::try_parse_uri(table_root)
        .map_err(|e| SortRunError::Invalid(e.to_string()))?;
    url.set_path("/");
    url.set_query(None);
    url.set_fragment(None);
    Ok(ObjectStoreRangeReader::new(store, url.as_str()))
}

/// The checks every run makes before it starts anything.
fn preflight(
    options: &SortRunOptions,
    exchange: &ExchangeStage,
    sinks: Vec<&axon_scan_task::v3::SinkSpecV3>,
    authorized: &OutputRootV3,
) -> Result<(), SortRunError> {
    if options.max_concurrency == 0 || options.task_concurrency == 0 {
        return Err(SortRunError::Invalid(
            "max_concurrency and task_concurrency must be positive".into(),
        ));
    }
    // The deadline: the caller's absolute instant, or one derived from `deadline_ms`.
    crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(SortRunError::Invalid)?;
    if matches!(options.executor, Executor::Http { .. }) && !options.faults.kill.is_empty() {
        return Err(SortRunError::HttpKill);
    }
    // Every sink root is authorized, has no reserved segment below the authorized root and
    // shares no objects with the table.
    for sink in exchange
        .tasks
        .iter()
        .map(|t| &t.sink)
        .chain(exchange.empty.iter().map(|e| &e.sink))
        .chain(sinks)
    {
        axon_scan_leaf::export::check_sink_root(sink, authorized, &exchange.table_root)
            .map_err(|e| SortRunError::Invalid(e.to_string()))?;
    }
    // Sorts, merges and windows are native: an HTTP run always needs the native pool.
    if let Executor::Http {
        native_pool: None, ..
    } = &options.executor
    {
        return Err(SortRunError::MissingNativePool);
    }
    Ok(())
}

fn exchange_placement(driver: &Driver<'_>, summary: &mut SortSummary) {
    let mut placement = PlacementCounts::default();
    for index in 0..driver.exchange.tasks.len() {
        match driver.placement(index) {
            Placement::Leaf => placement.leaf += 1,
            Placement::Native => placement.native += 1,
        }
    }
    summary.exchange.tasks =
        (driver.exchange.tasks.len() + usize::from(driver.exchange.empty.is_some())) as u64;
    summary.exchange.placement = placement;
}

/// Plans and runs a distributed `ORDER BY` (top-k with `spec.limit`) of `input`'s rows (see the
/// module docs), committing through `output`, whose keys address `authorized`.
pub async fn run_order_by(
    input: SortInput,
    spec: OrderBySpec,
    options: SortRunOptions,
    output: Arc<dyn CommitStore>,
    authorized: OutputRootV3,
) -> Result<(SealedSort, SortSummary), SortRunError> {
    let started = Instant::now();
    let engine = Arc::new(DefaultEngineBuilder::new(input.store.clone()).build());
    let coordinator = ScanCoordinator::new(&input.table_uri, engine, input.store.clone());
    let mut plan = plan_order_by(&coordinator, input.request.clone(), spec)
        .await
        .map_err(SortRunError::Plan)?;
    let sinks: Vec<_> = plan
        .sorts
        .iter()
        .map(|s| &s.sink)
        .chain(
            plan.passes
                .iter()
                .flat_map(|p| p.tasks.iter().map(|t| &t.sink)),
        )
        .collect();
    preflight(&options, &plan.exchange, sinks, &authorized)?;
    let root = OutputRootV3::parse(&plan.output_root)
        .map_err(|e| SortRunError::Invalid(format!("output root: {e}")))?;
    let reader = reader_for(input.store.clone(), &plan.exchange.table_root)?;
    let clock = axon_object_commit::clock::SystemClock;
    // The result's Parquet parts declare the ordered fingerprint; every other codec as usual.
    let inspector = OrderedParquetInspector {
        order: plan.run.order.clone(),
    };
    let stages = Stages::new(
        output.as_ref(),
        root.clone(),
        &clock,
        &inspector,
        options.lease_ms,
    );
    plan.plan_digest = stages.run_digest(&plan.plan_digest);
    // The caller's absolute instant unchanged (the front door's, fixed at admission), else
    // now + `deadline_ms`.
    let deadline_at_ms = crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(SortRunError::Invalid)?;
    let driver = Driver {
        execution_id: &plan.execution_id,
        plan_digest: &plan.plan_digest,
        options: &options,
        stages: &stages,
        output: output.as_ref(),
        authorized: &authorized,
        reader: &reader,
        exchange: &plan.exchange,
    };
    let mut summary = SortSummary {
        runs: plan.sorts.len(),
        merge_passes: plan.merge_passes(),
        ..SortSummary::default()
    };
    exchange_placement(&driver, &mut summary);
    stages
        .start_owned(&plan.exchange_stage_plan(), deadline_at_ms)
        .await
        .map_err(SortRunError::from_commit)?;
    let outcome = crate::control::guard(&options.control, deadline_at_ms, async {
        for stage in plan.stage_plans() {
            stages
                .register(&stage)
                .await
                .map_err(SortRunError::Commit)?;
        }
        let mut seals = Vec::new();
        let exchange_seal = driver
            .exchange_stage(
                |index, fence, invocation| {
                    plan.exchange_envelope(index, fence, invocation, deadline_at_ms)
                },
                &mut summary,
            )
            .await?;
        seals.push((plan.exchange.stage_id.clone(), exchange_seal.clone()));
        let sort_ids: Vec<String> = plan.sorts.iter().map(|s| s.task_id.clone()).collect();
        let mut seal = driver
            .native_stage(
                &plan.sort_stage_id,
                &sort_ids,
                |index, fence, invocation| {
                    plan.sort_envelope(index, fence, invocation, deadline_at_ms, &exchange_seal)
                },
                &mut summary,
            )
            .await?;
        seals.push((plan.sort_stage_id.clone(), seal.clone()));
        if options.faults.corrupt_run_part {
            driver
                .corrupt_part(&root, &plan.sort_stage_id, &seal, &plan.run.fingerprint())
                .await?;
        }
        for (pass, stage) in plan.passes.iter().enumerate() {
            let ids: Vec<String> = stage.tasks.iter().map(|t| t.task_id.clone()).collect();
            let input_seal = seal.clone();
            seal = driver
                .native_stage(
                    &stage.stage_id,
                    &ids,
                    |index, fence, invocation| {
                        plan.merge_envelope(
                            pass,
                            index,
                            fence,
                            invocation,
                            deadline_at_ms,
                            &input_seal,
                        )
                    },
                    &mut summary,
                )
                .await?;
            seals.push((stage.stage_id.clone(), seal.clone()));
        }
        Ok::<_, SortRunError>(seals)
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
                    Err(reason) => SortRunError::CloseFailed(format!("{interrupt}: {reason}")),
                },
            );
        }
    };
    // A cancellation that arrived after sealing, or a refusal of the publication gate (the
    // front door's durable STOP read), still wins over publication.
    let outcome = match outcome {
        Ok(sealed) => match options.control.admit_publication().await {
            Ok(()) => Ok(sealed),
            Err(reason) => Err(SortRunError::Cancelled(reason)),
        },
        failed => failed,
    };
    let seals = match outcome {
        Ok(seals) => seals,
        Err(e) => {
            // This run created the execution and nothing of it was published: cancel it so
            // nothing of it can become visible.
            let reason = match &e {
                SortRunError::Cancelled(reason) => reason.clone(),
                _ => format!("order by failed: {e}"),
            };
            let closed = stages
                .cancel_confirmed(&plan.execution_id, &reason, deadline_at_ms)
                .await;
            // A cancellation is reported as the durable record establishes it: `Cancelled`
            // (with its own reason), the deadline's `DeadlineExceeded` if that closed it first,
            // or `CloseFailed` when no closure is established.
            return Err(match (e, closed) {
                (_, Ok(crate::control::Interrupt::Cancelled(durable))) if durable != reason => {
                    SortRunError::Cancelled(durable)
                }
                (SortRunError::Cancelled(_), Ok(closed)) => closed.into(),
                (SortRunError::Cancelled(reason), Err(why)) => {
                    SortRunError::CloseFailed(format!("cancelled ({reason}): {why}"))
                }
                (e, _) => e,
            });
        }
    };
    let result_stage = plan.result_stage_id().to_string();
    let seal = seals
        .last()
        .map(|(_, s)| s.clone())
        .ok_or_else(|| SortRunError::Execution("no result stage".into()))?;
    // Publication settles its own outcome; nothing after it cancels.
    match stages
        .publish(&plan.execution_id, &result_stage, &seal)
        .await
    {
        Ok(()) => {}
        Err(ExportError::OutcomeUnknown(reason)) => {
            return Err(SortRunError::OutcomeUnknown {
                stage_id: result_stage,
                seal,
                reason,
            })
        }
        Err(e) => return Err(SortRunError::from_commit(e)),
    }
    summary.wall = started.elapsed();
    Ok((
        SealedSort {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            output_root: plan.output_root.clone(),
            stages: seals,
            result_stage_id: result_stage,
            run: plan.run.clone(),
            offset: plan.offset,
            limit: plan.limit,
            output_fingerprint: plan.output_fingerprint.clone(),
            seal,
        },
        summary,
    ))
}

/// Plans and runs a distributed `ROW_NUMBER()` of `input`'s rows (see the module docs).
pub async fn run_row_number(
    input: SortInput,
    spec: RowNumberSpec,
    options: SortRunOptions,
    output: Arc<dyn CommitStore>,
    authorized: OutputRootV3,
) -> Result<(SealedWindow, SortSummary), SortRunError> {
    let started = Instant::now();
    let engine = Arc::new(DefaultEngineBuilder::new(input.store.clone()).build());
    let coordinator = ScanCoordinator::new(&input.table_uri, engine, input.store.clone());
    let mut plan = plan_row_number(&coordinator, input.request.clone(), spec)
        .await
        .map_err(SortRunError::Plan)?;
    let sinks: Vec<_> = plan.windows.iter().map(|w| &w.sink).collect();
    preflight(&options, &plan.exchange, sinks, &authorized)?;
    let root = OutputRootV3::parse(&plan.output_root)
        .map_err(|e| SortRunError::Invalid(format!("output root: {e}")))?;
    let reader = reader_for(input.store.clone(), &plan.exchange.table_root)?;
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = axon_scan_leaf::export::ExchangePartInspector;
    let stages = Stages::new(output.as_ref(), root, &clock, &inspector, options.lease_ms);
    plan.plan_digest = stages.run_digest(&plan.plan_digest);
    // The caller's absolute instant unchanged (the front door's, fixed at admission), else
    // now + `deadline_ms`.
    let deadline_at_ms = crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(SortRunError::Invalid)?;
    let driver = Driver {
        execution_id: &plan.execution_id,
        plan_digest: &plan.plan_digest,
        options: &options,
        stages: &stages,
        output: output.as_ref(),
        authorized: &authorized,
        reader: &reader,
        exchange: &plan.exchange,
    };
    let mut summary = SortSummary::default();
    exchange_placement(&driver, &mut summary);
    stages
        .start_owned(&plan.exchange_stage_plan(), deadline_at_ms)
        .await
        .map_err(SortRunError::from_commit)?;
    let outcome = crate::control::guard(&options.control, deadline_at_ms, async {
        for stage in [plan.exchange_stage_plan(), plan.window_stage_plan()] {
            stages
                .register(&stage)
                .await
                .map_err(SortRunError::Commit)?;
        }
        let exchange_seal = driver
            .exchange_stage(
                |index, fence, invocation| {
                    plan.exchange_envelope(index, fence, invocation, deadline_at_ms)
                },
                &mut summary,
            )
            .await?;
        let ids: Vec<String> = plan.windows.iter().map(|w| w.task_id.clone()).collect();
        let seal = driver
            .native_stage(
                &plan.window_stage_id,
                &ids,
                |index, fence, invocation| {
                    plan.window_envelope(index, fence, invocation, deadline_at_ms, &exchange_seal)
                },
                &mut summary,
            )
            .await?;
        Ok::<_, SortRunError>((exchange_seal, seal))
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
                    Err(reason) => SortRunError::CloseFailed(format!("{interrupt}: {reason}")),
                },
            );
        }
    };
    // A cancellation that arrived after sealing, or a refusal of the publication gate (the
    // front door's durable STOP read), still wins over publication.
    let outcome = match outcome {
        Ok(sealed) => match options.control.admit_publication().await {
            Ok(()) => Ok(sealed),
            Err(reason) => Err(SortRunError::Cancelled(reason)),
        },
        failed => failed,
    };
    let (exchange_seal, seal) = match outcome {
        Ok(seals) => seals,
        Err(e) => {
            let reason = match &e {
                SortRunError::Cancelled(reason) => reason.clone(),
                _ => format!("window failed: {e}"),
            };
            let closed = stages
                .cancel_confirmed(&plan.execution_id, &reason, deadline_at_ms)
                .await;
            // A cancellation is reported as the durable record establishes it: `Cancelled`
            // (with its own reason), the deadline's `DeadlineExceeded` if that closed it first,
            // or `CloseFailed` when no closure is established.
            return Err(match (e, closed) {
                (_, Ok(crate::control::Interrupt::Cancelled(durable))) if durable != reason => {
                    SortRunError::Cancelled(durable)
                }
                (SortRunError::Cancelled(_), Ok(closed)) => closed.into(),
                (SortRunError::Cancelled(reason), Err(why)) => {
                    SortRunError::CloseFailed(format!("cancelled ({reason}): {why}"))
                }
                (e, _) => e,
            });
        }
    };
    match stages
        .publish(&plan.execution_id, &plan.window_stage_id, &seal)
        .await
    {
        Ok(()) => {}
        Err(ExportError::OutcomeUnknown(reason)) => {
            return Err(SortRunError::OutcomeUnknown {
                stage_id: plan.window_stage_id.clone(),
                seal,
                reason,
            })
        }
        Err(e) => return Err(SortRunError::from_commit(e)),
    }
    summary.wall = started.elapsed();
    Ok((
        SealedWindow {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            output_root: plan.output_root.clone(),
            exchange_stage_id: plan.exchange.stage_id.clone(),
            window_stage_id: plan.window_stage_id.clone(),
            spec: plan.spec.clone(),
            output_fingerprint: plan.output_fingerprint.clone(),
            num_partitions: plan.windows.len() as u32,
            exchange_seal,
            seal,
        },
        summary,
    ))
}

/// Why a published sort or window was refused on readback.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadSortError {
    /// The caller's spec derives another output fingerprint than the reference records.
    #[error(
        "the spec derives output fingerprint {computed}, the sealed reference records {sealed}"
    )]
    FingerprintMismatch { computed: String, sealed: String },
    #[error("invalid spec: {0}")]
    InvalidSpec(String),
    /// A part's rows (in part sequence) are not in the declared order.
    #[error("the result is out of order: {0}")]
    Order(String),
    /// The execution record, seal, a receipt, page or part failed verification or could not be
    /// read or decoded.
    #[error("{0}")]
    Read(String),
}

/// One verified result part: the task that wrote it, its partition, sequence and rows.
#[derive(Debug, Clone)]
pub struct SortedPart {
    pub task_id: String,
    pub partition: u32,
    pub sequence: u64,
    pub batches: Vec<RecordBatch>,
}

/// Reads a published `ORDER BY` result back through the execution record, verifying the seal,
/// every receipt, page and part (size, SHA-256, derived keys, the parts' export fingerprint
/// under the ordered fingerprint the manifest declares), then puts the parts in sequence order
/// and checks every row against the declared order. Returns the rows **in order**, the parts in
/// sequence order, and the readback totals.
pub async fn read_sorted(
    store: &dyn CommitStore,
    sealed: &SealedSort,
    authorized: &OutputRootV3,
) -> Result<(RecordBatch, Vec<SortedPart>, ReadbackTotals), ReadSortError> {
    let (schema, computed) =
        ordered_output(&sealed.run).map_err(|e| ReadSortError::InvalidSpec(e.to_string()))?;
    if computed != sealed.output_fingerprint {
        return Err(ReadSortError::FingerprintMismatch {
            computed,
            sealed: sealed.output_fingerprint.clone(),
        });
    }
    let export = SealedExport {
        execution_id: sealed.execution_id.clone(),
        plan_digest: sealed.plan_digest.clone(),
        stage_id: sealed.result_stage_id.clone(),
        output_root: sealed.output_root.clone(),
        schema_fingerprint: sealed.output_fingerprint.clone(),
        seal: sealed.seal.clone(),
    };
    let inspector = OrderedParquetInspector {
        order: sealed.run.order.clone(),
    };
    let mut parts = Vec::new();
    let totals = read_export_inspected(
        store,
        &export,
        authorized,
        256 << 20,
        &inspector,
        &mut |part| {
            let (_, batches) =
                axon_scan_leaf::export::decode_part(part.bytes, None).map_err(|e| e.to_string())?;
            parts.push(SortedPart {
                task_id: part.task_id,
                partition: part.entry.partition,
                sequence: part.entry.sequence,
                batches,
            });
            Ok(())
        },
    )
    .await
    .map_err(ReadSortError::Read)?;
    parts.sort_by_key(|p| p.sequence);
    let mut order =
        RunOrder::new(&sealed.run).map_err(|e| ReadSortError::InvalidSpec(e.to_string()))?;
    for part in &parts {
        for batch in &part.batches {
            order
                .check(batch, &format!("part {}", part.sequence))
                .map_err(|e| ReadSortError::Order(e.message))?;
        }
    }
    let batches: Vec<RecordBatch> = parts.iter().flat_map(|p| p.batches.clone()).collect();
    let batch = axon_scan_reducer::concatenate_partitions(schema, &batches)
        .map_err(|e| ReadSortError::Read(e.to_string()))?;
    Ok((batch, parts, totals))
}

/// Reads a published window back ([`crate::read_export`]: every document and part verified)
/// and decodes every part. The output schema and fingerprint are derived from the caller's
/// `sealed.spec` and must be the reference's.
pub async fn read_row_number(
    store: &dyn CommitStore,
    sealed: &SealedWindow,
    authorized: &OutputRootV3,
) -> Result<(RecordBatch, Vec<SortedPart>, ReadbackTotals), ReadSortError> {
    let (schema, computed) =
        row_number_output(&sealed.spec).map_err(|e| ReadSortError::InvalidSpec(e.to_string()))?;
    if computed != sealed.output_fingerprint {
        return Err(ReadSortError::FingerprintMismatch {
            computed,
            sealed: sealed.output_fingerprint.clone(),
        });
    }
    let export = SealedExport {
        execution_id: sealed.execution_id.clone(),
        plan_digest: sealed.plan_digest.clone(),
        stage_id: sealed.window_stage_id.clone(),
        output_root: sealed.output_root.clone(),
        schema_fingerprint: sealed.output_fingerprint.clone(),
        seal: sealed.seal.clone(),
    };
    let mut parts = Vec::new();
    let totals = crate::read_export(store, &export, authorized, |part| {
        let (_, batches) =
            axon_scan_leaf::export::decode_part(part.bytes, None).map_err(|e| e.to_string())?;
        parts.push(SortedPart {
            task_id: part.task_id,
            partition: part.entry.partition,
            sequence: part.entry.sequence,
            batches,
        });
        Ok(())
    })
    .await
    .map_err(ReadSortError::Read)?;
    let batches: Vec<RecordBatch> = parts.iter().flat_map(|p| p.batches.clone()).collect();
    let batch = axon_scan_reducer::concatenate_partitions(schema, &batches)
        .map_err(|e| ReadSortError::Read(e.to_string()))?;
    Ok((batch, parts, totals))
}
