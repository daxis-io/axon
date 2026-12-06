//! Distributed inner equijoin over object storage (contract version 3, Milestone 3 PR 4).
//!
//! [`run_join`] plans a three-stage join ([`plan_join`]), starts one execution in the output
//! store once it confirms it owns it, and registers all three stages before any attempt:
//!
//! 1. **Exchange (`left`, `right`).** Every scan task of each input runs as a `ScanToObjects`
//!    task with a row exchange sink on its planned placement (in process, or over HTTP to the
//!    Worker or native pool), writing its filtered rows per hash partition as
//!    `axon-row-exchange-v1` Arrow IPC parts. Each task gets a fence, one invocation (more
//!    under fault injection), and its receipt is offered for acceptance, which decodes every
//!    part and checks every row's partition; `Io`, `Internal` and transient HTTP failures retry
//!    at a new fence. Both stages are then **sealed** (not published).
//! 2. **Admission.** A build stage whose sealed bytes exceed `P × max_build_bytes` has at least
//!    one partition over the join's budget: the run is declined with a typed `LimitExceeded`
//!    before any join starts (each join also declines its own over-budget partition from its
//!    manifests before reading a part).
//! 3. **Join (`join`).** One `RunPartition` `HashJoin` per partition, native placement only,
//!    each reading only its partition of both seals and joining them in DataFusion 56. A failed
//!    or lost join is rerun alone, at a new fence, from the same sealed inputs: the exchanges
//!    never run again. The stage is sealed, every stage's totals are read back and verified, and
//!    only then is the join stage **published** as the execution's result.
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
    plan_join, EmptyExportTask, JoinPlan, JoinSpec, Placement, PlanError, ScanCoordinator,
    ScanRequest,
};
use axon_scan_leaf::{EpochClock, ObjectStoreRangeReader};
use axon_scan_task::v3::{
    HashJoinSpecV3, JoinSideV3, ObjectRefV3, OutputRootV3, PartitioningSpecV3, TaskEnvelopeV3,
    TaskIdentityV3, TaskKindV3, TaskOutputV3, TaskResultV3,
};
use axon_scan_task::LeafErrorKindV1;
use bytes::Bytes;
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::{stream, StreamExt};
use object_store::ObjectStore;

// The export's commit adapter (#162): run-owned digest, creator-only start, settled publication.
use crate::export::commit::{now_ms, Commit as Stages, Offer};
use crate::export::readback::ReadbackTotals;
use crate::export::{ExportError, SealedExport, MAX_EXPORT_DEADLINE_MS};
use crate::reduce::StageSummary;
use crate::{Executor, PlacementCounts};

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

/// Injected faults. Exchange stages by scan task id; the join stage by partition.
#[derive(Debug, Clone, Default)]
pub struct JoinFaults {
    pub left: ExchangeFaults,
    pub right: ExchangeFaults,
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
    pub lease_ms: u64,
    pub faults: JoinFaults,
    /// Test-only placement override for the exchanges: every `n`-th task of each input in plan
    /// order (1-based) goes to the native pool whatever its planned placement.
    pub native_every: Option<usize>,
}

impl Default for JoinOptions {
    fn default() -> Self {
        Self {
            executor: Executor::InProcess,
            max_concurrency: 8,
            join_concurrency: 4,
            max_retries: 2,
            deadline_ms: 600_000,
            lease_ms: 120_000,
            faults: JoinFaults::default(),
            native_every: None,
        }
    }
}

/// What a consumer needs to read the published result ([`read_join`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedJoin {
    pub execution_id: String,
    pub plan_digest: String,
    pub output_root: String,
    pub left_stage_id: String,
    pub right_stage_id: String,
    pub join_stage_id: String,
    /// The join (both exchange specs, the build side and the output names).
    pub spec: HashJoinSpecV3,
    pub output_fingerprint: String,
    pub num_partitions: u32,
    pub partitioning: PartitioningSpecV3,
    /// The exchanges' seals (the joins' only inputs).
    pub left_seal: ObjectRefV3,
    pub right_seal: ObjectRefV3,
    /// The join stage's seal: the published result.
    pub seal: ObjectRefV3,
}

/// One join task: its fences and its accepted invocation's metrics.
#[derive(Debug, Clone, Default)]
pub struct JoinTaskSummary {
    pub partition: u32,
    pub task_id: String,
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
    pub left: StageSummary,
    pub right: StageSummary,
    pub join_stage: StageSummary,
    /// In partition order.
    pub joins: Vec<JoinTaskSummary>,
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
}

impl JoinRunError {
    /// The run-level error of the shared commit adapter's failures.
    fn from_commit(e: ExportError) -> Self {
        match e {
            ExportError::Conflict(m) => JoinRunError::Conflict(m),
            ExportError::Commit(m) => JoinRunError::Commit(m),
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

struct Run<'a> {
    plan: &'a JoinPlan,
    options: &'a JoinOptions,
    stages: &'a Stages<'a>,
    output: &'a dyn CommitStore,
    authorized: &'a OutputRootV3,
    left_reader: &'a ObjectStoreRangeReader,
    right_reader: &'a ObjectStoreRangeReader,
    deadline_at_ms: u64,
}

impl Run<'_> {
    fn placement(&self, side: JoinSideV3, index: usize) -> Placement {
        match self.options.native_every {
            Some(n) if n > 0 && (index + 1).is_multiple_of(n) => Placement::Native,
            _ => self.plan.stage(side).tasks[index].placement,
        }
    }

    fn reader(&self, side: JoinSideV3) -> &ObjectStoreRangeReader {
        match side {
            JoinSideV3::Left => self.left_reader,
            JoinSideV3::Right => self.right_reader,
        }
    }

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
                        let outcome = axon_join_task::execute_run_partition(
                            &envelope,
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
        let plan = self.plan;
        let mut report = TaskReport::default();
        let mut last_error = None;
        for attempt in 0..=self.options.max_retries {
            let Some(fence) = self
                .stages
                .begin(&plan.execution_id, stage_id, task_id)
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

    async fn exchange_task(
        &self,
        side: JoinSideV3,
        index: usize,
    ) -> Result<(JoinSideV3, TaskReport), JoinRunError> {
        let plan = self.plan;
        let stage = plan.stage(side);
        let task_id = stage.tasks[index].task_id().to_string();
        let f = match side {
            JoinSideV3::Left => &self.options.faults.left,
            JoinSideV3::Right => &self.options.faults.right,
        };
        let placement = self.placement(side, index);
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
        // The envelope is the plan's, unchanged: its buffer is fixed by placement at planning,
        // so every attempt (on any executor) writes the same bytes.
        let report = self
            .drive(
                &stage.stage_id,
                &task_id,
                placement,
                Some(side),
                faults,
                |fence, invocation| {
                    plan.exchange_envelope(side, index, fence, invocation, self.deadline_at_ms)
                        .map_err(|e| JoinRunError::Invalid(e.to_string()))
                },
            )
            .await?;
        Ok((side, report))
    }

    async fn join_task(
        &self,
        index: usize,
        left_seal: &ObjectRefV3,
        right_seal: &ObjectRefV3,
    ) -> Result<(usize, TaskReport), JoinRunError> {
        let plan = self.plan;
        let join = &plan.joins[index];
        let f = &self.options.faults;
        let p = join.partition;
        let faults = TaskFaults {
            copies: if f.duplicate_join_invocation.contains(&p) {
                2
            } else {
                1
            },
            deliveries: if f.duplicate_join_delivery.contains(&p) {
                2
            } else {
                1
            },
            lose_first: f.lose_first_join_answer.contains(&p),
            kill_first: f.kill_join.contains(&p),
            cross: false,
        };
        let report = self
            .drive(
                &plan.join_stage_id,
                &join.task_id,
                Placement::Native,
                None,
                faults,
                |fence, invocation| {
                    plan.join_envelope(
                        index,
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

    /// Completes an exchange's known-empty task (its snapshot selects no files) with an empty
    /// receipt written and accepted by the coordinator.
    async fn empty_task(
        &self,
        stage_id: &str,
        empty: &EmptyExportTask,
    ) -> Result<(), JoinRunError> {
        let plan = self.plan;
        let Some(fence) = self
            .stages
            .begin(&plan.execution_id, stage_id, &empty.task_id)
            .await
            .map_err(JoinRunError::Commit)?
        else {
            return Ok(());
        };
        let identity = TaskIdentityV3 {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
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

    /// Fault injection: replaces the left exchange's first part with a copy that differs in one
    /// byte (the manifest's size and SHA-256 are unchanged, so every reader must refuse it).
    async fn corrupt_left_part(&self, left_seal: &ObjectRefV3) -> Result<(), JoinRunError> {
        let plan = self.plan;
        let root = OutputRootV3::parse(&plan.output_root)
            .map_err(|e| JoinRunError::Execution(e.to_string()))?;
        let mut input = None;
        for partition in 0..plan.num_partitions {
            let reference = axon_scan_task::v3::SealedInputRefV3 {
                port: 0,
                input_root: plan.output_root.clone(),
                stage_id: plan.left.stage_id.clone(),
                partition,
                schema_fingerprint: plan.left.fingerprint.clone(),
                seal: left_seal.clone(),
            };
            let sealed = axon_object_commit::SealedInput::open(
                self.output,
                &reference,
                &plan.execution_id,
                &plan.plan_digest,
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
            JoinRunError::Execution("the left exchange has no part to corrupt".into())
        })?;
        let stored = self
            .output
            .get(&key, 1 << 30)
            .await
            .map_err(|e| JoinRunError::Execution(e.to_string()))?
            .ok_or_else(|| JoinRunError::Execution(format!("{key} is missing")))?;
        let mut bytes = stored.bytes.to_vec();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0x5a;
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

/// Plans and runs an inner equijoin of `left` and `right` as three stages over object storage
/// (see the module docs), committing through `output`, whose keys address `authorized` (which
/// must contain `spec.output_root`).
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
    if matches!(options.executor, Executor::Http { .. }) && !options.faults.kill_join.is_empty() {
        return Err(JoinRunError::HttpKill);
    }
    let coordinator = |input: &JoinInput| {
        let engine = Arc::new(DefaultEngineBuilder::new(input.store.clone()).build());
        ScanCoordinator::new(&input.table_uri, engine, input.store.clone())
    };
    let (left_coordinator, right_coordinator) = (coordinator(&left), coordinator(&right));
    let mut plan = plan_join(
        (&left_coordinator, left.request.clone()),
        (&right_coordinator, right.request.clone()),
        spec,
    )
    .await
    .map_err(JoinRunError::Plan)?;
    if options.deadline_ms == 0 || options.deadline_ms > MAX_EXPORT_DEADLINE_MS {
        return Err(JoinRunError::Invalid(format!(
            "deadline_ms must be in 1..={MAX_EXPORT_DEADLINE_MS}"
        )));
    }
    let root = OutputRootV3::parse(&plan.output_root)
        .map_err(|e| JoinRunError::Invalid(format!("output root: {e}")))?;
    // Before anything is registered: every sink root is authorized, has no reserved segment
    // below the authorized root and shares no objects with either table.
    for side in [JoinSideV3::Left, JoinSideV3::Right] {
        let stage = plan.stage(side);
        for sink in stage
            .tasks
            .iter()
            .map(|t| &t.sink)
            .chain(stage.empty.iter().map(|e| &e.sink))
            .chain(plan.joins.iter().map(|j| &j.sink))
        {
            axon_scan_leaf::export::check_sink_root(sink, &authorized, &stage.table_root)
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
    let left_reader = reader_for(left.store.clone(), &plan.left.table_root)?;
    let right_reader = reader_for(right.store.clone(), &plan.right.table_root)?;
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = axon_scan_leaf::export::ExchangePartInspector;
    let stages = Stages::new(output.as_ref(), root, &clock, &inspector, options.lease_ms);
    // The run commits under its own digest (the plan's, bound to this run's owner token), as an
    // export does: the execution record it creates is provably this run's, so only this run
    // grants fences, cancels or publishes; every stage plan, envelope and seal carries it.
    plan.plan_digest = stages.run_digest(&plan.plan_digest);
    let deadline_at_ms = now_ms()
        .checked_add(options.deadline_ms)
        .ok_or_else(|| JoinRunError::Invalid("the deadline overflows".into()))?;
    let run = Run {
        plan: &plan,
        options: &options,
        stages: &stages,
        output: output.as_ref(),
        authorized: &authorized,
        left_reader: &left_reader,
        right_reader: &right_reader,
        deadline_at_ms,
    };
    let mut summary = JoinSummary {
        build_side: Some(plan.spec.build_side),
        ..JoinSummary::default()
    };
    for side in [JoinSideV3::Left, JoinSideV3::Right] {
        let stage = plan.stage(side);
        let mut placement = PlacementCounts::default();
        for index in 0..stage.tasks.len() {
            match run.placement(side, index) {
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
    // The execution is this run's only if its record carries this run's digest: any other record
    // under the id (another caller's, even of the identical plan and deadline) is a conflict,
    // returned without touching it, so only the creating run grants fences or cancels.
    stages
        .start_owned(&plan.exchange_stage_plan(JoinSideV3::Left), deadline_at_ms)
        .await
        .map_err(JoinRunError::from_commit)?;
    let sealed_reference =
        |left_seal: ObjectRefV3, right_seal: ObjectRefV3, seal: ObjectRefV3| SealedJoin {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            output_root: plan.output_root.clone(),
            left_stage_id: plan.left.stage_id.clone(),
            right_stage_id: plan.right.stage_id.clone(),
            join_stage_id: plan.join_stage_id.clone(),
            spec: plan.spec.clone(),
            output_fingerprint: plan.output_fingerprint.clone(),
            num_partitions: plan.num_partitions,
            partitioning: plan.output_partitioning.clone(),
            left_seal,
            right_seal,
            seal,
        };
    let outcome = async {
        for stage in [
            plan.exchange_stage_plan(JoinSideV3::Left),
            plan.exchange_stage_plan(JoinSideV3::Right),
            plan.join_stage_plan(),
        ] {
            stages
                .register(&stage)
                .await
                .map_err(JoinRunError::Commit)?;
        }
        // Stage 1: both exchanges, tasks of both inputs in flight together.
        let stage_started = Instant::now();
        for side in [JoinSideV3::Left, JoinSideV3::Right] {
            let stage = plan.stage(side);
            if let Some(empty) = &stage.empty {
                run.empty_task(&stage.stage_id, empty).await?;
            }
        }
        let tasks: Vec<(JoinSideV3, usize)> = [JoinSideV3::Left, JoinSideV3::Right]
            .into_iter()
            .flat_map(|side| (0..plan.stage(side).tasks.len()).map(move |i| (side, i)))
            .collect();
        let mut reports = stream::iter(tasks)
            .map(|(side, index)| run.exchange_task(side, index))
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
        let left_seal = stages
            .seal(&plan.execution_id, &plan.left.stage_id)
            .await
            .map_err(JoinRunError::Commit)?;
        let right_seal = stages
            .seal(&plan.execution_id, &plan.right.stage_id)
            .await
            .map_err(JoinRunError::Commit)?;
        let exchange_wall = stage_started.elapsed();
        summary.left.wall = exchange_wall;
        summary.right.wall = exchange_wall;
        for (stage, sealed) in [
            (&mut summary.left, &left_seal),
            (&mut summary.right, &right_seal),
        ] {
            let (totals, winners) = stages
                .sealed_totals(output.as_ref(), sealed)
                .await
                .map_err(JoinRunError::Commit)?;
            stage.accepted = winners;
            stage.parts = totals.parts;
            stage.rows = totals.rows;
            stage.bytes = totals.bytes;
        }
        if options.faults.corrupt_left_part {
            run.corrupt_left_part(&left_seal).await?;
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
        // Stage 2: one join per partition, from the sealed inputs only.
        let stage_started = Instant::now();
        let mut joins = vec![JoinTaskSummary::default(); plan.joins.len()];
        let mut reports = stream::iter(0..plan.joins.len())
            .map(|index| run.join_task(index, &left_seal, &right_seal))
            .buffer_unordered(options.join_concurrency);
        while let Some(report) = reports.next().await {
            let (index, report) = report?;
            add(&mut summary.join_stage, &report);
            let join = &plan.joins[index];
            joins[index] = JoinTaskSummary {
                partition: join.partition,
                task_id: join.task_id.clone(),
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
        let seal = stages
            .seal(&plan.execution_id, &plan.join_stage_id)
            .await
            .map_err(JoinRunError::Commit)?;
        // The join stage's totals are the frozen winners', read back from the verified seal
        // **before** publication, so nothing after a successful publish can fail.
        let (totals, winners) = stages
            .sealed_totals(output.as_ref(), &seal)
            .await
            .map_err(JoinRunError::Commit)?;
        let j = &mut summary.join_stage;
        j.accepted = winners;
        j.parts = totals.parts;
        j.rows = totals.rows;
        j.bytes = totals.bytes;
        summary.join_stage.wall = stage_started.elapsed();
        summary.joins = joins;
        Ok::<_, JoinRunError>((left_seal, right_seal, seal))
    }
    .await;
    let (left_seal, right_seal, seal) = match outcome {
        Ok(seals) => seals,
        Err(e) => {
            // This run created the execution and nothing of it was published: cancel it so
            // nothing of it can become visible.
            let _ = stages
                .cancel(&plan.execution_id, &format!("join failed: {e}"))
                .await;
            return Err(e);
        }
    };
    // Publication settles its own outcome, as an export's does: a failed or unacknowledged
    // publish is reconciled against the record (this seal published is success; any other
    // terminal state is a definitive failure, with no cancellation attempt), and only while the
    // record reads `Running` or cannot be read is it settled by cancelling; if neither outcome
    // can be established it is `OutcomeUnknown`. Nothing after it cancels.
    match stages
        .publish(&plan.execution_id, &plan.join_stage_id, &seal)
        .await
    {
        Ok(()) => {}
        Err(ExportError::OutcomeUnknown(reason)) => {
            return Err(JoinRunError::OutcomeUnknown {
                sealed: Box::new(sealed_reference(left_seal, right_seal, seal)),
                reason,
            })
        }
        Err(e) => return Err(JoinRunError::from_commit(e)),
    }
    summary.wall = started.elapsed();
    Ok((sealed_reference(left_seal, right_seal, seal), summary))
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
