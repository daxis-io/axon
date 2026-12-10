//! Workload 4: a manifest-only Parquet export (contract version 3).
//!
//! [`run_export`] plans the export ([`ScanCoordinator::plan_export`]), registers the execution and
//! its one stage in the output store, and drives every task through the commit protocol: grant
//! a fence, dispatch one invocation (in process, or over HTTP to the Worker or native pool its
//! placement selects), offer the returned receipt for acceptance, and retry retryable failures at
//! a new fence. Once every planned task has exactly one accepted invocation it seals the stage and
//! publishes it. It returns only the sealed export's reference and summary counters: results
//! carry receipt references, never rows, so what the coordinator holds grows with the number of
//! tasks and never with the output ([`ExportSummary::max_result_bytes`] is the measured bound).
//!
//! Faults ([`ExportFaults`]) inject concurrent duplicate invocations, duplicate deliveries and
//! lost answers; exactly one receipt per task is accepted whatever happens. A failure that is not
//! retryable cancels the execution, so nothing of it can ever be published.
pub(crate) mod commit;
pub mod readback;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axon_object_commit::CommitStore;
use axon_scan_coordinator::{ExportPlan, ExportSpec, Placement, ScanCoordinator, ScanRequest};
use axon_scan_leaf::{EpochClock, ObjectStoreRangeReader};
use axon_scan_task::v3::{ObjectRefV3, OutputRootV3, TaskOutputV3, TaskResultV3};
use axon_scan_task::LeafErrorKindV1;
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::{stream, StreamExt};
use object_store::ObjectStore;

pub use readback::{read_export, ReadbackTotals, VerifiedExportPart};

use crate::{Executor, PlacementCounts};
use commit::{Commit, Offer};

/// Injected faults, by task id.
#[derive(Debug, Clone, Default)]
pub struct ExportFaults {
    /// Dispatch a second invocation of the same attempt concurrently: both write, exactly one
    /// is accepted and the other's parts are never visible.
    pub duplicate_invocation: BTreeSet<String>,
    /// Deliver an accepted result a second time (acceptance is idempotent).
    pub duplicate_delivery: BTreeSet<String>,
    /// Drop the first attempt's answer as if it were lost: the task is retried at a new fence,
    /// and the first attempt's receipt, though complete, is never accepted.
    pub lose_first_answer: BTreeSet<String>,
}

#[derive(Debug, Clone)]
pub struct ExportOptions {
    pub executor: Executor,
    pub max_concurrency: usize,
    /// New attempts (fences) after a retryable failure.
    pub max_retries: u32,
    /// Native tasks run with at least this `max_buffered_bytes`.
    pub native_max_buffered_bytes: u64,
    /// The execution deadline, from the start of the run: at most [`MAX_EXPORT_DEADLINE_MS`].
    pub deadline_ms: u64,
    /// The execution's absolute deadline (Unix ms), used unchanged when given (the front door
    /// passes the instant it fixed at admission); `deadline_ms` is then ignored.
    pub deadline_at_ms: Option<u64>,
    /// Each attempt's lease.
    pub lease_ms: u64,
    pub faults: ExportFaults,
    /// Test-only placement override: every `n`-th task in plan order (1-based) goes to the
    /// native pool whatever its planned placement.
    pub native_every: Option<usize>,
    /// External cancellation ([`crate::control`]): cancelling it closes the execution through
    /// the commit adapter, so nothing of it is published.
    pub control: crate::RunControl,
}

impl Default for ExportOptions {
    fn default() -> Self {
        Self {
            executor: Executor::InProcess,
            max_concurrency: 8,
            max_retries: 2,
            native_max_buffered_bytes: 256 << 20,
            deadline_ms: 600_000,
            deadline_at_ms: None,
            lease_ms: 120_000,
            faults: ExportFaults::default(),
            native_every: None,
            control: crate::RunControl::default(),
        }
    }
}

/// The longest execution deadline a run accepts (7 days): deadlines are real instants, never a
/// saturated sentinel two runs could share.
pub const MAX_EXPORT_DEADLINE_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// What a consumer needs to read a published export ([`read_export`]).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SealedExport {
    pub execution_id: String,
    pub plan_digest: String,
    pub stage_id: String,
    pub output_root: String,
    pub schema_fingerprint: String,
    /// The stage's immutable seal (key, size, SHA-256).
    pub seal: ObjectRefV3,
}

/// Per-endpoint export counters (HTTP).
#[derive(Debug, Clone, Default)]
pub struct EndpointExport {
    /// Invocations this endpoint answered with a receipt.
    pub receipts: u64,
    pub peak_sink_bytes: u64,
    pub max_part_bytes: u64,
    /// A Worker's WASM linear memory after its largest export (its high-water mark).
    pub wasm_memory_bytes: u64,
    pub wall: Duration,
}

/// Summary counters of one export. Bounded: nothing here grows with the output.
#[derive(Debug, Clone, Default)]
pub struct ExportSummary {
    pub tasks: u64,
    pub parts: u64,
    pub rows: u64,
    pub bytes: u64,
    pub placement: PlacementCounts,
    /// Fences granted.
    pub attempts: u64,
    /// Invocations dispatched (duplicates included).
    pub invocations: u64,
    /// Accepted winners in the published seal (exactly one per planned task).
    pub accepted: u64,
    /// Receipts offered and refused: losing duplicates and stale fences.
    pub refused: u64,
    /// Answers dropped by fault injection.
    pub dropped: u64,
    /// Repeated deliveries acknowledged as already accepted.
    pub redelivered: u64,
    /// Attempts after the first.
    pub retries: u64,
    /// HTTP resends the client made within invocations (its dispatch history, beyond the first
    /// request of each).
    pub http_resends: u64,
    /// Bytes of every task result the coordinator received.
    pub coordinator_payload_bytes: u64,
    /// The largest single result: the coordinator's per-task bound.
    pub max_result_bytes: u64,
    /// The largest export sink peak of any invocation.
    pub peak_sink_bytes: u64,
    pub max_part_bytes: u64,
    /// The largest leaf buffer peak (decoder, deletion vector and sink).
    pub peak_task_buffered: u64,
    pub endpoints: BTreeMap<String, EndpointExport>,
    pub wall: Duration,
}

#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    #[error("planning the export: {0}")]
    Plan(String),
    #[error("plan requires native placement but no native HTTP pool is configured")]
    MissingNativePool,
    #[error("task {task_id} failed ({kind:?}): {message}")]
    Task {
        task_id: String,
        kind: LeafErrorKindV1,
        message: String,
    },
    #[error("commit protocol: {0}")]
    Commit(String),
    /// The execution id is taken by another run (live, published or closed): this run never
    /// touched it.
    #[error("execution conflict: {0}")]
    Conflict(String),
    /// Publication was attempted but storage prevented establishing whether it took effect: the
    /// execution record (read later) settles whether the export is visible.
    #[error("publication outcome unknown: {0}")]
    OutcomeUnknown(String),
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

impl From<crate::control::Interrupt> for ExportError {
    fn from(interrupt: crate::control::Interrupt) -> Self {
        match interrupt {
            crate::control::Interrupt::Cancelled(reason) => ExportError::Cancelled(reason),
            crate::control::Interrupt::DeadlineExceeded { deadline_at_ms } => {
                ExportError::DeadlineExceeded { deadline_at_ms }
            }
        }
    }
}

/// One invocation's answer, as the coordinator receives it.
struct Answer {
    result: TaskResultV3,
    /// HTTP requests the client sent for this invocation (its resends included); 0 in process.
    http_requests: u64,
    payload_bytes: u64,
    endpoint: Option<String>,
    wall: Duration,
    metrics: Option<serde_json::Value>,
}

#[derive(Default)]
struct TaskReport {
    totals: Option<axon_scan_task::v3::ManifestTotalsV3>,
    http_resends: u64,
    attempts: u64,
    invocations: u64,
    refused: u64,
    dropped: u64,
    redelivered: u64,
    payload_bytes: u64,
    max_result_bytes: u64,
    peak_sink_bytes: u64,
    max_part_bytes: u64,
    peak_task_buffered: u64,
    endpoints: BTreeMap<String, EndpointExport>,
}

fn counter(metrics: &Option<serde_json::Value>, name: &str) -> u64 {
    metrics
        .as_ref()
        .and_then(|m| m.get(name))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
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
        if let Some(url) = &answer.endpoint {
            let e = self.endpoints.entry(url.clone()).or_default();
            e.receipts += u64::from(answer.result.outcome.is_ok());
            e.peak_sink_bytes = e.peak_sink_bytes.max(counter(m, "peak_sink_bytes"));
            e.max_part_bytes = e.max_part_bytes.max(counter(m, "max_part_bytes"));
            e.wasm_memory_bytes = e.wasm_memory_bytes.max(counter(m, "wasm_memory_bytes"));
            e.wall += answer.wall;
        }
    }
}

struct Run<'a> {
    plan: &'a ExportPlan,
    options: &'a ExportOptions,
    commit: &'a Commit<'a>,
    output: &'a dyn CommitStore,
    authorized: &'a OutputRootV3,
    reader: &'a ObjectStoreRangeReader,
    deadline_at_ms: u64,
}

impl Run<'_> {
    fn placement(&self, index: usize) -> Placement {
        match self.options.native_every {
            Some(n) if n > 0 && (index + 1).is_multiple_of(n) => Placement::Native,
            _ => self.plan.tasks[index].placement,
        }
    }

    async fn dispatch(
        &self,
        envelope: axon_scan_task::v3::TaskEnvelopeV3,
        placement: Placement,
    ) -> Result<Answer, ExportError> {
        let started = Instant::now();
        match &self.options.executor {
            Executor::InProcess => {
                let outcome = axon_scan_leaf::execute_scan_to_objects(
                    &envelope,
                    self.reader,
                    self.output,
                    self.authorized,
                    &EpochClock,
                    axon_scan_leaf::ExportOptions::default(),
                )
                .await
                .map_err(|e| ExportError::Execution(e.to_string()))?;
                let payload = serde_json::to_vec(&outcome.result)
                    .map_err(|e| ExportError::Execution(e.to_string()))?;
                let metrics = serde_json::from_str(&outcome.metrics.header_json(&[])).ok();
                Ok(Answer {
                    result: outcome.result,
                    http_requests: 0,
                    payload_bytes: payload.len() as u64,
                    endpoint: None,
                    wall: started.elapsed(),
                    metrics,
                })
            }
            Executor::Http {
                leaf_pool,
                native_pool,
            } => {
                let pool = match placement {
                    Placement::Leaf => leaf_pool,
                    Placement::Native => {
                        native_pool.as_ref().ok_or(ExportError::MissingNativePool)?
                    }
                };
                let _slot = pool.acquire_call_slot().await;
                let (response, dispatches) = pool.execute_v3(&envelope).await?;
                Ok(Answer {
                    http_requests: dispatches.len() as u64,
                    metrics: response
                        .export_metrics
                        .as_deref()
                        .and_then(|m| serde_json::from_str(m).ok()),
                    result: response.result,
                    payload_bytes: response.response_bytes as u64,
                    endpoint: Some(response.endpoint),
                    wall: started.elapsed(),
                })
            }
        }
    }

    /// Completes the known-empty task of an export whose snapshot selects no files: the
    /// coordinator writes its empty receipt through the commit protocol's writer and accepts it.
    async fn empty_task(
        &self,
        empty: &axon_scan_coordinator::EmptyExportTask,
    ) -> Result<(), ExportError> {
        let plan = self.plan;
        let Some(fence) = self
            .commit
            .begin(&plan.execution_id, &plan.stage_id, &empty.task_id)
            .await
            .map_err(ExportError::Commit)?
        else {
            return Ok(());
        };
        let identity = axon_scan_task::v3::TaskIdentityV3 {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            stage_id: plan.stage_id.clone(),
            task_id: empty.task_id.clone(),
            fence,
            invocation_id: format!("f{fence}-i1"),
        };
        let receipt = self
            .commit
            .write_empty_receipt(self.output, identity.clone(), &empty.sink, self.authorized)
            .await
            .map_err(ExportError::Commit)?;
        match self
            .commit
            .offer(&identity, &receipt)
            .await
            .map_err(ExportError::Commit)?
        {
            Offer::Accepted { .. } => Ok(()),
            Offer::Lost(reason) => Err(ExportError::Commit(reason)),
        }
    }

    async fn task(&self, index: usize) -> Result<TaskReport, ExportError> {
        let plan = self.plan;
        let task_id = plan.tasks[index].task_id().to_string();
        let faults = &self.options.faults;
        let placement = self.placement(index);
        let mut report = TaskReport::default();
        let mut last_error = None;
        for attempt in 0..=self.options.max_retries {
            let Some(fence) = self
                .commit
                .begin(&plan.execution_id, &plan.stage_id, &task_id)
                .await
                .map_err(ExportError::Commit)?
            else {
                // Already accepted (for example by an earlier coordinator).
                return Ok(report);
            };
            report.attempts += 1;
            let mut envelope = plan
                .envelope(index, fence, &format!("f{fence}-i1"), self.deadline_at_ms)
                .map_err(|e| ExportError::Plan(e.to_string()))?;
            if placement == Placement::Native {
                if let axon_scan_task::v3::TaskKindV3::ScanToObjects { scan, .. } =
                    &mut envelope.task
                {
                    scan.limits.max_buffered_bytes = scan
                        .limits
                        .max_buffered_bytes
                        .max(self.options.native_max_buffered_bytes);
                }
            }
            let copies = if faults.duplicate_invocation.contains(&task_id) {
                2
            } else {
                1
            };
            let answers = futures::future::join_all((1..=copies).map(|i| {
                let mut copy = envelope.clone();
                copy.identity.invocation_id = format!("f{fence}-i{i}");
                self.dispatch(copy, placement)
            }))
            .await;
            let mut won = false;
            for answer in answers {
                let answer = match answer {
                    Ok(answer) => answer,
                    // A transient failure after the client's own resends (no complete answer,
                    // the call deadline, or a 503): retry at a new fence.
                    Err(ExportError::Http(e)) if transient(&e) => {
                        last_error = Some(e.to_string());
                        continue;
                    }
                    // Anything else (authentication, a refused task, an invalid answer) does
                    // not change at a new fence.
                    Err(e) => return Err(e),
                };
                report.note(&answer);
                if attempt == 0 && faults.lose_first_answer.contains(&task_id) {
                    report.dropped += 1;
                    last_error = Some("answer dropped by fault injection".into());
                    continue;
                }
                match &answer.result.outcome {
                    Ok(TaskOutputV3::ObjectsWritten { receipt }) => {
                        let identity = &answer.result.identity;
                        let deliveries = if faults.duplicate_delivery.contains(&task_id) {
                            2
                        } else {
                            1
                        };
                        for _ in 0..deliveries {
                            match self
                                .commit
                                .offer(identity, receipt)
                                .await
                                .map_err(ExportError::Commit)?
                            {
                                Offer::Accepted { newly, totals } => {
                                    if newly {
                                        report.totals = Some(totals);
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
                        last_error = Some(format!("{:?}: {}", e.kind, e.message));
                    }
                    Err(e) => {
                        return Err(ExportError::Task {
                            task_id,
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
        Err(ExportError::Execution(format!(
            "task {task_id} has no accepted receipt after {} attempts: {}",
            report.attempts,
            last_error.unwrap_or_default()
        )))
    }
}

/// Client errors worth a new attempt: no complete answer, the call deadline, or a 503 that says
/// the executor was busy or its lease ran out. Structured 503s for configuration
/// (`invalid_output_config`, `output_not_configured`, `invalid_config`,
/// `secret_not_configured`) do not change at a new fence.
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

/// Plans and runs an export of `request` through `spec`, reading the table through
/// `table_store` (mapped as for [`crate::run_query_with_store`]) and committing through `output`,
/// whose keys address `authorized` (which must contain `spec.output_root`).
pub async fn run_export(
    table_uri: &str,
    request: ScanRequest,
    spec: ExportSpec,
    options: ExportOptions,
    table_store: Arc<dyn ObjectStore>,
    output: Arc<dyn CommitStore>,
    authorized: OutputRootV3,
) -> Result<(SealedExport, ExportSummary), ExportError> {
    let started = Instant::now();
    if options.max_concurrency == 0 {
        return Err(ExportError::Execution(
            "max_concurrency must be positive".into(),
        ));
    }
    let engine = Arc::new(DefaultEngineBuilder::new(table_store.clone()).build());
    let coordinator = ScanCoordinator::new(table_uri, engine, table_store.clone());
    let mut plan = coordinator
        .plan_export(request, spec)
        .await
        .map_err(|e| ExportError::Plan(e.to_string()))?;
    // The deadline: the caller's absolute instant, or one derived from `deadline_ms`.
    crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(ExportError::Execution)?;
    let root = OutputRootV3::parse(&plan.output_root)
        .map_err(|e| ExportError::Plan(format!("output root: {e}")))?;
    if !authorized.contains(&root) {
        return Err(ExportError::Plan(format!(
            "output root {} is not inside the authorized root {}",
            root.url(),
            authorized.url()
        )));
    }
    // Before anything is registered: every sink root is authorized, has no reserved segment
    // below the authorized root and shares no objects with the table.
    for sink in plan
        .tasks
        .iter()
        .map(|t| &t.sink)
        .chain(plan.empty.iter().map(|e| &e.sink))
    {
        axon_scan_leaf::export::check_sink_root(sink, &authorized, &plan.table_root)
            .map_err(|e| ExportError::Plan(e.to_string()))?;
    }
    let mut url = delta_kernel::try_parse_uri(&plan.table_root)
        .map_err(|e| ExportError::Plan(e.to_string()))?;
    url.set_path("/");
    url.set_query(None);
    url.set_fragment(None);
    let reader = ObjectStoreRangeReader::new(table_store, url.as_str());
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = axon_scan_leaf::export::ParquetPartInspector;
    let commit = Commit::new(output.as_ref(), root, &clock, &inspector, options.lease_ms);
    // The run commits under its own digest (the plan's, bound to this run's owner token): the
    // execution record it creates is provably this run's, so only this run ever cancels it.
    plan.plan_digest = commit.run_digest(&plan.plan_digest);
    // The caller's absolute instant unchanged (the front door's, fixed at admission), else
    // now + `deadline_ms`.
    let deadline_at_ms = crate::control::absolute_deadline(
        options.deadline_at_ms,
        options.deadline_ms,
        MAX_EXPORT_DEADLINE_MS,
    )
    .map_err(ExportError::Execution)?;
    let run = Run {
        plan: &plan,
        options: &options,
        commit: &commit,
        output: output.as_ref(),
        authorized: &authorized,
        reader: &reader,
        deadline_at_ms,
    };
    let mut summary = ExportSummary {
        tasks: (plan.tasks.len() + usize::from(plan.empty.is_some())) as u64,
        ..ExportSummary::default()
    };
    // Placement prerequisites are checked before the execution is started.
    for index in 0..plan.tasks.len() {
        match run.placement(index) {
            Placement::Leaf => summary.placement.leaf += 1,
            Placement::Native => summary.placement.native += 1,
        }
    }
    if summary.placement.native > 0 {
        if let Executor::Http {
            native_pool: None, ..
        } = &options.executor
        {
            return Err(ExportError::MissingNativePool);
        }
    }
    let stage = plan.stage_plan();
    // The execution is this run's only once the start is confirmed: a conflict with another
    // caller's execution under the same id is returned without touching it.
    commit.start_owned(&stage, deadline_at_ms).await?;
    let sealed = crate::control::guard(&options.control, deadline_at_ms, async {
        commit.register(&stage).await.map_err(ExportError::Commit)?;
        if let Some(empty) = &plan.empty {
            run.empty_task(empty).await?;
        }
        let mut reports = stream::iter(0..plan.tasks.len())
            .map(|index| run.task(index))
            .buffer_unordered(options.max_concurrency);
        while let Some(report) = reports.next().await {
            let report = report?;
            summary.attempts += report.attempts;
            summary.retries += report.attempts.saturating_sub(1);
            summary.invocations += report.invocations;
            summary.http_resends += report.http_resends;
            summary.refused += report.refused;
            summary.dropped += report.dropped;
            summary.redelivered += report.redelivered;
            summary.coordinator_payload_bytes += report.payload_bytes;
            summary.max_result_bytes = summary.max_result_bytes.max(report.max_result_bytes);
            summary.peak_sink_bytes = summary.peak_sink_bytes.max(report.peak_sink_bytes);
            summary.max_part_bytes = summary.max_part_bytes.max(report.max_part_bytes);
            summary.peak_task_buffered = summary.peak_task_buffered.max(report.peak_task_buffered);
            for (url, e) in report.endpoints {
                let total = summary.endpoints.entry(url).or_default();
                total.receipts += e.receipts;
                total.peak_sink_bytes = total.peak_sink_bytes.max(e.peak_sink_bytes);
                total.max_part_bytes = total.max_part_bytes.max(e.max_part_bytes);
                total.wasm_memory_bytes = total.wasm_memory_bytes.max(e.wasm_memory_bytes);
                total.wall += e.wall;
            }
        }
        drop(reports);
        let seal = commit
            .seal(&plan.execution_id, &plan.stage_id)
            .await
            .map_err(ExportError::Commit)?;
        // The export's totals are the frozen winners', read back from the verified seal
        // **before** publication.
        let (totals, winners) = commit
            .sealed_totals(output.as_ref(), &seal)
            .await
            .map_err(ExportError::Commit)?;
        Ok::<_, ExportError>((seal, totals, winners))
    })
    .await;
    let sealed = match sealed {
        Ok(sealed) => sealed,
        Err(interrupt) => {
            // Interrupted (a cancellation or the deadline): close the execution through the
            // adapter so nothing of it can be published. The terminal state is claimed only once
            // the closure (or the record) confirms it.
            // The terminal state the durable record establishes (not the interrupt's own
            // view); `CloseFailed` only when no closure is established.
            return Err(
                match commit
                    .close_interrupted(&plan.execution_id, &interrupt, deadline_at_ms)
                    .await
                {
                    Ok(closed) => closed.into(),
                    Err(reason) => ExportError::CloseFailed(format!("{interrupt}: {reason}")),
                },
            );
        }
    };
    // A cancellation that arrived after sealing, or a refusal of the publication gate (the
    // front door's durable STOP read), still wins over publication.
    let sealed = match sealed {
        Ok(sealed) => match options.control.admit_publication().await {
            Ok(()) => Ok(sealed),
            Err(reason) => Err(ExportError::Cancelled(reason)),
        },
        failed => failed,
    };
    let (seal, totals, winners) = match sealed {
        Ok(sealed) => sealed,
        Err(e) => {
            // This run created the execution and nothing of it was published: cancel it so
            // nothing of it can become visible.
            let reason = match &e {
                ExportError::Cancelled(reason) => reason.clone(),
                _ => format!("export failed: {e}"),
            };
            let closed = commit
                .cancel_confirmed(&plan.execution_id, &reason, deadline_at_ms)
                .await;
            // A cancellation is reported as the durable record establishes it: `Cancelled`
            // (with its own reason), the deadline's `DeadlineExceeded` if that closed it first,
            // or `CloseFailed` when no closure is established.
            return Err(match (e, closed) {
                (_, Ok(crate::control::Interrupt::Cancelled(durable))) if durable != reason => {
                    ExportError::Cancelled(durable)
                }
                (ExportError::Cancelled(_), Ok(closed)) => closed.into(),
                (ExportError::Cancelled(reason), Err(why)) => {
                    ExportError::CloseFailed(format!("cancelled ({reason}): {why}"))
                }
                (e, _) => e,
            });
        }
    };
    // Publication settles its own outcome (reconciling, and cancelling only while the result is
    // not visible); nothing after it can fail.
    commit
        .publish(&plan.execution_id, &plan.stage_id, &seal)
        .await?;
    summary.accepted = winners;
    summary.parts = totals.parts;
    summary.rows = totals.rows;
    summary.bytes = totals.bytes;
    summary.wall = started.elapsed();
    Ok((
        SealedExport {
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            stage_id: plan.stage_id.clone(),
            output_root: plan.output_root.clone(),
            schema_fingerprint: plan.schema_fingerprint.clone(),
            seal,
        },
        summary,
    ))
}
