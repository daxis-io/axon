//! The native sort operators of distributed `ORDER BY`, top-k and `ROW_NUMBER()`: contract
//! version 3 `RunPartition` tasks over sealed inputs, each running **DataFusion 56 operators
//! only** (no hand-rolled sort, merge or window kernel).
//!
//! - **`SortRun`**: reads the parts of a disjoint set of a row exchange's tasks, sorts them with
//!   `SortExec` (with `fetch` for top-k: DataFusion's TopK keeps only `offset + k` rows) under a
//!   bounded memory pool, **spilling** to a per-task scratch directory of bounded size, and
//!   writes one **sorted run** (`axon-sorted-run-v1` parts, the order declared in each header).
//! - **`MergeRuns`**: reads up to 64 runs of a sealed run stage, each in part sequence order
//!   (every part's rows and every part boundary checked against the declared order), merges them
//!   with `SortPreservingMergeExec` (and `GlobalLimitExec` for an offset), and writes one run (an
//!   intermediate pass) or the **ordered result**: standalone Parquet parts through the export
//!   encoder whose part sequence is the global order, under the ordered fingerprint that declares
//!   the order in the manifest.
//! - **`RowNumber`**: reads one hash partition of a row exchange routed by the `PARTITION BY`
//!   keys, sorts it by (partition keys, `ORDER BY` keys, tie keys) with a spilling `SortExec`,
//!   numbers it with `BoundedWindowAggExec` (`ROW_NUMBER`), and writes Parquet parts of the
//!   partition.
//!
//! [`execute_run_partition`] runs one invocation. Common to all three:
//!
//! 1. **Admission.** The task validates (the operator's contract rules), the sink root lies inside
//!    the authorized root with no reserved segment below it, the sink's fingerprint is the
//!    output's, and the input opens through the commit protocol's consumer bound to its partition
//!    (its seal reserved before it is read). A stored seal of another output kind or partitioning
//!    is `Corrupt`.
//! 2. **Batch size.** A first pass over every input part with variable-width columns finds the
//!    widest row (every part verified, one at a time, charged like the operator's reads); the
//!    DataFusion batch size is `limits.batch_rows`, lowered so a batch of the widest rows, in each
//!    of the two copies DataFusion holds while producing it, fits the output allowance
//!    (`max_buffered_bytes / 4`); when not even one row fits, a typed `LimitExceeded` before
//!    DataFusion runs.
//! 3. **Execution.** Verified batches (zero-copy over their part) stream through bounded channels
//!    into the plan, each carrying its part's charge until DataFusion asks for the next batch.
//!    The plan runs with one partition, the derived batch size, a `GreedyMemoryPool` of
//!    `limits.max_pool_bytes` and a `DiskManager` rooted in a fresh scratch directory with a
//!    `max_scratch_bytes` quota: a sort over the pool spills; a pool or scratch overage that
//!    cannot be absorbed is a typed `LimitExceeded`, never an abort. The scratch directory is
//!    settled before the invocation answers, and on success before its receipt: once DataFusion
//!    has released it (an aborted plan's spawned tasks drop their spill files after the plan is
//!    gone), within the task's deadline, it is removed; not released by the deadline, the
//!    invocation fails typed and the directory stays locked until it is ([`release`]).
//! 4. **Output.** Output batches are checked against the declared order (runs and the ordered
//!    result) and written through the export encoder, then, once every input part has been read
//!    and verified, the receipt (the commit point). No failed invocation writes a receipt.
//!
//! Memory: the pool bounds DataFusion's state; `limits.max_buffered_bytes` is a conservative
//! accounting proxy for everything outside it, reserved before every allocation that grows with
//! the input (the seal, each receipt and page at [`DOCUMENT_DECODE_FACTOR`] times its size, the
//! ledgers, each part at [`PART_VERIFY_FACTOR`] times its size while verified and then at its
//! size while any of its batches lives outside the pool, the batch being encoded, the encoder, a
//! manifest page and the receipt). A merge also bounds each cursor: no run part may exceed
//! `max_buffered_bytes / 2 / fan-in / `[`MERGE_CURSOR_HOLD`] (everything a cursor holds at once).
//! Measured heap: within `max_pool_bytes + 2 × max_buffered_bytes + 8 MiB`.
//!
//! This crate is never linked into the Worker (sorts have native placement only; a Worker
//! answers a `RunPartition` task with a typed `UnsupportedFeature` error).
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema, SchemaRef};
use axon_object_commit::{AttemptWriter, CommitStore, ConsumeError, WriterOptions};
use axon_scan_leaf::export::encoder::{
    canonical_batch, slice_cost, Encoder, EncoderLimits, ReadyPart,
};
use axon_scan_leaf::export::{
    exchange_schema, ordered_output, row_number_output, run_schema, schema_fingerprint, PartFormat,
    RunOrder,
};
use axon_scan_leaf::{Clock, LeafError, TaskRejectedV3};
use axon_scan_task::v3::{
    CompletionReceiptRefV3, MergeRunsSpecV3, OperatorSpecV3, OutputKindV3, OutputRootV3,
    RowExchangeSpecV3, RowNumberSpecV3, SealedInputRefV3, SinkSpecV3, SortKeyV3, SortLimitsV3,
    SortRunSpecV3, TaskEnvelopeV3, TaskKindV3, TaskOutputV3, TaskResultV3, CONTRACT_VERSION_V3,
};
use axon_scan_task::{LeafErrorKindV1, LeafErrorV1};
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{WindowFrame, WindowFunctionDefinition};
use datafusion::physical_expr::expressions::col;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::windows::{create_window_expr, BoundedWindowAggExec};
use datafusion::physical_plan::{ExecutionPlan, InputOrderMode};
use datafusion::prelude::SessionConfig;
use futures::StreamExt;
use tokio::sync::mpsc;

mod read;
pub mod release;
pub mod scratch;

use read::{
    collect_runs, open, ChannelPartition, ExchangeReader, Held, Item, PartCharge, ReadMetrics,
    ReadPart, RunReader, Sealed,
};
#[doc(hidden)]
pub use release::SpillProbe;
pub use scratch::{sweep_abandoned as sweep_abandoned_scratch, ScratchOwner, SweepReport};

/// Decoded batches buffered between a reader and DataFusion (a sort or window input).
pub const CHANNEL_BATCHES: usize = 2;
/// Batches buffered per merge cursor: one, so a merge holds about one batch per run.
pub const MERGE_CHANNEL_BATCHES: usize = 1;
/// Reserved for the manifest pages the output writer buffers.
const MANIFEST_PAGE_RESERVE: u64 = 1 << 20;
/// Reading a protocol document (the seal, a receipt, a manifest page) holds at most this many
/// times its declared size: its bytes and the decoded document. Reserved before it is read.
pub const DOCUMENT_DECODE_FACTOR: u64 = 3;
/// Verifying a part holds at most this many times its size: its bytes, the canonical copy of one
/// of its batches and that batch's re-encoding.
pub const PART_VERIFY_FACTOR: u64 = 3;
/// What one merge cursor can hold at once, in its run's part ceilings: the part being verified
/// ([`PART_VERIFY_FACTOR`] times its size), the parts behind DataFusion's current batch and the
/// channel slot (one each), those two batches' compact copies (each at most a part), and the
/// order check's retained key of the last row (a one-row copy of the key columns only, at most
/// a part; charged to the cursor as it changes). The cursors share half of
/// `max_buffered_bytes`, so a run part may be at most
/// `max_buffered_bytes / 2 / fan-in / MERGE_CURSOR_HOLD`; the planner sizes runs to fit.
pub const MERGE_CURSOR_HOLD: u64 = PART_VERIFY_FACTOR + 2 + 2 + 1;
/// The output allowance is this share of `max_buffered_bytes`: what one output batch may take as
/// DataFusion materializes it.
pub const OUTPUT_ALLOWANCE_SHARE: u64 = 4;
/// Copies of an output batch held at once: DataFusion's and the encoder's routed copy.
const OUTPUT_COPIES: u64 = 2;
/// What the output accounting charges per output array beyond its rows' bytes (the array object
/// and its buffers' padding), as the join counts it.
pub const OUTPUT_ARRAY_BYTES: u64 = 512;
/// The largest share of the pool reserved for a sort's spill merge
/// (`sort_spill_reservation_bytes`): a quarter of the pool, at most DataFusion's 10 MiB default.
const MAX_SPILL_RESERVATION: u64 = 10 << 20;

/// Test-only fault injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortFault {
    /// Stop as if the process were killed after writing this many output parts (or just before
    /// the receipt, if the task writes fewer): parts are left behind, no receipt exists, and the
    /// invocation answers `Internal`, so the coordinator reruns the task at a new fence.
    KillAfterOutputParts(u64),
    /// Hang forever after this many output batches (a spilling sort is then mid-merge, its spill
    /// files on disk): for a test that kills the process.
    HangAfterOutputBatches(u64),
}

/// Executor-side options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortOptions {
    /// Retries of an ambiguous store read or write.
    pub retries: u32,
    /// Caps the task's `max_buffered_bytes` (an executor's share of its memory).
    pub max_buffered_bytes: Option<u64>,
    /// Caps the task's DataFusion memory pool.
    pub max_pool_bytes: Option<u64>,
    /// Caps the task's scratch quota (an executor's share of its scratch disk).
    pub max_scratch_bytes: Option<u64>,
    /// Where per-task scratch directories are created: a directory dedicated to Axon (`None`:
    /// [`scratch::default_root`], `<OS temporary directory>/axon-scratch-<uid>`).
    pub scratch_root: Option<PathBuf>,
    pub fault: Option<SortFault>,
    /// Test-only: watches (or holds) what the invocation gives DataFusion of its scratch
    /// directory.
    #[doc(hidden)]
    pub probe: Option<SpillProbe>,
}

impl Default for SortOptions {
    fn default() -> Self {
        Self {
            retries: 3,
            max_buffered_bytes: None,
            max_pool_bytes: None,
            max_scratch_bytes: None,
            scratch_root: None,
            fault: None,
            probe: None,
        }
    }
}

/// Which operator an invocation ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SortKind {
    #[default]
    Sort,
    Merge,
    Window,
}

/// The column indices of `order`'s keys in `schema`.
fn key_indices(schema: &Schema, order: &[SortKeyV3]) -> Result<Vec<usize>, LeafError> {
    order
        .iter()
        .map(|k| {
            schema
                .index_of(&k.column)
                .map_err(|_| invalid(format!("sort key {} is not a column", k.column)))
        })
        .collect()
}

/// What one invocation did. Not part of the contract: executors report it out of band.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SortMetrics {
    pub kind: SortKind,
    /// The window's partition (0 for sorts and merges).
    pub partition: u32,
    /// Input tasks (a sort's exchange tasks, a merge's runs) that contributed parts.
    pub input_tasks: u64,
    pub input_parts: u64,
    pub input_bytes: u64,
    pub input_rows: u64,
    pub output_parts: u64,
    pub output_rows: u64,
    /// Encoded output bytes.
    pub output_bytes: u64,
    pub max_output_part_bytes: u64,
    /// The DataFusion memory pool's peak.
    pub peak_pool_bytes: u64,
    /// The accounted peak outside the pool (`max_buffered_bytes`).
    pub peak_buffered_bytes: u64,
    /// The accounted peak of the input side (documents, ledgers, parts alive, batch copies).
    pub peak_input_bytes: u64,
    /// `SortExec`'s spills: files written, bytes and rows spilled.
    pub spill_count: u64,
    pub spilled_bytes: u64,
    pub spilled_rows: u64,
    /// The scratch directory's largest observed use.
    pub peak_scratch_bytes: u64,
    /// Rows per DataFusion batch: `limits.batch_rows`, lowered by the widest row.
    pub batch_rows: u64,
    /// The widest input row (Arrow bytes) the batch size was derived from.
    pub widest_row: u64,
}

impl SortMetrics {
    fn fields(&self) -> [(&'static str, u64); 20] {
        let kind = match self.kind {
            SortKind::Sort => 1,
            SortKind::Merge => 2,
            SortKind::Window => 3,
        };
        [
            ("sort_kind", kind),
            ("partition", u64::from(self.partition)),
            ("input_tasks", self.input_tasks),
            ("input_parts", self.input_parts),
            ("input_bytes", self.input_bytes),
            ("input_rows", self.input_rows),
            ("parts", self.output_parts),
            ("rows", self.output_rows),
            ("bytes", self.output_bytes),
            ("max_part_bytes", self.max_output_part_bytes),
            ("peak_pool_bytes", self.peak_pool_bytes),
            ("peak_buffered_bytes", self.peak_buffered_bytes),
            ("peak_input_bytes", self.peak_input_bytes),
            ("spill_count", self.spill_count),
            ("spilled_bytes", self.spilled_bytes),
            ("spilled_rows", self.spilled_rows),
            ("peak_scratch_bytes", self.peak_scratch_bytes),
            ("batch_rows", self.batch_rows),
            ("widest_row", self.widest_row),
            ("sort", 1),
        ]
    }

    /// A flat JSON object of counters (the executors' out-of-band metrics header).
    pub fn header_json(&self) -> String {
        let body: Vec<String> = self
            .fields()
            .iter()
            .map(|(k, v)| format!("\"{k}\":{v}"))
            .collect();
        format!("{{{}}}", body.join(","))
    }

    /// Parses [`Self::header_json`] (missing counters are zero).
    pub fn from_header_json(json: &str) -> Option<Self> {
        let value: serde_json::Value = serde_json::from_str(json).ok()?;
        let get = |k: &str| {
            value
                .get(k)
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0)
        };
        Some(Self {
            kind: match get("sort_kind") {
                2 => SortKind::Merge,
                3 => SortKind::Window,
                _ => SortKind::Sort,
            },
            partition: u32::try_from(get("partition")).ok()?,
            input_tasks: get("input_tasks"),
            input_parts: get("input_parts"),
            input_bytes: get("input_bytes"),
            input_rows: get("input_rows"),
            output_parts: get("parts"),
            output_rows: get("rows"),
            output_bytes: get("bytes"),
            max_output_part_bytes: get("max_part_bytes"),
            peak_pool_bytes: get("peak_pool_bytes"),
            peak_buffered_bytes: get("peak_buffered_bytes"),
            peak_input_bytes: get("peak_input_bytes"),
            spill_count: get("spill_count"),
            spilled_bytes: get("spilled_bytes"),
            spilled_rows: get("spilled_rows"),
            peak_scratch_bytes: get("peak_scratch_bytes"),
            batch_rows: get("batch_rows"),
            widest_row: get("widest_row"),
        })
    }
}

/// An invocation's result and its out-of-band metrics.
#[derive(Debug, Clone, PartialEq)]
pub struct SortOutcome {
    pub result: TaskResultV3,
    pub metrics: SortMetrics,
}

pub(crate) fn error(kind: LeafErrorKindV1, message: impl Into<String>) -> LeafError {
    LeafError::new(kind, message)
}

fn invalid(message: impl Into<String>) -> LeafError {
    error(LeafErrorKindV1::InvalidTask, message)
}

pub(crate) fn limit(message: impl Into<String>) -> LeafError {
    error(LeafErrorKindV1::LimitExceeded, message)
}

pub(crate) fn consume_error(e: ConsumeError) -> LeafError {
    if let ConsumeError::TooLarge { .. } = e {
        // A verified object over the task's read budget is a cap, not corruption.
        return limit(format!("sealed input: {e}"));
    }
    if e.is_structural() {
        error(LeafErrorKindV1::Corrupt, format!("sealed input: {e}"))
    } else {
        error(LeafErrorKindV1::Io, format!("sealed input: {e}"))
    }
}

/// A DataFusion failure: the memory pool's `ResourcesExhausted` and the scratch quota (the disk
/// manager's "exceeded the allowable limit") are typed `LimitExceeded`; anything else is
/// `Internal` (input failures are reported by the readers themselves, with their own types, and
/// take precedence).
fn datafusion_error(e: &DataFusionError) -> LeafError {
    let root = e.find_root();
    let text = root.to_string();
    if text.contains("exceeded the allowable limit") {
        return limit(format!(
            "the task's scratch quota is exhausted (max_scratch_bytes): {text}"
        ));
    }
    match root {
        DataFusionError::ResourcesExhausted(message) => limit(format!(
            "the task's memory pool is exhausted and the operator cannot spill further (raise \
             max_pool_bytes or the task count): {message}"
        )),
        root => error(
            LeafErrorKindV1::Internal,
            format!("DataFusion sort: {root}"),
        ),
    }
}

/// A sort invocation's failure before it is encoded in a TaskResultV3.
#[derive(Debug)]
enum SortError {
    Leaf(LeafError),
    ScratchBusy {
        deadline_at_ms: u64,
        holders: usize,
        path: PathBuf,
    },
}

impl From<LeafError> for SortError {
    fn from(error: LeafError) -> Self {
        Self::Leaf(error)
    }
}

impl From<SortError> for LeafErrorV1 {
    fn from(error: SortError) -> Self {
        match error {
            SortError::Leaf(error) => error.into(),
            // The v1 wire contract represents deadlines with LimitExceeded.
            SortError::ScratchBusy {
                deadline_at_ms,
                holders,
                path,
            } => limit(format!(
                "deadline exceeded: at deadline_at_ms {deadline_at_ms}, {holders} \
                 reference(s) of DataFusion's still hold the scratch directory {}; it stays \
                 locked until they are released, then is removed",
                path.display()
            ))
            .into(),
        }
    }
}

/// Executes one `RunPartition` `SortRun`, `MergeRuns` or `RowNumber` task.
///
/// Returns `Err` only when the identity cannot be echoed (wrong version or an invalid
/// identity); every other failure is a typed `LeafErrorV1` in the result. Inputs are read from
/// and output written to `store`, all under `authorized`; spills go to a fresh directory under
/// `options.scratch_root`, removed before success. On a cleanup timeout a drainer owns the directory
/// until the holders release it.
pub async fn execute_run_partition(
    task: &TaskEnvelopeV3,
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    options: SortOptions,
) -> Result<SortOutcome, TaskRejectedV3> {
    if task.contract_version != CONTRACT_VERSION_V3 {
        return Err(TaskRejectedV3::UnsupportedVersion(task.contract_version));
    }
    task.identity
        .validate()
        .map_err(TaskRejectedV3::InvalidIdentity)?;
    let mut metrics = SortMetrics::default();
    let outcome = run(task, store, authorized, clock, &options, &mut metrics).await;
    let mut result = TaskResultV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: task.identity.clone(),
        outcome: outcome
            .map(|receipt| TaskOutputV3::ObjectsWritten { receipt })
            .map_err(LeafErrorV1::from),
    };
    if let Err(e) = result.validate_for(task) {
        if result.outcome.is_ok() {
            result.outcome = Err(LeafError::new(
                LeafErrorKindV1::Internal,
                format!("produced an invalid result: {e}"),
            )
            .into());
        }
    }
    Ok(SortOutcome { result, metrics })
}

/// Checks the sink root (inside `authorized`, no reserved `_` segment below it).
fn check_sink_root(sink: &SinkSpecV3, authorized: &OutputRootV3) -> Result<(), LeafError> {
    let root = sink
        .authorize(authorized)
        .map_err(|e| invalid(e.to_string()))?;
    let relative = authorized
        .table_root()
        .relative_segments(root.table_root())
        .ok_or_else(|| invalid("the output root is not inside the authorized root"))?;
    if let Some(segment) = relative.iter().find(|s| s.starts_with('_')) {
        return Err(invalid(format!(
            "output root {} has the reserved segment {segment:?} below the authorized root",
            root.url()
        )));
    }
    Ok(())
}

async fn run(
    task: &TaskEnvelopeV3,
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    options: &SortOptions,
    metrics: &mut SortMetrics,
) -> Result<CompletionReceiptRefV3, SortError> {
    let now = clock.now_ms();
    if now >= task.deadline_at_ms {
        return Err(limit(format!(
            "deadline exceeded: now {now} ms, deadline_at_ms {}",
            task.deadline_at_ms
        ))
        .into());
    }
    task.validate().map_err(|e| invalid(e.to_string()))?;
    let TaskKindV3::RunPartition {
        operator,
        inputs,
        sink,
        ..
    } = &task.task
    else {
        return Err(error(
            LeafErrorKindV1::UnsupportedFeature,
            "a sort runs RunPartition tasks only",
        )
        .into());
    };
    let (limits, partition) = match operator {
        OperatorSpecV3::SortRun { limits, .. } | OperatorSpecV3::MergeRuns { limits, .. } => {
            (limits, 0)
        }
        OperatorSpecV3::RowNumber {
            limits, partition, ..
        } => (limits, *partition),
        _ => {
            return Err(error(
                LeafErrorKindV1::UnsupportedFeature,
                "this executor runs the SortRun, MergeRuns and RowNumber operators only",
            )
            .into())
        }
    };
    metrics.partition = partition;
    check_sink_root(sink, authorized)?;
    let mut limits = limits.clone();
    if let Some(cap) = options.max_buffered_bytes {
        limits.max_buffered_bytes = limits.max_buffered_bytes.min(cap);
    }
    if let Some(cap) = options.max_pool_bytes {
        limits.max_pool_bytes = limits.max_pool_bytes.min(cap);
    }
    if let Some(cap) = options.max_scratch_bytes {
        limits.max_scratch_bytes = limits.max_scratch_bytes.min(cap);
    }
    // A fresh, owned scratch directory, after removing this task's lower-fence leftovers; what
    // they still hold counts against the quota. The root is dedicated to Axon (by default
    // `<OS temporary directory>/axon-scratch-<uid>`, mode 0700, owned by this user).
    let root = match &options.scratch_root {
        Some(root) => root.clone(),
        None => scratch::default_root().map_err(|e| {
            error(
                LeafErrorKindV1::Internal,
                format!("the default scratch root: {e}"),
            )
        })?,
    };
    // Locked until the invocation ends (its exclusive lock proves the directory live), then
    // removed, its marker and lock last. Listing the root retains only its scratch candidates'
    // names, within a quarter of the task's buffer (nothing else is held yet).
    let scratch::TaskScratch {
        dir: scratch,
        leftover_bytes,
        leftover_unknown,
    } = scratch::create_within(&root, &task.identity, limits.max_buffered_bytes / 4).map_err(
        |e| {
            error(
                LeafErrorKindV1::Internal,
                format!("creating a scratch directory under {}: {e}", root.display()),
            )
        },
    )?;
    if let Some(unknown) = leftover_unknown {
        let _ = scratch.close();
        return Err(limit(format!(
            "the scratch quota is not granted: the size of a lower-fence directory of this task, \
             or the owner of a directory under the scratch root, cannot be established, or the \
             root holds more scratch directories than the task's budget lists ({unknown})"
        ))
        .into());
    }
    if leftover_bytes >= limits.max_scratch_bytes {
        let _ = scratch.close();
        return Err(limit(format!(
            "the scratch quota is exhausted: lower-fence directories of this task (live, or \
             not removable) hold {leftover_bytes} bytes of max_scratch_bytes {}",
            limits.max_scratch_bytes
        ))
        .into());
    }
    limits.max_scratch_bytes -= leftover_bytes;
    let sorter = Sorter {
        task,
        store,
        authorized,
        clock,
        options,
        limits,
        sink,
        scratch: scratch.path().to_path_buf(),
        cleanup: Mutex::new(release::Cleanup::new(scratch, options.probe.clone())),
    };
    let input = inputs
        .first()
        .ok_or_else(|| invalid("a sort operator reads one input"))?;
    let held = Held::default();
    let outcome = match operator {
        OperatorSpecV3::SortRun { spec, .. } => {
            metrics.kind = SortKind::Sort;
            sorter.sort_run(spec, input, &held, metrics).await
        }
        OperatorSpecV3::MergeRuns { spec, .. } => {
            metrics.kind = SortKind::Merge;
            sorter.merge_runs(spec, input, &held, metrics).await
        }
        OperatorSpecV3::RowNumber { spec, .. } => {
            metrics.kind = SortKind::Window;
            sorter.row_number(spec, input, &held, metrics).await
        }
        _ => unreachable!("checked above"),
    };
    metrics.peak_buffered_bytes = metrics
        .peak_buffered_bytes
        .max(held.peak.load(Ordering::Relaxed));
    metrics.peak_input_bytes = held.peak_input.load(Ordering::Relaxed);
    // A failed invocation settles its directory now, within the task's deadline (its failure
    // is the answer); a successful one settled it before its receipt was written.
    let settled = sorter.settle_scratch().await;
    let receipt = outcome?;
    settled?;
    Ok(receipt)
}

/// A memory pool that records its peak reservation.
#[derive(Debug)]
struct PeakPool {
    inner: GreedyMemoryPool,
    peak: AtomicUsize,
}

impl PeakPool {
    fn note(&self) {
        self.peak
            .fetch_max(self.inner.reserved(), Ordering::Relaxed);
    }
}

impl std::fmt::Display for PeakPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "axon sort pool ({})", self.inner)
    }
}

impl MemoryPool for PeakPool {
    fn name(&self) -> &str {
        "axon-sort-pool"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer)
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer)
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.note();
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink)
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::error::Result<()> {
        self.inner.try_grow(reservation, additional)?;
        self.note();
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

/// A value's bytes in Arrow memory, when every value of `data_type` has the same width (a
/// boolean or a validity bit counts as a byte). As the join counts it.
fn fixed_value_width(data_type: &DataType) -> Option<u64> {
    match data_type {
        DataType::Utf8 | DataType::Binary => None,
        DataType::Boolean => Some(1),
        other => Some(other.primitive_width().unwrap_or(16) as u64),
    }
}

/// A row's bytes when every column of `schema` is fixed-width (plus a validity byte each).
fn fixed_row_width(schema: &Schema) -> Option<u64> {
    schema.fields().iter().try_fold(0u64, |width, field| {
        Some(width + fixed_value_width(field.data_type())? + 1)
    })
}

/// The widest row of `batch` in Arrow memory: each fixed-width value's width, each string's or
/// binary's bytes plus its 4-byte offset, and a byte of validity per column.
fn widest_row(batch: &RecordBatch) -> u64 {
    use arrow_array::cast::AsArray as _;
    let mut fixed = 0u64;
    let mut offsets: Vec<&[i32]> = Vec::new();
    for column in batch.columns() {
        fixed += 1;
        match column.data_type() {
            DataType::Utf8 => {
                fixed += 4;
                offsets.push(column.as_string::<i32>().value_offsets());
            }
            DataType::Binary => {
                fixed += 4;
                offsets.push(column.as_binary::<i32>().value_offsets());
            }
            other => fixed += fixed_value_width(other).unwrap_or(16),
        }
    }
    (0..batch.num_rows())
        .map(|row| {
            offsets.iter().fold(fixed, |width, o| {
                width + o[row + 1].saturating_sub(o[row]).max(0) as u64
            })
        })
        .max()
        .unwrap_or(0)
}

/// The DataFusion batch size: `limits.batch_rows`, lowered so a batch of `widest`-byte output
/// rows (`columns` arrays), in each copy held while it is produced, fits the output allowance
/// (`max_buffered_bytes /` [`OUTPUT_ALLOWANCE_SHARE`]). Not even one row: `LimitExceeded`. An
/// empty input (`widest` 0) skips this.
fn output_batch_rows(limits: &SortLimitsV3, columns: u64, widest: u64) -> Result<u64, LeafError> {
    let ceiling = limits.batch_rows.max(1);
    if widest == 0 {
        return Ok(ceiling);
    }
    let allowance = limits.max_buffered_bytes / OUTPUT_ALLOWANCE_SHARE;
    let per_batch = columns
        .saturating_mul(OUTPUT_ARRAY_BYTES)
        .saturating_mul(OUTPUT_COPIES);
    let per_row = widest.saturating_mul(OUTPUT_COPIES);
    let rows = allowance
        .checked_sub(per_batch)
        .map_or(0, |room| room / per_row.max(1));
    if rows == 0 {
        return Err(limit(format!(
            "a batch of one row cannot fit the output allowance of {allowance} bytes \
             (max_buffered_bytes / {OUTPUT_ALLOWANCE_SHARE}): the row is up to {widest} bytes, \
             {columns} arrays add {per_batch} bytes, and {OUTPUT_COPIES} copies are held"
        )));
    }
    Ok(rows.min(ceiling))
}

/// Spill files one external merge pass reads at once (`max_spill_merge_fan_in`): with sort
/// batches of at most an eighth of the pool, half the pool.
const SPILL_MERGE_FAN_IN: usize = (SORT_BATCH_SHARE / 2) as usize;

/// A sort's input batches are at most this share of its pool: the sorter reserves about twice a
/// batch to insert it, keeps a quarter of the pool for its spill merge, and must hold several
/// batches before a spill makes progress.
const SORT_BATCH_SHARE: u64 = 8;

/// A sort's (or window's) batch size: `batch_rows`, lowered so one batch of `widest`-byte rows is
/// at most `max_pool_bytes / `[`SORT_BATCH_SHARE`]. Not even one row: a typed `LimitExceeded`.
fn sort_batch_rows(limits: &SortLimitsV3, widest: u64, batch_rows: u64) -> Result<u64, LeafError> {
    if widest == 0 {
        return Ok(batch_rows);
    }
    let per_batch = limits.max_pool_bytes / SORT_BATCH_SHARE;
    let rows = per_batch / widest;
    if rows == 0 {
        return Err(limit(format!(
            "one row of up to {widest} bytes does not fit a sort batch's share of the pool \
             ({per_batch} bytes: max_pool_bytes / {SORT_BATCH_SHARE})"
        )));
    }
    Ok(rows.min(batch_rows))
}

/// What DataFusion 56's TopK holds per heap slot: a `TopKRow` (its owned key `Vec<u8>`, a
/// `u32` batch id and a `usize` index; 40 bytes on 64-bit targets). Its `BinaryHeap` grows by
/// doubling, so a heap of `n` rows has a capacity of up to `n.next_power_of_two()` slots.
const TOPK_ROW_BYTES: u64 = 40;
/// What one owned row-format key costs beyond its bytes: it is its own allocation.
const KEY_ALLOCATION_BYTES: u64 = 16;
/// The key data DataFusion 56's TopK allocates per batch row when it is built
/// (`ESTIMATED_BYTES_PER_ROW`: `row_converter.empty_rows(batch_size, 20 * batch_size)`).
const TOPK_SCRATCH_BYTES_PER_ROW: u64 = 20;

/// The key scratch DataFusion 56's TopK allocates when it is built, before its reservation
/// sees it (`TopK::try_new`: arrow-row's `empty_rows(batch_size, 20 * batch_size)`, whatever its
/// `k`, even over an empty input), and keeps for its lifetime: `20 x batch_rows` bytes of key
/// data and `batch_rows + 1` `usize` offsets. Each batch's keys are re-encoded into it
/// (`Vec::resize`, which grows to at most twice what it must hold), so its data is bounded by
/// `batch_rows x max(20, 2 x widest key)`.
fn topk_key_scratch(batch_rows: u64, key: u64) -> u64 {
    let data = batch_rows.saturating_mul(TOPK_SCRATCH_BYTES_PER_ROW.max(key.saturating_mul(2)));
    let offsets = batch_rows
        .saturating_add(1)
        .saturating_mul(std::mem::size_of::<usize>() as u64);
    data.saturating_add(offsets)
}

/// An upper bound of one key value's arrow-row encoding: a null byte and the value for a
/// fixed-width type; for a `len`-byte string or binary, arrow-row 60's variable encoding
/// (8-byte mini blocks then 32-byte blocks, each with a continuation byte) is at most
/// `len + len / 8 + 40` bytes.
fn key_value_bound(data_type: &DataType, len: u64) -> u64 {
    match data_type {
        DataType::Utf8 | DataType::Binary => len + len / 8 + 40,
        other => 1 + fixed_value_width(other).unwrap_or(16),
    }
}

/// The row-format key width of `keys` (column indices) when they are all fixed-width.
fn fixed_key_width(schema: &Schema, keys: &[usize]) -> Option<u64> {
    keys.iter().try_fold(0u64, |width, &k| {
        let data_type = schema.field(k).data_type();
        fixed_value_width(data_type)?;
        Some(width + key_value_bound(data_type, 0))
    })
}

/// The widest row-format key of `batch` over `keys` (column indices), bounded per value by
/// [`key_value_bound`].
fn widest_key(batch: &RecordBatch, keys: &[usize]) -> u64 {
    use arrow_array::cast::AsArray as _;
    let mut fixed = 0u64;
    let mut offsets: Vec<&[i32]> = Vec::new();
    for &k in keys {
        let column = batch.column(k);
        match column.data_type() {
            DataType::Utf8 => offsets.push(column.as_string::<i32>().value_offsets()),
            DataType::Binary => offsets.push(column.as_binary::<i32>().value_offsets()),
            other => fixed += key_value_bound(other, 0),
        }
    }
    if offsets.is_empty() {
        return if batch.num_rows() == 0 { 0 } else { fixed };
    }
    (0..batch.num_rows())
        .map(|row| {
            offsets.iter().fold(fixed, |width, o| {
                let len = o[row + 1].saturating_sub(o[row]).max(0) as u64;
                width + key_value_bound(&DataType::Utf8, len)
            })
        })
        .max()
        .unwrap_or(0)
}

/// The widest row and row-format key an input was observed with.
#[derive(Debug, Clone, Copy, Default)]
struct Widths {
    row: u64,
    key: u64,
}

/// Copies of a top-k's kept rows alive outside the pool when DataFusion's TopK emits them: its
/// `emit` interleaves every retained row into **one** new batch while the retained input batches
/// are still alive (their pool charge already released), and the output path holds that batch
/// while it encodes its slices (each slice charged at the whole batch's memory).
const TOPK_EMIT_COPIES_OUTSIDE_POOL: u64 = 2;

/// Admits a top-k (`what`: a sort's TopK, or a merge keeping its fetch) of `rows` rows (the
/// offset plus k, at most its input's) before DataFusion runs, so no allocation can exceed the
/// task's bound before DataFusion's own reservation sees it:
///
/// - in the pool: the TopK heap's backing (`TOPK_ROW_BYTES` × the next power of two of `rows`,
///   allocated by doubling before the heap reserves it), every retained row's owned row-format
///   key (the widest observed key plus its allocation), the retained rows' payload (the widest
///   observed row each) and the key `scratch` (a sort: the TopK's, [`topk_key_scratch`],
///   allocated when it is built, even when it keeps no rows; a merge: one batch of keys);
/// - outside the pool ([`TOPK_EMIT_COPIES_OUTSIDE_POOL`]): the emitted rows interleaved into
///   one batch and the output path's copy.
///
/// A merge holds far less (it streams its fetch), but is held to the same check: a fetch that
/// fails it fails closed. A top-k that does not fit is a typed `LimitExceeded`, never a
/// materialization.
fn admit_top_k(
    limits: &SortLimitsV3,
    what: &str,
    rows: u64,
    widths: Widths,
    scratch: u64,
) -> Result<(), LeafError> {
    let slots = match rows {
        0 => 0,
        rows => rows.checked_next_power_of_two().unwrap_or(u64::MAX),
    };
    let heap = slots.saturating_mul(TOPK_ROW_BYTES);
    let keys = rows.saturating_mul(widths.key.saturating_add(KEY_ALLOCATION_BYTES));
    let payload = rows.saturating_mul(widths.row);
    let pool = heap
        .saturating_add(keys)
        .saturating_add(payload)
        .saturating_add(scratch);
    if pool > limits.max_pool_bytes {
        return Err(limit(format!(
            "declined at admission: {what} keeping {rows} rows (offset + k) needs {pool} bytes \
             of the pool: the TopK heap {heap} ({slots} slots of {TOPK_ROW_BYTES} bytes), \
             owned row-format keys {keys} (up to {} bytes each), retained rows {payload} (up \
             to {} bytes each) and key scratch {scratch}, over max_pool_bytes {} (lower \
             offset + k or raise the pool)",
            widths.key, widths.row, limits.max_pool_bytes
        )));
    }
    let outside = payload.saturating_mul(TOPK_EMIT_COPIES_OUTSIDE_POOL);
    if outside > limits.max_buffered_bytes {
        return Err(limit(format!(
            "declined at admission: {what} keeping {rows} rows (offset + k) of up to {} bytes \
             emits them as one {payload}-byte batch next to its retained inputs, and with the \
             output path's copy holds {outside} bytes outside the pool, over \
             max_buffered_bytes {} (lower offset + k or raise the buffer)",
            widths.row, limits.max_buffered_bytes
        )));
    }
    Ok(())
}

/// Copies of a cursor's batch a merge holds in its pool: the batch and its sort keys in row
/// format (at most the row), and the output batch built from it.
const MERGE_CURSOR_COPIES: u64 = 2;

/// A merge's batch size: `batch_rows`, lowered so that `fan_in` cursor batches and the output
/// batch of `widest`-byte rows, each with its row-format keys, fit the pool
/// (`max_pool_bytes / (fan_in + 1) / `[`MERGE_CURSOR_COPIES`] per batch). Not even one row: a
/// typed `LimitExceeded`.
fn merge_batch_rows(
    limits: &SortLimitsV3,
    fan_in: u64,
    widest: u64,
    batch_rows: u64,
) -> Result<u64, LeafError> {
    if widest == 0 {
        return Ok(batch_rows);
    }
    let per_cursor = limits.max_pool_bytes / (fan_in + 1) / MERGE_CURSOR_COPIES;
    let rows = per_cursor / widest;
    if rows == 0 {
        return Err(limit(format!(
            "one row of up to {widest} bytes does not fit a merge cursor's share of the pool \
             ({per_cursor} bytes: max_pool_bytes / (fan-in {fan_in} + 1) / \
             {MERGE_CURSOR_COPIES})"
        )));
    }
    Ok(rows.min(batch_rows))
}

/// The physical sort expressions of `order` over `schema`, preceded by `leading` columns
/// (ascending, NULLs last).
fn lex_ordering(
    schema: &Schema,
    leading: &[String],
    order: &[SortKeyV3],
) -> datafusion::error::Result<LexOrdering> {
    let mut exprs = Vec::with_capacity(leading.len() + order.len());
    for column in leading {
        exprs.push(PhysicalSortExpr::new(
            col(column, schema)?,
            arrow_schema::SortOptions {
                descending: false,
                nulls_first: false,
            },
        ));
    }
    for key in order {
        exprs.push(PhysicalSortExpr::new(
            col(&key.column, schema)?,
            axon_scan_leaf::export::sorted_run::sort_options(key),
        ));
    }
    LexOrdering::new(exprs).ok_or_else(|| DataFusionError::Internal("an empty sort order".into()))
}

/// What the plan's execution needs once it is built.
struct Execution {
    plan: Arc<dyn ExecutionPlan>,
    /// The spilling sort, for its metrics.
    sort: Option<Arc<SortExec>>,
    context: Arc<TaskContext>,
    pool: Arc<PeakPool>,
}

/// How the output is written.
struct OutputSpec<'a> {
    schema: SchemaRef,
    /// The parts' format and the fingerprint the encoder embeds.
    format: PartFormat,
    encoder_fingerprint: String,
    /// The order checked on every output batch (runs and the ordered result).
    order: Option<RunOrder>,
    sink: &'a SinkSpecV3,
}

pub(crate) struct Sorter<'a> {
    pub task: &'a TaskEnvelopeV3,
    pub store: &'a dyn CommitStore,
    pub authorized: &'a OutputRootV3,
    pub clock: &'a dyn Clock,
    pub options: &'a SortOptions,
    pub limits: SortLimitsV3,
    pub sink: &'a SinkSpecV3,
    pub scratch: PathBuf,
    /// The scratch directory and the disk manager of every runtime built for this invocation
    /// (rooted in `scratch`), until it is settled ([`Sorter::settle_scratch`]).
    pub cleanup: Mutex<release::Cleanup>,
}

impl Sorter<'_> {
    /// Settles the scratch directory (once): waits, within the task's deadline, until DataFusion
    /// has released it, then removes it ([`release::Cleanup::settle`]). An error is the
    /// invocation's: no receipt follows it.
    async fn settle_scratch(&self) -> Result<(), SortError> {
        let pending = self
            .cleanup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match pending {
            Some(pending) => pending.settle(self.clock, self.task.deadline_at_ms).await,
            None => Ok(()),
        }
    }

    pub(crate) fn check_deadline(&self) -> Result<(), LeafError> {
        let now = self.clock.now_ms();
        if now >= self.task.deadline_at_ms {
            return Err(limit(format!(
                "deadline exceeded: now {now} ms, deadline_at_ms {}",
                self.task.deadline_at_ms
            )));
        }
        Ok(())
    }

    /// The runtime: the bounded pool and a disk manager rooted in the scratch directory with
    /// the quota; the session: one partition, the batch size, the spill reservation.
    fn context(&self, batch_rows: u64) -> Result<(Arc<TaskContext>, Arc<PeakPool>), LeafError> {
        let pool_bytes = usize::try_from(self.limits.max_pool_bytes).unwrap_or(usize::MAX);
        let pool = Arc::new(PeakPool {
            inner: GreedyMemoryPool::new(pool_bytes),
            peak: AtomicUsize::new(0),
        });
        // A spill merge reads one batch of every spill file it opens: at most
        // SPILL_MERGE_FAN_IN files at once keeps it within half the pool (each sort batch is at
        // most an eighth of it), merging in more passes instead of more memory.
        let disk = DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Directories(vec![self.scratch.clone()]))
            .with_max_temp_directory_size(self.limits.max_scratch_bytes)
            .with_max_spill_merge_fan_in(SPILL_MERGE_FAN_IN);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool.clone())
            .with_disk_manager_builder(disk)
            .build_arc()
            .map_err(|e| error(LeafErrorKindV1::Internal, e.to_string()))?;
        self.cleanup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .track(&runtime.disk_manager);
        let reservation = (self.limits.max_pool_bytes / 4).min(MAX_SPILL_RESERVATION);
        let config = SessionConfig::new()
            .with_batch_size(usize::try_from(batch_rows).unwrap_or(1))
            .with_target_partitions(1)
            .with_sort_spill_reservation_bytes(usize::try_from(reservation).unwrap_or(0));
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(config)
                .with_runtime(runtime),
        );
        Ok((context, pool))
    }

    /// Checks the stored seal is of the expected output kind and partitioning.
    fn check_seal(
        &self,
        sealed: &Sealed<'_>,
        output: OutputKindV3,
        partitioning: &axon_scan_task::v3::PartitioningSpecV3,
    ) -> Result<(), LeafError> {
        let seal = sealed.seal();
        if seal.output != output || seal.partitioning != *partitioning {
            return Err(error(
                LeafErrorKindV1::Corrupt,
                format!(
                    "the input's stored seal is not a {output:?} stage partitioned as the \
                     operator reads it"
                ),
            ));
        }
        Ok(())
    }

    /// The widest row and row-format key (over `keys`, column indices) of an exchange input's
    /// parts (of `tasks`): the schema's fixed widths when every column is fixed-width (no part
    /// read; 0 when the walk finds no part), otherwise a first pass reading and verifying every
    /// part, which also counts the rows.
    async fn widest_exchange(
        &self,
        spec: &RowExchangeSpecV3,
        sealed: &Sealed<'_>,
        tasks: Option<&HashSet<String>>,
        keys: &[usize],
        held: &Held,
    ) -> Result<(Widths, Option<u64>), LeafError> {
        let schema = exchange_schema(spec);
        let fixed = fixed_row_width(&schema);
        let mut reader = ExchangeReader::new(spec, sealed, tasks, held);
        let mut widths = Widths::default();
        let mut rows = 0u64;
        while let Some(part) = reader.next(self).await? {
            match fixed {
                Some(fixed) => {
                    // A fixed-width row: one part proves the input has rows.
                    drop(part);
                    let key = fixed_key_width(&schema, keys).unwrap_or(fixed);
                    return Ok((Widths { row: fixed, key }, None));
                }
                None => {
                    rows = rows.saturating_add(part.rows);
                    for batch in &part.batches {
                        widths.row = widths.row.max(widest_row(batch));
                        widths.key = widths.key.max(widest_key(batch, keys));
                    }
                }
            }
        }
        Ok((widths, Some(rows)))
    }

    /// The rows of an exchange input's parts (of `tasks`) from its verified manifests alone (no
    /// part is read; every receipt and page reserved before it is read).
    async fn exchange_rows(
        &self,
        sealed: &Sealed<'_>,
        tasks: Option<&HashSet<String>>,
        held: &Held,
    ) -> Result<u64, LeafError> {
        let max = self.limits.max_buffered_bytes;
        let mut cursor = sealed.parts();
        let mut receipt = 0u64;
        let mut rows = 0u64;
        let outcome = async {
            loop {
                self.check_deadline()?;
                let next = cursor
                    .next_budgeted(|what, object| {
                        held.reserve_document(&mut receipt, what, object, max)
                    })
                    .await
                    .map_err(consume_error)?;
                let Some(part) = next else { break };
                if tasks.is_none_or(|t| t.contains(part.task_id())) {
                    rows = rows.saturating_add(part.entry().rows);
                }
            }
            Ok(rows)
        }
        .await;
        held.docs.store(0, Ordering::Relaxed);
        outcome
    }

    /// Feeds every part of an exchange input (of `tasks`) to `sender`, each batch sliced to
    /// `slice_rows` rows with its part's charge. Stops sending (but keeps verifying) if
    /// DataFusion stopped reading, and stops altogether once the output failed.
    #[allow(clippy::too_many_arguments)]
    async fn feed_exchange(
        &self,
        spec: &RowExchangeSpecV3,
        sealed: &Sealed<'_>,
        tasks: Option<&HashSet<String>>,
        sender: mpsc::Sender<Item>,
        slice_rows: usize,
        held: &Held,
        failed: &AtomicBool,
    ) -> Result<ReadMetrics, LeafError> {
        let mut metrics = ReadMetrics::default();
        let mut sender = Some(sender);
        let outcome = async {
            let mut reader = ExchangeReader::new(spec, sealed, tasks, held);
            loop {
                if failed.load(Ordering::Relaxed) {
                    return Ok(());
                }
                let Some(part) = reader.next(self).await? else {
                    break;
                };
                let max = self.limits.max_buffered_bytes;
                send(&mut sender, part, Some(slice_rows), held, max, &mut metrics).await?;
            }
            metrics.tasks = reader.tasks();
            Ok(())
        }
        .await;
        finish_feed(outcome, sender, metrics).await
    }

    /// Feeds one run's parts in sequence order, each batch sliced to `slice_rows` rows (one
    /// cursor's batch) with its part's charge.
    async fn feed_run(
        &self,
        mut reader: RunReader<'_, '_>,
        sender: mpsc::Sender<Item>,
        slice_rows: usize,
        held: &Held,
        failed: &AtomicBool,
    ) -> Result<ReadMetrics, LeafError> {
        let mut metrics = ReadMetrics::default();
        let mut sender = Some(sender);
        let outcome = async {
            loop {
                if failed.load(Ordering::Relaxed) {
                    return Ok(());
                }
                let Some(part) = reader.next(self).await? else {
                    break;
                };
                let max = self.limits.max_buffered_bytes;
                send(&mut sender, part, Some(slice_rows), held, max, &mut metrics).await?;
            }
            metrics.tasks = u64::from(metrics.parts > 0);
            Ok(())
        }
        .await;
        finish_feed(outcome, sender, metrics).await
    }

    /// `SortRun`: sort the listed tasks' parts into one run.
    async fn sort_run(
        &self,
        spec: &SortRunSpecV3,
        input: &SealedInputRefV3,
        held: &Held,
        metrics: &mut SortMetrics,
    ) -> Result<CompletionReceiptRefV3, SortError> {
        if self.sink.schema_fingerprint != spec.run.fingerprint() {
            return Err(invalid("the sink's fingerprint is not the run's").into());
        }
        let sealed = open(self, input, held).await?;
        self.check_seal(
            &sealed,
            OutputKindV3::RowExchange,
            &spec.input.partitioning(),
        )?;
        let tasks: HashSet<String> = spec.input_tasks.iter().cloned().collect();
        for task in &tasks {
            if !sealed.seal().winners.iter().any(|w| &w.task_id == task) {
                return Err(error(
                    LeafErrorKindV1::Corrupt,
                    format!("the input seal has no winner for task {task}"),
                )
                .into());
            }
        }
        let schema = exchange_schema(&spec.input);
        let keys = key_indices(&schema, &spec.run.order)?;
        let (widths, rows_read) = self
            .widest_exchange(&spec.input, &sealed, Some(&tasks), &keys, held)
            .await?;
        let widest = widths.row;
        let batch_rows = output_batch_rows(&self.limits, schema.fields().len() as u64, widest)?;
        let batch_rows = sort_batch_rows(&self.limits, widest, batch_rows)?;
        metrics.batch_rows = batch_rows;
        metrics.widest_row = widest;
        if let Some(fetch) = spec.fetch {
            // The TopK retains at most its input's rows.
            let rows = match rows_read {
                Some(rows) => rows,
                None => self.exchange_rows(&sealed, Some(&tasks), held).await?,
            };
            // DataFusion's TopK allocates its key scratch when it is built: admitted first.
            let scratch = topk_key_scratch(batch_rows, widths.key);
            admit_top_k(&self.limits, "a top-k", fetch.min(rows), widths, scratch)?;
        }
        let (context, pool) = self.context(batch_rows)?;
        let (tx, rx) = mpsc::channel(CHANNEL_BATCHES);
        let source = streaming(&schema, vec![rx], None).map_err(|e| datafusion_error(&e))?;
        let ordering =
            lex_ordering(&schema, &[], &spec.run.order).map_err(|e| datafusion_error(&e))?;
        let fetch = spec.fetch.map(|n| usize::try_from(n).unwrap_or(usize::MAX));
        let sort = Arc::new(SortExec::new(ordering, source).with_fetch(fetch));
        let execution = Execution {
            plan: sort.clone(),
            sort: Some(sort),
            context,
            pool,
        };
        let output = OutputSpec {
            schema: run_schema(&spec.run),
            format: PartFormat::SortedRun(spec.run.clone()),
            encoder_fingerprint: spec.run.fingerprint(),
            order: Some(RunOrder::new(&spec.run)?),
            sink: self.sink,
        };
        let failed = AtomicBool::new(false);
        let slice = usize::try_from(batch_rows).unwrap_or(1);
        let feed = self.feed_exchange(&spec.input, &sealed, Some(&tasks), tx, slice, held, &failed);
        let (inputs, receipt) = self
            .execute(
                execution,
                output,
                vec![Box::pin(feed)],
                held,
                &failed,
                metrics,
            )
            .await?;
        record_inputs(metrics, &inputs);
        Ok(receipt)
    }

    /// `MergeRuns`: merge the listed runs into one run or the ordered result.
    async fn merge_runs(
        &self,
        spec: &MergeRunsSpecV3,
        input: &SealedInputRefV3,
        held: &Held,
        metrics: &mut SortMetrics,
    ) -> Result<CompletionReceiptRefV3, SortError> {
        let run_spec = &spec.run;
        let schema = run_schema(run_spec);
        let (format, encoder_fingerprint) = match self.sink.output {
            OutputKindV3::ParquetExport => {
                let (_, ordered) = ordered_output(run_spec)?;
                if self.sink.schema_fingerprint != ordered {
                    return Err(invalid(format!(
                        "the ordered result has fingerprint {ordered}, the sink expects {}",
                        self.sink.schema_fingerprint
                    ))
                    .into());
                }
                (
                    PartFormat::Parquet,
                    schema_fingerprint(schema.fields(), &[])?,
                )
            }
            _ => (
                PartFormat::SortedRun(run_spec.clone()),
                run_spec.fingerprint(),
            ),
        };
        let sealed = open(self, input, held).await?;
        self.check_seal(
            &sealed,
            OutputKindV3::SortedRunExchange,
            &axon_scan_task::v3::PartitioningSpecV3::single(),
        )?;
        // Each cursor's budget: half the buffer shared by the runs; a part is verified
        // (PART_VERIFY_FACTOR times its size) while the cursor's previous part may still be held.
        let fan_in = spec.runs.len() as u64;
        let per_cursor = self.limits.max_buffered_bytes / 2 / fan_in.max(1);
        let per_part = per_cursor / MERGE_CURSOR_HOLD;
        let collected = collect_runs(self, &sealed, &spec.runs, per_part, held).await?;
        let result = async {
            // The batch size from the widest row of every run (a first pass when a column is
            // variable-width).
            let keys = key_indices(&schema, &run_spec.order)?;
            let mut widths = Widths::default();
            let fixed = fixed_row_width(&schema);
            for (name, parts) in spec.runs.iter().zip(&collected.runs) {
                if parts.is_empty() {
                    continue;
                }
                if let Some(fixed) = fixed {
                    widths = Widths {
                        row: fixed,
                        key: fixed_key_width(&schema, &keys).unwrap_or(fixed),
                    };
                    continue;
                }
                let mut reader = RunReader::new(name.clone(), run_spec, &sealed, parts, held)?;
                while let Some(part) = reader.next(self).await? {
                    for batch in &part.batches {
                        widths.row = widths.row.max(widest_row(batch));
                        widths.key = widths.key.max(widest_key(batch, &keys));
                    }
                }
            }
            let widest = widths.row;
            let batch_rows = output_batch_rows(&self.limits, schema.fields().len() as u64, widest)?;
            // Each cursor's batch (and its sort keys in row format) shares the pool with the
            // other cursors and the output batch: the merge holds fan-in x one cursor batch.
            let batch_rows = merge_batch_rows(&self.limits, fan_in, widest, batch_rows)?;
            metrics.batch_rows = batch_rows;
            metrics.widest_row = widest;
            if let Some(fetch) = spec.fetch {
                // The whole fetch (offset + k, at most the runs' rows) is held to the top-k
                // admission: fail closed.
                let rows: u64 = collected
                    .runs
                    .iter()
                    .flatten()
                    .map(|p| p.entry().rows)
                    .sum();
                let keep = fetch.saturating_add(spec.offset).min(rows);
                let scratch = batch_rows.saturating_mul(widths.key);
                admit_top_k(&self.limits, "a merge", keep, widths, scratch)?;
            }
            let (context, pool) = self.context(batch_rows)?;
            let ordering =
                lex_ordering(&schema, &[], &run_spec.order).map_err(|e| datafusion_error(&e))?;
            let mut senders = Vec::with_capacity(collected.runs.len());
            let mut receivers = Vec::with_capacity(collected.runs.len());
            for _ in &collected.runs {
                let (tx, rx) = mpsc::channel(MERGE_CHANNEL_BATCHES);
                senders.push(tx);
                receivers.push(rx);
            }
            let source = streaming(&schema, receivers, Some(ordering.clone()))
                .map_err(|e| datafusion_error(&e))?;
            let offset = usize::try_from(spec.offset).unwrap_or(usize::MAX);
            let fetch = spec.fetch.map(|n| usize::try_from(n).unwrap_or(usize::MAX));
            let merge_fetch = fetch.map(|n| n.saturating_add(offset));
            let merge: Arc<dyn ExecutionPlan> =
                Arc::new(SortPreservingMergeExec::new(ordering, source).with_fetch(merge_fetch));
            let plan: Arc<dyn ExecutionPlan> = if offset > 0 {
                Arc::new(GlobalLimitExec::new(merge, offset, fetch))
            } else {
                merge
            };
            let execution = Execution {
                plan,
                sort: None,
                context,
                pool,
            };
            let output = OutputSpec {
                schema: schema.clone(),
                format,
                encoder_fingerprint,
                order: Some(RunOrder::new(run_spec)?),
                sink: self.sink,
            };
            let failed = AtomicBool::new(false);
            let slice_rows = usize::try_from(batch_rows).unwrap_or(1);
            let mut feeds: Vec<FeedFuture<'_>> = Vec::with_capacity(senders.len());
            for ((name, parts), tx) in spec.runs.iter().zip(&collected.runs).zip(senders) {
                let reader = RunReader::new(name.clone(), run_spec, &sealed, parts, held)?;
                feeds.push(Box::pin(
                    self.feed_run(reader, tx, slice_rows, held, &failed),
                ));
            }
            let (inputs, receipt) = self
                .execute(execution, output, feeds, held, &failed, metrics)
                .await?;
            record_inputs(metrics, &inputs);
            Ok(receipt)
        }
        .await;
        held.ledgers.fetch_sub(collected.charged, Ordering::Relaxed);
        result
    }

    /// `RowNumber`: number one hash partition's rows per `PARTITION BY` group.
    async fn row_number(
        &self,
        spec: &RowNumberSpecV3,
        input: &SealedInputRefV3,
        held: &Held,
        metrics: &mut SortMetrics,
    ) -> Result<CompletionReceiptRefV3, SortError> {
        let (out_schema, fingerprint) = row_number_output(spec)?;
        if self.sink.schema_fingerprint != fingerprint {
            return Err(invalid(format!(
                "the numbered rows have fingerprint {fingerprint}, the sink expects {}",
                self.sink.schema_fingerprint
            ))
            .into());
        }
        let sealed = open(self, input, held).await?;
        self.check_seal(
            &sealed,
            OutputKindV3::RowExchange,
            &spec.input.partitioning(),
        )?;
        let schema = exchange_schema(&spec.input);
        let (Widths { row: widest, .. }, _) = self
            .widest_exchange(&spec.input, &sealed, None, &[], held)
            .await?;
        // An output row is the input row plus its row number (8 bytes and a validity byte).
        let out_widest = if widest == 0 { 0 } else { widest + 9 };
        let batch_rows =
            output_batch_rows(&self.limits, out_schema.fields().len() as u64, out_widest)?;
        let batch_rows = sort_batch_rows(&self.limits, widest, batch_rows)?;
        metrics.batch_rows = batch_rows;
        metrics.widest_row = widest;
        let (context, pool) = self.context(batch_rows)?;
        let (tx, rx) = mpsc::channel(CHANNEL_BATCHES);
        let plan = (|| -> datafusion::error::Result<_> {
            let source = streaming(&schema, vec![rx], None)?;
            let window_order = spec.window_order();
            let ordering = lex_ordering(&schema, &spec.input.key_columns, &window_order)?;
            let sort = Arc::new(SortExec::new(ordering, source));
            let partition_by =
                spec.input
                    .key_columns
                    .iter()
                    .map(|k| col(k, &schema))
                    .collect::<datafusion::error::Result<Vec<Arc<dyn PhysicalExpr>>>>()?;
            let order_by = lex_ordering(&schema, &[], &window_order)?;
            let expr = create_window_expr(
                &WindowFunctionDefinition::WindowUDF(
                    datafusion::functions_window::row_number::row_number_udwf(),
                ),
                spec.output_name.clone(),
                &[],
                &partition_by,
                order_by.as_ref(),
                Arc::new(WindowFrame::new(Some(true))),
                schema.clone(),
                false,
                false,
                None,
            )?;
            let window: Arc<dyn ExecutionPlan> = Arc::new(BoundedWindowAggExec::try_new(
                vec![expr],
                sort.clone(),
                InputOrderMode::Sorted,
                false,
            )?);
            Ok((window, sort))
        })()
        .map_err(|e| datafusion_error(&e))?;
        let (window, sort) = plan;
        let planned = window.schema();
        let same = planned.fields().len() == out_schema.fields().len()
            && planned
                .fields()
                .iter()
                .zip(out_schema.fields())
                .all(|(a, b)| {
                    a.name() == b.name()
                        && a.data_type() == b.data_type()
                        && a.is_nullable() == b.is_nullable()
                });
        if !same {
            return Err(error(
                LeafErrorKindV1::Internal,
                "the DataFusion window does not produce the planned output schema",
            )
            .into());
        }
        let execution = Execution {
            plan: window,
            sort: Some(sort),
            context,
            pool,
        };
        let output = OutputSpec {
            schema: out_schema,
            format: PartFormat::Parquet,
            encoder_fingerprint: fingerprint,
            order: None,
            sink: self.sink,
        };
        let failed = AtomicBool::new(false);
        let slice = usize::try_from(batch_rows).unwrap_or(1);
        let feed = self.feed_exchange(&spec.input, &sealed, None, tx, slice, held, &failed);
        let (inputs, receipt) = self
            .execute(
                execution,
                output,
                vec![Box::pin(feed)],
                held,
                &failed,
                metrics,
            )
            .await?;
        record_inputs(metrics, &inputs);
        Ok(receipt)
    }

    /// Runs the plan with its feeds and the output writer together; every input part is read
    /// and verified before the receipt is written.
    async fn execute(
        &self,
        execution: Execution,
        output: OutputSpec<'_>,
        feeds: Vec<FeedFuture<'_>>,
        held: &Held,
        failed: &AtomicBool,
        metrics: &mut SortMetrics,
    ) -> Result<(Vec<ReadMetrics>, CompletionReceiptRefV3), SortError> {
        let mut writer = AttemptWriter::new(
            self.store,
            self.task,
            self.authorized,
            WriterOptions {
                retries: self.options.retries,
                ..WriterOptions::default()
            },
        )
        .map_err(|e| error(e.kind(), e.to_string()))?;
        let Execution {
            plan,
            sort,
            context,
            pool,
        } = execution;
        let disk = context.runtime_env().disk_manager.clone();
        let written = async {
            let result = self
                .write_output(plan, context, output, held, &mut writer, &disk, metrics)
                .await;
            if result.is_err() {
                failed.store(true, Ordering::Relaxed);
            }
            result
        };
        let (inputs, written) = futures::join!(futures::future::join_all(feeds), written);
        metrics.peak_pool_bytes = pool.peak.load(Ordering::Relaxed) as u64;
        if let Some(sort) = &sort {
            if let Some(m) = sort.metrics() {
                metrics.spill_count = m.spill_count().unwrap_or(0) as u64;
                metrics.spilled_bytes = m.spilled_bytes().unwrap_or(0) as u64;
                metrics.spilled_rows = m.spilled_rows().unwrap_or(0) as u64;
            }
        }
        drop(sort);
        drop(disk);
        // An input failure is the cause of any DataFusion failure it provoked.
        let inputs = inputs.into_iter().collect::<Result<Vec<_>, _>>()?;
        written?;
        if let Some(SortFault::KillAfterOutputParts(_)) = self.options.fault {
            return Err(error(
                LeafErrorKindV1::Internal,
                "sort task killed before its receipt (fault injection)",
            )
            .into());
        }
        // Every input part was read and verified, and every output part written. The scratch
        // directory is settled first, within the task's deadline: no receipt exists for an
        // invocation whose cleanup failed or did not finish in time.
        self.settle_scratch().await?;
        // Only now can the receipt (the commit point) exist, still within the deadline.
        self.check_deadline()?;
        let receipt = writer
            .finish()
            .await
            .map_err(|e| error(e.kind(), e.to_string()))?;
        Ok((inputs, receipt))
    }

    /// Pulls the plan's batches, checks the declared order, and writes them through the export
    /// encoder (no receipt).
    #[allow(clippy::too_many_arguments)]
    async fn write_output(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        mut output: OutputSpec<'_>,
        held: &Held,
        writer: &mut AttemptWriter<'_, dyn CommitStore + '_>,
        disk: &Arc<datafusion::execution::DiskManager>,
        metrics: &mut SortMetrics,
    ) -> Result<(), LeafError> {
        let mut stream = plan.execute(0, context).map_err(|e| datafusion_error(&e))?;
        let limits = &self.limits;
        let sink = output.sink;
        let budget = limits.max_buffered_bytes.max(2);
        let encoder_limits = EncoderLimits {
            task_limit: limits.max_buffered_bytes,
            budget,
            part_target: sink.part_target_bytes.min(budget),
            max_part_bytes: EncoderLimits::part_ceiling(
                sink.part_target_bytes,
                sink.limits.max_bytes,
            ),
            max_open_partitions: 1,
            max_parts: sink.limits.max_parts,
            max_bytes: sink.limits.max_bytes,
        };
        let mut encoder = Encoder::with_format(
            &output.schema,
            &sink.partitioning,
            &output.encoder_fingerprint,
            encoder_limits,
            std::mem::replace(&mut output.format, PartFormat::Parquet),
        )?;
        let fixed = axon_scan_task::v3::MAX_RECEIPT_BYTES_V3.saturating_add(MANIFEST_PAGE_RESERVE);
        let mut emitted = 0u64;
        let mut order_bytes = 0u64;
        let mut batches = 0u64;
        let outcome = async {
            loop {
                let next = stream.next().await;
                metrics.peak_scratch_bytes = metrics.peak_scratch_bytes.max(disk.used_disk_space());
                let Some(batch) = next else { break };
                let batch = batch.map_err(|e| datafusion_error(&e))?;
                if batch.num_rows() == 0 {
                    continue;
                }
                batches += 1;
                if let Some(SortFault::HangAfterOutputBatches(n)) = self.options.fault {
                    if batches > n {
                        futures::future::pending::<()>().await;
                    }
                }
                self.check_deadline()?;
                let batch = RecordBatch::try_new(output.schema.clone(), batch.columns().to_vec())
                    .map_err(|e| error(LeafErrorKindV1::Internal, e.to_string()))?;
                if let Some(order) = output.order.as_mut() {
                    // DataFusion's output must follow the declared order: a run or result that
                    // does not is never written.
                    order.check(&batch, "the operator's output").map_err(|e| {
                        error(
                            LeafErrorKindV1::Internal,
                            format!("DataFusion produced rows out of order: {}", e.message),
                        )
                    })?;
                    let now = order.held_bytes();
                    held.ledgers.fetch_add(now, Ordering::Relaxed);
                    held.ledgers.fetch_sub(order_bytes, Ordering::Relaxed);
                    order_bytes = now;
                }
                metrics.output_rows = metrics.output_rows.saturating_add(batch.num_rows() as u64);
                let memory = batch.get_array_memory_size() as u64;
                held.output
                    .store(fixed.saturating_add(memory), Ordering::Relaxed);
                held.check("encoding an output batch", limits.max_buffered_bytes)?;
                let outside = || {
                    held.outside_output()
                        .saturating_add(fixed)
                        .saturating_add(memory)
                };
                for slice in encoder.slices(&batch) {
                    let mut routed = encoder.route(&slice, outside())?;
                    while let Some((p, piece)) =
                        routed.next(&mut encoder, outside().saturating_add(routed.held()))?
                    {
                        let held_now = outside().saturating_add(routed.held());
                        for fitted in encoder.fit(piece) {
                            while let Some(part) = encoder.make_room(p, &fitted, held_now)? {
                                self.emit(writer, part, &mut emitted, metrics).await?;
                            }
                            if let Some(part) = encoder.write(p, &fitted, held_now)? {
                                self.emit(writer, part, &mut emitted, metrics).await?;
                            }
                        }
                    }
                }
                held.output
                    .store(fixed.saturating_add(encoder.held()), Ordering::Relaxed);
            }
            drop(stream);
            while let Some(part) =
                encoder.close_next(held.outside_output().saturating_add(fixed))?
            {
                self.emit(writer, part, &mut emitted, metrics).await?;
            }
            Ok(())
        }
        .await;
        held.ledgers.fetch_sub(order_bytes, Ordering::Relaxed);
        let stats = encoder.stats();
        metrics.peak_buffered_bytes = metrics.peak_buffered_bytes.max(stats.peak_task_bytes);
        outcome
    }

    async fn emit(
        &self,
        writer: &mut AttemptWriter<'_, dyn CommitStore + '_>,
        part: ReadyPart,
        emitted: &mut u64,
        metrics: &mut SortMetrics,
    ) -> Result<(), LeafError> {
        self.check_deadline()?;
        let size = part.bytes.len() as u64;
        metrics.output_parts += 1;
        metrics.output_bytes += size;
        metrics.max_output_part_bytes = metrics.max_output_part_bytes.max(size);
        writer
            .write_part(part.partition, part.partition_values, part.rows, part.bytes)
            .await
            .map_err(|e| error(e.kind(), e.to_string()))?;
        *emitted += 1;
        if let Some(SortFault::KillAfterOutputParts(n)) = self.options.fault {
            if *emitted >= n {
                return Err(error(
                    LeafErrorKindV1::Internal,
                    format!("sort task killed after {emitted} output parts (fault injection)"),
                ));
            }
        }
        Ok(())
    }
}

type FeedFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<ReadMetrics, LeafError>> + Send + 'a>,
>;

/// Sends one verified part's batches (sliced to `slice_rows` when set) as **compact copies**:
/// a decoded batch is a view of its whole part, which DataFusion's pool would charge at the
/// part's size for every batch; a copy holds exactly its rows. Each copy is reserved (outside
/// the pool) before it is made and carries its own charge and the part's until DataFusion asks
/// for the next batch. Drops the sender once DataFusion stopped reading (the caller keeps
/// verifying).
async fn send(
    sender: &mut Option<mpsc::Sender<Item>>,
    part: ReadPart,
    slice_rows: Option<usize>,
    held: &Held,
    max: u64,
    metrics: &mut ReadMetrics,
) -> Result<(), LeafError> {
    metrics.parts += 1;
    metrics.bytes += part.bytes;
    metrics.rows += part.rows;
    let charge = Arc::new(part.charge);
    for batch in part.batches {
        let rows = batch.num_rows();
        let step = slice_rows.unwrap_or(rows).max(1);
        let mut at = 0;
        while at < rows {
            let piece = batch.slice(at, step.min(rows - at));
            at += step;
            let Some(tx) = sender.as_ref() else { continue };
            // The copy's rows plus each array's padded buffers.
            let bytes = slice_cost(&piece).saturating_add(piece.num_columns() as u64 * 192);
            let copy = PartCharge::new(&held.parts, bytes);
            held.check("copying an input batch for DataFusion", max)?;
            let piece = canonical_batch(&piece)?;
            if tx
                .send((Ok(piece), Some(charge.clone()), Some(copy)))
                .await
                .is_err()
            {
                *sender = None;
            }
        }
    }
    Ok(())
}

/// Ends a feed: on failure the error is also sent to DataFusion, so the plan stops.
async fn finish_feed(
    outcome: Result<(), LeafError>,
    sender: Option<mpsc::Sender<Item>>,
    metrics: ReadMetrics,
) -> Result<ReadMetrics, LeafError> {
    match outcome {
        Ok(()) => Ok(metrics),
        Err(e) => {
            if let Some(tx) = &sender {
                let _ = tx
                    .send((
                        Err(DataFusionError::Execution(format!("input failed: {e}"))),
                        None,
                        None,
                    ))
                    .await;
            }
            Err(e)
        }
    }
}

fn record_inputs(metrics: &mut SortMetrics, inputs: &[ReadMetrics]) {
    for input in inputs {
        metrics.input_tasks += input.tasks;
        metrics.input_parts += input.parts;
        metrics.input_bytes += input.bytes;
        metrics.input_rows += input.rows;
    }
}

/// A streaming source of one partition per channel, each declaring `ordering` when set.
fn streaming(
    schema: &SchemaRef,
    receivers: Vec<mpsc::Receiver<Item>>,
    ordering: Option<LexOrdering>,
) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    let partitions: Vec<Arc<dyn PartitionStream>> = receivers
        .into_iter()
        .map(|rx| {
            Arc::new(ChannelPartition {
                schema: schema.clone(),
                receiver: Mutex::new(Some(rx)),
            }) as Arc<dyn PartitionStream>
        })
        .collect();
    Ok(Arc::new(StreamingTableExec::try_new(
        schema.clone(),
        partitions,
        None,
        ordering,
        false,
        None,
    )?))
}
