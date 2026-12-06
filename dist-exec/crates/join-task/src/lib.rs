//! The native `HashJoin` operator: one contract version 3 `RunPartition` task per hash
//! partition, an inner equijoin of that partition of two sealed `axon-row-exchange-v1` stages.
//!
//! [`execute_run_partition`] runs one invocation:
//!
//! 1. **Admission.** The task validates (`HashJoin` operator rules included: one left input on
//!    port 0 and one right input on port 1, both of this partition and each with its side's
//!    exchange fingerprint, both sides routed identically), its sink root lies inside the
//!    authorized output root with no reserved segment below it, and the sink's fingerprint is
//!    that of the joined rows. Both inputs are opened with the commit protocol's consumer
//!    (`SealedInput::open_with`, bound to this partition, per-part read budget
//!    `limits.max_part_bytes`); each must be a `RowExchange` stage partitioned exactly as its
//!    side's spec. The build side's manifests are then walked (no part is read): a build
//!    partition over `limits.max_build_bytes` is **declined** with a typed `LimitExceeded`
//!    before any part is read.
//! 2. **Inputs.** Each side's parts are read one at a time, seal → receipts → manifest pages
//!    (one page at a time) → parts of this partition only, each verified by the consumer (size,
//!    SHA-256, identity, the header's fingerprint and partition) and then decoded in full
//!    ([`axon_scan_leaf::export::decode_row_exchange_part`]: the header spec must be the side's,
//!    the stream schema its fields, the row count the manifest's, and **every row's coerced key
//!    must hash to this partition**). Every part is read exactly once (the seal names one winner
//!    per input task, the cursor yields each part once, a ledger refuses a key seen twice), and
//!    every part of the partition is read and verified before a receipt can exist. Any failure
//!    is a typed error (`Corrupt` for bad bytes, a foreign fingerprint or a wrong-partition row)
//!    and nothing of the invocation becomes a receipt.
//! 3. **Batch size.** Before DataFusion runs, each side with variable-width columns is read
//!    once for its widest row (every part verified, one at a time); the output batch size is
//!    `limits.batch_rows`, lowered so a batch of the widest joined rows fits the output
//!    allowance (`max_buffered_bytes / OUTPUT_ALLOWANCE_SHARE`, at most `max_output_bytes`) in
//!    the accounting the output cap uses; when not even one row fits, a typed `LimitExceeded`.
//!    A side with no row in the partition skips this: the result is empty.
//! 4. **Join.** The decoded batches stream through bounded channels into **one DataFusion 56
//!    `HashJoinExec`** (`PartitionMode::CollectLeft` over the spec's build side,
//!    `JoinType::Inner`, `NullEquality::NullEqualsNothing`, keys cast to their coerced type),
//!    then a projection restores left-then-right column order under the output names. SQL
//!    equality and NULL semantics are DataFusion's: NULL keys never match. It runs with one
//!    partition, the derived batch size and a `GreedyMemoryPool` of
//!    `limits.max_pool_bytes`: DataFusion's hash join does not spill, so a build side (its
//!    batches, their concatenation and the hash table) over the pool fails with a typed
//!    `LimitExceeded`, never an abort.
//! 5. **Output.** Joined rows are counted against `limits.max_output_rows` and
//!    `limits.max_output_bytes` (a many-to-many blow-up fails typed) and written as
//!    **standalone Parquet parts** through the export encoder, hash-partitioned by the left key
//!    columns' output names, every row in this task's output partition, then the receipt.
//!
//! Memory: the pool bounds the build side. `limits.max_buffered_bytes` is a conservative
//! accounting proxy for everything outside it, reserved before every allocation that grows with
//! the input: seals, receipts and manifest pages at [`DOCUMENT_DECODE_FACTOR`] times their
//! declared sizes, the ledgers, each part at [`PART_VERIFY_FACTOR`] times its size while it is
//! verified and then at its size for as long as any of its batches lives outside the pool (a
//! [`PartCharge`] travels with the batches and is released when DataFusion asks for the next
//! one), the joined batch being encoded, the encoder's own reservations, a manifest page and the
//! receipt. Measured heap: within `max_pool_bytes + 2 × max_buffered_bytes + 8 MiB`.
//! Time: `deadline_at_ms` is absolute and checked between parts and before every write.
//!
//! This crate is never linked into the Worker: joins have native placement only, and a Worker
//! answers a `RunPartition` task with a typed `UnsupportedFeature` error.
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema, SchemaRef};
use axon_object_commit::{
    AttemptWriter, CommitStore, ConsumeError, ConsumerOptions, PartCursor, SealedInput,
    WriterOptions,
};
use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits, ReadyPart};
use axon_scan_leaf::export::row_exchange::{DecodedPart, ExpectedPart};
use axon_scan_leaf::export::{
    decode_row_exchange_part, exchange_schema, join_output_schema, RowExchangeHeaderInspector,
};
use axon_scan_leaf::{Clock, LeafError, RangeReader, TaskRejectedV3};
use axon_scan_task::v3::{
    CompletionReceiptRefV3, HashJoinLimitsV3, HashJoinSpecV3, JoinKeyTypeV3, JoinSideV3,
    ObjectRefV3, OperatorSpecV3, OutputKindV3, OutputRootV3, ProbeSplitV3, RowExchangeSpecV3,
    SealedInputRefV3, SinkSpecV3, TaskEnvelopeV3, TaskKindV3, TaskOutputV3, TaskResultV3,
    CONTRACT_VERSION_V3,
};
use axon_scan_task::{LeafErrorKindV1, LeafErrorV1, ScanTaskV2};
use datafusion::common::{JoinType, NullEquality};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{cast, col, Column};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::SessionConfig;
use futures::StreamExt;
use tokio::sync::mpsc;

mod broadcast;

pub use broadcast::{verify_broadcast_build, BuildVerification};

/// Decoded batches buffered between an input reader and the join, per side.
pub const CHANNEL_BATCHES: usize = 2;
/// Reserved for the manifest pages the output writer buffers.
const MANIFEST_PAGE_RESERVE: u64 = 1 << 20;
/// Reading a protocol document (an input's seal, a winner's receipt, a manifest page) holds at
/// most this many times its declared size: its bytes and the decoded document. Reserved before
/// the document is read (as the reducer does).
pub const DOCUMENT_DECODE_FACTOR: u64 = 3;
/// Verifying a part holds at most this many times its size: its bytes, the canonical copy of
/// one of its batches and that batch's re-encoding (`decode_row_exchange_part`).
pub const PART_VERIFY_FACTOR: u64 = 3;
/// What an input's ledgers hold per part beyond its key, and per contributing task beyond its
/// id (a set entry and a string header), conservatively.
const LEDGER_ENTRY_BYTES: u64 = 64;
/// The output allowance is this share of `max_buffered_bytes` (and at most `max_output_bytes`):
/// what one joined batch may take as DataFusion materializes it.
pub const OUTPUT_ALLOWANCE_SHARE: u64 = 4;
/// Copies of a joined batch DataFusion holds at once: the join's output and its coalesced copy.
const OUTPUT_COPIES: u64 = 2;
/// What the output accounting charges per output array beyond its rows' bytes: the array object
/// (what `get_array_memory_size` adds for it) and the 64-byte padding of its up to three buffers
/// (values, offsets, validity) and the extra offset.
pub const OUTPUT_ARRAY_BYTES: u64 = 512;
/// What DataFusion holds per joined row beyond the row: its build and probe row indices.
const OUTPUT_INDEX_BYTES: u64 = 16;

/// Test-only fault injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinFault {
    /// Stop as if the process were killed after writing this many output parts (or just before
    /// the receipt, if the partition writes fewer): parts are left behind, no receipt exists,
    /// and the invocation answers `Internal`, so the coordinator reruns the partition at a new
    /// fence from the same sealed inputs.
    KillAfterOutputParts(u64),
}

/// Executor-side options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinOptions {
    /// Retries of an ambiguous store read or write.
    pub retries: u32,
    /// Caps the task's `max_buffered_bytes` (an executor's share of its memory).
    pub max_buffered_bytes: Option<u64>,
    /// Caps the task's DataFusion memory pool (an executor's share of its memory).
    pub max_pool_bytes: Option<u64>,
    pub fault: Option<JoinFault>,
}

impl Default for JoinOptions {
    fn default() -> Self {
        Self {
            retries: 3,
            max_buffered_bytes: None,
            max_pool_bytes: None,
            fault: None,
        }
    }
}

/// What one join invocation did. Not part of the contract: executors report it out of band.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JoinMetrics {
    pub partition: u32,
    /// 0 when the left input is the build side, 1 when the right is.
    pub build_port: u32,
    /// Input tasks (sealed winners) that contributed parts to this partition, per side.
    pub build_tasks: u64,
    pub build_parts: u64,
    pub build_bytes: u64,
    pub build_rows: u64,
    pub probe_tasks: u64,
    pub probe_parts: u64,
    pub probe_bytes: u64,
    pub probe_rows: u64,
    pub output_parts: u64,
    pub output_rows: u64,
    /// Encoded output bytes (Parquet).
    pub output_bytes: u64,
    /// The joined rows in the output accounting (what `max_output_bytes` caps and the output
    /// admission bounds): per output array [`OUTPUT_ARRAY_BYTES`], plus every row's bytes.
    pub output_arrow_bytes: u64,
    /// The DataFusion memory pool's peak (the build side and its hash table).
    pub peak_pool_bytes: u64,
    /// The output path's accounted peak (`max_buffered_bytes`).
    pub peak_buffered_bytes: u64,
    pub max_output_part_bytes: u64,
    /// Rows per joined batch DataFusion produces: `limits.batch_rows`, lowered so a batch of the
    /// widest joined rows fits the output allowance.
    pub output_batch_rows: u64,
    /// 1 for a `BroadcastJoin` (the probe side is this task's fused scan), 0 otherwise.
    pub broadcast: u64,
    /// A `HashJoinProbeSplit` sub-task's share (`split_count` 0 when the probe side is whole).
    pub split_index: u64,
    pub split_count: u64,
    /// The build side's decoded Arrow bytes (what a broadcast join's `max_build_bytes` caps).
    pub build_decoded_bytes: u64,
    /// A broadcast join's fused probe scan: rows read (before deletion vectors and the filter),
    /// bytes fetched and its accounted peak (`probe.limits.max_buffered_bytes`), over every
    /// pass.
    pub probe_rows_read: u64,
    pub probe_bytes_fetched: u64,
    pub probe_peak_buffered_bytes: u64,
}

impl JoinMetrics {
    fn fields(&self) -> Vec<(&'static str, u64)> {
        vec![
            ("partition", u64::from(self.partition)),
            ("build_port", u64::from(self.build_port)),
            ("build_tasks", self.build_tasks),
            ("build_parts", self.build_parts),
            ("build_bytes", self.build_bytes),
            ("build_rows", self.build_rows),
            ("probe_tasks", self.probe_tasks),
            ("probe_parts", self.probe_parts),
            ("probe_bytes", self.probe_bytes),
            ("probe_rows", self.probe_rows),
            ("parts", self.output_parts),
            ("rows", self.output_rows),
            ("bytes", self.output_bytes),
            ("output_arrow_bytes", self.output_arrow_bytes),
            ("peak_pool_bytes", self.peak_pool_bytes),
            ("peak_buffered_bytes", self.peak_buffered_bytes),
            ("max_part_bytes", self.max_output_part_bytes),
            ("output_batch_rows", self.output_batch_rows),
            ("join", 1),
            ("broadcast", self.broadcast),
            ("split_index", self.split_index),
            ("split_count", self.split_count),
            ("build_decoded_bytes", self.build_decoded_bytes),
            ("probe_rows_read", self.probe_rows_read),
            ("probe_bytes_fetched", self.probe_bytes_fetched),
            ("probe_peak_buffered_bytes", self.probe_peak_buffered_bytes),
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
            partition: u32::try_from(get("partition")).ok()?,
            build_port: u32::try_from(get("build_port")).ok()?,
            build_tasks: get("build_tasks"),
            build_parts: get("build_parts"),
            build_bytes: get("build_bytes"),
            build_rows: get("build_rows"),
            probe_tasks: get("probe_tasks"),
            probe_parts: get("probe_parts"),
            probe_bytes: get("probe_bytes"),
            probe_rows: get("probe_rows"),
            output_parts: get("parts"),
            output_rows: get("rows"),
            output_bytes: get("bytes"),
            output_arrow_bytes: get("output_arrow_bytes"),
            peak_pool_bytes: get("peak_pool_bytes"),
            peak_buffered_bytes: get("peak_buffered_bytes"),
            max_output_part_bytes: get("max_part_bytes"),
            output_batch_rows: get("output_batch_rows"),
            broadcast: get("broadcast"),
            split_index: get("split_index"),
            split_count: get("split_count"),
            build_decoded_bytes: get("build_decoded_bytes"),
            probe_rows_read: get("probe_rows_read"),
            probe_bytes_fetched: get("probe_bytes_fetched"),
            probe_peak_buffered_bytes: get("probe_peak_buffered_bytes"),
        })
    }
}

/// A join invocation's result and its out-of-band metrics.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinOutcome {
    pub result: TaskResultV3,
    pub metrics: JoinMetrics,
}

/// The schema of a join's output (every left field, then every right field, under the output
/// names; types and nullability of the inputs) and its export fingerprint (the join stage's sink
/// fingerprint).
pub fn output_schema(spec: &HashJoinSpecV3) -> Result<(SchemaRef, String), LeafError> {
    join_output_schema(spec)
}

fn error(kind: LeafErrorKindV1, message: impl Into<String>) -> LeafError {
    LeafError::new(kind, message)
}

fn invalid(message: impl Into<String>) -> LeafError {
    error(LeafErrorKindV1::InvalidTask, message)
}

fn limit(message: impl Into<String>) -> LeafError {
    error(LeafErrorKindV1::LimitExceeded, message)
}

fn consume_error(e: ConsumeError) -> LeafError {
    if let ConsumeError::TooLarge { .. } = e {
        // A verified object over the join's read budget is a cap, not corruption.
        return limit(format!("sealed input: {e}"));
    }
    if e.is_structural() {
        error(LeafErrorKindV1::Corrupt, format!("sealed input: {e}"))
    } else {
        error(LeafErrorKindV1::Io, format!("sealed input: {e}"))
    }
}

/// A DataFusion failure: the memory pool's `ResourcesExhausted` is a typed `LimitExceeded` (the
/// hash join does not spill); anything else is `Internal` (input failures are reported by the
/// readers themselves, with their own types, and take precedence).
fn datafusion_error(e: &DataFusionError) -> LeafError {
    match e.find_root() {
        DataFusionError::ResourcesExhausted(message) => limit(format!(
            "the join's memory pool is exhausted (DataFusion's hash join does not spill; raise \
             max_pool_bytes or the partition count): {message}"
        )),
        root => error(
            LeafErrorKindV1::Internal,
            format!("DataFusion join: {root}"),
        ),
    }
}

/// Executes one `RunPartition` `HashJoin` or `HashJoinProbeSplit` task (a `BroadcastJoin` needs
/// a table reader: [`execute_join_task`]).
///
/// Returns `Err` only when the identity cannot be echoed (wrong version or an invalid
/// identity); every other failure is a typed `LeafErrorV1` in the result. Inputs are read from
/// and output written to `store`, all under `authorized`.
pub async fn execute_run_partition(
    task: &TaskEnvelopeV3,
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    options: JoinOptions,
) -> Result<JoinOutcome, TaskRejectedV3> {
    execute_join_task(task, None, store, authorized, clock, options).await
}

/// Executes one join task: a `HashJoin`, a `HashJoinProbeSplit` sub-task or a `BroadcastJoin`,
/// whose fused probe scan reads its table through `table` (an executor without one answers a
/// `BroadcastJoin` with a typed `UnsupportedFeature`). Results as [`execute_run_partition`].
pub async fn execute_join_task(
    task: &TaskEnvelopeV3,
    table: Option<&dyn RangeReader>,
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    options: JoinOptions,
) -> Result<JoinOutcome, TaskRejectedV3> {
    if task.contract_version != CONTRACT_VERSION_V3 {
        return Err(TaskRejectedV3::UnsupportedVersion(task.contract_version));
    }
    task.identity
        .validate()
        .map_err(TaskRejectedV3::InvalidIdentity)?;
    let mut metrics = JoinMetrics::default();
    let outcome = Joiner {
        task,
        store,
        authorized,
        clock,
        options,
        table,
    }
    .run(&mut metrics)
    .await;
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
    Ok(JoinOutcome { result, metrics })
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
        write!(f, "axon join pool ({})", self.inner)
    }
}

impl MemoryPool for PeakPool {
    fn name(&self) -> &str {
        "axon-join-pool"
    }

    fn register(&self, consumer: &datafusion::execution::memory_pool::MemoryConsumer) {
        self.inner.register(consumer)
    }

    fn unregister(&self, consumer: &datafusion::execution::memory_pool::MemoryConsumer) {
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

type BatchResult = datafusion::error::Result<RecordBatch>;

/// A part's charge against `max_buffered_bytes` (in its side's counter of [`Held`]), released
/// when the last holder drops: the reader while it verifies the part, then every one of its
/// batches until DataFusion is done with it (see [`ChannelPartition`]).
#[derive(Debug)]
struct PartCharge {
    counter: Arc<AtomicU64>,
    bytes: u64,
}

impl PartCharge {
    fn new(counter: &Arc<AtomicU64>, bytes: u64) -> Self {
        counter.fetch_add(bytes, Ordering::Relaxed);
        Self {
            counter: counter.clone(),
            bytes,
        }
    }

    /// Lowers the charge to `bytes` (a verified part's transients are gone).
    fn lower(&mut self, bytes: u64) {
        let less = self.bytes.saturating_sub(bytes);
        self.counter.fetch_sub(less, Ordering::Relaxed);
        self.bytes -= less;
    }
}

impl Drop for PartCharge {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// A batch on its way to the join, with its part's charge.
type Item = (BatchResult, Option<Arc<PartCharge>>);

/// One input of the join as a DataFusion partition stream: the batches an input reader sends
/// through a bounded channel. It can be executed once.
///
/// A batch's part charge is released when DataFusion asks for the next batch (or the stream
/// ends or is dropped), not when the batch is received: by then the hash join has charged a
/// build batch to its pool, and has finished with a probe batch (its output rows are copies).
/// So a part is charged for as long as a batch of it is queued or held by the join.
#[derive(Debug)]
struct ChannelPartition {
    schema: SchemaRef,
    receiver: Mutex<Option<mpsc::Receiver<Item>>>,
}

impl PartitionStream for ChannelPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let receiver = self.receiver.lock().ok().and_then(|mut r| r.take());
        let state = (receiver, true, None::<Arc<PartCharge>>);
        let stream = futures::stream::unfold(state, |(receiver, first, previous)| async move {
            // DataFusion is done with the previous batch: its charge can go.
            drop(previous);
            match receiver {
                Some(mut rx) => rx
                    .recv()
                    .await
                    .map(|(item, charge)| (item, (Some(rx), false, charge))),
                None if first => Some((
                    Err(DataFusionError::Internal(
                        "a join input was executed twice".into(),
                    )),
                    (None, false, None),
                )),
                None => None,
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

/// What one input reader did.
#[derive(Debug, Default)]
struct SideMetrics {
    tasks: u64,
    parts: u64,
    bytes: u64,
    rows: u64,
    /// The decoded batches' Arrow bytes.
    decoded_bytes: u64,
    /// A fused probe scan's leaf metrics.
    rows_read: u64,
    bytes_fetched: u64,
    peak_buffered_bytes: u64,
}

/// How one input is read.
struct Input<'a> {
    name: &'static str,
    spec: &'a RowExchangeSpecV3,
    reference: &'a SealedInputRefV3,
}

/// What the join accounts against `limits.max_buffered_bytes`, shared by both input readers and
/// the output writer (one task, polled together): everything outside DataFusion's pool.
#[derive(Default)]
struct Held {
    /// Both inputs' seals, held for the whole join (declared sizes).
    seals: AtomicU64,
    /// Each reader's current receipt and manifest page (declared sizes).
    build_docs: AtomicU64,
    probe_docs: AtomicU64,
    /// Every build part alive outside DataFusion's pool: the part being verified
    /// ([`PART_VERIFY_FACTOR`] times its size), then each part until DataFusion has taken and
    /// charged all its batches ([`PartCharge`]).
    build: Arc<AtomicU64>,
    /// Every probe part alive: the part being verified, then each part until DataFusion is done
    /// with all its batches (queued in the channel or being joined).
    probe: Arc<AtomicU64>,
    /// Both inputs' ledgers of part keys and contributing tasks.
    ledgers: AtomicU64,
    /// The joined batch being encoded, the encoder, the manifest reserve and the receipt.
    output: AtomicU64,
    peak: AtomicU64,
}

impl Held {
    fn total(&self) -> u64 {
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let documents = load(&self.seals)
            .saturating_add(load(&self.build_docs))
            .saturating_add(load(&self.probe_docs))
            .saturating_mul(DOCUMENT_DECODE_FACTOR);
        documents
            .saturating_add(load(&self.build))
            .saturating_add(load(&self.probe))
            .saturating_add(load(&self.ledgers))
            .saturating_add(load(&self.output))
    }

    /// Everything held outside the output path's own charge.
    fn outside_output(&self) -> u64 {
        self.total()
            .saturating_sub(self.output.load(Ordering::Relaxed))
    }

    fn check(&self, what: &str, max: u64) -> Result<(), LeafError> {
        let total = self.total();
        if total > max {
            return Err(limit(format!(
                "{what} would hold {total} accounted bytes (documents at \
                 {DOCUMENT_DECODE_FACTOR}x their size, the parts alive, the ledgers and the \
                 output), over max_buffered_bytes {max}"
            )));
        }
        self.peak.fetch_max(total, Ordering::Relaxed);
        Ok(())
    }

    /// Reserves a receipt or manifest page a cursor is about to read in `slot` (the receipt
    /// and its current page), refusing it as `TooLarge` when it does not fit.
    fn reserve_document(
        &self,
        slot: &AtomicU64,
        receipt: &mut u64,
        what: &'static str,
        object: &ObjectRefV3,
        max: u64,
    ) -> Result<(), ConsumeError> {
        let documents = if what == "receipt" {
            *receipt = object.bytes;
            object.bytes
        } else {
            receipt.saturating_add(object.bytes)
        };
        slot.store(documents, Ordering::Relaxed);
        self.check(&format!("reading a {what}"), max)
            .map_err(|_| ConsumeError::TooLarge {
                what,
                key: object.key.clone(),
                limit: max,
                size: self.total(),
            })
    }
}

/// Which input a reader feeds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Build,
    Probe,
}

/// One pass over an input's parts of the partition (see [`Joiner::next_part`]).
struct PartReader<'i, 's> {
    input: &'i Input<'i>,
    sealed: &'i Sealed<'s>,
    cursor: PartCursor<'i, 's, dyn CommitStore + 's>,
    /// The side's document slot and part counter, and the ledgers' charge, in [`Held`].
    docs: &'i AtomicU64,
    counter: &'i Arc<AtomicU64>,
    ledgers: &'i AtomicU64,
    receipt: u64,
    /// Part keys read (a key read twice is corrupt) and contributing tasks, and what they are
    /// charged.
    ledger: HashSet<String>,
    tasks: HashSet<String>,
    ledger_bytes: u64,
    /// A probe split's share: only the parts whose number in the cursor's canonical order it
    /// owns are read (the other sub-tasks read the rest).
    split: Option<ProbeSplitV3>,
    ordinal: u64,
    /// A broadcast build's decoded cap (`max_build_bytes`), verified while reading, and the
    /// decoded Arrow bytes so far.
    decoded_cap: Option<u64>,
    decoded: u64,
}

impl<'i, 's> PartReader<'i, 's> {
    fn new(input: &'i Input<'i>, sealed: &'i Sealed<'s>, held: &'i Held, role: Role) -> Self {
        let (docs, counter) = match role {
            Role::Build => (&held.build_docs, &held.build),
            Role::Probe => (&held.probe_docs, &held.probe),
        };
        Self {
            input,
            sealed,
            cursor: sealed.parts(),
            docs,
            counter,
            ledgers: &held.ledgers,
            receipt: 0,
            ledger: HashSet::new(),
            tasks: HashSet::new(),
            ledger_bytes: 0,
            split: None,
            ordinal: 0,
            decoded_cap: None,
            decoded: 0,
        }
    }

    /// Reads only `split`'s share of the parts and checks `decoded_cap` while reading.
    fn with(mut self, split: Option<ProbeSplitV3>, decoded_cap: Option<u64>) -> Self {
        self.split = split;
        self.decoded_cap = decoded_cap;
        self
    }
}

impl Drop for PartReader<'_, '_> {
    /// The ledgers go with the reader (at the end of its pass, or on an error): so does their
    /// charge.
    fn drop(&mut self) {
        self.ledgers.fetch_sub(self.ledger_bytes, Ordering::Relaxed);
    }
}

/// A value's bytes in Arrow memory, when every value of `data_type` has the same width (a
/// boolean or a validity bit counts as a byte).
fn fixed_value_width(data_type: &DataType) -> Option<u64> {
    match data_type {
        DataType::Utf8 | DataType::Binary => None,
        DataType::Boolean => Some(1),
        other => Some(other.primitive_width().unwrap_or(16) as u64),
    }
}

/// A row's bytes in Arrow memory when every column of `schema` is fixed-width: each value's
/// width plus a byte of validity per column.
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

/// The output accounting of a batch of joined rows, what `max_output_bytes` caps and what the
/// output allowance admits: [`OUTPUT_ARRAY_BYTES`] per column plus every row's bytes (each
/// fixed-width value's width, each string's or binary's bytes plus its 4-byte offset, a byte of
/// validity per column, as [`widest_row`] counts a row). It depends on the rows alone, never on
/// how DataFusion's buffers are shared or over-allocated, so the admission's bound for a batch of
/// `n` rows of the widest joined rows bounds what the cap measures for any batch of `n` rows.
fn joined_batch_bytes(batch: &RecordBatch) -> u64 {
    use arrow_array::cast::AsArray as _;
    let rows = batch.num_rows() as u64;
    let mut bytes = 0u64;
    for column in batch.columns() {
        bytes = bytes
            .saturating_add(OUTPUT_ARRAY_BYTES)
            .saturating_add(rows);
        let values = |offsets: &[i32]| {
            let first = offsets.first().copied().unwrap_or(0);
            let last = offsets.last().copied().unwrap_or(0);
            u64::try_from(last.saturating_sub(first)).unwrap_or(0)
        };
        let column_bytes = match column.data_type() {
            DataType::Utf8 => 4 * rows + values(column.as_string::<i32>().value_offsets()),
            DataType::Binary => 4 * rows + values(column.as_binary::<i32>().value_offsets()),
            other => rows.saturating_mul(fixed_value_width(other).unwrap_or(16)),
        };
        bytes = bytes.saturating_add(column_bytes);
    }
    bytes
}

/// The rows per joined batch: `limits.batch_rows`, lowered so that a batch of the widest joined
/// rows (the widest build row next to the widest probe row), in each copy DataFusion holds
/// while it produces the batch, with its row indices, fits the output allowance
/// (`max_buffered_bytes /` [`OUTPUT_ALLOWANCE_SHARE`], at most `max_output_bytes`), counted as
/// the output cap counts ([`joined_batch_bytes`]: each of the `columns` output arrays'
/// overhead included). When not even one row fits, the join is a typed `LimitExceeded` before
/// DataFusion runs. A partition with an empty side (a width of 0) joins nothing and skips this
/// admission: `limits.batch_rows`.
fn output_batch_rows(
    limits: &HashJoinLimitsV3,
    columns: u64,
    build_widest: u64,
    probe_widest: u64,
) -> Result<u64, LeafError> {
    let ceiling = limits.batch_rows.max(1);
    if build_widest == 0 || probe_widest == 0 {
        return Ok(ceiling);
    }
    let allowance =
        (limits.max_buffered_bytes / OUTPUT_ALLOWANCE_SHARE).min(limits.max_output_bytes);
    let row = build_widest.saturating_add(probe_widest);
    let arrays = columns.saturating_mul(OUTPUT_ARRAY_BYTES);
    // A batch of `n` rows: every copy of its arrays and rows, and each row's indices.
    let per_batch = arrays.saturating_mul(OUTPUT_COPIES);
    let per_row = row
        .saturating_mul(OUTPUT_COPIES)
        .saturating_add(OUTPUT_INDEX_BYTES);
    let rows = allowance
        .checked_sub(per_batch)
        .map_or(0, |room| room / per_row);
    if rows == 0 {
        return Err(limit(format!(
            "a batch of one joined row cannot fit the output allowance of {allowance} bytes \
             (max_buffered_bytes / {OUTPUT_ALLOWANCE_SHARE}, at most max_output_bytes): the row \
             is up to {row} bytes (build {build_widest} + probe {probe_widest}), {columns} \
             output arrays add {arrays} bytes, and DataFusion holds {OUTPUT_COPIES} copies and \
             {OUTPUT_INDEX_BYTES} bytes of indices per row"
        )));
    }
    Ok(rows.min(ceiling))
}

/// Where the probe side's batches come from.
enum ProbeSource<'a, 's> {
    /// The sealed exchange parts of this partition: all of them, or a probe split's share.
    Exchange {
        input: &'a Input<'a>,
        sealed: &'a Sealed<'s>,
        split: Option<ProbeSplitV3>,
    },
    /// A broadcast join's fused probe scan of its table.
    Scan {
        scan: &'a ScanTaskV2,
        io: &'a dyn RangeReader,
        /// The probe side's exchange schema (the rows' types, as the join plans them).
        schema: SchemaRef,
    },
}

struct Joiner<'a> {
    task: &'a TaskEnvelopeV3,
    store: &'a dyn CommitStore,
    authorized: &'a OutputRootV3,
    clock: &'a dyn Clock,
    options: JoinOptions,
    /// The table reader of a `BroadcastJoin`'s fused probe scan.
    table: Option<&'a dyn RangeReader>,
}

type Sealed<'s> = SealedInput<'s, dyn CommitStore + 's>;

impl Joiner<'_> {
    fn check_deadline(&self) -> Result<(), LeafError> {
        let now = self.clock.now_ms();
        if now >= self.task.deadline_at_ms {
            return Err(limit(format!(
                "deadline exceeded: now {now} ms, deadline_at_ms {}",
                self.task.deadline_at_ms
            )));
        }
        Ok(())
    }

    async fn run(&self, metrics: &mut JoinMetrics) -> Result<CompletionReceiptRefV3, LeafError> {
        self.check_deadline()?;
        self.task.validate().map_err(|e| invalid(e.to_string()))?;
        let TaskKindV3::RunPartition {
            operator,
            inputs,
            sink,
            ..
        } = &self.task.task
        else {
            return Err(error(
                LeafErrorKindV1::UnsupportedFeature,
                "a join runs RunPartition tasks only",
            ));
        };
        let (spec, partition, limits, split) = match operator {
            OperatorSpecV3::HashJoin {
                spec,
                partition,
                limits,
            } => (spec, *partition, limits, None),
            OperatorSpecV3::HashJoinProbeSplit {
                spec,
                partition,
                split,
                limits,
            } => (spec, *partition, limits, Some(*split)),
            OperatorSpecV3::BroadcastJoin {
                spec,
                probe,
                limits,
            } => {
                return self
                    .run_broadcast(spec, probe, limits, inputs, sink, metrics)
                    .await
            }
            _ => {
                return Err(error(
                    LeafErrorKindV1::UnsupportedFeature,
                    "this executor runs the HashJoin, HashJoinProbeSplit and BroadcastJoin \
                     operators only",
                ))
            }
        };
        metrics.partition = partition;
        if let Some(split) = split {
            metrics.split_index = u64::from(split.index);
            metrics.split_count = u64::from(split.count);
        }
        check_sink_root(sink, self.authorized)?;
        let (out_schema, fingerprint) = output_schema(spec)?;
        if fingerprint != sink.schema_fingerprint {
            return Err(invalid(format!(
                "the joined schema has fingerprint {fingerprint}, the sink expects {}",
                sink.schema_fingerprint
            )));
        }
        let mut limits = limits.clone();
        if let Some(cap) = self.options.max_buffered_bytes {
            limits.max_buffered_bytes = limits.max_buffered_bytes.min(cap);
        }
        if let Some(cap) = self.options.max_pool_bytes {
            limits.max_pool_bytes = limits.max_pool_bytes.min(cap);
        }
        let input = |side: JoinSideV3| {
            inputs
                .iter()
                .find(|i| i.port == HashJoinSpecV3::port(side))
                .ok_or_else(|| invalid("a hash join needs a left and a right input"))
        };
        let (build_side, probe_side) = match spec.build_side {
            JoinSideV3::Left => (JoinSideV3::Left, JoinSideV3::Right),
            JoinSideV3::Right => (JoinSideV3::Right, JoinSideV3::Left),
        };
        metrics.build_port = HashJoinSpecV3::port(build_side);
        let build = Input {
            name: "build",
            spec: spec.side(build_side),
            reference: input(build_side)?,
        };
        let probe = Input {
            name: "probe",
            spec: spec.side(probe_side),
            reference: input(probe_side)?,
        };
        let held = Held::default();
        let build_sealed = self
            .open(&build, &limits, &held, OutputKindV3::RowExchange)
            .await?;
        let probe_sealed = self
            .open(&probe, &limits, &held, OutputKindV3::RowExchange)
            .await?;
        // Admission: the build partition's size from its manifests alone.
        let build_parts = self.admit(&build_sealed, &limits, &held).await?;
        self.check_deadline()?;
        // The output batch size, from both sides' widest rows (a first pass over the sides with
        // variable-width columns; a probe split's over its own share), before DataFusion runs.
        // A side with no row in the partition means an empty result: no width is needed (0),
        // and the output admission is skipped.
        let mut build_widest = 0;
        let mut probe_widest = 0;
        if build_parts > 0 {
            let widest = self.widest_row(
                &build,
                &build_sealed,
                Role::Build,
                &held,
                &limits,
                None,
                None,
            );
            build_widest = widest.await?;
            let widest = self.widest_row(
                &probe,
                &probe_sealed,
                Role::Probe,
                &held,
                &limits,
                split,
                None,
            );
            probe_widest = widest.await?;
        }
        let columns = out_schema.fields().len() as u64;
        let batch_rows = output_batch_rows(&limits, columns, build_widest, probe_widest)?;
        metrics.output_batch_rows = batch_rows;
        let receipt = self
            .join(
                spec,
                sink,
                &out_schema,
                &fingerprint,
                &limits,
                batch_rows,
                (&build, &build_sealed, None),
                ProbeSource::Exchange {
                    input: &probe,
                    sealed: &probe_sealed,
                    split,
                },
                &held,
                metrics,
            )
            .await;
        metrics.peak_buffered_bytes = metrics
            .peak_buffered_bytes
            .max(held.peak.load(Ordering::Relaxed));
        receipt
    }

    /// Opens one input bound to its partition and checks that it is an exchange (of the `output`
    /// kind: a row exchange, or a broadcast build) of its side's spec.
    async fn open<'s>(
        &'s self,
        input: &Input<'_>,
        limits: &HashJoinLimitsV3,
        held: &Held,
        output: OutputKindV3,
    ) -> Result<Sealed<'s>, LeafError> {
        let id = &self.task.identity;
        // The seal (every winner, up to the document ceiling) is read and decoded when the input
        // opens and held for the whole join: reserved from its declared size before it is read.
        held.seals
            .fetch_add(input.reference.seal.bytes, Ordering::Relaxed);
        held.check(
            &format!("opening the {} input's seal", input.name),
            limits.max_buffered_bytes,
        )?;
        let sealed = SealedInput::open_with(
            self.store,
            input.reference,
            &id.execution_id,
            &id.plan_digest,
            self.authorized,
            ConsumerOptions {
                max_part_bytes: limits.max_part_bytes,
                retries: self.options.retries,
            },
        )
        .await
        .map_err(consume_error)?;
        // The task asked for an exchange of its spec (its fingerprint matched the seal's): a
        // stored seal that says otherwise is a corrupt input, not an invalid task.
        let seal = sealed.seal();
        if seal.output != output {
            return Err(error(
                LeafErrorKindV1::Corrupt,
                format!(
                    "the {} input's stored seal is not a {output:?} stage",
                    input.name
                ),
            ));
        }
        if seal.partitioning != input.spec.partitioning() {
            return Err(error(
                LeafErrorKindV1::Corrupt,
                format!(
                    "the {} input's stored seal is not partitioned as its exchange spec routes",
                    input.name
                ),
            ));
        }
        Ok(sealed)
    }

    /// Declines, before any part is read, a build partition whose manifest entries add up to
    /// more than `max_build_bytes`; returns its part count.
    async fn admit(
        &self,
        build: &Sealed<'_>,
        limits: &HashJoinLimitsV3,
        held: &Held,
    ) -> Result<u64, LeafError> {
        let mut cursor = build.parts();
        let mut bytes = 0u64;
        let mut parts = 0u64;
        let mut receipt = 0u64;
        let max = limits.max_buffered_bytes;
        loop {
            // Every receipt and manifest page is reserved from its declared size before it is
            // read.
            let next = cursor
                .next_budgeted(|what, object| {
                    held.reserve_document(&held.build_docs, &mut receipt, what, object, max)
                })
                .await
                .map_err(consume_error)?;
            let Some(part) = next else { break };
            bytes = bytes.saturating_add(part.entry().bytes);
            parts += 1;
            if bytes > limits.max_build_bytes {
                return Err(limit(format!(
                    "declined at admission: the build side of partition {} holds more than \
                     {bytes} bytes in {parts}+ parts, over max_build_bytes {}",
                    build.partition(),
                    limits.max_build_bytes
                )));
            }
        }
        held.build_docs.store(0, Ordering::Relaxed);
        Ok(parts)
    }

    /// Reads the next part of `reader`'s input: reserves its ledger entries and
    /// [`PART_VERIFY_FACTOR`] times its size before it is read, verifies and decodes it, and
    /// returns its batches with its charge lowered to its size (what the batches hold) and its
    /// byte count. `None` once every part of the partition was read.
    async fn next_part(
        &self,
        reader: &mut PartReader<'_, '_>,
        held: &Held,
        limits: &HashJoinLimitsV3,
    ) -> Result<Option<(DecodedPart, PartCharge, u64)>, LeafError> {
        let max = limits.max_buffered_bytes;
        let name = reader.input.name;
        self.check_deadline()?;
        // Every receipt and manifest page is reserved from its declared size before it is read;
        // a page's entries stay buffered until they are yielded.
        let part = loop {
            let (docs, receipt) = (reader.docs, &mut reader.receipt);
            let next = reader
                .cursor
                .next_budgeted(|what, object| {
                    held.reserve_document(docs, receipt, what, object, max)
                })
                .await
                .map_err(consume_error)?;
            let Some(part) = next else {
                reader.docs.store(0, Ordering::Relaxed);
                return Ok(None);
            };
            // A probe split reads only its share of the partition's parts, numbered in the
            // cursor's canonical order (every sub-task numbers them alike).
            let number = reader.ordinal;
            reader.ordinal += 1;
            if reader.split.is_none_or(|s| s.owns(number)) {
                break part;
            }
        };
        let entry = part.entry();
        // The ledgers grow by the part's key (and a new task's id): reserved first.
        let task = part.task_id();
        let new_task = !reader.tasks.contains(task);
        let mut growth = entry.key.len() as u64 + LEDGER_ENTRY_BYTES;
        if new_task {
            growth += task.len() as u64 + LEDGER_ENTRY_BYTES;
        }
        held.ledgers.fetch_add(growth, Ordering::Relaxed);
        reader.ledger_bytes += growth;
        held.check(&format!("recording a {name} part"), max)?;
        if !reader.ledger.insert(entry.key.clone()) {
            return Err(error(
                LeafErrorKindV1::Corrupt,
                format!("{name} part {} would be read twice", entry.key),
            ));
        }
        if new_task {
            reader.tasks.insert(task.to_string());
        }
        // A verified part over the read budget is a cap, refused before it is read.
        if entry.bytes > limits.max_part_bytes {
            return Err(limit(format!(
                "{name} part {} has {} bytes, over max_part_bytes {}",
                entry.key, entry.bytes, limits.max_part_bytes
            )));
        }
        let mut charge = PartCharge::new(
            reader.counter,
            entry.bytes.saturating_mul(PART_VERIFY_FACTOR),
        );
        held.check(&format!("reading a {name} part"), max)?;
        let bytes = reader
            .sealed
            .read_part(&part, &RowExchangeHeaderInspector)
            .await
            .map_err(consume_error)?;
        let decoded = decode_row_exchange_part(
            &bytes,
            Some(ExpectedPart {
                spec: reader.input.spec,
                partition: reader.sealed.partition(),
            }),
        )
        .map_err(|e| {
            error(
                e.kind.clone(),
                format!("{name} part {}: {}", entry.key, e.message),
            )
        })?;
        if decoded.rows != entry.rows {
            return Err(error(
                LeafErrorKindV1::Corrupt,
                format!(
                    "{name} part {} holds {} rows, its manifest entry {}",
                    entry.key, decoded.rows, entry.rows
                ),
            ));
        }
        // A broadcast build's decoded Arrow bytes, verified against its cap while reading (the
        // manifest's bytes, admitted before any part was read, bound them).
        let decoded_bytes: u64 = decoded
            .batches
            .iter()
            .map(axon_scan_leaf::export::encoder::slice_cost)
            .sum();
        reader.decoded = reader.decoded.saturating_add(decoded_bytes);
        if let Some(cap) = reader.decoded_cap {
            if reader.decoded > cap {
                return Err(limit(format!(
                    "the {name} decodes to more than {} Arrow bytes, over max_build_bytes {cap}",
                    reader.decoded
                )));
            }
        }
        // Verified: the batches (zero-copy over the part's bytes) are what remains.
        charge.lower(entry.bytes);
        Ok(Some((decoded, charge, bytes.len() as u64)))
    }

    /// The widest row of one input, in Arrow bytes ([`widest_row`]): its schema's fixed width
    /// when every column is fixed-width (the manifests are walked only to the first entry, to
    /// learn whether the partition has a row; no part is read); otherwise from a first pass
    /// that reads and verifies every part of the partition (one at a time, charged like the
    /// join's own reads). 0 when the input has no rows in the partition (every part holds at
    /// least one row, as the feed verifies).
    /// A probe split counts only its own share; a broadcast build's decoded cap is verified on
    /// every part this pass reads.
    #[allow(clippy::too_many_arguments)]
    async fn widest_row(
        &self,
        input: &Input<'_>,
        sealed: &Sealed<'_>,
        role: Role,
        held: &Held,
        limits: &HashJoinLimitsV3,
        split: Option<ProbeSplitV3>,
        decoded_cap: Option<u64>,
    ) -> Result<u64, LeafError> {
        let schema = exchange_schema(input.spec);
        let mut reader = PartReader::new(input, sealed, held, role).with(split, decoded_cap);
        if let Some(fixed) = fixed_row_width(&schema) {
            // Whether the input (a probe split: its share) has a row in the partition, from the
            // manifests alone.
            let max = limits.max_buffered_bytes;
            let mut found = false;
            loop {
                let (docs, receipt) = (reader.docs, &mut reader.receipt);
                let next = reader
                    .cursor
                    .next_budgeted(|what, object| {
                        held.reserve_document(docs, receipt, what, object, max)
                    })
                    .await
                    .map_err(consume_error)?;
                if next.is_none() {
                    break;
                }
                let number = reader.ordinal;
                reader.ordinal += 1;
                if reader.split.is_none_or(|s| s.owns(number)) {
                    found = true;
                    break;
                }
            }
            reader.docs.store(0, Ordering::Relaxed);
            return Ok(if found { fixed } else { 0 });
        }
        let mut widest = 0u64;
        while let Some((decoded, _charge, _)) = self.next_part(&mut reader, held, limits).await? {
            for batch in &decoded.batches {
                widest = widest.max(widest_row(batch));
            }
        }
        Ok(widest)
    }

    /// Reads every part of one input's partition, verifies and decodes it, and sends its
    /// batches to the join, each with its part's charge. Stops sending (but keeps verifying) if
    /// the join stopped reading, and stops altogether once the output has failed.
    #[allow(clippy::too_many_arguments)]
    async fn feed(
        &self,
        input: &Input<'_>,
        sealed: &Sealed<'_>,
        sender: mpsc::Sender<Item>,
        role: Role,
        held: &Held,
        limits: &HashJoinLimitsV3,
        failed: &AtomicBool,
        (split, decoded_cap): (Option<ProbeSplitV3>, Option<u64>),
    ) -> Result<SideMetrics, LeafError> {
        let mut metrics = SideMetrics::default();
        let mut sender = Some(sender);
        let outcome = async {
            let mut reader = PartReader::new(input, sealed, held, role).with(split, decoded_cap);
            loop {
                if failed.load(Ordering::Relaxed) {
                    return Ok(());
                }
                let next = self.next_part(&mut reader, held, limits).await?;
                let Some((decoded, charge, bytes)) = next else {
                    break;
                };
                metrics.parts += 1;
                metrics.bytes += bytes;
                metrics.rows += decoded.rows;
                // The part stays charged until DataFusion is done with the last of its batches.
                let charge = Arc::new(charge);
                for batch in decoded.batches {
                    if let Some(tx) = &sender {
                        if tx.send((Ok(batch), Some(charge.clone()))).await.is_err() {
                            // The join stopped reading (it needs no more of this input); keep
                            // verifying the rest so every part of the partition is checked.
                            sender = None;
                        }
                    }
                }
            }
            metrics.tasks = reader.tasks.len() as u64;
            metrics.decoded_bytes = reader.decoded;
            Ok(())
        }
        .await;
        match outcome {
            Ok(()) => Ok(metrics),
            Err(e) => {
                if let Some(tx) = &sender {
                    let _ = tx
                        .send((
                            Err(DataFusionError::Execution(format!(
                                "{} input failed: {e}",
                                input.name
                            ))),
                            None,
                        ))
                        .await;
                }
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn join(
        &self,
        spec: &HashJoinSpecV3,
        sink: &SinkSpecV3,
        out_schema: &SchemaRef,
        fingerprint: &str,
        limits: &HashJoinLimitsV3,
        batch_rows: u64,
        (build, build_sealed, decoded_cap): (&Input<'_>, &Sealed<'_>, Option<u64>),
        probe: ProbeSource<'_, '_>,
        held: &Held,
        metrics: &mut JoinMetrics,
    ) -> Result<CompletionReceiptRefV3, LeafError> {
        let pool = Arc::new(PeakPool {
            inner: GreedyMemoryPool::new(
                usize::try_from(limits.max_pool_bytes).unwrap_or(usize::MAX),
            ),
            peak: AtomicUsize::new(0),
        });
        let (build_tx, build_rx) = mpsc::channel(CHANNEL_BATCHES);
        let (probe_tx, probe_rx) = mpsc::channel(CHANNEL_BATCHES);
        let plan = plan(spec, build_rx, probe_rx)
            .map_err(|e| error(LeafErrorKindV1::Internal, format!("planning the join: {e}")))?;
        let planned = plan.schema();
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
                "the DataFusion join does not produce the planned output schema",
            ));
        }
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool.clone())
            .build_arc()
            .map_err(|e| error(LeafErrorKindV1::Internal, e.to_string()))?;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(
                    SessionConfig::new()
                        .with_batch_size(usize::try_from(batch_rows).unwrap_or(1))
                        .with_target_partitions(1),
                )
                .with_runtime(runtime),
        );
        let failed = AtomicBool::new(false);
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
        let build_fut = self.feed(
            build,
            build_sealed,
            build_tx,
            Role::Build,
            held,
            limits,
            &failed,
            (None, decoded_cap),
        );
        let probe_fut = async {
            match probe {
                ProbeSource::Exchange {
                    input,
                    sealed,
                    split,
                } => {
                    self.feed(
                        input,
                        sealed,
                        probe_tx,
                        Role::Probe,
                        held,
                        limits,
                        &failed,
                        (split, None),
                    )
                    .await
                }
                ProbeSource::Scan { scan, io, schema } => {
                    self.scan_probe(scan, io, schema, probe_tx, &failed).await
                }
            }
        };
        let output = async {
            let result = self
                .write_output(
                    plan,
                    context,
                    out_schema,
                    sink,
                    fingerprint,
                    limits,
                    held,
                    &mut writer,
                    metrics,
                )
                .await;
            if result.is_err() {
                failed.store(true, Ordering::Relaxed);
            }
            result
        };
        let (build_result, probe_result, output_result) =
            futures::join!(build_fut, probe_fut, output);
        metrics.peak_pool_bytes = pool.peak.load(Ordering::Relaxed) as u64;
        // An input failure is the cause of any join failure it provoked.
        let build_metrics = build_result?;
        let probe_metrics = probe_result?;
        output_result?;
        metrics.build_tasks = build_metrics.tasks;
        metrics.build_parts = build_metrics.parts;
        metrics.build_bytes = build_metrics.bytes;
        metrics.build_rows = build_metrics.rows;
        metrics.build_decoded_bytes = build_metrics.decoded_bytes;
        metrics.probe_tasks = probe_metrics.tasks;
        metrics.probe_parts = probe_metrics.parts;
        metrics.probe_bytes = probe_metrics.bytes;
        metrics.probe_rows = probe_metrics.rows;
        metrics.probe_rows_read += probe_metrics.rows_read;
        metrics.probe_bytes_fetched += probe_metrics.bytes_fetched;
        metrics.probe_peak_buffered_bytes = metrics
            .probe_peak_buffered_bytes
            .max(probe_metrics.peak_buffered_bytes);
        if let Some(JoinFault::KillAfterOutputParts(_)) = self.options.fault {
            return Err(error(
                LeafErrorKindV1::Internal,
                "join killed before its receipt (fault injection)",
            ));
        }
        // Every part of both inputs was read and verified, and every output part written: only
        // now can the receipt (the commit point) exist.
        self.check_deadline()?;
        writer
            .finish()
            .await
            .map_err(|e| error(e.kind(), e.to_string()))
    }

    /// Pulls the joined rows, enforces the output caps, and writes them as Parquet parts of this
    /// task's output partition (no receipt: the caller writes it once both inputs are verified).
    #[allow(clippy::too_many_arguments)]
    async fn write_output(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        out_schema: &SchemaRef,
        sink: &SinkSpecV3,
        fingerprint: &str,
        limits: &HashJoinLimitsV3,
        held: &Held,
        writer: &mut AttemptWriter<'_, dyn CommitStore + '_>,
        metrics: &mut JoinMetrics,
    ) -> Result<(), LeafError> {
        let mut stream = plan.execute(0, context).map_err(|e| datafusion_error(&e))?;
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
        let mut encoder =
            Encoder::new(out_schema, &sink.partitioning, fingerprint, encoder_limits)?;
        let fixed = axon_scan_task::v3::MAX_RECEIPT_BYTES_V3.saturating_add(MANIFEST_PAGE_RESERVE);
        let mut emitted = 0u64;
        loop {
            let next = stream.next().await;
            let Some(batch) = next else { break };
            let batch = batch.map_err(|e| datafusion_error(&e))?;
            if batch.num_rows() == 0 {
                continue;
            }
            self.check_deadline()?;
            metrics.output_rows = metrics.output_rows.saturating_add(batch.num_rows() as u64);
            if metrics.output_rows > limits.max_output_rows {
                return Err(limit(format!(
                    "the join of partition {} produces more than max_output_rows {} rows",
                    metrics.partition, limits.max_output_rows
                )));
            }
            // The cap counts the rows as the admission did (`joined_batch_bytes`); the buffer
            // charge is the batch's actual Arrow memory.
            let memory = batch.get_array_memory_size() as u64;
            metrics.output_arrow_bytes = metrics
                .output_arrow_bytes
                .saturating_add(joined_batch_bytes(&batch));
            if metrics.output_arrow_bytes > limits.max_output_bytes {
                return Err(limit(format!(
                    "the join of partition {} produces more than max_output_bytes {} bytes of \
                     rows",
                    metrics.partition, limits.max_output_bytes
                )));
            }
            let batch = RecordBatch::try_new(out_schema.clone(), batch.columns().to_vec())
                .map_err(|e| error(LeafErrorKindV1::Internal, e.to_string()))?;
            held.output
                .store(fixed.saturating_add(memory), Ordering::Relaxed);
            held.check("encoding a joined batch", limits.max_buffered_bytes)?;
            // Everything else held (both inputs' parts alive, documents, ledgers) is outside.
            let outside = || {
                held.outside_output()
                    .saturating_add(fixed)
                    .saturating_add(memory)
            };
            // Slices are produced lazily (zero-copy views of the batch), never collected; routing
            // is drained one partition group at a time and what it holds counts as outside.
            for slice in encoder.slices(&batch) {
                let mut routed = encoder.route(&slice, outside())?;
                while let Some((p, piece)) =
                    routed.next(&mut encoder, outside().saturating_add(routed.held()))?
                {
                    let held = outside().saturating_add(routed.held());
                    // Split by the piece's own row widths, so skewed rows never overfill a part.
                    for fitted in encoder.fit(piece) {
                        while let Some(part) = encoder.make_room(p, &fitted, held)? {
                            self.emit(writer, part, &mut emitted, metrics).await?;
                        }
                        if let Some(part) = encoder.write(p, &fitted, held)? {
                            self.emit(writer, part, &mut emitted, metrics).await?;
                        }
                    }
                }
            }
            held.output
                .store(fixed.saturating_add(encoder.held()), Ordering::Relaxed);
        }
        drop(stream);
        while let Some(part) = encoder.close_next(held.outside_output().saturating_add(fixed))? {
            self.emit(writer, part, &mut emitted, metrics).await?;
        }
        let stats = encoder.stats();
        metrics.peak_buffered_bytes = metrics.peak_buffered_bytes.max(stats.peak_task_bytes);
        Ok(())
    }

    async fn emit(
        &self,
        writer: &mut AttemptWriter<'_, dyn CommitStore + '_>,
        part: ReadyPart,
        emitted: &mut u64,
        metrics: &mut JoinMetrics,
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
        if let Some(JoinFault::KillAfterOutputParts(n)) = self.options.fault {
            if *emitted >= n {
                return Err(error(
                    LeafErrorKindV1::Internal,
                    format!("join killed after {emitted} output parts (fault injection)"),
                ));
            }
        }
        Ok(())
    }
}

/// The key column `name` of `schema`, cast to its coerced key type.
fn key_expr(
    name: &str,
    schema: &Schema,
    key: JoinKeyTypeV3,
) -> datafusion::error::Result<Arc<dyn PhysicalExpr>> {
    let data_type = match key {
        JoinKeyTypeV3::Int64 => DataType::Int64,
        JoinKeyTypeV3::Utf8 => DataType::Utf8,
    };
    cast(col(name, schema)?, schema, data_type)
}

/// The physical plan: a `HashJoinExec` (`CollectLeft` over the build side, inner, NULL keys
/// never equal) of the two channel inputs, then the projection to left-then-right columns under
/// the output names.
fn plan(
    spec: &HashJoinSpecV3,
    build_rx: mpsc::Receiver<Item>,
    probe_rx: mpsc::Receiver<Item>,
) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    let (build_spec, probe_spec) = match spec.build_side {
        JoinSideV3::Left => (&spec.left, &spec.right),
        JoinSideV3::Right => (&spec.right, &spec.left),
    };
    let source = |spec: &RowExchangeSpecV3, rx| -> datafusion::error::Result<_> {
        let schema = exchange_schema(spec);
        let partition = Arc::new(ChannelPartition {
            schema: schema.clone(),
            receiver: Mutex::new(Some(rx)),
        });
        let exec: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(
            schema.clone(),
            vec![partition as Arc<dyn PartitionStream>],
            None,
            Vec::new(),
            false,
            None,
        )?);
        Ok((exec, schema))
    };
    let (build_exec, build_schema) = source(build_spec, build_rx)?;
    let (probe_exec, probe_schema) = source(probe_spec, probe_rx)?;
    let on = build_spec
        .key_columns
        .iter()
        .zip(&probe_spec.key_columns)
        .zip(&build_spec.routing.key_types)
        .map(|((b, p), key)| {
            Ok((
                key_expr(b, &build_schema, *key)?,
                key_expr(p, &probe_schema, *key)?,
            ))
        })
        .collect::<datafusion::error::Result<Vec<_>>>()?;
    let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
        build_exec,
        probe_exec,
        on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )?);
    let joined = join.schema();
    let (l, r) = (spec.left.fields.len(), spec.right.fields.len());
    let index = |side: JoinSideV3, i: usize| match (spec.build_side, side) {
        (JoinSideV3::Left, JoinSideV3::Left) => i,
        (JoinSideV3::Left, JoinSideV3::Right) => l + i,
        (JoinSideV3::Right, JoinSideV3::Right) => i,
        (JoinSideV3::Right, JoinSideV3::Left) => r + i,
    };
    let columns = (0..l)
        .map(|i| index(JoinSideV3::Left, i))
        .chain((0..r).map(|i| index(JoinSideV3::Right, i)));
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = columns
        .zip(&spec.output_names)
        .map(|(i, name)| {
            (
                Arc::new(Column::new(joined.field(i).name(), i)) as Arc<dyn PhysicalExpr>,
                name.clone(),
            )
        })
        .collect();
    Ok(Arc::new(ProjectionExec::try_new(exprs, join)?))
}

#[cfg(test)]
extern crate self as axon_join_task;

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod test_common;

#[cfg(test)]
mod split_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_common::*;
    use arrow_array::Int64Array;

    /// Both sides `k bigint`, the right side builds.
    fn key_spec() -> HashJoinSpecV3 {
        let side = || spec(&[("k", axon_scan_task::v3::RowTypeV3::Int64)], "k");
        HashJoinSpecV3 {
            join_type: axon_scan_task::v3::JoinTypeV3::Inner,
            left: side(),
            right: side(),
            build_side: JoinSideV3::Right,
            output_names: vec!["lk".into(), "rk".into()],
        }
    }

    /// F1: a pass over an input (the width pass or the feed) releases everything it charged
    /// once it ends: its ledgers of part keys and tasks, its documents and its parts.
    #[tokio::test]
    async fn every_pass_releases_its_charges() {
        let spec = key_spec();
        let parts: Vec<Part> = keys(PARTITION, 40, 1)
            .chunks(2)
            .map(|k| {
                let batch = RecordBatch::try_new(
                    exchange_schema(&spec.left),
                    vec![Arc::new(Int64Array::from(k.to_vec()))],
                )
                .unwrap();
                part(&spec.left, batch)
            })
            .collect();
        let limits = HashJoinLimitsV3 {
            max_part_bytes: 1 << 20,
            max_build_bytes: 1 << 20,
            max_pool_bytes: 1 << 20,
            batch_rows: 1024,
            max_output_rows: 1 << 20,
            max_output_bytes: 1 << 20,
            max_buffered_bytes: 16 << 20,
        };
        let case = seal("passes", &spec, parts, vec![], limits.clone(), &no_tweak).await;
        let TaskKindV3::RunPartition { inputs, .. } = &case.envelope.task else {
            unreachable!()
        };
        let clock = axon_scan_leaf::ManualClock::new(1);
        let joiner = Joiner {
            task: &case.envelope,
            store: case.store.as_ref(),
            authorized: &case.root,
            clock: &clock,
            options: JoinOptions::default(),
            table: None,
        };
        let input = Input {
            name: "probe",
            spec: &spec.left,
            reference: &inputs[0],
        };
        let held = Held::default();
        let sealed = joiner
            .open(&input, &limits, &held, OutputKindV3::RowExchange)
            .await
            .unwrap();
        let released = |pass: &str| {
            for (what, value) in [
                ("ledgers", held.ledgers.load(Ordering::Relaxed)),
                ("documents", held.probe_docs.load(Ordering::Relaxed)),
                ("parts", held.probe.load(Ordering::Relaxed)),
            ] {
                assert_eq!(value, 0, "{pass}: its {what} are still charged");
            }
        };
        // The width pass (a fixed-width side: the manifests up to the first entry).
        let widest = joiner
            .widest_row(&input, &sealed, Role::Probe, &held, &limits, None, None)
            .await
            .unwrap();
        assert!(widest > 0);
        released("the width pass");
        // The feed, its batches taken (and dropped) as they come.
        let (sender, mut receiver) = mpsc::channel(CHANNEL_BATCHES);
        let failed = AtomicBool::new(false);
        let drain = async { while receiver.recv().await.is_some() {} };
        let (fed, ()) = futures::join!(
            joiner.feed(
                &input,
                &sealed,
                sender,
                Role::Probe,
                &held,
                &limits,
                &failed,
                (None, None),
            ),
            drain
        );
        let fed = fed.unwrap();
        assert_eq!((fed.parts, fed.rows), (20, 40));
        released("the feed");
    }
}
