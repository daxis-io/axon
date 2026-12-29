//! Contract version 3 `ScanToObjects` with a Parquet export sink, an aggregate-state exchange
//! sink ([`agg_state`]: workload 3 over object storage, read by native `FinalAggregate`
//! reducers) or a row exchange sink ([`row_exchange`]: hash-partitioned Arrow IPC parts read by
//! native `HashJoin` tasks).
//!
//! [`execute_scan_to_objects`] runs the embedded version 2 scan through the same pipeline as
//! [`crate::execute_task_v2`] (footer, deletion vector, row-group decode, logical
//! reconstruction, residual filter) and puts a bounded sink **after** all of it: the
//! [`encoder::Encoder`] routes rows by the sink's partitioning (`Single`, `Columns` with typed
//! partition values, or `Hash` with `axon-key-hash-v1`), encodes standalone Parquet parts of up to
//! `part_target_bytes` under one byte budget shared by every open writer, and hands each part to
//! a [`PartWriter`], which creates it under the invocation's prefix. After the last part the
//! writer creates the manifest's last page and the completion receipt. The result carries only
//! the receipt reference ([`TaskResultV3`]), never rows.
//!
//! Memory: the encoder holds at most `min(scan.limits.max_buffered_bytes / 2, sink cap)` bytes
//! (open writers plus the partition index, plus one slice of overshoot), and those bytes count
//! toward the scan's `max_buffered_bytes` like aggregation state, so the decoder's fetches see
//! them. A finished part is written before more rows are encoded.
//!
//! Time: `deadline_at_ms` is absolute, so the [`Clock`] passed here must read milliseconds since
//! the Unix epoch (the Worker's `Date.now()`, [`crate::EpochClock`] natively). The task's budget
//! is the smaller of `scan.limits.deadline_ms` and what remains until `deadline_at_ms`; it is
//! checked through the scan, before every part write and before the receipt.
pub mod agg_state;
mod commit;
pub mod encoder;
pub mod inspect;
pub mod probe;
pub mod row_exchange;
pub mod schema;
pub mod sorted_run;

use arrow_schema::SchemaRef;
use axon_object_commit::CommitStore;
use axon_scan_task::v3::{
    OutputKindV3, OutputRootV3, PartitionSchemeV3, SinkSpecV3, TaskEnvelopeV3, TaskKindV3,
    TaskOutputV3, TaskResultV3, ValidationErrorV3, CONTRACT_VERSION_V3,
};
use axon_scan_task::{LeafErrorV1, LeafMetricsV1, ScanTaskV2};

pub use agg_state::{
    agg_state_spec, arrow_input_type, AggStatePartInspector, ExchangePartInspector,
};
pub use commit::ParquetPartInspector;
pub use encoder::{check_partitioning, EncoderStats, PartFormat, ReadyPart};
pub use inspect::{
    check_partition_value, decode_part, inspect_entry, inspect_part, scalar_column, PartSchema,
};
pub use probe::{scan_rows, RowConsumer};
pub use row_exchange::{
    decode_part as decode_row_exchange_part, exchange_schema, join_output_schema,
    row_exchange_spec, sink_row_exchange_spec, RowExchangeHeaderInspector,
    RowExchangePartInspector,
};
pub use schema::{canonical_schema, canonical_type, schema_fingerprint};
pub use sorted_run::{
    decode_run_part, ordered_output, row_number_output, run_schema, OrderedParquetInspector,
    RunOrder, SortedRunHeaderInspector, SortedRunPartInspector,
};

use crate::agg::Semantics;
use crate::clock::{Clock, Deadline};
use crate::error::{LeafError, Result};
use crate::io::{MaybeSendSync, RangeReader};
use crate::plan::{self, Output};

/// The default part target of a Worker leaf (R2 Worker PUTs need a known length, so a part is
/// one buffered PUT).
pub const DEFAULT_PART_TARGET_BYTES_WORKER: u64 = 4 << 20;
/// The default part target of a native executor.
pub const DEFAULT_PART_TARGET_BYTES_NATIVE: u64 = 32 << 20;

/// Future returned by [`PartWriter::write_part`]: `Send` on native targets, `?Send` on wasm32.
#[cfg(not(target_arch = "wasm32"))]
pub type WriteFuture<'a, T> = futures::future::BoxFuture<'a, Result<T, LeafError>>;
/// Future returned by [`PartWriter::write_part`]: `Send` on native targets, `?Send` on wasm32.
#[cfg(target_arch = "wasm32")]
pub type WriteFuture<'a, T> = futures::future::LocalBoxFuture<'a, Result<T, LeafError>>;

/// Where finished parts go. The scan loop and the encoder only see this trait; the commit
/// protocol's writer is behind it (`commit.rs`).
pub trait PartWriter: MaybeSendSync {
    fn write_part(&mut self, part: ReadyPart) -> WriteFuture<'_, ()>;
}

/// Executor-side bounds on top of the task's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExportOptions {
    /// Caps the sink's byte budget below `max_buffered_bytes / 2`.
    pub max_sink_bytes: Option<u64>,
    /// Extra copies of a part the executor's store makes while uploading it, reserved against
    /// `max_buffered_bytes` before each upload: 0 for `object_store` (the payload shares the
    /// part's buffer), 2 for the Worker's R2 binding (a Rust copy handed to JavaScript and the
    /// JavaScript copy the binding uploads).
    pub upload_copies: u64,
    /// The executor's per-task buffer share. A row exchange task is never shrunk to it: its
    /// parts must depend only on the task (a retried task rewrites identical bytes on any
    /// executor), so one whose `max_buffered_bytes` exceeds the share, or whose sink budget
    /// (`max_buffered_bytes / 2`) exceeds `max_sink_bytes`, is refused with `LimitExceeded`.
    /// Executors clamp other tasks themselves before the call.
    pub max_task_bytes: Option<u64>,
}

/// What one export invocation did. Not part of the contract: executors report it out of band
/// (HTTP headers) for qualification.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportMetrics {
    pub scan: Option<LeafMetricsV1>,
    pub parts: u64,
    /// Parts emitted early to make room for the next row group's decode reservation.
    pub decode_flushes: u64,
    pub rows: u64,
    pub bytes: u64,
    /// The encoder's byte budget, effective (advisory) part target and hard part ceiling.
    pub sink_budget: u64,
    pub part_target: u64,
    pub max_part_bytes: u64,
    pub encoder: EncoderStats,
}

impl ExportMetrics {
    /// The `x-axon-export-metrics` header value: a flat JSON object of counters, plus `extra`
    /// executor-specific ones (for example a Worker's WASM memory).
    pub fn header_json(&self, extra: &[(&str, u64)]) -> String {
        let scan = self.scan.clone().unwrap_or_else(crate::exec::empty_metrics);
        let mut fields = vec![
            ("parts", self.parts),
            ("rows", self.rows),
            ("bytes", self.bytes),
            ("sink_budget", self.sink_budget),
            ("part_target", self.part_target),
            ("max_part_bytes_ceiling", self.max_part_bytes),
            ("peak_sink_bytes", self.encoder.peak_held_bytes),
            ("max_part_bytes", self.encoder.max_part_bytes),
            ("budget_flushes", self.encoder.budget_flushes),
            ("decode_flushes", self.decode_flushes),
            (
                "open_partition_flushes",
                self.encoder.open_partition_flushes,
            ),
            ("rows_read", scan.rows_read),
            ("rows_after_dv", scan.rows_after_dv),
            ("bytes_fetched", scan.bytes_fetched),
            ("peak_buffered_bytes", scan.peak_buffered_bytes),
        ];
        fields.extend_from_slice(extra);
        let body: Vec<String> = fields.iter().map(|(k, v)| format!("\"{k}\":{v}")).collect();
        format!("{{{}}}", body.join(","))
    }
}

/// A version 3 export and its out-of-band metrics.
#[derive(Debug, Clone, PartialEq)]
pub struct ExportOutcome {
    pub result: TaskResultV3,
    pub metrics: ExportMetrics,
}

/// The task's identity cannot be echoed in a valid [`TaskResultV3`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskRejectedV3 {
    UnsupportedVersion(u32),
    InvalidIdentity(ValidationErrorV3),
}

impl std::fmt::Display for TaskRejectedV3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TaskRejectedV3::UnsupportedVersion(v) => write!(f, "unsupported contract version {v}"),
            TaskRejectedV3::InvalidIdentity(e) => write!(f, "invalid task identity: {e}"),
        }
    }
}

impl std::error::Error for TaskRejectedV3 {}

/// The output schema a version 2 row scan produces (projection order, logical types).
pub fn output_schema(scan: &ScanTaskV2) -> Result<SchemaRef> {
    match plan::compile(scan, Semantics::V2)?.output {
        Output::Rows { schema, .. } => Ok(schema),
        Output::Aggregate(_) => Err(LeafError::invalid(
            "an export writes rows, not partial aggregates",
        )),
    }
}

/// The columns a sink's partitioning moves out of part files: column partitioning's columns.
pub fn moved_columns(sink: &SinkSpecV3) -> Vec<String> {
    match &sink.partitioning.scheme {
        PartitionSchemeV3::Columns { columns } => columns.clone(),
        _ => Vec::new(),
    }
}

/// Checks a sink's output root before anything is opened or registered, and returns it parsed:
/// it lies inside `authorized`, no segment below `authorized` starts with `_` (the protocol's
/// reserved namespace, such as the coordinator's `_control/` records), and it shares no objects
/// with the table it reads, comparing physical stores (`s3://` and `r2://` name the same
/// bucket) and decoded path segments, and (feature `native`) local `file:///` roots by
/// filesystem identity: the resolved sink must lie inside the resolved authorized root, with no
/// reserved segment below it, and must not nest with the resolved table root.
pub fn check_sink_root(
    sink: &SinkSpecV3,
    authorized: &OutputRootV3,
    table_root_uri: &str,
) -> Result<OutputRootV3> {
    let root = sink
        .authorize(authorized)
        .map_err(|e| LeafError::invalid(e.to_string()))?;
    let relative = authorized
        .table_root()
        .relative_segments(root.table_root())
        .ok_or_else(|| LeafError::invalid("the output root is not inside the authorized root"))?;
    if let Some(segment) = relative.iter().find(|s| s.starts_with('_')) {
        return Err(LeafError::invalid(format!(
            "output root {} has the reserved segment {segment:?} below the authorized root",
            root.url()
        )));
    }
    let table = axon_scan_task::location::TableRoot::parse(table_root_uri)
        .map_err(|e| LeafError::invalid(format!("table root: {e}")))?;
    if root.table_root().physically_overlaps(&table) {
        return Err(LeafError::invalid(format!(
            "output root {} shares objects with table root {}",
            root.url(),
            table.url()
        )));
    }
    // Local roots (trusted dev/test targets) are compared by filesystem identity too: the
    // actual sink directory, through symlinks and case, must resolve inside the resolved
    // authorized root, with no reserved segment below it, and must not nest with the table's.
    #[cfg(feature = "native")]
    match crate::native::local_containment(authorized.table_root(), root.table_root()) {
        crate::native::LocalContainment::Outside(resolved) => {
            return Err(LeafError::invalid(format!(
                "output root {} resolves to {}, outside the authorized output root {}",
                root.url(),
                resolved.display(),
                authorized.url()
            )))
        }
        crate::native::LocalContainment::Inside(segments) => {
            if let Some(segment) = segments.iter().find(|s| s.starts_with('_')) {
                return Err(LeafError::invalid(format!(
                    "output root {} resolves to the reserved segment {segment:?} below the \
                     authorized root",
                    root.url()
                )));
            }
        }
        crate::native::LocalContainment::NotLocal => {}
    }
    #[cfg(feature = "native")]
    if crate::native::local_roots_overlap(root.table_root(), &table) {
        return Err(LeafError::invalid(format!(
            "output root {} is the same local directory as, or nests with, table root {}",
            root.url(),
            table.url()
        )));
    }
    Ok(root)
}

/// Checks `sink`'s partitioning against the output schema of `scan` (no I/O): the check the
/// coordinator runs at planning for every export, populated or empty.
pub fn check_export_partitioning(scan: &ScanTaskV2, sink: &SinkSpecV3) -> Result<()> {
    check_partitioning(&output_schema(scan)?, &sink.partitioning)
}

/// The schema fingerprint an export of `scan` through `sink`'s partitioning writes.
pub fn export_fingerprint(scan: &ScanTaskV2, sink: &SinkSpecV3) -> Result<String> {
    schema_fingerprint(output_schema(scan)?.fields(), &moved_columns(sink))
}

/// Executes one version 3 `ScanToObjects` task with a Parquet export sink.
///
/// Returns `Err` only when the identity cannot be echoed (wrong version or an invalid identity);
/// every other failure is a typed `LeafErrorV1` in the result. Parts and the receipt are created
/// in `store` under the sink's output root, which must lie inside `authorized`.
pub async fn execute_scan_to_objects(
    task: &TaskEnvelopeV3,
    io: &dyn RangeReader,
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    options: ExportOptions,
) -> std::result::Result<ExportOutcome, TaskRejectedV3> {
    if task.contract_version != CONTRACT_VERSION_V3 {
        return Err(TaskRejectedV3::UnsupportedVersion(task.contract_version));
    }
    task.identity
        .validate()
        .map_err(TaskRejectedV3::InvalidIdentity)?;
    let now = clock.now_ms();
    let mut budget = task.deadline_at_ms.saturating_sub(now);
    if let TaskKindV3::ScanToObjects { scan, .. } = &task.task {
        budget = budget.min(scan.limits.deadline_ms);
    }
    let deadline = Deadline::start(clock, budget);
    let mut metrics = ExportMetrics::default();
    let outcome = run(
        task,
        io,
        store,
        authorized,
        clock,
        deadline,
        options,
        &mut metrics,
    )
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
            result.outcome =
                Err(LeafError::internal(format!("produced an invalid result: {e}")).into());
        }
    }
    Ok(ExportOutcome { result, metrics })
}

#[allow(clippy::too_many_arguments)]
async fn run(
    task: &TaskEnvelopeV3,
    io: &dyn RangeReader,
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    deadline: Deadline,
    options: ExportOptions,
    metrics: &mut ExportMetrics,
) -> Result<axon_scan_task::v3::CompletionReceiptRefV3> {
    deadline.check(clock)?;
    task.validate()
        .map_err(|e| LeafError::invalid(e.to_string()))?;
    let (scan, sink) =
        match &task.task {
            TaskKindV3::ScanToObjects { scan, sink } => (scan.as_ref(), sink),
            TaskKindV3::RunPartition { .. } => return Err(LeafError::unsupported(
                "RunPartition operators (FinalAggregate reducers, HashJoin, HashJoinProbeSplit, \
                 BroadcastJoin) run only on native placement; a leaf runs ScanToObjects tasks",
            )),
        };
    if sink.output == OutputKindV3::ArrowIpcExchange {
        return Err(LeafError::unsupported(
            "Arrow IPC exchange sinks are not supported by this executor",
        ));
    }
    if matches!(
        sink.output,
        OutputKindV3::RowExchange | OutputKindV3::BroadcastExchange
    ) {
        // Every budget-dependent choice (decoded batch sizes, slices, flushes, part boundaries)
        // sees the task's own `max_buffered_bytes`: an executor that cannot provide it refuses
        // the task rather than shrinking it, so its bytes depend on the task alone.
        let budget = scan.limits.max_buffered_bytes;
        if let Some(share) = options.max_task_bytes.filter(|share| *share < budget) {
            return Err(LeafError::limit(format!(
                "the row exchange task needs max_buffered_bytes {budget}, over this executor's \
                 per-task share of {share} (exchange parts depend only on the task, so it is \
                 refused rather than shrunk)"
            )));
        }
        if let Some(cap) = options.max_sink_bytes.filter(|cap| *cap < budget / 2) {
            return Err(LeafError::limit(format!(
                "the row exchange task's sink budget of {} bytes is over this executor's sink \
                 cap of {cap} (exchange parts depend only on the task, so it is refused rather \
                 than shrunk)",
                budget / 2
            )));
        }
    }
    crate::exec::check_partition_literals(
        &scan.files,
        scan.limits
            .max_buffered_bytes
            .min(options.max_task_bytes.unwrap_or(u64::MAX)),
    )?;
    let root = check_sink_root(sink, authorized, &scan.table.root_uri)?;
    // Part keys are fixed-width under the invocation's prefix, and the manifest is charged by
    // their planned bound: the key with the longest invocation id (an object key holds the id's
    // raw bytes), so a retry's invocation id never changes a charge, a flush or a part boundary.
    let planned = axon_scan_task::v3::TaskIdentityV3 {
        invocation_id: "i".into(),
        ..task.identity.clone()
    };
    let part_key_bytes = (root
        .part(&planned, 0, 0, sink.output.codec())
        .map_err(|e| LeafError::invalid(e.to_string()))?
        .object_key
        .len()
        + (axon_scan_task::v3::MAX_ID_BYTES_V3 - 1)) as u64;
    let mut writer = commit::CommitWriter::open(store, task, authorized)?;
    let mut leaf = crate::exec::empty_metrics();
    let stats = if sink.output == OutputKindV3::AggregateStateExchange {
        crate::exec::run_agg_exchange(
            scan,
            sink,
            &mut writer,
            io,
            clock,
            deadline,
            options,
            part_key_bytes,
            &mut leaf,
            metrics,
        )
        .await
    } else {
        crate::exec::run_export(
            scan,
            sink,
            &mut writer,
            io,
            clock,
            deadline,
            options,
            part_key_bytes,
            &mut leaf,
            metrics,
        )
        .await
    };
    metrics.scan = Some(leaf);
    stats?;
    deadline.check(clock)?;
    writer.finish().await
}
