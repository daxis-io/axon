//! `execute_task`: footer, deletion vectors, row-group decode, logical reconstruction, residual
//! filter and partial aggregation / Arrow IPC output.
use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use arrow_select::filter::filter as filter_array;
use axon_scan_task::v3::{OutputKindV3, SinkSpecV3};
use axon_scan_task::{
    partition_of, ColumnMappingModeV1, FileTaskV1, GroupStateV2, LeafErrorV1, LeafMetricsV1,
    LeafPayloadV1, LeafPayloadV2, LeafResult, LeafResultV1, LeafResultV2, PartitionV2, ScanTask,
    ScanTaskV1, ScanTaskV2, TaskLimitsV2, CONTRACT_VERSION, CONTRACT_VERSION_V2,
};
use base64::Engine as _;
use bytes::Bytes;
use delta_kernel::schema::{DataType, MetadataColumnSpec};
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};
use parquet::DecodeResult;
use roaring::RoaringTreemap;

use crate::agg::{Aggregator, Semantics};
use crate::clock::{Clock, Deadline};
use crate::dictionary;
use crate::dv::{self, DvBounds, DvSource, VERSION_BYTE_COALESCE};
use crate::error::{LeafError, Result, TaskRejected};
use crate::export::encoder::{slice_cost, Encoder, EncoderLimits, PartFormat, ReadyPart};
use crate::export::probe::RowConsumer;
use crate::export::{moved_columns, schema_fingerprint, ExportMetrics, ExportOptions, PartWriter};
use crate::filter::keep_mask;
use crate::io::{coalesce, RangeReader};
use crate::plan::{self, FilePlan, Output, Plan, Source};
use crate::schema::{arrow_type, conform, find_field, scalar_array, struct_array};

/// Merge requested ranges separated by at most this many bytes into one GET.
pub const COALESCE_MAX_GAP: u64 = 32 * 1024;
/// Never merge ranges into a GET longer than this (a single longer range is fetched whole).
pub const COALESCE_MAX_LEN: u64 = 8 * 1024 * 1024;
/// Concurrent range reads per decode step (Workers allow six connections waiting for headers).
pub const FETCH_CONCURRENCY: usize = 4;
/// Footer suffix read speculatively together with the 8-byte trailer.
pub const FOOTER_PREFETCH: u64 = 64 * 1024;
/// Rows per decoded batch.
pub const BATCH_ROWS: usize = 8192;
/// Target size for decoding and reconstructing variable-width batches: `max_buffered_bytes / 16` of data.
const SCAN_BATCH_FRACTION: u64 = 16;

/// Executes one version 1 scan task. Never panics on bad input: every failure becomes a typed
/// `LeafErrorV1`, and metrics reflect the work done up to that point.
///
/// Returns `Err(TaskRejected)` only when the task's identity (contract version, query id, task
/// id) cannot be echoed in a valid `LeafResultV1`. Every `Ok` result passes
/// `LeafResultV1::validate()`. Otherwise the task is validated and compiled before any I/O
/// (`InvalidTask` / `UnsupportedFeature`). `deadline_ms` is a budget measured from entry (the
/// first `clock` reading, before validation) and is checked before every I/O phase.
pub async fn execute_task(
    task: &ScanTaskV1,
    io: &dyn RangeReader,
    clock: &dyn Clock,
) -> std::result::Result<LeafResultV1, TaskRejected> {
    let deadline = Deadline::start(clock, task.limits.deadline_ms);
    check_identity(
        CONTRACT_VERSION,
        task.contract_version,
        &task.query_id,
        &task.task_id,
    )?;
    let mut metrics = empty_metrics();
    let outcome = run_v1(task, io, clock, deadline, &mut metrics)
        .await
        .map_err(LeafErrorV1::from);
    let mut result = LeafResultV1 {
        contract_version: CONTRACT_VERSION,
        query_id: task.query_id.clone(),
        task_id: task.task_id.clone(),
        attempt: task.attempt,
        outcome,
        metrics,
    };
    if let Err(e) = result.validate() {
        // Identity was checked above, so only a payload can fail; an error outcome is valid.
        result.outcome =
            Err(LeafError::internal(format!("produced an invalid result: {e}")).into());
    }
    debug_assert!(result.validate().is_ok());
    Ok(result)
}

/// Executes one version 2 scan task with the same guarantees as [`execute_task`]: hash-partitioned
/// output when `output_partitioning` is set, exact `CountDistinct` under `max_distinct_values`
/// (distinct sets are charged against `max_buffered_bytes`), and DataFusion-compatible decimal
/// `Avg` states. Every `Ok` result passes `LeafResultV2::validate()`, so each partition holds only
/// groups whose keys hash to it.
pub async fn execute_task_v2(
    task: &ScanTaskV2,
    io: &dyn RangeReader,
    clock: &dyn Clock,
) -> std::result::Result<LeafResultV2, TaskRejected> {
    let deadline = Deadline::start(clock, task.limits.deadline_ms);
    check_identity(
        CONTRACT_VERSION_V2,
        task.contract_version,
        &task.query_id,
        &task.task_id,
    )?;
    let mut metrics = empty_metrics();
    let outcome = run_v2(task, io, clock, deadline, &mut metrics)
        .await
        .map_err(LeafErrorV1::from);
    let mut result = LeafResultV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: task.query_id.clone(),
        task_id: task.task_id.clone(),
        attempt: task.attempt,
        outcome,
        metrics,
    };
    if let Err(e) = result.validate() {
        result.outcome =
            Err(LeafError::internal(format!("produced an invalid result: {e}")).into());
    }
    // The last word: a payload finished after the deadline is not a success.
    if result.outcome.is_ok() {
        if let Err(e) = deadline.check(clock) {
            result.outcome = Err(e.into());
        }
    }
    debug_assert!(result.validate().is_ok());
    Ok(result)
}

/// Executes a task of any supported contract version and answers in that version.
pub async fn execute(
    task: &ScanTask,
    io: &dyn RangeReader,
    clock: &dyn Clock,
) -> std::result::Result<LeafResult, TaskRejected> {
    match task {
        ScanTask::V1(t) => execute_task(t, io, clock).await.map(LeafResult::V1),
        ScanTask::V2(t) => execute_task_v2(t, io, clock).await.map(LeafResult::V2),
    }
}

fn check_identity(
    expected: u32,
    version: u32,
    query_id: &str,
    task_id: &str,
) -> std::result::Result<(), TaskRejected> {
    if version != expected {
        return Err(TaskRejected::UnsupportedVersion(version));
    }
    if query_id.is_empty() {
        return Err(TaskRejected::EmptyQueryId);
    }
    if task_id.is_empty() {
        return Err(TaskRejected::EmptyTaskId);
    }
    Ok(())
}

pub(crate) fn empty_metrics() -> LeafMetricsV1 {
    LeafMetricsV1 {
        rows_read: 0,
        rows_after_dv: 0,
        rows_after_filter: 0,
        bytes_fetched: 0,
        row_groups_read: 0,
        peak_buffered_bytes: 0,
    }
}

/// Check borrowed input before the V1 upcast or Delta transform decoding
/// copies an oversized string. Schema-only planning may still inspect the
/// output type without applying an execution budget.
pub(crate) fn check_partition_literals(files: &[FileTaskV1], limit: u64) -> Result<()> {
    fn too_large(value: &serde_json::Value, limit: u64) -> bool {
        match value {
            serde_json::Value::Object(fields) => {
                fields
                    .get("Literal")
                    .and_then(|lit| lit.get("String"))
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| s.len() as u64 > limit)
                    || fields.values().any(|v| too_large(v, limit))
            }
            serde_json::Value::Array(values) => values.iter().any(|v| too_large(v, limit)),
            _ => false,
        }
    }
    for file in files {
        if file
            .partition_values
            .values()
            .flatten()
            .any(|s| s.len() as u64 > limit)
            || file.transform.as_ref().is_some_and(|v| too_large(v, limit))
        {
            return Err(LeafError::limit(format!(
                "reconstructing a partition literal exceeds max_buffered_bytes {limit}"
            )));
        }
    }
    Ok(())
}

/// A version 1 task in the version 2 shape the executor runs. Version 1 has no distinct
/// aggregates or partitioning, so the distinct limit is never consulted.
fn upcast(task: &ScanTaskV1) -> ScanTaskV2 {
    task.clone()
        .into_v2(TaskLimitsV2::from_v1(&task.limits, u64::MAX))
}

async fn run_v1(
    task: &ScanTaskV1,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    deadline: Deadline,
    metrics: &mut LeafMetricsV1,
) -> Result<LeafPayloadV1> {
    task.validate()
        .map_err(|e| LeafError::invalid(e.to_string()))?;
    check_partition_literals(&task.files, task.limits.max_buffered_bytes)?;
    let payload = run(&upcast(task), Semantics::V1, io, clock, deadline, metrics).await?;
    let payload = LeafPayloadV1::try_from(payload)
        .map_err(|e| LeafError::internal(format!("version 1 payload: {e}")))?;
    if let LeafPayloadV1::PartialAggregates { .. } = &payload {
        check_output_size(serde_json::to_vec(&payload), task.limits.max_output_bytes)?;
    }
    Ok(payload)
}

async fn run_v2(
    task: &ScanTaskV2,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    deadline: Deadline,
    metrics: &mut LeafMetricsV1,
) -> Result<LeafPayloadV2> {
    task.validate()
        .map_err(|e| LeafError::invalid(e.to_string()))?;
    check_partition_literals(&task.files, task.limits.max_buffered_bytes)?;
    let payload = run(task, Semantics::V2, io, clock, deadline, metrics).await?;
    if !matches!(payload, LeafPayloadV2::ArrowIpc { .. }) {
        // Serialization is one call: bound it by checks on both sides.
        deadline.check(clock)?;
        check_output_size(serde_json::to_vec(&payload), task.limits.max_output_bytes)?;
        deadline.check(clock)?;
    }
    Ok(payload)
}

/// `max_output_bytes` for aggregate payloads: their JSON length.
fn check_output_size(json: serde_json::Result<Vec<u8>>, max_output_bytes: u64) -> Result<()> {
    let size = json
        .map_err(|e| LeafError::internal(format!("serialize payload: {e}")))?
        .len() as u64;
    if size > max_output_bytes {
        return Err(LeafError::limit(format!(
            "partial aggregates serialize to {size} bytes, max_output_bytes {max_output_bytes}"
        )));
    }
    Ok(())
}

struct Ctx<'a> {
    io: &'a dyn RangeReader,
    clock: &'a dyn Clock,
    deadline: Deadline,
    limits: &'a TaskLimitsV2,
    metrics: &'a mut LeafMetricsV1,
    /// Bytes held for the whole file scan outside the decoder: the decoded deletion vector
    /// (its serialized size). Counted in every fetch's footprint and in the peak.
    retained: u64,
    /// Bytes held by aggregation state for the whole task: distinct sets (see
    /// [`crate::agg::DISTINCT_VALUE_BYTES`]); zero without CountDistinct.
    state: u64,
}

impl Ctx<'_> {
    /// Everything held outside the decoder: retained file bytes plus aggregation state.
    fn held(&self) -> u64 {
        self.checked_held().unwrap_or(u64::MAX)
    }

    fn checked_held(&self) -> Option<u64> {
        self.retained.checked_add(self.state)
    }

    fn note_buffered(&mut self, bytes: u64) {
        self.metrics.peak_buffered_bytes = self.metrics.peak_buffered_bytes.max(bytes);
    }

    /// Fetches one buffer per requested range with bounded GET concurrency. Coalesced reads
    /// charge their gaps and every subrange copied out while the merged buffers are still held.
    /// If that footprint exceeds the cap, try exact reads and charge all of their buffers.
    /// Both plans also charge bytes already buffered, and the chosen peak is recorded before I/O.
    async fn fetch(
        &mut self,
        location: &str,
        ranges: &[Range<u64>],
        held: u64,
    ) -> Result<Vec<Bytes>> {
        self.deadline.check(self.clock)?;
        let max = self.limits.max_buffered_bytes;
        let held = self
            .checked_held()
            .and_then(|bytes| bytes.checked_add(held));
        let footprint = |incoming, copied| {
            held?
                .checked_add(incoming)?
                .checked_add(copied)
                .filter(|&bytes| bytes <= max)
        };

        let mut reads = coalesce(ranges, COALESCE_MAX_GAP, COALESCE_MAX_LEN);
        // Coalesced ranges are disjoint, so their total length fits in u64.
        let mut incoming: u64 = reads.iter().map(|r| r.end - r.start).sum();
        let coalesced = ranges
            .iter()
            .filter(|r| !r.is_empty() && !reads.contains(r))
            .map(|r| r.end - r.start)
            .try_fold(0u64, u64::checked_add)
            .and_then(|copied| footprint(incoming, copied));
        let transient = if let Some(transient) = coalesced {
            transient
        } else {
            reads.clear();
            reads.extend(ranges.iter().filter(|r| !r.is_empty()).cloned());
            incoming = reads
                .iter()
                .map(|r| r.end - r.start)
                .try_fold(0u64, u64::checked_add)
                .ok_or_else(|| {
                    LeafError::limit(format!(
                        "exact range lengths overflow max_buffered_bytes {max}"
                    ))
                })?;
            footprint(incoming, 0).ok_or_else(|| {
                LeafError::limit(format!(
                    "reading {incoming} exact range bytes with held buffers would exceed \
                     max_buffered_bytes {max}"
                ))
            })?
        };
        self.note_buffered(transient);
        let io = self.io;
        let fetched: Vec<Bytes> =
            futures::stream::iter(reads.iter().cloned().map(|r| io.get_range(location, r)))
                .buffered(FETCH_CONCURRENCY)
                .try_collect()
                .await?;
        for (r, b) in reads.iter().zip(&fetched) {
            if b.len() as u64 != r.end - r.start {
                return Err(LeafError::io(format!(
                    "range read of {location} {r:?} returned {} bytes",
                    b.len()
                )));
            }
        }
        self.metrics.bytes_fetched = self.metrics.bytes_fetched.saturating_add(incoming);
        let mut exact = fetched.iter();
        ranges
            .iter()
            .map(|r| {
                if r.is_empty() {
                    return Ok(Bytes::new());
                }
                if coalesced.is_none() {
                    return exact
                        .next()
                        .cloned()
                        .ok_or_else(|| LeafError::internal("exact range missing"));
                }
                let i = reads
                    .iter()
                    .position(|m| m.start <= r.start && r.end <= m.end)
                    .ok_or_else(|| LeafError::internal("coalesced range missing"))?;
                let m = &reads[i];
                if m == r {
                    return Ok(fetched[i].clone());
                }
                let (a, b) = ((r.start - m.start) as usize, (r.end - m.start) as usize);
                Ok(Bytes::copy_from_slice(&fetched[i][a..b]))
            })
            .collect()
    }
}

/// Runs a validated task; the caller converts the payload to the task's version and checks
/// aggregate payloads against `max_output_bytes`.
async fn run(
    task: &ScanTaskV2,
    semantics: Semantics,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    deadline: Deadline,
    metrics: &mut LeafMetricsV1,
) -> Result<LeafPayloadV2> {
    run_held(task, semantics, io, clock, deadline, metrics, false)
        .await
        .map(|(payload, _)| payload)
}

/// [`run`], also returning the bytes still charged for state when the scan finished (the
/// aggregation state that the payload now holds). With `reserve_finish`, converting the table
/// to contract groups is reserved first: the table and the converted groups coexist while it
/// runs, so twice the charged state must fit `max_buffered_bytes`.
async fn run_held(
    task: &ScanTaskV2,
    semantics: Semantics,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    deadline: Deadline,
    metrics: &mut LeafMetricsV1,
    reserve_finish: bool,
) -> Result<(LeafPayloadV2, u64)> {
    let plan = plan::compile(task, semantics)?;
    let mut ctx = Ctx {
        io,
        clock,
        deadline,
        limits: &task.limits,
        metrics,
        retained: 0,
        state: 0,
    };
    ctx.deadline.check(clock)?;
    let mut sink = match &plan.output {
        Output::Aggregate(a) => Sink::Agg {
            agg: Aggregator::new(
                a.clone(),
                task.limits.max_groups,
                task.limits.max_distinct_values,
            )?,
            partitions: task.output_partitioning.map(|p| p.num_partitions),
        },
        Output::Rows { columns, schema } => Sink::Rows(Box::new(IpcSink::new(
            columns.clone(),
            schema.clone(),
            task.limits.max_output_bytes,
        )?)),
    };
    // A global aggregate's group exists before any row.
    ctx.state = sink.state_bytes();
    for (file, fp) in task.files.iter().zip(&plan.files) {
        scan_file(&mut ctx, &plan, file, fp, &mut sink).await?;
    }
    ctx.deadline.check(clock)?;
    // Version 2 finalization (distinct-set sorting, routing) runs under the deadline; version 1
    // keeps its original check points.
    let deadline = ctx.deadline;
    let held = ctx.held();
    if reserve_finish {
        let need = held.saturating_add(sink.state_bytes());
        if need > ctx.limits.max_buffered_bytes {
            return Err(LeafError::limit(format!(
                "converting {} bytes of aggregation state to exchange groups while holding {held} \
                 would exceed max_buffered_bytes {}",
                sink.state_bytes(),
                ctx.limits.max_buffered_bytes
            )));
        }
        ctx.note_buffered(need);
    }
    let mut check = || match semantics {
        Semantics::V1 => Ok(()),
        Semantics::V2 => deadline.check(clock),
    };
    sink.finish(&mut check).map(|payload| (payload, held))
}

async fn read_metadata(ctx: &mut Ctx<'_>, location: &str, size: u64) -> Result<ParquetMetaData> {
    let mut decoder =
        ParquetMetaDataPushDecoder::try_new(size)?.with_page_index_policy(PageIndexPolicy::Skip);
    // Speculatively read the footer tail, sized to the budget left after what is already
    // retained (a file's inline DV payload), never below the 8-byte trailer.
    let remaining = ctx.limits.max_buffered_bytes.saturating_sub(ctx.held());
    let suffix = size.min(FOOTER_PREFETCH).min(remaining.max(8));
    let first = size - suffix..size;
    let tail = ctx
        .fetch(location, std::slice::from_ref(&first), 0)
        .await?
        .remove(0);
    // The trailer gives the exact footer length (metadata length + 8).
    let n = tail.len();
    let footer_len = u64::from(u32::from_le_bytes([
        tail[n - 8],
        tail[n - 7],
        tail[n - 6],
        tail[n - 5],
    ])) + 8;
    let mut held = if footer_len <= suffix || footer_len > size {
        // The suffix holds the whole footer (or the trailer is malformed: the decoder says so).
        decoder.push_ranges(vec![first], vec![tail])?;
        suffix
    } else {
        // Fall back to one exact read of the footer, releasing the speculative suffix first.
        // This fails with LimitExceeded only if the footer itself cannot fit.
        drop(tail);
        let exact = size - footer_len..size;
        let data = ctx.fetch(location, std::slice::from_ref(&exact), 0).await?;
        decoder.push_ranges(vec![exact], data)?;
        footer_len
    };
    loop {
        match decoder.try_decode()? {
            DecodeResult::NeedsData(ranges) => {
                let data = ctx.fetch(location, &ranges, held).await?;
                held += ranges.iter().map(|r| r.end - r.start).sum::<u64>();
                decoder.push_ranges(ranges, data)?;
            }
            DecodeResult::Data(metadata) => return Ok(metadata),
            DecodeResult::Finished => {
                return Err(LeafError::corrupt(format!("{location}: no parquet footer")))
            }
        }
    }
}

/// Loads and decodes a DV. Before any fetch or parse it reserves the input bytes plus
/// [`dv::decoded_bound`] (they coexist while the bitmap is built) against `max_buffered_bytes`,
/// on top of anything already retained, and records that reservation in the peak.
async fn load_dv(
    ctx: &mut Ctx<'_>,
    src: &DvSource,
    inline: Option<&[u8]>,
    bounds: DvBounds,
) -> Result<RoaringTreemap> {
    let input = match src {
        // Already decoded (see `decode_inline_before_footer`) and counted in `retained`.
        DvSource::Inline { .. } => 0,
        DvSource::File { start, size, .. } => {
            let framed = 8 + u64::from(*size);
            if *start < VERSION_BYTE_COALESCE {
                start + framed
            } else {
                1 + framed
            }
        }
    };
    let decoded = dv::decoded_bound(bounds.cardinality, bounds.rows);
    let reserve = ctx.held().saturating_add(input).saturating_add(decoded);
    if reserve > ctx.limits.max_buffered_bytes {
        return Err(LeafError::limit(format!(
            "deletion vector needs {input} input bytes + up to {decoded} decoded bytes \
             (holding {}), exceeding max_buffered_bytes {}",
            ctx.held(),
            ctx.limits.max_buffered_bytes
        )));
    }
    ctx.note_buffered(reserve);
    match src {
        DvSource::Inline { .. } => {
            let bytes =
                inline.ok_or_else(|| LeafError::internal("inline deletion vector not decoded"))?;
            let (deadline, clock) = (&ctx.deadline, ctx.clock);
            dv::decode_bitmap(bytes, bounds, &mut || deadline.check(clock))
        }
        DvSource::File {
            location,
            start,
            size,
        } => {
            let end = start + 8 + u64::from(*size);
            let (version, stored) = if *start < VERSION_BYTE_COALESCE {
                let all = ctx
                    .fetch(location, std::slice::from_ref(&(0..end)), 0)
                    .await?
                    .remove(0);
                (all[0], all.slice(*start as usize..))
            } else {
                let parts = ctx.fetch(location, &[0..1, *start..end], 0).await?;
                match parts.as_slice() {
                    [version, stored] if !version.is_empty() => (version[0], stored.clone()),
                    _ => return Err(LeafError::internal("deletion vector read shape")),
                }
            };
            if version != 1 {
                return Err(LeafError::corrupt(format!(
                    "{location}: unsupported deletion vector file version {version}"
                )));
            }
            let (deadline, clock) = (&ctx.deadline, ctx.clock);
            dv::decode_stored(&stored, *size, bounds, &mut || deadline.check(clock))
        }
    }
}

/// Row-group start offsets of the file, checked against the task.
fn check_row_groups(file: &FileTaskV1, metadata: &ParquetMetaData) -> Result<u64> {
    // The footer's own consistency (declared rows = row-group rows), as the coordinator checks it.
    let total = axon_scan_task::delta::footer_rows(
        metadata.file_metadata().num_rows(),
        metadata.row_groups().iter().map(|rg| rg.num_rows()),
    )
    .map_err(|e| LeafError::corrupt(format!("{}: {e}", file.path)))?;
    let mut starts = Vec::with_capacity(metadata.num_row_groups());
    let mut next = 0u64;
    for rg in metadata.row_groups() {
        starts.push(next);
        // Cannot fail: `footer_rows` summed the same non-negative counts without overflow.
        next += rg.num_rows() as u64;
    }
    // The coordinator applies the same rule to the same footer when it plans.
    axon_scan_task::delta::check_file_rows(
        file.num_records,
        file.deletion_vector.as_ref().map(|dv| dv.cardinality),
        total,
    )
    .map_err(|e| LeafError::corrupt(format!("{}: {e}", file.path)))?;
    for r in &file.row_groups {
        let i = r.index as usize;
        let Some(rg) = metadata.row_groups().get(i) else {
            return Err(LeafError::invalid(format!(
                "{}: row group {i} out of range ({} row groups)",
                file.path,
                starts.len()
            )));
        };
        if rg.num_rows() as u64 != r.num_rows || starts[i] != r.first_row_index {
            return Err(LeafError::invalid(format!(
                "{}: row group {i} is rows {}..+{} in the file, task says {}..+{}",
                file.path,
                starts[i],
                rg.num_rows(),
                r.first_row_index,
                r.num_rows
            )));
        }
    }
    Ok(total)
}

/// How a needed physical field is produced from a decoded batch.
#[derive(Debug, Clone, Copy)]
enum Root {
    /// Column position in the decoded (projected) batch.
    Column(usize),
    /// Absent from this file (added later): all nulls.
    Missing,
    /// `_metadata.row_index`-style column: file-relative row positions.
    RowIndex,
}

/// Reserves, validates and decodes an inline DV's Z85 text (chunked, under the deadline),
/// before any read of its data file. The decoded payload is added to `ctx.retained`.
fn decode_inline_before_footer(
    ctx: &mut Ctx<'_>,
    fp: &FilePlan,
    file: &FileTaskV1,
) -> Result<Option<Vec<u8>>> {
    let (Some(DvSource::Inline { size }), Some(desc)) = (&fp.dv, &file.deletion_vector) else {
        return Ok(None);
    };
    // The decoder allocates the padded Z85 output (at most 3 bytes over `sizeInBytes`).
    let input = (desc.path_or_inline_dv.len() / 5 * 4) as u64;
    let reserve = ctx.held().saturating_add(input);
    if reserve > ctx.limits.max_buffered_bytes {
        return Err(LeafError::limit(format!(
            "deletion vector needs {input} input bytes, exceeding max_buffered_bytes {}",
            ctx.limits.max_buffered_bytes
        )));
    }
    ctx.note_buffered(reserve);
    let (deadline, clock) = (&ctx.deadline, ctx.clock);
    let bytes = dv::decode_inline(&desc.path_or_inline_dv, *size, &mut || {
        deadline.check(clock)
    })?;
    ctx.retained = ctx.retained.saturating_add(input);
    Ok(Some(bytes))
}

async fn scan_file(
    ctx: &mut Ctx<'_>,
    plan: &Plan,
    file: &FileTaskV1,
    fp: &FilePlan,
    sink: &mut Sink<'_>,
) -> Result<()> {
    // An inline DV's text is validated and decoded before the file is touched, so a malformed
    // payload fails without reading it. Its bytes stay charged as retained while the footer is
    // read.
    ctx.deadline.check(ctx.clock)?;
    let inline = decode_inline_before_footer(ctx, fp, file)?;
    // The footer comes next so the file's row count can bound the bitmap while it is parsed.
    ctx.deadline.check(ctx.clock)?;
    let metadata = Arc::new(read_metadata(ctx, &fp.location, file.size).await?);
    let total_rows = check_row_groups(file, &metadata)?;
    ctx.deadline.check(ctx.clock)?;
    let dv = match (&fp.dv, &file.deletion_vector) {
        (Some(src), Some(desc)) => {
            let bounds = DvBounds {
                cardinality: u64::try_from(desc.cardinality).unwrap_or(0),
                rows: total_rows,
            };
            let bitmap = load_dv(ctx, src, inline.as_deref(), bounds).await?;
            drop(inline);
            // The decoded DV lives for the whole file scan: from here on its actual retained
            // size (serialized size, the documented proxy) replaces the reservation.
            ctx.retained = bitmap.serialized_size() as u64;
            ctx.note_buffered(ctx.held());
            if ctx.held() > ctx.limits.max_buffered_bytes {
                return Err(LeafError::limit(format!(
                    "decoded deletion vector takes {} bytes (holding {} total), \
                     max_buffered_bytes {}",
                    ctx.retained,
                    ctx.held(),
                    ctx.limits.max_buffered_bytes
                )));
            }
            Some(bitmap)
        }
        _ => None,
    };
    if let (Some(bitmap), Some(desc)) = (&dv, &file.deletion_vector) {
        if bitmap.len() != desc.cardinality as u64 {
            return Err(LeafError::corrupt(format!(
                "{}: deletion vector holds {} rows, cardinality is {}",
                file.path,
                bitmap.len(),
                desc.cardinality
            )));
        }
        if bitmap.max().is_some_and(|m| m >= total_rows) {
            return Err(LeafError::corrupt(format!(
                "{}: deletion vector deletes row {} of a {total_rows}-row file",
                file.path,
                bitmap.max().unwrap_or_default()
            )));
        }
    }

    let reader_md = ArrowReaderMetadata::try_new(metadata.clone(), ArrowReaderOptions::new())?;
    let file_fields = reader_md.schema().fields().clone();
    if plan.mode == ColumnMappingModeV1::Id {
        // Every file, whatever the projection (COUNT(*) included).
        crate::schema::check_file_field_ids(&file_fields)?;
    }
    let mut wanted: Vec<(usize, Option<usize>)> = Vec::new(); // (physical idx, arrow root)
    let mut roots_needed = Vec::new();
    for pi in &fp.physical {
        let pf = plan.physical.field_at_index(*pi).expect("physical index");
        if pf.get_metadata_column_spec() == Some(MetadataColumnSpec::RowIndex) {
            wanted.push((*pi, None));
            continue;
        }
        let root = find_field(&file_fields, pf, &plan.mode)?;
        if let Some(r) = root {
            roots_needed.push(r);
        } else if !pf.is_nullable() {
            return Err(LeafError::corrupt(format!(
                "{}: non-nullable column {} missing from file",
                file.path,
                pf.name()
            )));
        }
        wanted.push((*pi, root));
    }
    roots_needed.sort_unstable();
    roots_needed.dedup();
    let layout: Vec<(usize, Root)> = wanted
        .iter()
        .map(|(pi, root)| {
            let pf = plan.physical.field_at_index(*pi).expect("physical index");
            let r = if pf.get_metadata_column_spec() == Some(MetadataColumnSpec::RowIndex) {
                Root::RowIndex
            } else {
                match root {
                    Some(r) => Root::Column(roots_needed.binary_search(r).expect("root")),
                    None => Root::Missing,
                }
            };
            (*pi, r)
        })
        .collect();
    let mask = ProjectionMask::roots(
        metadata.file_metadata().schema_descr(),
        roots_needed.iter().copied(),
    );

    let covers_file = file.row_groups.len() == metadata.num_row_groups();
    // Every sink can expand dictionary keys, literals and missing columns.
    let row_bytes = {
        let missing = layout
            .iter()
            .filter(|(_, r)| matches!(r, Root::Missing))
            .map(|(pi, _)| {
                let pf = plan.physical.field_at_index(*pi).expect("physical index");
                arrow_type(pf.data_type())
            })
            .collect::<Result<Vec<_>>>()?;
        let row_index = layout.iter().any(|(_, r)| matches!(r, Root::RowIndex));
        dictionary::reconstruction_row_bytes(&fp.sources, &missing, row_index)
    };
    // Keep the fixed-width inline path's batch boundaries and exact range accounting.
    let descr = metadata.file_metadata().schema_descr();
    let bounded = matches!(&*sink, Sink::Export(_) | Sink::Stream(_))
        || row_bytes > 0
        || (0..descr.num_columns()).any(|leaf| {
            mask.leaf_included(leaf)
                && matches!(
                    descr.column(leaf).physical_type(),
                    parquet::basic::Type::BYTE_ARRAY | parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
                )
        });
    // Nested fields missing from this file (schema evolution), null-filled per range.
    let evolution = |range: &RecordBatch| evolution_bytes(range, plan, fp, &layout);
    let logical = |range: &RecordBatch| {
        dictionary::logical_bytes(range, row_bytes).saturating_add(evolution(range))
    };
    let plain: Vec<arrow_schema::DataType> = roots_needed
        .iter()
        .map(|r| file_fields[*r].data_type().clone())
        .collect();
    let mut deleted_in_file = 0u64;
    for rg in &file.row_groups {
        ctx.deadline.check(ctx.clock)?;
        let group = metadata.row_group(rg.index as usize);
        let (hint, hinted_leaves) = match if bounded {
            dictionary::dictionary_hint(
                reader_md.schema(),
                &roots_needed,
                descr.num_columns(),
                &|leaf| {
                    let chunk = group.column(leaf);
                    chunk.dictionary_page_offset().is_some()
                        || chunk.encodings().any(|e| {
                            matches!(
                                e,
                                parquet::basic::Encoding::PLAIN_DICTIONARY
                                    | parquet::basic::Encoding::RLE_DICTIONARY
                            )
                        })
                },
            )
        } else {
            None
        } {
            Some((hint, leaves)) => (Some(hint), leaves),
            None => (None, Vec::new()),
        };
        let hinted = hint
            .as_ref()
            .map(|hint| {
                ArrowReaderMetadata::try_new(
                    metadata.clone(),
                    ArrowReaderOptions::new().with_schema(hint.clone()),
                )
                .map_err(|e| {
                    LeafError::unsupported(format!("cannot preserve dictionary encoding: {e}"))
                })
            })
            .transpose()?;
        let dictionaries = hinted.is_some();
        // A dictionary chunk whose pages are not all dictionary-encoded may fall back to plain
        // pages: the Parquet reader then expands the batch's dictionary rows itself (parquet 60's
        // spill) before anything is admitted. Bound each batch by the longest dictionary value,
        // read from the dictionary page, before the batch is requested.
        //
        // A non-repeated leaf holds one value a row: it can expand `longest` bytes a row
        // (`spill_row`). A repeated leaf (inside a list or map) can hold any number of values in
        // one row, so it is bounded by its whole chunk, `num_values x longest`, whatever the
        // batch's rows (`spill_fixed`). One row's bound over what the budget leaves is
        // `LimitExceeded` before anything is decoded.
        let mut spill_row = 0u64;
        let mut spill_fixed = 0u64;
        if dictionaries {
            for leaf in &hinted_leaves {
                let chunk = group.column(*leaf);
                let all_dictionary = chunk.page_encoding_stats_mask().is_some_and(|m| {
                    m.is_only(parquet::basic::Encoding::RLE_DICTIONARY)
                        || m.is_only(parquet::basic::Encoding::PLAIN_DICTIONARY)
                });
                if !all_dictionary {
                    let rows = usize::try_from(group.num_rows()).unwrap_or(0);
                    let longest = longest_dictionary_value(ctx, &fp.location, chunk, rows).await?;
                    let per_value = longest.saturating_add(4);
                    if descr.column(*leaf).max_rep_level() > 0 {
                        let values = u64::try_from(chunk.num_values()).unwrap_or(u64::MAX);
                        spill_fixed = spill_fixed.saturating_add(values.saturating_mul(per_value));
                    } else {
                        spill_row = spill_row.saturating_add(per_value);
                    }
                }
            }
            let one_row = spill_fixed.saturating_add(spill_row);
            let remaining = ctx.limits.max_buffered_bytes.saturating_sub(ctx.held());
            if one_row > remaining {
                return Err(LeafError::limit(format!(
                    "{}: dictionary columns that may fall back to plain pages can expand \
                     {one_row} bytes for one row inside the Parquet reader, over the {remaining} \
                     bytes max_buffered_bytes leaves",
                    file.path
                )));
            }
        }
        let pages = if bounded {
            dictionary::decode_reserve(group, &mask, &hinted_leaves)?
        } else {
            0
        };
        let batch_rows = if bounded {
            // Leave room for the codec before choosing the batch size. Use only
            // task and file metadata here so retries produce the same batches.
            let available = ctx.limits.max_buffered_bytes.saturating_sub(pages);
            // The projected columns' decoded bytes (dictionary keys for dictionary
            // columns), plus what rebuilding each row adds.
            let projected: u64 = (0..descr.num_columns())
                .filter(|c| mask.leaf_included(*c))
                .map(|c| u64::try_from(group.column(c).uncompressed_size()).unwrap_or(u64::MAX))
                .fold(0, u64::saturating_add);
            let rows = u64::try_from(group.num_rows()).unwrap_or(0);
            let rows_per_batch = ExportSink::batch_rows(
                available,
                projected.saturating_add(rows.saturating_mul(row_bytes)),
                rows,
            );
            // At most the per-batch allowance expanded by a fallback: the repeated leaves' fixed
            // bound plus `spill_row` a row (one row a batch once the fixed bound alone passes
            // the allowance; it fits what the budget leaves, checked above).
            let allowance = available / SCAN_BATCH_FRACTION;
            let cap = if spill_fixed >= allowance && spill_fixed > 0 {
                1
            } else {
                // No per-row bound (`spill_row` 0): no cap.
                (allowance - spill_fixed)
                    .checked_div(spill_row)
                    .map_or(usize::MAX, |rows| {
                        usize::try_from(rows).unwrap_or(usize::MAX).max(1)
                    })
            };
            rows_per_batch.min(cap)
        } else {
            BATCH_ROWS
        };
        let reserve = pages
            .checked_add(spill_fixed)
            .and_then(|n| n.checked_add(spill_row.checked_mul(rg.num_rows.min(batch_rows as u64))?))
            .ok_or_else(|| LeafError::limit("Parquet decode reservation overflow"))?;
        // A new row group may need its projected input and the decoder's
        // working set at the same time. Close buffered output before fetching
        // the input when those three would not fit together. The actual
        // fetch, decode, close and upload charges are still enforced below.
        if let Sink::Export(export) = &mut *sink {
            if reserve != 0 && ctx.state != 0 {
                let input = group
                    .columns()
                    .iter()
                    .enumerate()
                    .filter(|(leaf, _)| mask.leaf_included(*leaf))
                    .map(|(_, col)| u64::try_from(col.compressed_size()).unwrap_or(u64::MAX))
                    .fold(0, u64::saturating_add);
                export
                    .make_decode_room(ctx, input.saturating_add(reserve))
                    .await?;
            }
        }
        let mut decoder = ParquetPushDecoderBuilder::new_with_metadata(
            hinted.unwrap_or_else(|| reader_md.clone()),
        )
        .with_projection(mask.clone())
        .with_row_groups(vec![rg.index as usize])
        .with_batch_size(batch_rows)
        .build()?;
        let mut offset = 0u64;
        let mut deleted = 0u64;
        loop {
            ctx.deadline.check(ctx.clock)?;
            // Re-check before entering the codec. Input buffers and retained
            // aggregation / sink state may have grown since the previous call.
            if reserve != 0 && offset < rg.num_rows {
                let total = ctx
                    .checked_held()
                    .and_then(|n| n.checked_add(decoder.buffered_bytes()))
                    .and_then(|n| n.checked_add(reserve))
                    .filter(|&n| n <= ctx.limits.max_buffered_bytes)
                    .ok_or_else(|| {
                        LeafError::limit(format!(
                            "{}: decompressing and reconstructing projected Parquet columns needs \
                         {reserve} bytes plus live buffers, max_buffered_bytes {}",
                            file.path, ctx.limits.max_buffered_bytes
                        ))
                    })?;
                ctx.note_buffered(total);
            }
            match decoder.try_decode()? {
                DecodeResult::NeedsData(ranges) => {
                    let held = decoder.buffered_bytes();
                    let data = ctx.fetch(&fp.location, &ranges, held).await?;
                    decoder.push_ranges(ranges, data)?;
                    let buffered = decoder.buffered_bytes().saturating_add(ctx.held());
                    ctx.note_buffered(buffered);
                    if buffered > ctx.limits.max_buffered_bytes {
                        return Err(LeafError::limit(format!(
                            "decoder buffers {buffered} bytes, max_buffered_bytes {}",
                            ctx.limits.max_buffered_bytes
                        )));
                    }
                }
                DecodeResult::Data(batch) => {
                    let start = rg.first_row_index + offset;
                    let n = batch.num_rows() as u64;
                    offset += n;
                    ctx.metrics.rows_read += n;
                    if !bounded {
                        let (removed, _) = process_batch(
                            ctx,
                            plan,
                            fp,
                            &layout,
                            batch,
                            start,
                            dv.as_ref(),
                            sink,
                            None,
                            0,
                        )?;
                        deleted += removed;
                        continue;
                    }
                    // Each row range is admitted (its dictionaries expanded and its literals
                    // rebuilt, exactly) before it is reconstructed; a batch whose
                    // reconstruction exceeds the per-batch allowance goes in smaller ranges.
                    // A slice retains all backing buffers. Keep the reservation as
                    // a floor while the decoder and aggregation state coexist.
                    let batch_bytes = (batch.get_array_memory_size() as u64).max(reserve);
                    // Expanded dictionaries do not share the decoded batch's buffers: it stays
                    // held next to them.
                    let held = decoder.buffered_bytes().saturating_add(if dictionaries {
                        batch_bytes
                    } else {
                        0
                    });
                    let allowance = (ctx.limits.max_buffered_bytes / SCAN_BATCH_FRACTION).max(1);
                    for (at, len) in dictionary::Ranges::new(&batch, allowance, &logical) {
                        let range = batch.slice(at, len);
                        let live = admit_reconstruction(
                            ctx,
                            &range,
                            row_bytes,
                            evolution(&range),
                            decoder.buffered_bytes().saturating_add(batch_bytes),
                        )?;
                        let (removed, rows) = process_batch(
                            ctx,
                            plan,
                            fp,
                            &layout,
                            range,
                            start + at as u64,
                            dv.as_ref(),
                            sink,
                            dictionaries.then_some(plain.as_slice()),
                            live,
                        )?;
                        deleted += removed;
                        match (rows, &mut *sink) {
                            (Some(rows), Sink::Export(export)) => {
                                export.push(ctx, rows, held).await?
                            }
                            (Some(rows), Sink::Stream(stream)) => {
                                stream.push(ctx, rows, held).await?
                            }
                            _ => {}
                        }
                    }
                }
                DecodeResult::Finished => break,
            }
        }
        if offset != rg.num_rows {
            return Err(LeafError::corrupt(format!(
                "{}: row group {} decoded {offset} rows, metadata says {}",
                file.path, rg.index, rg.num_rows
            )));
        }
        if let Some(bitmap) = &dv {
            let expected =
                bitmap.range_cardinality(rg.first_row_index..rg.first_row_index + rg.num_rows);
            if expected != deleted {
                return Err(LeafError::internal(format!(
                    "row group {} dropped {deleted} rows, deletion vector covers {expected}",
                    rg.index
                )));
            }
        }
        deleted_in_file += deleted;
        ctx.metrics.row_groups_read += 1;
    }
    ctx.retained = 0;
    if let (true, Some(desc)) = (covers_file, &file.deletion_vector) {
        if deleted_in_file != desc.cardinality as u64 {
            return Err(LeafError::corrupt(format!(
                "{}: whole-file read removed {deleted_in_file} rows, cardinality is {}",
                file.path, desc.cardinality
            )));
        }
    }
    Ok(())
}

/// Admits reconstructing `range` (a scan's decoded rows): its dictionaries expanded, its
/// literals rebuilt ([`dictionary::reconstruction_bytes`], exact) and its missing nested fields
/// null-filled (`evolution`), next to what the task holds and `held` (the decoder's buffers and
/// the decoded batch). Refused with `LimitExceeded` before anything is allocated.
fn admit_reconstruction(
    ctx: &mut Ctx<'_>,
    range: &RecordBatch,
    row_bytes: u64,
    evolution: u64,
    held: u64,
) -> Result<u64> {
    let extra = dictionary::reconstruction_bytes(range, row_bytes).saturating_add(evolution);
    let besides = ctx.held().saturating_add(held);
    let total = besides.saturating_add(extra);
    if total > ctx.limits.max_buffered_bytes {
        return Err(LeafError::limit(format!(
            "reconstructing {} rows (dictionaries expanded, literals rebuilt) needs {extra} \
             bytes; holding {besides} besides would exceed max_buffered_bytes {}",
            range.num_rows(),
            ctx.limits.max_buffered_bytes
        )));
    }
    ctx.note_buffered(total);
    Ok(held.saturating_add(extra))
}

/// What null-filling the nested fields missing from this file allocates for `range`: every
/// decoded column, matched to its logical type through the file plan's sources, as `conform`
/// will rebuild it ([`crate::schema::missing_nested_bytes`]).
fn evolution_bytes(
    range: &RecordBatch,
    plan: &Plan,
    fp: &FilePlan,
    layout: &[(usize, Root)],
) -> u64 {
    fn walk(
        source: &Source,
        logical: &DataType,
        range: &RecordBatch,
        plan: &Plan,
        layout: &[(usize, Root)],
    ) -> u64 {
        match source {
            Source::Physical(pi) => match layout.iter().find(|(p, _)| p == pi) {
                Some((_, Root::Column(c))) => {
                    let pf = plan.physical.field_at_index(*pi).expect("physical index");
                    crate::schema::missing_nested_bytes(
                        range.column(*c).as_ref(),
                        pf.data_type(),
                        logical,
                        &plan.mode,
                    )
                }
                _ => 0,
            },
            Source::Struct(children) => match logical {
                DataType::Struct(st) => children
                    .iter()
                    .zip(st.fields())
                    .map(|(c, f)| walk(c, f.data_type(), range, plan, layout))
                    .sum(),
                _ => 0,
            },
            Source::Literal(_) => 0,
        }
    }
    fp.sources
        .iter()
        .zip(&plan.work)
        .map(|(source, li)| {
            let lf = plan.logical.field_at_index(*li).expect("logical index");
            walk(source, lf.data_type(), range, plan, layout)
        })
        .sum()
}

/// The longest value in a byte-array column chunk's dictionary page: that page alone is read,
/// its declared uncompressed size admitted, then it is decompressed and scanned (PLAIN values:
/// a 4-byte length and the bytes). When the page cannot be located or decoded, the chunk's
/// uncompressed size (which bounds any value in it) is used.
async fn longest_dictionary_value(
    ctx: &mut Ctx<'_>,
    location: &str,
    chunk: &parquet::file::metadata::ColumnChunkMetaData,
    rows: usize,
) -> Result<u64> {
    use parquet::column::page::{Page, PageReader};
    let bound = u64::try_from(chunk.uncompressed_size()).unwrap_or(u64::MAX);
    let (Some(start), Ok(end)) = (
        chunk
            .dictionary_page_offset()
            .and_then(|o| u64::try_from(o).ok()),
        u64::try_from(chunk.data_page_offset()),
    ) else {
        return Ok(bound);
    };
    if end <= start {
        return Ok(bound);
    }
    let Some(bytes) = ctx
        .fetch(location, std::slice::from_ref(&(start..end)), 0)
        .await?
        .into_iter()
        .next()
    else {
        return Ok(bound);
    };
    // Admit the page's declared uncompressed size (its Thrift header) before it is
    // decompressed; a header that does not parse is bounded by the chunk's uncompressed size.
    let declared = dictionary::page_uncompressed_size(&bytes).unwrap_or(bound);
    let held = ctx.held().saturating_add(bytes.len() as u64);
    let total = held.saturating_add(declared);
    if total > ctx.limits.max_buffered_bytes {
        return Err(LeafError::limit(format!(
            "{location}: decompressing a {declared}-byte dictionary page (holding {held}) would \
             exceed max_buffered_bytes {}",
            ctx.limits.max_buffered_bytes
        )));
    }
    ctx.note_buffered(total);
    let reader = Arc::new(PageBytes {
        offset: start,
        bytes,
    });
    let Ok(mut pages) =
        parquet::file::serialized_reader::SerializedPageReader::new(reader, chunk, rows, None)
    else {
        return Ok(bound);
    };
    Ok(match pages.get_next_page() {
        Ok(Some(Page::DictionaryPage {
            buf, num_values, ..
        })) => dictionary::longest_plain_value(&buf, num_values).unwrap_or(bound),
        _ => bound,
    })
}

/// One byte range of a Parquet file (a dictionary page), served to Parquet's page reader at its
/// file offsets.
struct PageBytes {
    offset: u64,
    bytes: Bytes,
}

impl PageBytes {
    fn at(&self, start: u64, length: usize) -> parquet::errors::Result<usize> {
        start
            .checked_sub(self.offset)
            .and_then(|a| usize::try_from(a).ok())
            .filter(|a| a.checked_add(length).is_some_and(|e| e <= self.bytes.len()))
            .ok_or_else(|| parquet::errors::ParquetError::EOF("outside the page".into()))
    }
}

impl parquet::file::reader::Length for PageBytes {
    fn len(&self) -> u64 {
        self.offset + self.bytes.len() as u64
    }
}

impl parquet::file::reader::ChunkReader for PageBytes {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        use bytes::Buf as _;
        let at = self.at(start, 0)?;
        Ok(self.bytes.slice(at..).reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let at = self.at(start, length)?;
        Ok(self.bytes.slice(at..at + length))
    }
}

/// Keep-mask for file rows `start..start+n`, or `None` when nothing in the range is deleted.
fn dv_mask(bitmap: &RoaringTreemap, start: u64, n: u64) -> Option<(BooleanArray, u64)> {
    let deleted = bitmap.range_cardinality(start..start + n);
    if deleted == 0 {
        return None;
    }
    let mut keep = vec![true; n as usize];
    let mut it = bitmap.iter();
    it.advance_to(start);
    for pos in it.take_while(|p| *p < start + n) {
        keep[(pos - start) as usize] = false;
    }
    Some((BooleanArray::from(keep), deleted))
}

/// Applies the DV, builds the logical working batch, filters it and feeds the sink. Returns the
/// number of rows the DV removed, and for an export sink the filtered rows, which the caller
/// encodes and writes asynchronously.
#[allow(clippy::too_many_arguments)]
fn process_batch(
    ctx: &mut Ctx<'_>,
    plan: &Plan,
    fp: &FilePlan,
    layout: &[(usize, Root)],
    batch: RecordBatch,
    start: u64,
    dv: Option<&RoaringTreemap>,
    sink: &mut Sink<'_>,
    plain: Option<&[arrow_schema::DataType]>,
    live: u64,
) -> Result<(u64, Option<RecordBatch>)> {
    let n = batch.num_rows();
    let keep = dv.and_then(|b| dv_mask(b, start, n as u64));
    let deleted = keep.as_ref().map_or(0, |(_, d)| *d);
    let rows = n - deleted as usize;

    // Physical columns, DV applied before anything else looks at the rows.
    let mut physical: HashMap<usize, ArrayRef> = HashMap::with_capacity(layout.len());
    for (pi, root) in layout {
        let pf = plan.physical.field_at_index(*pi).expect("physical index");
        let col: ArrayRef = match root {
            Root::Column(c) => batch.column(*c).clone(),
            Root::Missing => new_null_array(&arrow_type(pf.data_type())?, n),
            Root::RowIndex => Arc::new(Int64Array::from_iter_values(
                (start..start + n as u64).map(|p| p as i64),
            )),
        };
        let col = match &keep {
            Some((mask, _)) => filter_array(col.as_ref(), mask)?,
            None => col,
        };
        // Dictionaries are expanded after the deletion vector, once the
        // caller admitted their size.
        let col = match (plain, root) {
            (Some(plain), Root::Column(c)) => dictionary::expand(col, &plain[*c])?,
            _ => col,
        };
        physical.insert(*pi, col);
    }
    ctx.metrics.rows_after_dv += rows as u64;

    let columns = fp
        .sources
        .iter()
        .zip(&plan.work)
        .map(|(src, li)| {
            let lf = plan.logical.field_at_index(*li).expect("logical index");
            materialize(src, lf.data_type(), plan, &physical, rows)
        })
        .collect::<Result<Vec<_>>>()?;
    let work = RecordBatch::try_new_with_options(
        plan.work_schema.clone(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|e| LeafError::internal(format!("logical batch: {e}")))?;

    let work = match &plan.filter {
        Some(pred) => {
            let mask = keep_mask(&pred.evaluate(&work)?);
            arrow_select::filter::filter_record_batch(&work, &mask)?
        }
        None => work,
    };
    ctx.metrics.rows_after_filter += work.num_rows() as u64;
    if let Sink::Export(_) | Sink::Stream(_) = sink {
        return Ok((deleted, Some(work)));
    }
    // New groups (version 2) and distinct values are checked against what the buffer budget
    // leaves after retained file bytes and the active batch.
    sink.set_byte_budget(
        ctx.limits
            .max_buffered_bytes
            .saturating_sub(ctx.retained)
            .saturating_sub(live),
    );
    sink.push(&work)?;
    let state = sink.state_bytes();
    if state != ctx.state {
        // Distinct sets live for the whole task: charge them like retained bytes.
        ctx.state = state;
        let total = ctx.held().saturating_add(live);
        ctx.note_buffered(total);
        if total > ctx.limits.max_buffered_bytes {
            return Err(LeafError::limit(format!(
                "aggregation state holds {state} bytes (holding {} total), \
                 max_buffered_bytes {}",
                total, ctx.limits.max_buffered_bytes
            )));
        }
    }
    ctx.deadline.check(ctx.clock)?;
    Ok((deleted, None))
}

fn materialize(
    src: &Source,
    logical: &DataType,
    plan: &Plan,
    physical: &HashMap<usize, ArrayRef>,
    rows: usize,
) -> Result<ArrayRef> {
    match src {
        Source::Physical(pi) => {
            let pf = plan.physical.field_at_index(*pi).expect("physical index");
            let col = physical
                .get(pi)
                .ok_or_else(|| LeafError::internal("physical column not read"))?;
            conform(col.clone(), pf.data_type(), logical, &plan.mode)
        }
        Source::Literal(s) => {
            let a = scalar_array(s, rows)?;
            let expected = arrow_type(logical)?;
            if a.data_type() == &expected {
                Ok(a)
            } else if a.null_count() == a.len() {
                Ok(new_null_array(&expected, rows))
            } else {
                Err(LeafError::invalid(format!(
                    "literal of type {} for a {expected} column",
                    a.data_type()
                )))
            }
        }
        Source::Struct(children) => {
            let DataType::Struct(st) = logical else {
                return Err(LeafError::invalid(
                    "struct transform for a non-struct column",
                ));
            };
            if st.num_fields() != children.len() {
                return Err(LeafError::invalid("struct transform field count mismatch"));
            }
            let cols = children
                .iter()
                .zip(st.fields())
                .map(|(c, f)| materialize(c, f.data_type(), plan, physical, rows))
                .collect::<Result<Vec<_>>>()?;
            struct_array(st, cols, rows)
        }
    }
}

enum Sink<'w> {
    Agg {
        agg: Aggregator,
        /// `output_partitioning.num_partitions`, or `None` for one unpartitioned group list.
        partitions: Option<u32>,
    },
    Rows(Box<IpcSink>),
    /// A version 3 export: rows are encoded into parts and written while the scan runs.
    Export(Box<ExportSink<'w>>),
    /// A fused probe scan: filtered rows go to a consumer (a join's probe side) while the scan
    /// runs, charged against the scan's budget while the consumer holds them.
    Stream(Box<StreamSink<'w>>),
}

/// The IPC byte budget: the largest raw length whose standard padded base64 encoding fits in
/// `max_output_bytes` (base64 of `n` bytes is `4 * ceil(n / 3)`).
fn raw_output_limit(max_output_bytes: u64) -> usize {
    usize::try_from((max_output_bytes / 4).saturating_mul(3)).unwrap_or(usize::MAX)
}

/// A `Write` sink that refuses any write that would take it past `limit` bytes, so the IPC stream
/// (schema, batches and end-of-stream marker) can never grow beyond `max_output_bytes` of base64.
/// Capacity never exceeds the limit either.
struct BoundedBuf {
    buf: Vec<u8>,
    limit: usize,
    exceeded: Arc<AtomicBool>,
}

impl std::io::Write for BoundedBuf {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let needed = self.buf.len().saturating_add(data.len());
        if needed > self.limit {
            self.exceeded.store(true, Ordering::SeqCst);
            return Err(std::io::Error::other("max_output_bytes"));
        }
        if needed > self.buf.capacity() {
            let target = needed.saturating_mul(2).max(4096).min(self.limit);
            self.buf.reserve_exact(target - self.buf.len());
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct IpcSink {
    writer: StreamWriter<BoundedBuf>,
    exceeded: Arc<AtomicBool>,
    columns: Vec<usize>,
    schema: SchemaRef,
    max: u64,
}

impl IpcSink {
    fn new(columns: Vec<usize>, schema: SchemaRef, max: u64) -> Result<Self> {
        let exceeded = Arc::new(AtomicBool::new(false));
        let buf = BoundedBuf {
            buf: Vec::new(),
            limit: raw_output_limit(max),
            exceeded: exceeded.clone(),
        };
        let writer =
            StreamWriter::try_new(buf, &schema).map_err(|e| output_error(&exceeded, max, e))?;
        Ok(Self {
            writer,
            exceeded,
            columns,
            schema,
            max,
        })
    }
}

/// Maps a writer error to `LimitExceeded` when the bounded buffer refused a write.
fn output_error(exceeded: &AtomicBool, max: u64, e: arrow_schema::ArrowError) -> LeafError {
    if exceeded.load(Ordering::SeqCst) {
        LeafError::limit(format!(
            "Arrow IPC output would exceed max_output_bytes {max} (as base64)"
        ))
    } else {
        LeafError::internal(format!("Arrow IPC writer: {e}"))
    }
}

impl Sink<'_> {
    fn set_byte_budget(&mut self, budget: u64) {
        if let Sink::Agg { agg, .. } = self {
            agg.set_byte_budget(budget);
        }
    }

    fn state_bytes(&self) -> u64 {
        match self {
            Sink::Agg { agg, .. } => agg.state_bytes(),
            Sink::Rows(_) => 0,
            Sink::Export(e) => e.encoder.held(),
            Sink::Stream(s) => s.consumer.held().saturating_add(s.transient),
        }
    }

    fn push(&mut self, work: &RecordBatch) -> Result<()> {
        match self {
            Sink::Agg { agg, .. } => agg.update(work.columns(), work.num_rows()),
            Sink::Rows(s) => {
                if work.num_rows() == 0 {
                    return Ok(());
                }
                let out = RecordBatch::try_new_with_options(
                    s.schema.clone(),
                    s.columns.iter().map(|c| work.column(*c).clone()).collect(),
                    &RecordBatchOptions::new().with_row_count(Some(work.num_rows())),
                )?;
                s.writer
                    .write(&out)
                    .map_err(|e| output_error(&s.exceeded, s.max, e))
            }
            Sink::Export(_) | Sink::Stream(_) => Err(LeafError::internal(
                "export and stream rows are pushed asynchronously",
            )),
        }
    }

    fn finish(self, check: &mut dyn FnMut() -> Result<()>) -> Result<LeafPayloadV2> {
        Ok(match self {
            Sink::Agg {
                agg,
                partitions: None,
            } => LeafPayloadV2::PartialAggregates {
                groups: agg.finish(check)?,
            },
            Sink::Agg {
                agg,
                partitions: Some(n),
            } => LeafPayloadV2::PartitionedAggregates {
                num_partitions: n,
                partitions: route(agg.finish(check)?, n, check)?,
            },
            Sink::Rows(mut s) => {
                s.writer
                    .finish()
                    .map_err(|e| output_error(&s.exceeded, s.max, e))?;
                let bytes = s.writer.into_inner()?.buf;
                LeafPayloadV2::ArrowIpc {
                    base64: base64::engine::general_purpose::STANDARD.encode(bytes),
                }
            }
            Sink::Export(_) | Sink::Stream(_) => {
                return Err(LeafError::internal(
                    "an export or stream sink has no inline payload",
                ))
            }
        })
    }
}

/// The version 3 export sink: the bounded encoder and the writer its parts go to.
struct ExportSink<'w> {
    encoder: Encoder,
    /// Working-column indices of the output, in projection order.
    columns: Vec<usize>,
    schema: SchemaRef,
    writer: &'w mut dyn PartWriter,
    /// Extra copies of a part an upload makes (the executor's `ExportOptions::upload_copies`).
    upload_copies: u64,
    /// Bytes held by the decoded batch being encoded and the routed pieces not yet written.
    transient: u64,
    /// The decoder's buffers while a batch is encoded.
    decoder: u64,
    parts: u64,
    decode_flushes: u64,
    rows: u64,
    bytes: u64,
    /// The manifest page the writer is building: the entries since the last page.
    manifest: u64,
    /// The length of every part key of this invocation (keys are fixed-width under one
    /// attempt prefix).
    part_key_bytes: u64,
}

/// Charged per manifest entry beyond its key and partition values: checksum, counts, the
/// entry's own allocations and its JSON framing.
pub(crate) const MANIFEST_ENTRY_BYTES: u64 = 512;
/// A completion receipt's ceiling (`MAX_RECEIPT_BYTES_V3`), reserved with its upload copies
/// before the writer's `finish`.
pub(crate) const RECEIPT_BYTES: u64 = axon_scan_task::v3::MAX_RECEIPT_BYTES_V3;

impl ExportSink<'_> {
    /// What the task holds outside the encoder: the retained deletion vector, the decoder's
    /// buffers, the batch and pieces in flight and the manifest page being built.
    fn outside(&self, ctx: &Ctx<'_>) -> u64 {
        ctx.retained
            .saturating_add(self.decoder)
            .saturating_add(self.transient)
            .saturating_add(self.manifest)
    }

    /// Encodes filtered working rows in bounded slices, writing every part that closes before
    /// encoding more. `decoder` is what the decoder side holds meanwhile. Every allocation is
    /// reserved against `max_buffered_bytes` before it is made: slices are taken lazily, each
    /// slice's partition groups are materialized one at a time, and each group's pieces are
    /// fitted lazily, so what routing holds never scales with partitions × columns.
    async fn push(&mut self, ctx: &mut Ctx<'_>, work: RecordBatch, decoder: u64) -> Result<()> {
        if work.num_rows() == 0 {
            return Ok(());
        }
        let rows = RecordBatch::try_new_with_options(
            self.schema.clone(),
            self.columns
                .iter()
                .map(|c| work.column(*c).clone())
                .collect(),
            &RecordBatchOptions::new().with_row_count(Some(work.num_rows())),
        )?;
        drop(work);
        self.decoder = decoder;
        // The decoded batch is held until every slice of it is encoded.
        let batch = slice_cost(&rows);
        self.transient = batch;
        self.charge(ctx)?;
        let n = rows.num_rows();
        let per_slice = self.encoder.slice_rows(&rows);
        let mut start = 0;
        while start < n {
            let len = per_slice.min(n - start);
            let slice = rows.slice(start, len);
            start += len;
            let mut routed = self.encoder.route(&slice, self.outside(ctx))?;
            drop(slice);
            self.transient = batch.saturating_add(routed.held());
            self.charge(ctx)?;
            loop {
                let outside = self.outside(ctx);
                let Some((partition, piece)) = routed.next(&mut self.encoder, outside)? else {
                    break;
                };
                self.transient = batch
                    .saturating_add(routed.held())
                    .saturating_add(slice_cost(&piece));
                self.charge(ctx)?;
                // Split by the piece's own widths, so skewed rows never overfill a part.
                for fitted in self.encoder.fit(piece) {
                    while let Some(part) =
                        self.encoder
                            .make_room(partition, &fitted, self.outside(ctx))?
                    {
                        self.emit(ctx, part).await?;
                    }
                    if let Some(part) = self.encoder.write(partition, &fitted, self.outside(ctx))? {
                        self.emit(ctx, part).await?;
                    }
                }
                self.transient = batch.saturating_add(routed.held());
                self.charge(ctx)?;
            }
            drop(routed);
            self.transient = batch;
        }
        self.transient = 0;
        self.decoder = 0;
        self.charge(ctx)?;
        ctx.deadline.check(ctx.clock)
    }

    /// Keep writer state out of the next decoder reservation. If pressure
    /// requires a flush, leave half the remaining space for reconstruction,
    /// routing and part closure, just as the encoder does for open writers.
    async fn make_decode_room(&mut self, ctx: &mut Ctx<'_>, decode: u64) -> Result<()> {
        let Some(free) = ctx.limits.max_buffered_bytes.checked_sub(decode) else {
            // Closing writers cannot help. Let the decoder checks report it.
            return Ok(());
        };
        if ctx.held() > free {
            while ctx.held() > free / 2 {
                let Some(part) = self.encoder.close_for_budget(self.outside(ctx))? else {
                    break;
                };
                self.emit(ctx, part).await?;
                self.decode_flushes += 1;
            }
        }
        Ok(())
    }

    /// Writes every still-open partition, lowest partition first, one part at a time.
    async fn finish(&mut self, ctx: &mut Ctx<'_>) -> Result<()> {
        while let Some(part) = self.encoder.close_next(self.outside(ctx))? {
            self.emit(ctx, part).await?;
        }
        Ok(())
    }

    /// Writes one closed part. Everything the write can hold is reserved against
    /// `max_buffered_bytes` before it starts: the part's retained buffer, the copies the upload
    /// makes, the new manifest entry (its key and partition values included) and, when this part
    /// completes a manifest page, the page's JSON and that upload's copies.
    async fn emit(&mut self, ctx: &mut Ctx<'_>, part: ReadyPart) -> Result<()> {
        ctx.deadline.check(ctx.clock)?;
        let size = part.bytes.len() as u64;
        let entry = MANIFEST_ENTRY_BYTES
            .saturating_add(self.part_key_bytes)
            .saturating_add(part.partition_values.as_ref().map_or(0, |v| {
                // Counted without building the JSON; routing refused anything over the cap.
                axon_scan_task::v3::partition_values_json_len(
                    v,
                    axon_scan_task::v3::MAX_PARTITION_VALUES_BYTES_V3,
                )
                .map_or(u64::MAX, |n| n as u64)
            }));
        let page_entries = axon_scan_task::v3::MAX_PAGE_ENTRIES_V3 as u64;
        let flushes = (self.parts + 1).is_multiple_of(page_entries);
        let page = if flushes {
            self.manifest
                .saturating_add(entry)
                .saturating_mul(1 + self.upload_copies)
        } else {
            0
        };
        let uploading = part
            .retained
            .max(size)
            .saturating_add(size.saturating_mul(self.upload_copies));
        let total = self
            .outside(ctx)
            .saturating_add(self.encoder.held())
            .saturating_add(uploading)
            .saturating_add(entry)
            .saturating_add(page);
        if total > ctx.limits.max_buffered_bytes {
            return Err(LeafError::limit(format!(
                "uploading a {size}-byte part ({} copies; manifest page {} bytes) would hold \
                 {total} bytes, over max_buffered_bytes {}",
                self.upload_copies,
                self.manifest + entry,
                ctx.limits.max_buffered_bytes
            )));
        }
        ctx.note_buffered(total);
        self.parts += 1;
        self.rows += part.rows;
        self.bytes += size;
        self.writer.write_part(part).await?;
        // The writer buffers one manifest page of 1,024 entries before writing it.
        self.manifest = if flushes {
            0
        } else {
            self.manifest.saturating_add(entry)
        };
        self.charge(ctx)
    }

    /// Reserves the writer's `finish`: the last manifest page's JSON and the receipt, each with
    /// its upload copies, next to the entries already held.
    fn reserve_commit(&self, ctx: &mut Ctx<'_>) -> Result<()> {
        let copies = 1 + self.upload_copies;
        let total = self
            .outside(ctx)
            .saturating_add(self.encoder.held())
            .saturating_add(self.manifest.saturating_mul(copies))
            .saturating_add(RECEIPT_BYTES.saturating_mul(copies));
        if total > ctx.limits.max_buffered_bytes {
            return Err(LeafError::limit(format!(
                "writing the last manifest page and the receipt needs {total} bytes, \
                 max_buffered_bytes {}",
                ctx.limits.max_buffered_bytes
            )));
        }
        ctx.note_buffered(total);
        Ok(())
    }

    /// Rows per decoded batch for an export: about `max_buffered_bytes / 16` of data by the
    /// row group's width (`bytes` over `rows`: the projected columns' decoded bytes plus what
    /// rebuilding each row adds), at most [`BATCH_ROWS`]. Reconstruction is admitted per row
    /// range after decoding, so a batch this underestimates is split, never over-allocated.
    fn batch_rows(max_buffered: u64, bytes: u64, rows: u64) -> usize {
        let width = (bytes / rows.max(1)).max(1);
        usize::try_from((max_buffered / SCAN_BATCH_FRACTION) / width)
            .unwrap_or(BATCH_ROWS)
            .clamp(1, BATCH_ROWS)
    }

    /// Charges what the sink holds like task state (every fetch check includes it) and records
    /// the task's peak, including the encoder's own transients.
    fn charge(&self, ctx: &mut Ctx<'_>) -> Result<()> {
        ctx.state = self
            .encoder
            .held()
            .saturating_add(self.transient)
            .saturating_add(self.manifest);
        let total = ctx.held().saturating_add(self.decoder);
        if total > ctx.limits.max_buffered_bytes {
            return Err(LeafError::limit(format!(
                "the export sink holds {} bytes (holding {total} total), max_buffered_bytes {}",
                ctx.state, ctx.limits.max_buffered_bytes
            )));
        }
        // The task's peak includes the encoder's reservations (closing a part, routing).
        ctx.note_buffered(total);
        ctx.note_buffered(self.encoder.stats().peak_task_bytes);
        Ok(())
    }
}

/// The fused probe scan's sink: hands each filtered batch (projected to the output schema) to a
/// [`RowConsumer`]. What the consumer still holds of earlier batches is charged like task state
/// (every fetch and decode check includes it), and the batch being handed over is charged
/// before it is handed over, so the scan's whole footprint stays within `max_buffered_bytes`.
struct StreamSink<'c> {
    consumer: &'c mut dyn RowConsumer,
    /// Working-column indices of the output, in projection order.
    columns: Vec<usize>,
    schema: SchemaRef,
    /// The batch being handed over.
    transient: u64,
    rows: u64,
    batches: u64,
    /// Views of larger decoded batches copied out before they were handed over.
    compacted: u64,
}

/// A view keeps more than its own rows when its arrays point into buffers over twice its size
/// plus this slack (array headers, padding and allocator rounding stay below it).
const COMPACT_SLACK_BYTES: u64 = 64 << 10;

impl StreamSink<'_> {
    fn charge(&self, ctx: &mut Ctx<'_>, decoder: u64) -> Result<()> {
        ctx.state = self.consumer.held().saturating_add(self.transient);
        let total = ctx.held().saturating_add(decoder);
        if total > ctx.limits.max_buffered_bytes {
            return Err(LeafError::limit(format!(
                "the probe scan holds {} bytes of rows in flight ({total} in total), over \
                 max_buffered_bytes {}",
                ctx.state, ctx.limits.max_buffered_bytes
            )));
        }
        ctx.note_buffered(total);
        Ok(())
    }

    async fn push(&mut self, ctx: &mut Ctx<'_>, work: RecordBatch, decoder: u64) -> Result<()> {
        // Checked for every decoded range, rows or not, so a selective filter cannot keep a
        // stopped scan reading.
        if self.consumer.stopped() {
            return Err(LeafError::internal(
                "the probe scan's consumer stopped (its join failed)",
            ));
        }
        if work.num_rows() == 0 {
            return Ok(());
        }
        let rows = RecordBatch::try_new_with_options(
            self.schema.clone(),
            self.columns
                .iter()
                .map(|c| work.column(*c).clone())
                .collect(),
            &RecordBatchOptions::new().with_row_count(Some(work.num_rows())),
        )?;
        drop(work);
        // A batch the consumer keeps also keeps whatever buffers its arrays point into. A
        // zero-copy view of a larger decoded batch (a range of it, or rows a filter kept whole)
        // would pin that whole parent while only its own rows are charged, so such a view is
        // compacted first: the copy is reserved next to the view (and the decoder's buffers and
        // what the consumer holds) before it is made, and only the compact batch is handed over.
        // Every batch handed over is charged at its retained Arrow memory.
        let own = slice_cost(&rows);
        let retained = rows.get_array_memory_size() as u64;
        let rows = if retained > own.saturating_mul(2).saturating_add(COMPACT_SLACK_BYTES) {
            self.transient = retained.saturating_add(own);
            self.charge(ctx, decoder)?;
            self.compacted += 1;
            crate::export::probe::compact(&rows)?
        } else {
            rows
        };
        // The batch is reserved, next to the decoder's buffers and what the consumer still
        // holds, before it is handed over.
        self.transient = (rows.get_array_memory_size() as u64).max(slice_cost(&rows));
        self.charge(ctx, decoder)?;
        self.rows += rows.num_rows() as u64;
        self.batches += 1;
        self.consumer.push(rows).await?;
        // The consumer accounts for it from here on (`held`).
        self.transient = 0;
        self.charge(ctx, 0)?;
        ctx.deadline.check(ctx.clock)
    }
}

/// Runs a validated row scan as a **fused probe scan**: the same file pipeline and admissions as
/// an export ([`run_export`]: footer, deletion vector, decode, logical reconstruction, residual
/// filter), with every filtered batch handed to `consumer` instead of an encoder. Returns the
/// output schema, the rows and the batches handed over.
pub(crate) async fn run_stream(
    task: &ScanTaskV2,
    consumer: &mut dyn RowConsumer,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    deadline: Deadline,
    metrics: &mut LeafMetricsV1,
) -> Result<(SchemaRef, u64, u64)> {
    check_partition_literals(&task.files, task.limits.max_buffered_bytes)?;
    let plan = plan::compile(task, Semantics::V2)?;
    let (columns, schema) = match &plan.output {
        Output::Rows { columns, schema } => (columns.clone(), schema.clone()),
        Output::Aggregate(_) => {
            return Err(LeafError::invalid(
                "a probe scan reads rows, not partial aggregates",
            ))
        }
    };
    let mut ctx = Ctx {
        io,
        clock,
        deadline,
        limits: &task.limits,
        metrics,
        retained: 0,
        state: 0,
    };
    ctx.deadline.check(clock)?;
    let mut out = Sink::Stream(Box::new(StreamSink {
        consumer,
        columns,
        schema: schema.clone(),
        transient: 0,
        rows: 0,
        batches: 0,
        compacted: 0,
    }));
    for (file, fp) in task.files.iter().zip(&plan.files) {
        scan_file(&mut ctx, &plan, file, fp, &mut out).await?;
    }
    ctx.deadline.check(clock)?;
    match out {
        Sink::Stream(s) => Ok((schema, s.rows, s.batches)),
        _ => Err(LeafError::internal("a probe scan lost its sink")),
    }
}

/// Runs a validated version 3 export scan: the same file pipeline as [`run`], with the bounded
/// export sink after the residual filter. Checks the output schema against the sink's
/// fingerprint before any I/O.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_export(
    task: &ScanTaskV2,
    sink: &SinkSpecV3,
    writer: &mut dyn PartWriter,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    deadline: Deadline,
    options: ExportOptions,
    part_key_bytes: u64,
    metrics: &mut LeafMetricsV1,
    export: &mut ExportMetrics,
) -> Result<()> {
    let plan = plan::compile(task, Semantics::V2)?;
    let (columns, schema) = match &plan.output {
        Output::Rows { columns, schema } => (columns.clone(), schema.clone()),
        Output::Aggregate(_) => {
            return Err(LeafError::invalid(
                "a Parquet export writes rows, not partial aggregates",
            ))
        }
    };
    // A row exchange's fingerprint is its spec's (fields, keys and routing); an export's is
    // its output schema's.
    let format = if matches!(
        sink.output,
        OutputKindV3::RowExchange | OutputKindV3::BroadcastExchange
    ) {
        PartFormat::RowExchange(crate::export::sink_row_exchange_spec(task, sink)?)
    } else {
        PartFormat::Parquet
    };
    let fingerprint = match &format {
        PartFormat::RowExchange(spec) => spec.fingerprint(),
        // A scan never writes a sorted run (the contract refuses the sink; built above only
        // for row exchanges and exports).
        PartFormat::SortedRun(spec) => spec.fingerprint(),
        PartFormat::Parquet => schema_fingerprint(schema.fields(), &moved_columns(sink))?,
    };
    if fingerprint != sink.schema_fingerprint {
        return Err(LeafError::invalid(format!(
            "the scan's output schema has fingerprint {fingerprint}, the sink expects {}",
            sink.schema_fingerprint
        )));
    }
    let budget = (task.limits.max_buffered_bytes / 2)
        .min(options.max_sink_bytes.unwrap_or(u64::MAX))
        .max(2);
    let limits = EncoderLimits {
        task_limit: task.limits.max_buffered_bytes,
        budget,
        part_target: sink.part_target_bytes.min(budget),
        max_part_bytes: EncoderLimits::part_ceiling(sink.part_target_bytes, sink.limits.max_bytes),
        max_open_partitions: usize::try_from(sink.limits.max_open_partitions).unwrap_or(usize::MAX),
        max_parts: sink.limits.max_parts,
        max_bytes: sink.limits.max_bytes,
    };
    let encoder = Encoder::with_format(
        &schema,
        &sink.partitioning,
        &sink.schema_fingerprint,
        limits,
        format,
    )?;
    export.sink_budget = limits.budget;
    export.part_target = encoder.part_target();
    export.max_part_bytes = encoder.max_part_bytes();
    let mut ctx = Ctx {
        io,
        clock,
        deadline,
        limits: &task.limits,
        metrics,
        retained: 0,
        state: 0,
    };
    ctx.deadline.check(clock)?;
    let mut out = Sink::Export(Box::new(ExportSink {
        encoder,
        columns,
        schema,
        writer,
        upload_copies: options.upload_copies,
        transient: 0,
        decoder: 0,
        parts: 0,
        decode_flushes: 0,
        rows: 0,
        bytes: 0,
        manifest: 0,
        part_key_bytes,
    }));
    let result = async {
        for (file, fp) in task.files.iter().zip(&plan.files) {
            scan_file(&mut ctx, &plan, file, fp, &mut out).await?;
        }
        ctx.deadline.check(clock)?;
        if let Sink::Export(e) = &mut out {
            e.finish(&mut ctx).await?;
            e.reserve_commit(&mut ctx)?;
        }
        Ok(())
    }
    .await;
    if let Sink::Export(e) = &out {
        export.parts = e.parts;
        export.decode_flushes = e.decode_flushes;
        export.rows = e.rows;
        export.bytes = e.bytes;
        export.encoder = e.encoder.stats();
    }
    result
}

/// Runs a validated version 3 aggregate-state exchange scan: the version 2 partial aggregation
/// ([`run`]: the same pipeline, caps and `axon-key-hash-v1` routing as `execute_task_v2`), then
/// the bounded state sink writes each partition's groups as `axon-agg-state-v1` parts, lowest
/// partition first. Checks the aggregate-state fingerprint against the sink's before any I/O.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_agg_exchange(
    task: &ScanTaskV2,
    sink: &SinkSpecV3,
    writer: &mut dyn PartWriter,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    deadline: Deadline,
    options: ExportOptions,
    part_key_bytes: u64,
    metrics: &mut LeafMetricsV1,
    export: &mut ExportMetrics,
) -> Result<()> {
    use axon_scan_task::v3::PartitionSchemeV3;
    let spec = crate::export::agg_state::agg_state_spec(task)?;
    let fingerprint = spec.fingerprint();
    if fingerprint != sink.schema_fingerprint {
        return Err(LeafError::invalid(format!(
            "the scan's aggregate-state fingerprint is {fingerprint}, the sink expects {}",
            sink.schema_fingerprint
        )));
    }
    let num_partitions =
        match (&sink.partitioning.scheme, task.output_partitioning) {
            (PartitionSchemeV3::Single, None) => 1,
            (PartitionSchemeV3::Hash { num_partitions, .. }, Some(p))
                if p.num_partitions == *num_partitions =>
            {
                *num_partitions
            }
            _ => return Err(LeafError::invalid(
                "an aggregate-state sink is single (unpartitioned) or the scan's hash partitioning",
            )),
        };
    let mut state = crate::export::agg_state::StateSink::new(
        writer,
        clock,
        deadline,
        spec,
        num_partitions,
        task.limits.max_buffered_bytes,
        sink,
        options,
        part_key_bytes,
    )?;
    export.sink_budget = (task.limits.max_buffered_bytes / 2)
        .min(options.max_sink_bytes.unwrap_or(u64::MAX))
        .max(2);
    export.part_target = state.part_target();
    export.max_part_bytes = state.max_part_bytes();
    let (payload, held) = run_held(task, Semantics::V2, io, clock, deadline, metrics, true).await?;
    let partitions = match payload {
        LeafPayloadV2::PartitionedAggregates { partitions, .. } => partitions,
        LeafPayloadV2::PartialAggregates { groups } if groups.is_empty() => Vec::new(),
        LeafPayloadV2::PartialAggregates { groups } => vec![PartitionV2 {
            partition: 0,
            groups,
        }],
        LeafPayloadV2::ArrowIpc { .. } => {
            return Err(LeafError::internal("an aggregate scan produced rows"))
        }
    };
    // The payload holds the aggregation state until each partition is encoded and dropped.
    state.set_outside(held);
    let mut result = Ok(());
    for p in partitions {
        result = state.write_partition(p.partition, p.groups).await;
        if result.is_err() {
            break;
        }
    }
    if result.is_ok() {
        result = state.reserve_commit();
    }
    let stats = state.stats();
    export.parts = stats.parts;
    export.rows = stats.groups;
    export.bytes = stats.bytes;
    export.encoder.peak_held_bytes = stats.peak_held_bytes;
    export.encoder.max_part_bytes = stats.max_part_bytes;
    export.encoder.peak_task_bytes = stats.peak_task_bytes;
    metrics.peak_buffered_bytes = metrics.peak_buffered_bytes.max(stats.peak_task_bytes);
    result?;
    deadline.check(clock)
}

/// Routes each group to `partition_of(keys, n)`: non-empty partitions in ascending order, each
/// keeping the groups' first-seen order (so a retried task reproduces the same payload).
/// `check` runs before every 1024 groups.
fn route(
    groups: Vec<GroupStateV2>,
    n: u32,
    check: &mut dyn FnMut() -> Result<()>,
) -> Result<Vec<PartitionV2>> {
    let mut partitions: std::collections::BTreeMap<u32, Vec<GroupStateV2>> = Default::default();
    for (i, group) in groups.into_iter().enumerate() {
        if i % 1024 == 0 {
            check()?;
        }
        partitions
            .entry(partition_of(&group.keys, n))
            .or_default()
            .push(group);
    }
    Ok(partitions
        .into_iter()
        .map(|(partition, groups)| PartitionV2 { partition, groups })
        .collect())
}
