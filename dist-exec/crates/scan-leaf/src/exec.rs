//! `execute_task`: footer, deletion vectors, row-group decode, logical reconstruction, residual
//! filter and partial aggregation / Arrow IPC output.
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use arrow_select::filter::filter as filter_array;
use axon_scan_task::{
    FileTaskV1, LeafErrorV1, LeafMetricsV1, LeafPayloadV1, LeafResultV1, ScanTaskV1, TaskLimitsV1,
    CONTRACT_VERSION,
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

use crate::agg::Aggregator;
use crate::clock::{Clock, Deadline};
use crate::dv::{self, DvSource, VERSION_BYTE_COALESCE};
use crate::error::{LeafError, Result};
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

/// Executes one scan task. Never panics on bad input: every failure becomes a typed
/// `LeafErrorV1`, and metrics reflect the work done up to that point.
///
/// The task is validated and compiled before any I/O (`InvalidTask` / `UnsupportedFeature`).
/// `deadline_ms` is a budget from the first `clock` reading.
pub async fn execute_task(
    task: &ScanTaskV1,
    io: &dyn RangeReader,
    clock: &dyn Clock,
) -> LeafResultV1 {
    let mut metrics = LeafMetricsV1 {
        rows_read: 0,
        rows_after_dv: 0,
        rows_after_filter: 0,
        bytes_fetched: 0,
        row_groups_read: 0,
        peak_buffered_bytes: 0,
    };
    let outcome = run(task, io, clock, &mut metrics)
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
    if result.outcome.is_ok() {
        if let Err(e) = result.validate() {
            result.outcome =
                Err(LeafError::internal(format!("produced an invalid result: {e}")).into());
        }
    }
    result
}

struct Ctx<'a> {
    io: &'a dyn RangeReader,
    clock: &'a dyn Clock,
    deadline: Deadline,
    limits: &'a TaskLimitsV1,
    metrics: &'a mut LeafMetricsV1,
}

impl Ctx<'_> {
    fn note_buffered(&mut self, bytes: u64) {
        self.metrics.peak_buffered_bytes = self.metrics.peak_buffered_bytes.max(bytes);
    }

    /// Fetches `ranges` of `location` with coalesced, bounded-concurrency range reads and returns
    /// one buffer per requested range. `held` is what is already buffered; the fetch is refused
    /// up front if `held` plus the bytes it would read exceed `max_buffered_bytes`.
    async fn fetch(
        &mut self,
        location: &str,
        ranges: &[Range<u64>],
        held: u64,
    ) -> Result<Vec<Bytes>> {
        self.deadline.check(self.clock)?;
        let merged = coalesce(ranges, COALESCE_MAX_GAP, COALESCE_MAX_LEN);
        let incoming: u64 = merged.iter().map(|r| r.end - r.start).sum();
        let max = self.limits.max_buffered_bytes;
        if held.saturating_add(incoming) > max {
            return Err(LeafError::limit(format!(
                "buffering {} more bytes (holding {held}) would exceed max_buffered_bytes {max}",
                incoming
            )));
        }
        let io = self.io;
        let fetched: Vec<Bytes> =
            futures::stream::iter(merged.iter().cloned().map(|r| io.get_range(location, r)))
                .buffered(FETCH_CONCURRENCY)
                .try_collect()
                .await?;
        for (r, b) in merged.iter().zip(&fetched) {
            if b.len() as u64 != r.end - r.start {
                return Err(LeafError::io(format!(
                    "range read of {location} {r:?} returned {} bytes",
                    b.len()
                )));
            }
        }
        self.metrics.bytes_fetched = self.metrics.bytes_fetched.saturating_add(incoming);
        ranges
            .iter()
            .map(|r| {
                if r.start >= r.end {
                    return Ok(Bytes::new());
                }
                let i = merged
                    .iter()
                    .position(|m| m.start <= r.start && r.end <= m.end)
                    .ok_or_else(|| LeafError::internal("coalesced range missing"))?;
                let m = &merged[i];
                Ok(fetched[i].slice((r.start - m.start) as usize..(r.end - m.start) as usize))
            })
            .collect()
    }
}

async fn run(
    task: &ScanTaskV1,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    metrics: &mut LeafMetricsV1,
) -> Result<LeafPayloadV1> {
    let plan = plan::compile(task)?;
    let mut ctx = Ctx {
        io,
        clock,
        deadline: Deadline::start(clock, task.limits.deadline_ms),
        limits: &task.limits,
        metrics,
    };
    let mut sink = match &plan.output {
        Output::Aggregate(a) => Sink::Agg(Aggregator::new(a.clone(), task.limits.max_groups)?),
        Output::Rows { columns, schema } => Sink::Rows(IpcSink::new(
            columns.clone(),
            schema.clone(),
            task.limits.max_output_bytes,
        )?),
    };
    for (file, fp) in task.files.iter().zip(&plan.files) {
        scan_file(&mut ctx, &plan, file, fp, &mut sink).await?;
    }
    ctx.deadline.check(clock)?;
    sink.finish(task.limits.max_output_bytes)
}

async fn read_metadata(ctx: &mut Ctx<'_>, location: &str, size: u64) -> Result<ParquetMetaData> {
    let mut decoder =
        ParquetMetaDataPushDecoder::try_new(size)?.with_page_index_policy(PageIndexPolicy::Skip);
    // Speculatively read the footer tail, but never more than the buffering budget allows.
    let suffix = size
        .min(FOOTER_PREFETCH)
        .min(ctx.limits.max_buffered_bytes.max(8));
    let first = size - suffix..size;
    let mut held = suffix;
    let data = ctx.fetch(location, std::slice::from_ref(&first), 0).await?;
    decoder.push_ranges(vec![first], data)?;
    ctx.note_buffered(held);
    loop {
        match decoder.try_decode()? {
            DecodeResult::NeedsData(ranges) => {
                let data = ctx.fetch(location, &ranges, held).await?;
                held += ranges.iter().map(|r| r.end - r.start).sum::<u64>();
                decoder.push_ranges(ranges, data)?;
                ctx.note_buffered(held);
            }
            DecodeResult::Data(metadata) => return Ok(metadata),
            DecodeResult::Finished => {
                return Err(LeafError::corrupt(format!("{location}: no parquet footer")))
            }
        }
    }
}

async fn load_dv(ctx: &mut Ctx<'_>, src: &DvSource) -> Result<RoaringTreemap> {
    match src {
        DvSource::Inline(bytes) => dv::decode_bitmap(bytes),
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
                let mut parts = ctx.fetch(location, &[0..1, *start..end], 0).await?;
                let stored = parts.pop().expect("two ranges");
                (parts[0][0], stored)
            };
            if version != 1 {
                return Err(LeafError::corrupt(format!(
                    "{location}: unsupported deletion vector file version {version}"
                )));
            }
            dv::decode_stored(&stored, *size)
        }
    }
}

/// Row-group start offsets of the file, checked against the task.
fn check_row_groups(file: &FileTaskV1, metadata: &ParquetMetaData) -> Result<u64> {
    let mut starts = Vec::with_capacity(metadata.num_row_groups());
    let mut total = 0u64;
    for rg in metadata.row_groups() {
        starts.push(total);
        let rows = u64::try_from(rg.num_rows())
            .map_err(|_| LeafError::corrupt("negative row group row count"))?;
        total = total
            .checked_add(rows)
            .ok_or_else(|| LeafError::corrupt("row count overflow"))?;
    }
    if let Some(n) = file.num_records {
        if n != total {
            return Err(LeafError::corrupt(format!(
                "{}: numRecords {n} but the file holds {total} rows",
                file.path
            )));
        }
    }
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

async fn scan_file(
    ctx: &mut Ctx<'_>,
    plan: &Plan,
    file: &FileTaskV1,
    fp: &FilePlan,
    sink: &mut Sink,
) -> Result<()> {
    let dv = match &fp.dv {
        Some(src) => Some(load_dv(ctx, src).await?),
        None => None,
    };
    let metadata = Arc::new(read_metadata(ctx, &fp.location, file.size).await?);
    let total_rows = check_row_groups(file, &metadata)?;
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
    let mut wanted: Vec<(usize, Option<usize>)> = Vec::new(); // (physical idx, arrow root)
    let mut roots_needed = Vec::new();
    for pi in &fp.physical {
        let pf = plan.physical.field_at_index(*pi).expect("physical index");
        if pf.get_metadata_column_spec() == Some(MetadataColumnSpec::RowIndex) {
            wanted.push((*pi, None));
            continue;
        }
        let root = find_field(&file_fields, pf, &plan.mode);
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
    let mut deleted_in_file = 0u64;
    for rg in &file.row_groups {
        let mut decoder = ParquetPushDecoderBuilder::new_with_metadata(reader_md.clone())
            .with_projection(mask.clone())
            .with_row_groups(vec![rg.index as usize])
            .with_batch_size(BATCH_ROWS)
            .build()?;
        let mut offset = 0u64;
        let mut deleted = 0u64;
        loop {
            ctx.deadline.check(ctx.clock)?;
            match decoder.try_decode()? {
                DecodeResult::NeedsData(ranges) => {
                    let held = decoder.buffered_bytes();
                    let data = ctx.fetch(&fp.location, &ranges, held).await?;
                    decoder.push_ranges(ranges, data)?;
                    let buffered = decoder.buffered_bytes();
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
                    deleted +=
                        process_batch(ctx, plan, fp, &layout, batch, start, dv.as_ref(), sink)?;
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
/// number of rows the DV removed.
#[allow(clippy::too_many_arguments)]
fn process_batch(
    ctx: &mut Ctx<'_>,
    plan: &Plan,
    fp: &FilePlan,
    layout: &[(usize, Root)],
    batch: RecordBatch,
    start: u64,
    dv: Option<&RoaringTreemap>,
    sink: &mut Sink,
) -> Result<u64> {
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
    sink.push(&work)?;
    ctx.deadline.check(ctx.clock)?;
    Ok(deleted)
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

enum Sink {
    Agg(Aggregator),
    Rows(IpcSink),
}

struct IpcSink {
    writer: StreamWriter<Vec<u8>>,
    columns: Vec<usize>,
    schema: SchemaRef,
    max: u64,
}

/// Length of the standard padded base64 encoding of `n` bytes.
fn base64_len(n: u64) -> u64 {
    n.div_ceil(3) * 4
}

impl IpcSink {
    fn new(columns: Vec<usize>, schema: SchemaRef, max: u64) -> Result<Self> {
        let writer = StreamWriter::try_new(Vec::new(), &schema)?;
        let sink = Self {
            writer,
            columns,
            schema,
            max,
        };
        sink.check()?;
        Ok(sink)
    }

    fn check(&self) -> Result<()> {
        let encoded = base64_len(self.writer.get_ref().len() as u64);
        if encoded > self.max {
            return Err(LeafError::limit(format!(
                "Arrow IPC output reached {encoded} base64 bytes, max_output_bytes {}",
                self.max
            )));
        }
        Ok(())
    }
}

impl Sink {
    fn push(&mut self, work: &RecordBatch) -> Result<()> {
        match self {
            Sink::Agg(agg) => agg.update(work.columns(), work.num_rows()),
            Sink::Rows(s) => {
                if work.num_rows() == 0 {
                    return Ok(());
                }
                let out = RecordBatch::try_new_with_options(
                    s.schema.clone(),
                    s.columns.iter().map(|c| work.column(*c).clone()).collect(),
                    &RecordBatchOptions::new().with_row_count(Some(work.num_rows())),
                )?;
                s.writer.write(&out)?;
                s.check()
            }
        }
    }

    fn finish(self, max_output_bytes: u64) -> Result<LeafPayloadV1> {
        let payload = match self {
            Sink::Agg(agg) => LeafPayloadV1::PartialAggregates {
                groups: agg.finish(),
            },
            Sink::Rows(mut s) => {
                s.writer.finish()?;
                s.check()?;
                let bytes = s.writer.into_inner()?;
                LeafPayloadV1::ArrowIpc {
                    base64: base64::engine::general_purpose::STANDARD.encode(bytes),
                }
            }
        };
        if let LeafPayloadV1::PartialAggregates { .. } = &payload {
            let size = serde_json::to_vec(&payload)
                .map_err(|e| LeafError::internal(format!("serialize payload: {e}")))?
                .len() as u64;
            if size > max_output_bytes {
                return Err(LeafError::limit(format!(
                    "partial aggregates serialize to {size} bytes, max_output_bytes {max_output_bytes}"
                )));
            }
        }
        Ok(payload)
    }
}
