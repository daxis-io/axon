//! The bounded Parquet encoder of the version 3 export sink.
//!
//! It receives the scan's filtered logical rows (after deletion vectors, logical reconstruction
//! and the residual filter), routes them by the sink's partitioning and encodes each output
//! partition with its own `ArrowWriter` into memory.
//!
//! **Budgets.** Every allocation is checked **before** it is made against the task's whole
//! buffer limit (`max_buffered_bytes`): the caller passes what the task holds outside the
//! encoder (`outside`: the decoder's buffers, the retained deletion vector, the batch being
//! encoded, routed pieces not yet written and the manifest page being built), and the encoder adds
//! what it holds and what it is about to allocate. A check that fails is `LimitExceeded`, raised
//! before the allocation. Within that, the open writers (and the column-partition index) share
//! half of the sink budget: before a slice is encoded the largest writer closes early while the
//! slice would overflow that half, and the least recently written writer closes when a new
//! partition would exceed `max_open_partitions`. Closing copies a writer's pages into one output
//! buffer, so a close needs up to the part's size again; the other half of the sink budget is for
//! that. A closed writer becomes a [`ReadyPart`] that the caller writes before more rows are
//! encoded, so at most one finished part is held at a time.
//!
//! **Part size.** `part_target_bytes` is advisory: a writer closes once it holds at least the
//! (budget-capped) target. The hard per-part ceiling is [`EncoderLimits::max_part_bytes`]
//! (`min(2 × part_target_bytes, max_bytes, 256 MiB)`): a writer that a slice would take past it
//! closes first, slices are at most half of it, and every encoded part is checked against it
//! before it is written; a part that still exceeds it (a single row plus the footer) is
//! `LimitExceeded`.
//!
//! **Rows.** A part file always records its rows: when no output column remains in the file
//! (every projected column is a column partition, or nothing is projected) the file holds one
//! all-null placeholder column, [`ROW_PLACEHOLDER`], so the Parquet footer's row count is the
//! manifest's.
//!
//! Held bytes per open writer are `memory_size()` (buffered pages and encoder state) plus the
//! capacity of its output buffer. A part is one standalone Parquet file (one row group, plain
//! encoding, 64 KiB Snappy pages, the Arrow schema and the export schema metadata embedded), with
//! no Delta transaction and no global order.
//!
//! **Row exchange parts.** With [`PartFormat::RowExchange`] a part is instead one
//! `axon-row-exchange-v1` Arrow IPC stream (no compression, no dictionaries, no field metadata;
//! the part header in the schema metadata). Each piece is encoded when it is written, into
//! fixed-capacity chunks ([`CHUNK_BYTES`]) that never reallocate, so an open writer holds the
//! chunks' capacity (its encoded bytes plus at most one chunk of slack), reserved before the
//! piece is encoded as an upper bound of its IPC encoding. Closing writes the end-of-stream
//! marker and copies the chunks into one buffer of the part's exact size, the same close
//! transient as a Parquet part. Routing, budgets, the part target and the hard ceiling are the
//! Parquet path's. Encoding is deterministic: the same rows in the same order give the same
//! bytes (a retried task rewrites identical parts).
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use arrow_array::{ArrayRef, NullArray, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use axon_scan_task::key_hash::encode_key;
use axon_scan_task::v3::{
    partition_values_json_len, PartitionSchemeV3, PartitioningSpecV3, RowExchangeHeaderV1,
    RowExchangeSpecV3, SortedRunHeaderV1, SortedRunSpecV3, MAX_PARTITION_VALUES_BYTES_V3,
    ROW_EXCHANGE_HEADER_KEY, SORTED_RUN_HEADER_KEY,
};
use axon_scan_task::ScalarV1;
use bytes::Bytes;
use parquet::arrow::{encode_arrow_schema, ArrowWriter};
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

use crate::agg::KeyReader;
use crate::error::{LeafError, Result};

/// Part metadata key: the sink's schema fingerprint.
pub const META_SCHEMA_FINGERPRINT: &str = "axon.schema_fingerprint";
/// Part metadata key: the full output schema (Arrow IPC, base64, as `ARROW:schema`).
pub const META_OUTPUT_SCHEMA: &str = "axon.output_schema";
/// Part metadata key: the partition columns moved out of the part file (a JSON string array).
pub const META_PARTITION_COLUMNS: &str = "axon.partition_columns";
/// The all-null column a part file holds when no output column remains in it, so the file
/// still records its rows.
pub const ROW_PLACEHOLDER: &str = "_axon_rows";

/// Charged per distinct column-partition value tuple the encoder indexes (plus its encoding).
pub const PARTITION_INDEX_BYTES: u64 = 64;
/// The largest part any reader accepts (the commit protocol's default part read budget).
pub const MAX_PART_BYTES_CEILING: u64 = 256 << 20;
/// A slice of rows is at most this fraction of the sink budget (by Arrow memory).
const SLICE_FRACTION: u64 = 16;
/// Uncompressed page buffers are flushed (compressed) at this size, so each column of an open
/// writer holds at most one small uncompressed page.
pub const DATA_PAGE_BYTES: usize = 64 * 1024;

/// The chunk size of a row exchange writer's output (see [`Chunks`]).
pub const CHUNK_BYTES: usize = 16 << 10;
/// The end-of-stream marker of an Arrow IPC stream (continuation, zero length).
pub const IPC_EOS: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

/// How a part is encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartFormat {
    /// Standalone Parquet files (exports, reducer and join output).
    Parquet,
    /// `axon-row-exchange-v1` Arrow IPC streams of this exchange (its partitioning is the sink's).
    RowExchange(RowExchangeSpecV3),
    /// `axon-sorted-run-v1` Arrow IPC streams of this run (single partitioning): the row
    /// exchange's framing with the run's order declared in the header. Rows are encoded in the
    /// order they are written, so part sequence follows the run's order.
    SortedRun(SortedRunSpecV3),
}

/// An upper bound of the Arrow IPC encoding of `piece` as one record batch message: its Arrow
/// memory, every buffer's alignment padding (64 bytes, up to three buffers a column), and the
/// message header (16 bytes per field node and buffer, plus framing).
pub fn ipc_batch_bound(piece: &RecordBatch) -> u64 {
    let columns = piece.num_columns() as u64;
    slice_cost(piece)
        .saturating_add(columns.saturating_mul(3 * 64 + 4 * 16))
        .saturating_add(1024)
}

/// The canonical physical form of `batch` for a row exchange part: every array rebuilt with
/// fresh buffers, so a value under a NULL is zeroed (fixed width) or empty (variable width),
/// bitmaps carry no bits beyond the length, and a validity bitmap exists exactly when a value
/// is NULL. Equal visible rows then encode to equal bytes, and a decoder can refuse any other
/// physical form. Allocates a copy of the batch (callers reserve it).
pub fn canonical_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(canonical_array)
        .collect::<Result<_>>()?;
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

fn canonical_array(array: &ArrayRef) -> Result<ArrayRef> {
    let data = array.to_data();
    let len = data.len();
    let nulls = data.null_count() > 0;
    let mut out = arrow_data::transform::MutableArrayData::new(vec![&data], nulls, len);
    let overflow = |e: arrow_schema::ArrowError| LeafError::limit(format!("canonical copy: {e}"));
    if nulls {
        // Valid runs are copied; NULL runs are appended as canonical nulls.
        let mut start = 0;
        while start < len {
            let valid = data.is_valid(start);
            let mut end = start + 1;
            while end < len && data.is_valid(end) == valid {
                end += 1;
            }
            if valid {
                out.try_extend(0, start, end).map_err(overflow)?;
            } else {
                out.try_extend_nulls(end - start).map_err(overflow)?;
            }
            start = end;
        }
    } else {
        out.try_extend(0, 0, len).map_err(overflow)?;
    }
    Ok(arrow_array::make_array(out.freeze()))
}

/// An `io::Write` sink of fixed-capacity chunks: a write fills the current chunk, then starts a
/// new one of `max(rest, CHUNK_BYTES)`. Nothing is ever reallocated, so the held bytes are the
/// chunks' capacities: the written bytes plus at most one chunk's unused tail.
#[derive(Debug, Default)]
pub(crate) struct Chunks {
    chunks: Vec<Vec<u8>>,
    len: u64,
    capacity: u64,
}

impl Chunks {
    fn into_bytes(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(usize::try_from(self.len).unwrap_or(usize::MAX));
        for chunk in &self.chunks {
            out.extend_from_slice(chunk);
        }
        out
    }
}

impl std::io::Write for Chunks {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut rest = buf;
        if let Some(last) = self.chunks.last_mut() {
            let room = last.capacity() - last.len();
            let head = room.min(rest.len());
            last.extend_from_slice(&rest[..head]);
            rest = &rest[head..];
        }
        if !rest.is_empty() {
            let capacity = rest.len().max(CHUNK_BYTES);
            let mut chunk = Vec::with_capacity(capacity);
            chunk.extend_from_slice(rest);
            self.capacity = self.capacity.saturating_add(chunk.capacity() as u64);
            self.chunks.push(chunk);
        }
        self.len = self.len.saturating_add(buf.len() as u64);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The limits one encoder runs under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncoderLimits {
    /// The task's whole buffer limit (`max_buffered_bytes`): what the encoder holds plus what
    /// the caller reports as held outside it may never exceed this.
    pub task_limit: u64,
    /// The sink's byte budget: open writers and the partition index share half of it, and the
    /// other half covers closing one part.
    pub budget: u64,
    /// Advisory: close a writer once it holds at least this many bytes (capped at half the
    /// budget).
    pub part_target: u64,
    /// Hard: no encoded part may exceed this.
    pub max_part_bytes: u64,
    pub max_open_partitions: usize,
    pub max_parts: u64,
    pub max_bytes: u64,
}

impl EncoderLimits {
    /// The hard per-part ceiling for a sink's advisory target and byte cap:
    /// `min(2 × part_target_bytes, max_bytes, MAX_PART_BYTES_CEILING)`.
    pub fn part_ceiling(part_target_bytes: u64, max_bytes: u64) -> u64 {
        part_target_bytes
            .saturating_mul(2)
            .min(max_bytes)
            .min(MAX_PART_BYTES_CEILING)
    }
}

/// Charged for every array a partition group's `take` builds, beyond its rows' bytes: the
/// array's own structures and each buffer's 64-byte allocation granule.
pub const TAKE_ARRAY_BYTES: u64 = 512;
/// Charged per leaf column of every open writer, beyond the memory the writer reports: the
/// column writer's own state (level encoders, page and statistics builders). Measured on
/// parquet 60 at about 4.6 KB a column after a first write, of which `memory_size` reports at
/// most 256 bytes.
pub const WRITER_COLUMN_BYTES: u64 = 4608;

/// A finished part, ready to be written.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadyPart {
    pub partition: u32,
    pub partition_values: Option<Vec<ScalarV1>>,
    pub rows: u64,
    pub bytes: Bytes,
    /// The bytes the part's buffer retains (its capacity, at least `bytes.len()`): what holding
    /// it costs until it is written.
    pub retained: u64,
}

/// What the encoder did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EncoderStats {
    /// The most bytes the encoder held at once: open writers, the partition index, routed
    /// pieces and the part being closed.
    pub peak_held_bytes: u64,
    /// The largest part.
    pub max_part_bytes: u64,
    /// Parts closed early because the shared budget was full.
    pub budget_flushes: u64,
    /// Parts closed early because `max_open_partitions` writers were open.
    pub open_partition_flushes: u64,
    /// Parts closed early because a slice would take them past the hard part ceiling.
    pub ceiling_flushes: u64,
    /// The most writers open at once.
    pub peak_open_partitions: u64,
    /// Oversized multi-row parts re-encoded as smaller parts.
    pub split_parts: u64,
    /// The most the whole task held at a reservation that passed: bytes outside the encoder,
    /// the encoder's and the allocation being reserved. Never above `max_buffered_bytes`.
    pub peak_task_bytes: u64,
}

/// Checks a partitioning against the output schema it routes: every key column is projected
/// and has a key type, and column-partition keys round-trip exactly (no floats). The encoder
/// runs this before any row; the coordinator runs it at planning, also for an export whose
/// input is empty, so an invalid spec fails the same way whatever the input.
pub fn check_partitioning(output: &SchemaRef, partitioning: &PartitioningSpecV3) -> Result<()> {
    let columns = match &partitioning.scheme {
        PartitionSchemeV3::Single => return Ok(()),
        PartitionSchemeV3::Hash { columns, .. } | PartitionSchemeV3::Columns { columns } => columns,
    };
    let probe = columns
        .iter()
        .map(|name| {
            output
                .field_with_name(name)
                .map(|f| arrow_array::new_empty_array(f.data_type()))
                .map_err(|_| {
                    LeafError::invalid(format!("partition column {name} is not projected"))
                })
        })
        .collect::<Result<Vec<ArrayRef>>>()?;
    let keys = KeyReader::new(&probe)?;
    if matches!(partitioning.scheme, PartitionSchemeV3::Columns { .. }) && keys.has_float() {
        return Err(LeafError::unsupported(
            "column partitioning by a float column (its values do not round-trip as partition \
             keys)",
        ));
    }
    Ok(())
}

enum Router {
    Single,
    Hash {
        columns: Vec<usize>,
        partitions: u32,
    },
    Columns {
        columns: Vec<usize>,
        ordinals: HashMap<Vec<u8>, u32>,
        values: Vec<Vec<ScalarV1>>,
    },
}

enum PartEncoder {
    Parquet(Box<ArrowWriter<Vec<u8>>>),
    Ipc(Box<StreamWriter<Chunks>>),
}

struct Open {
    partition: u32,
    writer: PartEncoder,
    rows: u64,
    /// What the writer holds: its data (`data`) and its column writers' fixed state.
    held: u64,
    /// The writer's reported memory and buffer capacity: about the part's size so far.
    data: u64,
    /// The column writers' state `memory_size` does not report ([`WRITER_COLUMN_BYTES`] a
    /// leaf column); zero for a row exchange writer, whose chunks are all it holds.
    overhead: u64,
    /// The Arrow bytes of the rows written (what decoding the part back takes).
    input: u64,
    /// Write sequence of the last write, for picking a writer to close.
    touched: u64,
}

impl Open {
    /// Updates `data` and `held`; returns `data`.
    fn measure(&mut self) -> u64 {
        self.data = match &self.writer {
            PartEncoder::Parquet(w) => (w.memory_size() + w.inner().capacity()) as u64,
            PartEncoder::Ipc(w) => w.get_ref().capacity,
        };
        self.held = self.data.saturating_add(self.overhead);
        self.data
    }
}

enum Format {
    Parquet(Box<WriterProperties>),
    /// Each part's header: the exchange's or the run's.
    Ipc(Box<IpcHeader>),
}

enum IpcHeader {
    Rows(RowExchangeSpecV3),
    Run(SortedRunSpecV3),
}

pub struct Encoder {
    /// Output schema columns written to part files (indices into the output schema); empty
    /// when the file holds only [`ROW_PLACEHOLDER`].
    file_columns: Vec<usize>,
    file_schema: SchemaRef,
    router: Router,
    format: Format,
    limits: EncoderLimits,
    /// A generous bound on a part's footer: column chunk metadata plus the key-value metadata.
    footer_bytes: u64,
    /// Arrays in a file row (nested children included): what one group's `take` builds.
    file_arrays: u64,
    /// The fixed state of one open writer ([`WRITER_COLUMN_BYTES`] a leaf column), or for a row
    /// exchange writer its first chunk and schema message (a bound).
    writer_bytes: u64,
    open: Vec<Open>,
    /// A footer-dominated part being re-encoded, one child part at a time.
    splitting: Option<Splitting>,
    index_bytes: u64,
    parts: u64,
    bytes: u64,
    writes: u64,
    stats: EncoderStats,
}

impl Encoder {
    /// An encoder for rows of `output` (the scan's projected schema) under `partitioning`.
    /// Column partitioning moves its columns out of the part files (Delta style: their values
    /// travel in the manifest), so `file_schema` is `output` without them (or the row
    /// placeholder when nothing remains).
    pub fn new(
        output: &SchemaRef,
        partitioning: &PartitioningSpecV3,
        schema_fingerprint: &str,
        limits: EncoderLimits,
    ) -> Result<Self> {
        Self::with_format(
            output,
            partitioning,
            schema_fingerprint,
            limits,
            PartFormat::Parquet,
        )
    }

    /// An encoder of `format` parts. A row exchange routes by its spec's hash partitioning
    /// (which must be `partitioning`), and its parts hold every output column with no field
    /// metadata.
    pub fn with_format(
        output: &SchemaRef,
        partitioning: &PartitioningSpecV3,
        schema_fingerprint: &str,
        limits: EncoderLimits,
        format: PartFormat,
    ) -> Result<Self> {
        if let PartFormat::RowExchange(spec) = &format {
            if spec.partitioning() != *partitioning {
                return Err(LeafError::invalid(
                    "a row exchange encoder routes by its spec's hash partitioning",
                ));
            }
            if spec.fingerprint() != schema_fingerprint {
                return Err(LeafError::invalid(
                    "a row exchange encoder writes its spec's schema fingerprint",
                ));
            }
        }
        if let PartFormat::SortedRun(spec) = &format {
            if partitioning.scheme != PartitionSchemeV3::Single {
                return Err(LeafError::invalid(
                    "a sorted run encoder writes a single partition",
                ));
            }
            if spec.fingerprint() != schema_fingerprint {
                return Err(LeafError::invalid(
                    "a sorted run encoder writes its spec's schema fingerprint",
                ));
            }
        }
        let index = |name: &String| {
            output.index_of(name).map_err(|_| {
                LeafError::invalid(format!("partition column {name} is not projected"))
            })
        };
        let (router, moved) = match &partitioning.scheme {
            PartitionSchemeV3::Single => (Router::Single, Vec::new()),
            PartitionSchemeV3::Hash {
                columns,
                num_partitions,
                ..
            } => (
                Router::Hash {
                    columns: columns.iter().map(index).collect::<Result<_>>()?,
                    partitions: *num_partitions,
                },
                Vec::new(),
            ),
            PartitionSchemeV3::Columns { columns } => {
                let idx = columns.iter().map(index).collect::<Result<Vec<_>>>()?;
                (
                    Router::Columns {
                        columns: idx.clone(),
                        ordinals: HashMap::new(),
                        values: Vec::new(),
                    },
                    idx,
                )
            }
        };
        check_partitioning(output, partitioning)?;
        let file_columns: Vec<usize> = (0..output.fields().len())
            .filter(|i| !moved.contains(i))
            .collect();
        let ipc = matches!(
            format,
            PartFormat::RowExchange(_) | PartFormat::SortedRun(_)
        );
        let file_schema = Arc::new(Schema::new(if file_columns.is_empty() {
            vec![Field::new(ROW_PLACEHOLDER, DataType::Null, true)]
        } else {
            file_columns
                .iter()
                .map(|i| {
                    let f = output.field(*i);
                    if ipc {
                        // Exchange parts carry no field metadata (canonical, deterministic).
                        Field::new(f.name(), f.data_type().clone(), f.is_nullable())
                    } else {
                        f.clone()
                    }
                })
                .collect::<Vec<Field>>()
        }));
        let file_arrays = file_schema
            .fields()
            .iter()
            .map(|f| array_count(f.data_type()))
            .sum();
        let leaves: u64 = file_schema
            .fields()
            .iter()
            .map(|f| leaf_count(f.data_type()))
            .sum();
        let mut writer_bytes = leaves.saturating_mul(WRITER_COLUMN_BYTES);
        // One open Parquet writer's state must fit the writers' half of the sink budget: refused
        // before any row is read (a row exchange writer has no column writers).
        if !ipc && writer_bytes > limits.budget / 2 {
            return Err(LeafError::limit(format!(
                "one open writer of {leaves} leaf columns holds about {writer_bytes} bytes of \
                 column-writer state, over the export writers' budget {}",
                limits.budget / 2
            )));
        }
        let partition_columns: Vec<String> = moved
            .iter()
            .map(|i| output.field(*i).name().clone())
            .collect();
        let metadata = vec![
            KeyValue::new(
                META_SCHEMA_FINGERPRINT.into(),
                schema_fingerprint.to_string(),
            ),
            KeyValue::new(META_OUTPUT_SCHEMA.into(), encode_arrow_schema(output)),
            KeyValue::new(
                META_PARTITION_COLUMNS.into(),
                serde_json::to_string(&partition_columns)
                    .map_err(|e| LeafError::internal(format!("partition columns: {e}")))?,
            ),
        ];
        let metadata_bytes: u64 = metadata
            .iter()
            .map(|kv| (kv.key.len() + kv.value.as_ref().map_or(0, String::len)) as u64)
            .sum();
        let footer_bytes = 16 * 1024
            + 1024 * file_schema.flattened_fields().len() as u64
            // The Arrow schema is embedded twice (ARROW:schema and the output schema).
            + 2 * metadata_bytes;
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            // Dictionary encoders hold far more than they emit (measured on parquet 60: 9.9 MB
            // held for 3.2 MB of encoded pages at 100k rows, and a 148 KB floor for three
            // columns); plain pages keep a writer's memory at about its part's size, so the
            // part target and the shared budget bound memory.
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(DATA_PAGE_BYTES)
            // One row group per part: row groups are flushed only when a part closes, so the
            // output buffer is sized once.
            .set_max_row_group_row_count(None)
            .set_max_row_group_bytes(None)
            .set_created_by("axon-scan-leaf export".into())
            .set_key_value_metadata(Some(metadata))
            .build();
        let format = match format {
            PartFormat::Parquet => Format::Parquet(Box::new(props)),
            PartFormat::RowExchange(spec) => {
                // A row exchange writer's first chunk and schema message (header included):
                // `footer_bytes` bounds the schema and its metadata.
                writer_bytes = (CHUNK_BYTES as u64).saturating_add(footer_bytes);
                Format::Ipc(Box::new(IpcHeader::Rows(spec)))
            }
            PartFormat::SortedRun(spec) => {
                writer_bytes = (CHUNK_BYTES as u64).saturating_add(footer_bytes);
                Format::Ipc(Box::new(IpcHeader::Run(spec)))
            }
        };
        if limits.budget < 2
            || limits.part_target == 0
            || limits.max_part_bytes == 0
            || limits.max_open_partitions == 0
        {
            return Err(LeafError::invalid("export sink limits must be positive"));
        }
        let limits = EncoderLimits {
            part_target: limits.part_target.min(limits.budget / 2),
            ..limits
        };
        Ok(Self {
            file_columns,
            file_schema,
            router,
            format,
            limits,
            footer_bytes,
            file_arrays,
            writer_bytes,
            open: Vec::new(),
            splitting: None,
            index_bytes: 0,
            parts: 0,
            bytes: 0,
            writes: 0,
            stats: EncoderStats::default(),
        })
    }

    pub fn file_schema(&self) -> &SchemaRef {
        &self.file_schema
    }

    pub fn stats(&self) -> EncoderStats {
        self.stats
    }

    /// The effective (advisory) part target: at most half the budget.
    pub fn part_target(&self) -> u64 {
        self.limits.part_target
    }

    /// The hard per-part ceiling.
    pub fn max_part_bytes(&self) -> u64 {
        self.limits.max_part_bytes
    }

    /// The bytes open writers may hold together: half the budget.
    fn writer_budget(&self) -> u64 {
        self.limits.budget / 2
    }

    /// Bytes held now: open writers, the decoded rows of a part being split and the
    /// column-partition index.
    pub fn held(&self) -> u64 {
        self.open
            .iter()
            .map(|o| o.held)
            .chain(self.splitting.iter().map(|s| s.decoded))
            .sum::<u64>()
            .saturating_add(self.index_bytes)
    }

    fn note(&mut self, extra: u64) {
        let held = self.held().saturating_add(extra);
        self.stats.peak_held_bytes = self.stats.peak_held_bytes.max(held);
    }

    /// Refuses an allocation of `incoming` bytes that would take the task past its limit, and
    /// records the task's peak when it fits.
    fn reserve(&mut self, what: &str, outside: u64, incoming: u64) -> Result<()> {
        let total = outside.saturating_add(self.held()).saturating_add(incoming);
        if total > self.limits.task_limit {
            return Err(LeafError::limit(format!(
                "{what} needs {incoming} bytes; holding {} in the sink and {outside} outside it \
                 would exceed max_buffered_bytes {}",
                self.held(),
                self.limits.task_limit
            )));
        }
        self.stats.peak_task_bytes = self.stats.peak_task_bytes.max(total);
        Ok(())
    }

    /// The largest slice of rows encoded at once: `min(budget / 16, max_part_bytes / 2)`
    /// bytes of Arrow memory.
    fn slice_cap(&self) -> u64 {
        (self.limits.budget / SLICE_FRACTION)
            .min(self.limits.max_part_bytes / 2)
            .max(1)
    }

    /// Rows per routing slice of `rows`: about [`Self::slice_cap`] bytes of Arrow memory at the
    /// batch's average row width. Pieces whose actual width is larger are split again by
    /// [`Self::fit`] before they are encoded.
    pub fn slice_rows(&self, rows: &RecordBatch) -> usize {
        let n = rows.num_rows();
        let memory = slice_cost(rows).max(1);
        let cap = self.slice_cap();
        if memory <= cap {
            n.max(1)
        } else {
            ((n as u64).saturating_mul(cap) / memory).max(1) as usize
        }
    }

    /// Zero-copy slices of `rows` for routing ([`Self::slice_rows`] each), produced lazily.
    pub fn slices<'r>(&self, rows: &'r RecordBatch) -> impl Iterator<Item = RecordBatch> + 'r {
        let n = rows.num_rows();
        let per_slice = self.slice_rows(rows);
        (0..n)
            .step_by(per_slice)
            .map(move |start| rows.slice(start, per_slice.min(n - start)))
    }

    /// Splits `piece` lazily into zero-copy halves until each is at most [`Self::slice_cap`]
    /// bytes of Arrow memory **by its own rows** (not the batch average), or a single row, in
    /// row order. Skewed widths (adjacent wide rows) therefore never make a multi-row part pass
    /// the hard ceiling while the rows are still at hand. At most one pending half per level is
    /// held, never every piece at once.
    pub fn fit(&self, piece: RecordBatch) -> Fit {
        Fit {
            cap: self.slice_cap(),
            stack: vec![piece],
        }
    }

    /// Routes a bounded slice of `rows` (in output-schema order) to partitions: ascending
    /// partition order for hash partitioning, first-seen order for column partitioning. The
    /// routing state (the assignment, the grouped row indices and one group header per row at
    /// most) is reserved first against the task limit, with `outside` held elsewhere. Pieces are
    /// materialized one group at a time by [`Routed::next`], each reserved before its `take`.
    ///
    /// Column partitioning refuses a row whose partition values cannot fit the protocol's
    /// 1,024-byte encoding before cloning them (their strings' escaped JSON and binaries' base64
    /// exceed it), and counts a new partition's exact encoding without building it.
    pub fn route(&mut self, rows: &RecordBatch, outside: u64) -> Result<Routed> {
        let n = rows.num_rows();
        let take_bytes = slice_cost(rows).saturating_add(self.file_arrays * TAKE_ARRAY_BYTES);
        if n == 0 {
            return Ok(Routed::empty(self.file_rows(rows)?, take_bytes));
        }
        if matches!(self.router, Router::Single) {
            // A column projection of the batch: no copy.
            return Ok(Routed::single(0, self.file_rows(rows)?, take_bytes));
        }
        let routing = n as u64 * (4 + 4 + 32);
        self.reserve("routing a slice", outside, routing)?;
        let assignment: Vec<u32> = match &mut self.router {
            Router::Single => unreachable!("handled above"),
            Router::Hash {
                columns,
                partitions,
            } => {
                let arrays: Vec<ArrayRef> =
                    columns.iter().map(|c| rows.column(*c).clone()).collect();
                let keys = KeyReader::new(&arrays)?;
                (0..n).map(|row| keys.partition(row, *partitions)).collect()
            }
            Router::Columns {
                columns,
                ordinals,
                values,
            } => {
                let arrays: Vec<ArrayRef> =
                    columns.iter().map(|c| rows.column(*c).clone()).collect();
                let keys = KeyReader::new(&arrays)?;
                let mut out = Vec::with_capacity(n);
                let mut encoded = Vec::new();
                for row in 0..n {
                    // The values' escaped JSON, counted from the borrowed values, bounds the
                    // tuple's JSON from below: refuse before cloning.
                    let cap = MAX_PARTITION_VALUES_BYTES_V3 as u64;
                    if keys.json_floor(row, cap) > cap {
                        return Err(partition_values_too_large());
                    }
                    let key = keys.key(row);
                    encoded.clear();
                    encode_key(&key, &mut encoded);
                    let ordinal = match ordinals.get(&encoded) {
                        Some(o) => *o,
                        None => {
                            if partition_values_json_len(&key, MAX_PARTITION_VALUES_BYTES_V3)
                                .is_none()
                            {
                                return Err(partition_values_too_large());
                            }
                            let o = u32::try_from(values.len()).map_err(|_| {
                                LeafError::limit("more than 2^32 column partitions")
                            })?;
                            if u64::from(o) >= self.limits.max_parts {
                                return Err(LeafError::limit(format!(
                                    "{} distinct partition values need more than max_parts {} \
                                     parts",
                                    u64::from(o) + 1,
                                    self.limits.max_parts
                                )));
                            }
                            let entry =
                                PARTITION_INDEX_BYTES.saturating_add(encoded.len() as u64 * 2);
                            // Open writers, a part being split and the index (`held`) count
                            // too.
                            let held = self
                                .open
                                .iter()
                                .map(|o| o.held)
                                .chain(self.splitting.iter().map(|s| s.decoded))
                                .sum::<u64>()
                                .saturating_add(self.index_bytes);
                            let total = outside
                                .saturating_add(held)
                                .saturating_add(entry)
                                .saturating_add(routing);
                            if total > self.limits.task_limit {
                                return Err(LeafError::limit(format!(
                                    "the column-partition index would exceed \
                                     max_buffered_bytes {}",
                                    self.limits.task_limit
                                )));
                            }
                            self.index_bytes = self.index_bytes.saturating_add(entry);
                            ordinals.insert(encoded.clone(), o);
                            values.push(key);
                            o
                        }
                    };
                    out.push(ordinal);
                }
                out
            }
        };
        self.note(routing);
        let first = assignment[0];
        if assignment.iter().all(|p| *p == first) {
            return Ok(Routed::single(first, self.file_rows(rows)?, take_bytes));
        }
        let mut groups: Vec<(u32, Vec<u32>)> = Vec::new();
        let mut slot: HashMap<u32, usize> = HashMap::new();
        for (row, p) in assignment.iter().enumerate() {
            let i = *slot.entry(*p).or_insert_with(|| {
                groups.push((*p, Vec::new()));
                groups.len() - 1
            });
            groups[i].1.push(row as u32);
        }
        drop(slot);
        drop(assignment);
        if matches!(self.router, Router::Hash { .. }) {
            groups.sort_by_key(|(p, _)| *p);
        }
        Ok(Routed {
            file: self.file_rows(rows)?,
            single: None,
            held: n as u64 * (4 + 32),
            groups: groups.into(),
            take_bytes,
        })
    }

    fn file_rows(&self, rows: &RecordBatch) -> Result<RecordBatch> {
        let n = rows.num_rows();
        let columns: Vec<ArrayRef> = if self.file_columns.is_empty() {
            vec![Arc::new(NullArray::new(n))]
        } else {
            self.file_columns
                .iter()
                .map(|c| rows.column(*c).clone())
                .collect()
        };
        Ok(RecordBatch::try_new_with_options(
            self.file_schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )?)
    }

    /// The partition values of `partition` (column partitioning only).
    fn values(&self, partition: u32) -> Option<Vec<ScalarV1>> {
        match &self.router {
            Router::Columns { values, .. } => values.get(partition as usize).cloned(),
            _ => None,
        }
    }

    /// Makes room to encode `piece` into `partition`: returns a writer closed to make room (the
    /// caller writes it and asks again), or `None` when the piece may be encoded now.
    pub fn make_room(
        &mut self,
        partition: u32,
        piece: &RecordBatch,
        outside: u64,
    ) -> Result<Option<ReadyPart>> {
        if let Some(part) = self.next_split_child(outside)? {
            return Ok(Some(part));
        }
        let position = self.open.iter().position(|o| o.partition == partition);
        if position.is_none() && self.open.len() >= self.limits.max_open_partitions {
            // Close the least recently written writer to open this partition.
            let victim = self
                .open
                .iter()
                .enumerate()
                .min_by_key(|(_, o)| o.touched)
                .map(|(i, _)| i)
                .ok_or_else(|| LeafError::internal("no open writer to close"))?;
            self.stats.open_partition_flushes += 1;
            return self.close(victim, outside).map(Some);
        }
        // The piece's pages, and a new writer's fixed state when the partition has none open.
        let incoming = self.incoming(piece);
        let opening = if position.is_none() {
            self.writer_bytes
        } else {
            0
        };
        // The hard part ceiling: this writer closes before the piece would take it past it.
        if let Some(i) = position {
            let o = &self.open[i];
            if o.rows > 0 && o.data.saturating_add(incoming) > self.limits.max_part_bytes {
                self.stats.ceiling_flushes += 1;
                return self.close(i, outside).map(Some);
            }
        }
        let incoming = incoming.saturating_add(opening);
        let over_writers = self.held().saturating_add(incoming) > self.writer_budget();
        // A row exchange piece's canonical copy is a transient next to its growth.
        let transient = self.transient(piece);
        let over_task = outside
            .saturating_add(self.held())
            .saturating_add(incoming)
            .saturating_add(transient)
            > self.limits.task_limit;
        if over_writers || over_task {
            if let Some(part) = self.close_for_budget(outside)? {
                return Ok(Some(part));
            }
            if self.held().saturating_add(incoming) > self.writer_budget() {
                return Err(LeafError::limit(format!(
                    "encoding {} rows ({incoming} bytes) alone exceeds the export writers' \
                     budget {} (holding {})",
                    piece.num_rows(),
                    self.writer_budget(),
                    self.held()
                )));
            }
        }
        // The pages the piece adds, reserved before it is encoded.
        self.reserve(
            "encoding a slice",
            outside,
            incoming.saturating_add(transient),
        )?;
        Ok(None)
    }

    /// Release a split child first, otherwise close the largest nonempty
    /// partition. Used for pressure from both the writer and the decoder.
    pub(crate) fn close_for_budget(&mut self, outside: u64) -> Result<Option<ReadyPart>> {
        if let Some(part) = self.next_split_child(outside)? {
            return Ok(Some(part));
        }
        let largest = self
            .open
            .iter()
            .enumerate()
            .filter(|(_, o)| o.rows > 0)
            .max_by_key(|(_, o)| o.held)
            .map(|(i, _)| i);
        if let Some(i) = largest {
            self.stats.budget_flushes += 1;
            return self.close(i, outside).map(Some);
        }
        Ok(None)
    }

    /// The bytes encoding `piece` may add to a writer: its Arrow memory for a Parquet writer
    /// (an upper bound of its encoded pages in practice; writer state is measured after the
    /// write), and an upper bound of its IPC encoding plus one chunk for a row exchange writer.
    fn incoming(&self, piece: &RecordBatch) -> u64 {
        match &self.format {
            Format::Parquet(_) => slice_cost(piece),
            Format::Ipc(_) => ipc_batch_bound(piece).saturating_add(CHUNK_BYTES as u64),
        }
    }

    /// What encoding `piece` holds only while it is encoded: a row exchange piece's canonical
    /// copy ([`canonical_batch`]).
    fn transient(&self, piece: &RecordBatch) -> u64 {
        match &self.format {
            Format::Parquet(_) => 0,
            Format::Ipc(_) => slice_cost(piece),
        }
    }

    /// A new writer of `partition` and its fixed overhead beyond what it reports.
    fn open_writer(&self, partition: u32) -> Result<(PartEncoder, u64)> {
        Ok(match &self.format {
            Format::Parquet(props) => (
                PartEncoder::Parquet(Box::new(ArrowWriter::try_new(
                    Vec::new(),
                    self.file_schema.clone(),
                    Some(props.as_ref().clone()),
                )?)),
                self.writer_bytes,
            ),
            Format::Ipc(header) => {
                let (key, header) = match header.as_ref() {
                    IpcHeader::Rows(spec) => (
                        ROW_EXCHANGE_HEADER_KEY,
                        RowExchangeHeaderV1::new(spec, partition).to_json(),
                    ),
                    IpcHeader::Run(spec) => (
                        SORTED_RUN_HEADER_KEY,
                        SortedRunHeaderV1::new(spec, partition).to_json(),
                    ),
                };
                let schema = Schema::new_with_metadata(
                    self.file_schema.fields().clone(),
                    HashMap::from([(key.to_string(), header)]),
                );
                (
                    PartEncoder::Ipc(Box::new(StreamWriter::try_new(Chunks::default(), &schema)?)),
                    0,
                )
            }
        })
    }

    /// Encodes `piece` into `partition` (after [`Self::make_room`]); returns the part if the
    /// writer reached the part target.
    pub fn write(
        &mut self,
        partition: u32,
        piece: &RecordBatch,
        outside: u64,
    ) -> Result<Option<ReadyPart>> {
        if piece.num_rows() == 0 {
            return Ok(None);
        }
        let i = match self.open.iter().position(|o| o.partition == partition) {
            Some(i) => i,
            None => {
                let (writer, overhead) = self.open_writer(partition)?;
                let mut open = Open {
                    partition,
                    writer,
                    rows: 0,
                    held: overhead,
                    data: 0,
                    overhead,
                    input: 0,
                    touched: 0,
                };
                if matches!(open.writer, PartEncoder::Ipc(_)) {
                    // The schema message is already in its first chunk.
                    open.measure();
                }
                self.open.push(open);
                self.stats.peak_open_partitions =
                    self.stats.peak_open_partitions.max(self.open.len() as u64);
                self.open.len() - 1
            }
        };
        self.writes += 1;
        let o = &mut self.open[i];
        match &mut o.writer {
            PartEncoder::Parquet(w) => w.write(piece)?,
            PartEncoder::Ipc(w) => w.write(&canonical_batch(piece)?)?,
        }
        o.rows += piece.num_rows() as u64;
        o.input = o.input.saturating_add(slice_cost(piece));
        o.touched = self.writes;
        let data = o.measure();
        self.note(0);
        if data >= self.limits.part_target {
            return self.close(i, outside).map(Some);
        }
        Ok(None)
    }

    /// Hands out the next child of a part being split, else closes the open writer with the
    /// lowest partition, if any (call until `None`).
    pub fn close_next(&mut self, outside: u64) -> Result<Option<ReadyPart>> {
        if let Some(part) = self.next_split_child(outside)? {
            return Ok(Some(part));
        }
        let lowest = self
            .open
            .iter()
            .enumerate()
            .min_by_key(|(_, o)| o.partition)
            .map(|(i, _)| i);
        lowest.map(|i| self.close(i, outside)).transpose()
    }

    fn close(&mut self, i: usize, outside: u64) -> Result<ReadyPart> {
        let need = match &self.open[i].writer {
            PartEncoder::Ipc(_) => return self.close_ipc(i, outside),
            // The output buffer is sized once for the row group and footer (the buffered pages
            // are copied into it): that is the close transient, reserved before it is allocated.
            PartEncoder::Parquet(w) => {
                (w.in_progress_size() as u64).saturating_add(self.footer_bytes)
            }
        };
        self.reserve("closing a part", outside, need)?;
        let open = self.open.remove(i);
        let PartEncoder::Parquet(mut writer) = open.writer else {
            return Err(LeafError::internal("a Parquet writer was expected"));
        };
        writer
            .inner_mut()
            .reserve_exact(usize::try_from(need).unwrap_or(usize::MAX));
        let reserved = (writer.memory_size() + writer.inner().capacity()) as u64;
        self.note(reserved);
        writer.finish()?;
        // The writer is finished: take its buffer (`into_inner` would finish it again).
        let buffer = std::mem::take(writer.inner_mut());
        drop(writer);
        self.note(buffer.capacity() as u64);
        if buffer.len() as u64 > self.limits.max_part_bytes && open.rows > 1 {
            // Footer-dominated: every row fits but not all of them together. Split the part's
            // rows (decoded back from it) in halves and encode each again.
            return self.split(open.partition, open.rows, open.input, buffer, outside);
        }
        self.admit(open.partition, open.rows, buffer)
    }

    /// Closes a row exchange writer: the end-of-stream marker (at most one new chunk), then one
    /// buffer of the part's exact size that the chunks are copied into, reserved first. An IPC
    /// part is about its rows' Arrow size, so it is never split: one over the ceiling fails.
    fn close_ipc(&mut self, i: usize, outside: u64) -> Result<ReadyPart> {
        let PartEncoder::Ipc(writer) = &self.open[i].writer else {
            return Err(LeafError::internal("a row exchange writer was expected"));
        };
        let len = writer.get_ref().len.saturating_add(IPC_EOS.len() as u64);
        let need = len.saturating_add(CHUNK_BYTES as u64);
        self.reserve("closing a part", outside, need)?;
        let open = self.open.remove(i);
        let PartEncoder::Ipc(mut writer) = open.writer else {
            return Err(LeafError::internal("a row exchange writer was expected"));
        };
        writer.finish()?;
        let chunks = (*writer).into_inner()?;
        self.note(chunks.capacity.saturating_add(chunks.len));
        let buffer = chunks.into_bytes();
        self.admit(open.partition, open.rows, buffer)
    }

    /// Counts a closed part against the sink's caps and makes it ready.
    fn admit(&mut self, partition: u32, rows: u64, buffer: Vec<u8>) -> Result<ReadyPart> {
        let size = buffer.len() as u64;
        if size > self.limits.max_part_bytes {
            return Err(LeafError::limit(format!(
                "a part of {rows} rows encodes to {size} bytes, over the hard part ceiling {} \
                 (part_target_bytes is advisory; a single row and the footer must fit)",
                self.limits.max_part_bytes
            )));
        }
        let parts = self.parts + 1;
        if parts > self.limits.max_parts {
            return Err(LeafError::limit(format!(
                "the export writes more than max_parts {} parts",
                self.limits.max_parts
            )));
        }
        let bytes = self.bytes.saturating_add(size);
        if bytes > self.limits.max_bytes {
            return Err(LeafError::limit(format!(
                "the export writes more than max_bytes {} bytes",
                self.limits.max_bytes
            )));
        }
        self.parts = parts;
        self.bytes = bytes;
        self.stats.max_part_bytes = self.stats.max_part_bytes.max(size);
        let retained = buffer.capacity() as u64;
        Ok(ReadyPart {
            partition,
            partition_values: self.values(partition),
            rows,
            bytes: Bytes::from(buffer),
            retained,
        })
    }

    /// Starts re-encoding an oversized multi-row part as parts of half its rows (recursively),
    /// in row order, and returns the first. The rest are encoded one at a time by
    /// [`Self::next_split_child`] as the caller asks for more (`make_room`, `close_next`), so
    /// at most one child exists at once: the caller writes each before the next is encoded.
    /// Decoding (the decoded rows next to the oversized part) is reserved first; the decoded
    /// rows stay held (in [`Self::held`]) until the last child is handed out.
    fn split(
        &mut self,
        partition: u32,
        rows: u64,
        input: u64,
        buffer: Vec<u8>,
        outside: u64,
    ) -> Result<ReadyPart> {
        let size = buffer.len() as u64;
        let need = input.saturating_add(size);
        self.reserve("splitting an oversized part", outside, need)?;
        self.note(need);
        self.stats.split_parts += 1;
        let decoded = {
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                Bytes::from(buffer),
            )?
            .with_batch_size(usize::try_from(rows).unwrap_or(usize::MAX))
            .build()?;
            let mut batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
            match batches.len() {
                1 => batches.pop().expect("one batch"),
                _ => arrow_select::concat::concat_batches(&self.file_schema, &batches)?,
            }
        };
        self.splitting = Some(Splitting {
            partition,
            decoded: slice_cost(&decoded).max(input),
            stack: vec![decoded],
        });
        self.next_split_child(outside)?
            .ok_or_else(|| LeafError::internal("an oversized part split into nothing"))
    }

    /// Encodes and returns the next child of the part being split, if any. Each child's writer
    /// and output are reserved before they are allocated; a child still over the ceiling is
    /// halved again (a single row over it is `LimitExceeded`).
    fn next_split_child(&mut self, outside: u64) -> Result<Option<ReadyPart>> {
        loop {
            let Some(split) = &mut self.splitting else {
                return Ok(None);
            };
            let partition = split.partition;
            let Some(rows) = split.stack.pop() else {
                self.splitting = None;
                return Ok(None);
            };
            let n = rows.num_rows();
            // The child's pages, its output buffer (pages plus footer) and its writer's state.
            let need = slice_cost(&rows)
                .saturating_mul(2)
                .saturating_add(self.footer_bytes)
                .saturating_add(self.writer_bytes);
            self.reserve("encoding a split part", outside, need)?;
            self.note(need);
            let Format::Parquet(props) = &self.format else {
                return Err(LeafError::internal("only Parquet parts are split"));
            };
            let mut writer = ArrowWriter::try_new(
                Vec::new(),
                self.file_schema.clone(),
                Some(props.as_ref().clone()),
            )?;
            writer.write(&rows)?;
            let buffer = writer.into_inner()?;
            if buffer.len() as u64 > self.limits.max_part_bytes && n > 1 {
                let half = n / 2;
                if let Some(split) = &mut self.splitting {
                    // Second half pushed first so parts come out in row order.
                    split.stack.push(rows.slice(half, n - half));
                    split.stack.push(rows.slice(0, half));
                }
                continue;
            }
            drop(rows);
            if self.splitting.as_ref().is_some_and(|s| s.stack.is_empty()) {
                // The last child: the decoded rows are released with it.
                self.splitting = None;
            }
            return self.admit(partition, n as u64, buffer).map(Some);
        }
    }
}

/// A footer-dominated part being re-encoded one child at a time.
struct Splitting {
    partition: u32,
    /// Row ranges still to encode, the next on top (zero-copy slices of the decoded part).
    stack: Vec<RecordBatch>,
    /// The decoded rows' bytes, held until the last child is handed out.
    decoded: u64,
}

/// The routed pieces of one slice, materialized one partition group at a time.
pub struct Routed {
    file: RecordBatch,
    /// The whole slice goes to this partition (no copy).
    single: Option<u32>,
    groups: VecDeque<(u32, Vec<u32>)>,
    /// The most one group's `take` allocates: the slice's Arrow memory plus
    /// [`TAKE_ARRAY_BYTES`] for every array it builds.
    take_bytes: u64,
    /// The routing state still held: the grouped row indices and their headers.
    held: u64,
}

impl Routed {
    fn empty(file: RecordBatch, take_bytes: u64) -> Self {
        Self {
            file,
            single: None,
            groups: VecDeque::new(),
            take_bytes,
            held: 0,
        }
    }

    fn single(partition: u32, file: RecordBatch, take_bytes: u64) -> Self {
        Self {
            single: Some(partition),
            ..Self::empty(file, take_bytes)
        }
    }

    /// The routing state this holds until it is dropped.
    pub fn held(&self) -> u64 {
        self.held
    }

    /// The most one group's `take` allocates (what [`Self::next`] reserves).
    pub fn take_bytes(&self) -> u64 {
        self.take_bytes
    }

    /// The next `(partition, file rows)` piece: the slice itself when it goes to one
    /// partition, else one group's `take`, reserved against the task limit before it is built.
    /// `outside` is everything held outside the encoder, **including** this routing state
    /// ([`Self::held`]), which is counted once.
    pub fn next(
        &mut self,
        encoder: &mut Encoder,
        outside: u64,
    ) -> Result<Option<(u32, RecordBatch)>> {
        if let Some(partition) = self.single.take() {
            return Ok(Some((partition, self.file.clone())));
        }
        let Some((partition, rows)) = self.groups.pop_front() else {
            return Ok(None);
        };
        encoder.reserve("materializing a partition group", outside, self.take_bytes)?;
        let indices = UInt32Array::from(rows);
        let piece = arrow_select::take::take_record_batch(&self.file, &indices)?;
        Ok(Some((partition, piece)))
    }
}

/// Lazily splits a piece into zero-copy halves of at most a byte cap ([`Encoder::fit`]).
pub struct Fit {
    cap: u64,
    stack: Vec<RecordBatch>,
}

impl Iterator for Fit {
    type Item = RecordBatch;

    fn next(&mut self) -> Option<RecordBatch> {
        while let Some(piece) = self.stack.pop() {
            let n = piece.num_rows();
            if n > 1 && slice_cost(&piece) > self.cap {
                let half = n / 2;
                // Second half pushed first so pieces come out in row order.
                self.stack.push(piece.slice(half, n - half));
                self.stack.push(piece.slice(0, half));
            } else if n > 0 {
                return Some(piece);
            }
        }
        None
    }
}

fn partition_values_too_large() -> LeafError {
    LeafError::limit(format!(
        "a row's partition values encode to more than {MAX_PARTITION_VALUES_BYTES_V3} bytes (the \
         manifest's limit)"
    ))
}

/// The Parquet leaf columns an Arrow field of `data_type` is written as.
fn leaf_count(data_type: &DataType) -> u64 {
    match data_type {
        DataType::Struct(fields) => fields.iter().map(|f| leaf_count(f.data_type())).sum(),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => leaf_count(f.data_type()),
        _ => 1,
    }
}

/// The arrays one array of `data_type` is built from (itself and its nested children).
fn array_count(data_type: &DataType) -> u64 {
    1 + match data_type {
        DataType::Struct(fields) => fields.iter().map(|f| array_count(f.data_type())).sum(),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => array_count(f.data_type()),
        DataType::Dictionary(_, value) => array_count(value),
        _ => 0,
    }
}

/// The bytes a slice may add to a writer: the Arrow memory its rows occupy (an upper bound for
/// their encoded pages in practice; writer state is measured after the write). Sliced arrays
/// share their parent's buffers, so only the slice's own range counts.
pub fn slice_cost(slice: &RecordBatch) -> u64 {
    slice
        .columns()
        .iter()
        .map(|c| {
            let data = c.to_data();
            data.get_slice_memory_size()
                .unwrap_or_else(|_| c.get_array_memory_size()) as u64
        })
        .sum()
}
