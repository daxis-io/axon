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
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, NullArray, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use axon_scan_task::key_hash::encode_key;
use axon_scan_task::partition_of;
use axon_scan_task::v3::{
    PartitionSchemeV3, PartitioningSpecV3, RowExchangeHeaderV1, RowExchangeSpecV3,
    ROW_EXCHANGE_HEADER_KEY,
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
    held: u64,
    /// Write sequence of the last write, for picking a writer to close.
    touched: u64,
}

impl Open {
    fn measure(&mut self) -> u64 {
        self.held = match &self.writer {
            PartEncoder::Parquet(w) => (w.memory_size() + w.inner().capacity()) as u64,
            PartEncoder::Ipc(w) => w.get_ref().capacity,
        };
        self.held
    }
}

enum Format {
    Parquet(Box<WriterProperties>),
    /// The exchange spec (for each part's header).
    Ipc(Box<RowExchangeSpecV3>),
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
    open: Vec<Open>,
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
        let ipc = matches!(format, PartFormat::RowExchange(_));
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
            PartFormat::RowExchange(spec) => Format::Ipc(Box::new(spec)),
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
            open: Vec::new(),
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

    /// Bytes held now: open writers plus the column-partition index.
    pub fn held(&self) -> u64 {
        self.open
            .iter()
            .map(|o| o.held)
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

    /// Zero-copy slices of `rows` for routing, produced lazily, each about
    /// [`Self::slice_cap`] bytes of Arrow memory at the batch's average row width. Pieces whose
    /// actual width is larger are split again by [`Self::fit`] before they are encoded.
    pub fn slices<'r>(&self, rows: &'r RecordBatch) -> impl Iterator<Item = RecordBatch> + 'r {
        let n = rows.num_rows();
        let memory = slice_cost(rows).max(1);
        let cap = self.slice_cap();
        let per_slice = if memory <= cap {
            n.max(1)
        } else {
            ((n as u64).saturating_mul(cap) / memory).max(1) as usize
        };
        (0..n)
            .step_by(per_slice)
            .map(move |start| rows.slice(start, per_slice.min(n - start)))
    }

    /// Splits `piece` into zero-copy halves until each is at most [`Self::slice_cap`] bytes of
    /// Arrow memory **by its own rows** (not the batch average), or a single row. Skewed widths
    /// (adjacent wide rows) therefore never make a multi-row part pass the hard ceiling while
    /// the rows are still at hand; only a single row and the footer over it fail.
    pub fn fit(&self, piece: RecordBatch) -> Vec<RecordBatch> {
        let cap = self.slice_cap();
        let mut out = Vec::new();
        let mut stack = vec![piece];
        while let Some(piece) = stack.pop() {
            let n = piece.num_rows();
            if n > 1 && slice_cost(&piece) > cap {
                let half = n / 2;
                // Second half pushed first so pieces come out in row order.
                stack.push(piece.slice(half, n - half));
                stack.push(piece.slice(0, half));
            } else if n > 0 {
                out.push(piece);
            }
        }
        out
    }

    /// Splits a bounded slice of `rows` (in output-schema order) into `(partition, file rows)`
    /// pieces: ascending partition order for hash partitioning, first-seen order for column
    /// partitioning. The copies routing makes (about the slice's size, plus four bytes a row for
    /// the assignment) are reserved first against the task limit, with `outside` held elsewhere.
    pub fn route(&mut self, rows: &RecordBatch, outside: u64) -> Result<Vec<(u32, RecordBatch)>> {
        let n = rows.num_rows();
        if n == 0 {
            return Ok(Vec::new());
        }
        if matches!(self.router, Router::Single) {
            // A column projection of the batch: no copy.
            return Ok(vec![(0, self.file_rows(rows)?)]);
        }
        // Everything routing builds, reserved before any of it exists: the per-partition copies
        // (`take`, about the slice), the assignment (4 bytes a row), the grouped row indices
        // (4 bytes a row) and one group header per row at most.
        let routing = slice_cost(rows).saturating_add(n as u64 * (4 + 4 + 32));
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
                (0..n)
                    .map(|row| partition_of(&keys.key(row), *partitions))
                    .collect()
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
                    let key = keys.key(row);
                    encoded.clear();
                    encode_key(&key, &mut encoded);
                    let ordinal = match ordinals.get(&encoded) {
                        Some(o) => *o,
                        None => {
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
                            // Open writers and the index (`held`) count too.
                            let held = self
                                .open
                                .iter()
                                .map(|o| o.held)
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
            return Ok(vec![(first, self.file_rows(rows)?)]);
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
        drop(assignment);
        if matches!(self.router, Router::Hash { .. }) {
            groups.sort_by_key(|(p, _)| *p);
        }
        let file = self.file_rows(rows)?;
        groups
            .into_iter()
            .map(|(p, idx)| {
                let idx = UInt32Array::from(idx);
                Ok((p, arrow_select::take::take_record_batch(&file, &idx)?))
            })
            .collect()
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
        let incoming = self.incoming(piece, position.is_none());
        // The hard part ceiling: this writer closes before the piece would take it past it.
        if let Some(i) = position {
            let o = &self.open[i];
            if o.rows > 0 && o.held.saturating_add(incoming) > self.limits.max_part_bytes {
                self.stats.ceiling_flushes += 1;
                return self.close(i, outside).map(Some);
            }
        }
        let over_writers = self.held().saturating_add(incoming) > self.writer_budget();
        let over_task =
            outside.saturating_add(self.held()).saturating_add(incoming) > self.limits.task_limit;
        if over_writers || over_task {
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
        self.reserve("encoding a slice", outside, incoming)?;
        Ok(None)
    }

    /// The bytes encoding `piece` may add to a writer: its Arrow memory for a Parquet writer
    /// (an upper bound of its encoded pages in practice; writer state is measured after the
    /// write), and an upper bound of its IPC encoding plus one chunk for a row exchange writer
    /// (with the schema message and a first chunk when the writer is opened).
    fn incoming(&self, piece: &RecordBatch, opening: bool) -> u64 {
        match &self.format {
            Format::Parquet(_) => slice_cost(piece),
            Format::Ipc(_) => {
                let open = if opening {
                    (CHUNK_BYTES as u64).saturating_add(self.footer_bytes)
                } else {
                    0
                };
                ipc_batch_bound(piece)
                    .saturating_add(CHUNK_BYTES as u64)
                    .saturating_add(open)
            }
        }
    }

    fn open_writer(&self, partition: u32) -> Result<PartEncoder> {
        Ok(match &self.format {
            Format::Parquet(props) => PartEncoder::Parquet(Box::new(ArrowWriter::try_new(
                Vec::new(),
                self.file_schema.clone(),
                Some(props.as_ref().clone()),
            )?)),
            Format::Ipc(spec) => {
                let header = RowExchangeHeaderV1::new(spec, partition).to_json();
                let schema = Schema::new_with_metadata(
                    self.file_schema.fields().clone(),
                    HashMap::from([(ROW_EXCHANGE_HEADER_KEY.to_string(), header)]),
                );
                PartEncoder::Ipc(Box::new(StreamWriter::try_new(Chunks::default(), &schema)?))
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
                let writer = self.open_writer(partition)?;
                self.open.push(Open {
                    partition,
                    writer,
                    rows: 0,
                    held: 0,
                    touched: 0,
                });
                self.stats.peak_open_partitions =
                    self.stats.peak_open_partitions.max(self.open.len() as u64);
                self.open.len() - 1
            }
        };
        self.writes += 1;
        let o = &mut self.open[i];
        match &mut o.writer {
            PartEncoder::Parquet(w) => w.write(piece)?,
            PartEncoder::Ipc(w) => w.write(piece)?,
        }
        o.rows += piece.num_rows() as u64;
        o.touched = self.writes;
        let held = o.measure();
        self.note(0);
        if held >= self.limits.part_target {
            return self.close(i, outside).map(Some);
        }
        Ok(None)
    }

    /// Closes the open writer with the lowest partition, if any (call until `None`).
    pub fn close_next(&mut self, outside: u64) -> Result<Option<ReadyPart>> {
        let lowest = self
            .open
            .iter()
            .enumerate()
            .min_by_key(|(_, o)| o.partition)
            .map(|(i, _)| i);
        lowest.map(|i| self.close(i, outside)).transpose()
    }

    fn close(&mut self, i: usize, outside: u64) -> Result<ReadyPart> {
        if matches!(self.open[i].writer, PartEncoder::Ipc(_)) {
            return self.close_ipc(i, outside);
        }
        // The output buffer is sized once for the row group and footer (the buffered pages are
        // copied into it): that is the close transient, reserved before it is allocated.
        let PartEncoder::Parquet(writer) = &self.open[i].writer else {
            return Err(LeafError::internal("a Parquet writer was expected"));
        };
        let need = (writer.in_progress_size() as u64).saturating_add(self.footer_bytes);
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
        self.finish_part(open.partition, open.rows, buffer)
    }

    /// Closes a row exchange writer: the end-of-stream marker (at most one new chunk), then one
    /// buffer of the part's exact size that the chunks are copied into, reserved first.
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
        self.finish_part(open.partition, open.rows, buffer)
    }

    /// Checks a closed part against the hard ceiling and the sink caps.
    fn finish_part(&mut self, partition: u32, rows: u64, buffer: Vec<u8>) -> Result<ReadyPart> {
        let size = buffer.len() as u64;
        self.note(buffer.capacity() as u64);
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
}

/// The bytes a slice may add to a writer: the Arrow memory its rows occupy (an upper bound for
/// their encoded pages in practice; writer state is measured after the write). Sliced arrays
/// share their parent's buffers, so only the slice's own range counts.
pub(crate) fn slice_cost(slice: &RecordBatch) -> u64 {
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
