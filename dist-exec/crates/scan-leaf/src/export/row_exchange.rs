//! The leaf side of `axon-row-exchange-v1` (see `axon_scan_task::v3::row_exchange`): deriving
//! an exchange's spec from a scan, and decoding and verifying its Arrow IPC parts.
//!
//! The coordinator and the leaf derive the same [`RowExchangeSpecV3`] from the same scan with
//! [`row_exchange_spec`] (the compiled plan's output schema, the key columns, the explicit key
//! coercion), so a leaf refuses a sink whose fingerprint does not describe what it writes, and a
//! join refuses an input routed differently from its other side.
//!
//! [`decode_part`] trusts nothing a part says without checking it: the header (canonical, codec,
//! a valid spec whose fingerprint is the declared one, the partition), the stream's schema
//! against the spec's fields (names, types, nullability, no field metadata), every value against
//! its field (Arrow's validation: offsets, UTF-8, and no NULL in a non-nullable field), no empty
//! record batch, the end-of-stream marker with nothing after it, at least one row, **every row's
//! coerced key against the part's partition**, and that the bytes are **the canonical
//! encoding** of what they decode to (re-encoded by the sink's writer and compared, without
//! buffering the copy), so a part has exactly one accepted byte form for its record batches.
//! Rows are an unordered multiset: there is no ordering or uniqueness invariant within or across
//! a task's parts beyond the manifest's (dense sequences, totals), which the consumer checks. Acceptance ([`RowExchangePartInspector`]) and the join both run it, so a
//! wrong-partition row is refused before a winner is frozen and again before it is joined.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_schema::{Field, Schema, SchemaRef};
use axon_object_commit::PartInspector;
use axon_scan_task::v3::{
    HashJoinSpecV3, JoinKeyTypeV3, PartCodecV3, PartEntryV3, PartitionSchemeV3,
    RowExchangeHeaderV1, RowExchangeSpecV3, RowFieldV3, RowRoutingV3, SinkSpecV3,
    ROW_EXCHANGE_HEADER_KEY, ROW_ROUTING_VERSION_V1,
};
use axon_scan_task::{KeyHashV2, ScanTaskV2};
use bytes::Bytes;

use super::agg_state::{arrow_input_type, input_type};
use super::encoder::{canonical_batch, IPC_EOS};
use crate::agg::KeyReader;
use crate::error::{LeafError, Result};

/// The exchange spec of a row scan routed on `key_columns` into `num_partitions` partitions:
/// the scan's output columns (projection order, the leaf's logical types), the key columns and
/// their coerced key types. Every key column must be projected and of an integer (`Int64`) or
/// string (`Utf8`) type; any other key type is a typed `UnsupportedFeature`, as is an output
/// column no exchange type describes (nested types).
pub fn row_exchange_spec(
    scan: &ScanTaskV2,
    key_columns: &[String],
    num_partitions: u32,
) -> Result<RowExchangeSpecV3> {
    let output = super::output_schema(scan)?;
    let mut fields = Vec::with_capacity(output.fields().len());
    for f in output.fields() {
        let data_type = input_type(f.data_type()).map_err(|_| {
            LeafError::unsupported(format!(
                "column {} of type {} cannot be exchanged (scalar types only)",
                f.name(),
                f.data_type()
            ))
        })?;
        fields.push(RowFieldV3 {
            name: f.name().clone(),
            nullable: f.is_nullable(),
            data_type,
        });
    }
    let mut key_types = Vec::with_capacity(key_columns.len());
    for column in key_columns {
        let field = fields
            .iter()
            .find(|f| &f.name == column)
            .ok_or_else(|| LeafError::invalid(format!("join key {column} is not projected")))?;
        let key = JoinKeyTypeV3::coerce(&field.data_type).ok_or_else(|| {
            LeafError::unsupported(format!(
                "join key {column} of type {:?} is not supported (integer and string keys only)",
                field.data_type
            ))
        })?;
        key_types.push(key);
    }
    let spec = RowExchangeSpecV3 {
        fields,
        key_columns: key_columns.to_vec(),
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types,
            num_partitions,
        },
    };
    spec.validate()
        .map_err(|e| LeafError::invalid(e.to_string()))?;
    Ok(spec)
}

/// The exchange spec a row exchange sink describes for `scan`: routed by the sink's hash
/// partitioning.
pub fn sink_row_exchange_spec(scan: &ScanTaskV2, sink: &SinkSpecV3) -> Result<RowExchangeSpecV3> {
    match &sink.partitioning.scheme {
        PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns,
            num_partitions,
        } => row_exchange_spec(scan, columns, *num_partitions),
        _ => Err(LeafError::invalid(
            "a row exchange is hash-partitioned by its key columns",
        )),
    }
}

/// The Arrow schema of an exchange's parts (no metadata).
pub fn exchange_schema(spec: &RowExchangeSpecV3) -> SchemaRef {
    Arc::new(Schema::new(
        spec.fields
            .iter()
            .map(|f| Field::new(&f.name, arrow_input_type(&f.data_type), f.nullable))
            .collect::<Vec<_>>(),
    ))
}

/// The schema of a `HashJoin`'s output (every left field, then every right field, under the
/// spec's output names; the inputs' types and nullability) and its export fingerprint (the join
/// stage's sink fingerprint). The coordinator and the join derive it the same way.
pub fn join_output_schema(spec: &HashJoinSpecV3) -> Result<(SchemaRef, String)> {
    let fields: Vec<Field> = spec
        .left
        .fields
        .iter()
        .chain(&spec.right.fields)
        .zip(&spec.output_names)
        .map(|(f, name)| Field::new(name, arrow_input_type(&f.data_type), f.nullable))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let fingerprint = super::schema_fingerprint(schema.fields(), &[])?;
    Ok((schema, fingerprint))
}

/// A verified part: its header and rows (zero-copy over the part's bytes).
#[derive(Debug, Clone)]
pub struct DecodedPart {
    pub header: RowExchangeHeaderV1,
    pub batches: Vec<RecordBatch>,
    pub rows: u64,
}

/// What a decoded part must be: of this spec and partition.
#[derive(Debug, Clone, Copy)]
pub struct ExpectedPart<'a> {
    pub spec: &'a RowExchangeSpecV3,
    pub partition: u32,
}

/// What this codec's errors name.
const PART: &str = "row exchange part";

fn corrupt(message: impl Into<String>) -> LeafError {
    corrupt_as(PART, message)
}

/// A `Corrupt` error of a `what` part (the codecs that share the Arrow IPC framing).
pub(crate) fn corrupt_as(what: &str, message: impl Into<String>) -> LeafError {
    LeafError::corrupt(format!("{what}: {}", message.into()))
}

/// Checks every row of `batch` against `partition`: the coerced key of each row hashes there.
pub fn check_rows_partition(
    spec: &RowExchangeSpecV3,
    batch: &RecordBatch,
    partition: u32,
    first_row: u64,
) -> Result<()> {
    let keys: Vec<ArrayRef> = spec
        .key_columns
        .iter()
        .map(|k| {
            spec.index_of(k)
                .map(|i| batch.column(i).clone())
                .ok_or_else(|| corrupt(format!("key column {k} is missing")))
        })
        .collect::<Result<_>>()?;
    let reader = KeyReader::new(&keys)?;
    let n = spec.routing.num_partitions;
    for row in 0..batch.num_rows() {
        let expected = reader.partition(row, n);
        if expected != partition {
            return Err(corrupt(format!(
                "row {} hashes to partition {expected}, not the part's {partition}",
                first_row + row as u64
            )));
        }
    }
    Ok(())
}

/// Decodes and verifies one part (see the module docs). With `expected`, the header's spec and
/// partition must be exactly those. Every failure is a typed `Corrupt`.
pub fn decode_part(bytes: &Bytes, expected: Option<ExpectedPart<'_>>) -> Result<DecodedPart> {
    let (header, batches, rows) = decode_stream(
        bytes,
        PART,
        |schema| check_schema(schema, expected),
        |h: &RowExchangeHeaderV1, batch, first| {
            check_rows_partition(&h.spec, batch, h.partition, first)
        },
        |h| {
            Schema::new_with_metadata(
                exchange_schema(&h.spec).fields().clone(),
                std::collections::HashMap::from([(
                    ROW_EXCHANGE_HEADER_KEY.to_string(),
                    h.to_json(),
                )]),
            )
        },
    )?;
    Ok(DecodedPart {
        header,
        batches,
        rows,
    })
}

/// Decodes and verifies one Arrow IPC part of a codec that shares the row exchange's framing
/// (`axon-row-exchange-v1`, `axon-sorted-run-v1`; `what` names it in errors): the end-of-stream
/// marker, every message header before any body (`check_messages`), the part's header
/// (`header_of`, from the schema message alone, **before any record batch body is decoded**),
/// no empty record batch, every value against its field, each batch through
/// `rows` (with the index of its first row), nothing after the stream, at least one row, and the
/// **canonical encoding**: the batches, in canonical form, re-encoded under `schema(header)` must
/// reproduce the part exactly. Every failure is a typed `Corrupt`.
pub(crate) fn decode_stream<H>(
    bytes: &Bytes,
    what: &str,
    mut header_of: impl FnMut(&SchemaRef) -> Result<H>,
    mut rows_of: impl FnMut(&H, &RecordBatch, u64) -> Result<()>,
    schema: impl FnOnce(&H) -> Schema,
) -> Result<(H, Vec<RecordBatch>, u64)> {
    let corrupt = |message: String| corrupt_as(what, message);
    if !bytes.ends_with(&IPC_EOS) {
        return Err(corrupt("no end-of-stream marker".into()));
    }
    // Every message header is checked before any body is decoded: nothing is decompressed,
    // and no dictionary or foreign message is read.
    check_messages(bytes, None, what)?;
    // The part's header (codec, fingerprint, partition, spec) is checked from the schema
    // message alone, before Arrow is handed any record batch body.
    let schema_first = schema_message(bytes, what)?;
    let header = header_of(&schema_first)?;
    let mut buffer = Buffer::from(bytes.clone());
    let mut decoder = StreamDecoder::new();
    let mut batches = Vec::new();
    let mut rows = 0u64;
    loop {
        let batch = decoder
            .decode(&mut buffer)
            .map_err(|e| corrupt(format!("Arrow IPC: {e}")))?;
        if decoder.schema().is_some_and(|s| s != schema_first) {
            return Err(corrupt(
                "the stream schema is not its first message's".into(),
            ));
        }
        let Some(batch) = batch else { break };
        let h = &header;
        if batch.num_rows() == 0 {
            return Err(corrupt("an empty record batch".into()));
        }
        check_values(&batch, what)?;
        rows_of(h, &batch, rows)?;
        rows = rows.saturating_add(batch.num_rows() as u64);
        batches.push(batch);
    }
    decoder
        .finish()
        .map_err(|e| corrupt(format!("Arrow IPC: {e}")))?;
    if !buffer.is_empty() {
        return Err(corrupt("bytes after the end of the stream".into()));
    }
    if rows == 0 {
        return Err(corrupt("a part holds at least one row".into()));
    }
    check_canonical(bytes, &schema(&header), &batches, what)?;
    Ok((header, batches, rows))
}

/// An `io::Write` that compares what is written with `expected`, allocating nothing.
struct Compare<'a> {
    expected: &'a [u8],
    at: usize,
    same: bool,
}

impl std::io::Write for Compare<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let end = self.at.saturating_add(buf.len());
        if self.same && self.expected.get(self.at..end) != Some(buf) {
            self.same = false;
        }
        self.at = end;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Re-encodes `batches` exactly as the sink does (the header in `schema`'s metadata, one IPC
/// message per batch, the end-of-stream marker) and compares the result with `bytes`.
fn check_canonical(
    bytes: &[u8],
    schema: &Schema,
    batches: &[RecordBatch],
    what: &str,
) -> Result<()> {
    let corrupt = |message: String| corrupt_as(what, message);
    // The batches are compared in their canonical physical form (zeroed or empty values under
    // NULL, fresh bitmaps): any other bytes under a NULL or beyond a bitmap's length differ.
    let compare = Compare {
        expected: bytes,
        at: 0,
        same: true,
    };
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(compare, schema)
        .map_err(|e| corrupt(format!("re-encoding: {e}")))?;
    for batch in batches {
        writer
            .write(&canonical_batch(batch)?)
            .map_err(|e| corrupt(format!("re-encoding: {e}")))?;
    }
    writer
        .finish()
        .map_err(|e| corrupt(format!("re-encoding: {e}")))?;
    let compare = writer
        .into_inner()
        .map_err(|e| corrupt(format!("re-encoding: {e}")))?;
    if !compare.same || compare.at != bytes.len() {
        return Err(corrupt("the part is not in canonical encoding".into()));
    }
    Ok(())
}

/// Walks a part's IPC message framing and checks every message header (from its flatbuffer,
/// before any body is read): the first message is the schema and every other one an
/// uncompressed record batch of metadata version 5 without custom metadata (no dictionary or
/// other message); bodies lie inside the part, and the end-of-stream marker ends it. With
/// `limit`, only the first `limit` messages are checked.
fn check_messages(bytes: &[u8], limit: Option<usize>, what: &str) -> Result<()> {
    let mut at = 0usize;
    let mut index = 0usize;
    loop {
        if limit.is_some_and(|limit| index >= limit) {
            return Ok(());
        }
        let frame = bytes
            .get(at..at.saturating_add(8))
            .ok_or_else(|| corrupt_as(what, "a message frame is cut short"))?;
        if frame[..4] != IPC_EOS[..4] {
            return Err(corrupt_as(what, "a message lacks its continuation marker"));
        }
        let length = u32::from_le_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
        if length == 0 {
            if at + 8 != bytes.len() {
                return Err(corrupt_as(what, "bytes after the end of the stream"));
            }
            if index < 2 {
                return Err(corrupt_as(
                    what,
                    "a part holds at least one row (a schema and a record batch)",
                ));
            }
            return Ok(());
        }
        let start = at + 8;
        let metadata = bytes
            .get(start..start.saturating_add(length))
            .ok_or_else(|| corrupt_as(what, "a message header exceeds the part"))?;
        let message = arrow_ipc::root_as_message(metadata)
            .map_err(|e| corrupt_as(what, format!("message {index} header: {e}")))?;
        if message.version() != arrow_ipc::MetadataVersion::V5 {
            return Err(corrupt_as(
                what,
                format!("message {index} is not metadata version 5"),
            ));
        }
        if message.custom_metadata().is_some() {
            return Err(corrupt_as(
                what,
                format!("message {index} carries custom metadata"),
            ));
        }
        let header = message.header_type();
        match (index, header) {
            (0, arrow_ipc::MessageHeader::Schema) => {}
            (0, _) => return Err(corrupt_as(what, "the first message is not the schema")),
            (_, arrow_ipc::MessageHeader::RecordBatch) => {
                let batch = message.header_as_record_batch().ok_or_else(|| {
                    corrupt_as(what, format!("message {index} has no record batch"))
                })?;
                if batch.compression().is_some() {
                    return Err(corrupt_as(
                        what,
                        format!("message {index} is compressed (parts are uncompressed)"),
                    ));
                }
            }
            (_, other) => {
                return Err(corrupt_as(
                    what,
                    format!(
                        "message {index} is a {:?}, not a record batch",
                        other.variant_name().unwrap_or("unknown message")
                    ),
                ))
            }
        }
        let body = usize::try_from(message.bodyLength())
            .map_err(|_| corrupt_as(what, format!("message {index} has a negative body length")))?;
        at = start
            .checked_add(length)
            .and_then(|end| end.checked_add(body))
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| corrupt_as(what, format!("message {index} body exceeds the part")))?;
        index += 1;
    }
}

/// Checks every value of a decoded batch against its field beyond Arrow's own validation (which
/// refuses a NULL in a non-nullable field): a decimal must fit its precision.
fn check_values(batch: &RecordBatch, what: &str) -> Result<()> {
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        if let arrow_schema::DataType::Decimal128(precision, _) = field.data_type() {
            use arrow_array::cast::AsArray as _;
            column
                .as_primitive::<arrow_array::types::Decimal128Type>()
                .validate_decimal_precision(*precision)
                .map_err(|e| corrupt_as(what, format!("column {}: {e}", field.name())))?;
        }
    }
    Ok(())
}

/// Checks a part's stream schema: one metadata entry (the canonical header), and exactly the
/// header spec's fields with no field metadata; with `expected`, the spec and partition.
fn check_schema(
    schema: &SchemaRef,
    expected: Option<ExpectedPart<'_>>,
) -> Result<RowExchangeHeaderV1> {
    let metadata = schema.metadata();
    let text = match (metadata.len(), metadata.get(ROW_EXCHANGE_HEADER_KEY)) {
        (1, Some(text)) => text,
        _ => {
            return Err(corrupt(format!(
                "the schema metadata is not exactly the {ROW_EXCHANGE_HEADER_KEY} header"
            )))
        }
    };
    let header = RowExchangeHeaderV1::from_json(text).map_err(corrupt)?;
    if let Some(expected) = expected {
        if header.spec != *expected.spec {
            return Err(corrupt(format!(
                "schema fingerprint {} is not the expected {}",
                header.schema_fingerprint,
                expected.spec.fingerprint()
            )));
        }
        if header.partition != expected.partition {
            return Err(corrupt(format!(
                "the part declares partition {}, expected {}",
                header.partition, expected.partition
            )));
        }
    }
    let want = exchange_schema(&header.spec);
    let same = schema.fields().len() == want.fields().len()
        && schema.fields().iter().zip(want.fields()).all(|(a, b)| {
            a.name() == b.name()
                && a.data_type() == b.data_type()
                && a.is_nullable() == b.is_nullable()
                && a.metadata().is_empty()
        });
    if !same {
        return Err(corrupt("the stream schema is not the header spec's fields"));
    }
    Ok(header)
}

/// Encodes `batches` (already of `partition`, in the exchange schema) as one part exactly as
/// the sink's encoder does. For tests, fixtures and the coordinator's checks; executors encode
/// through [`super::encoder::Encoder`].
pub fn encode_part(
    spec: &RowExchangeSpecV3,
    partition: u32,
    batches: &[RecordBatch],
) -> Result<Bytes> {
    let header = RowExchangeHeaderV1::new(spec, partition).to_json();
    let schema = Schema::new_with_metadata(
        exchange_schema(spec).fields().clone(),
        std::collections::HashMap::from([(ROW_EXCHANGE_HEADER_KEY.to_string(), header)]),
    );
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &schema)?;
    for batch in batches {
        writer.write(&canonical_batch(batch)?)?;
    }
    writer.finish()?;
    Ok(Bytes::from(writer.into_inner()?))
}

/// Reads and checks only a part's header (its first IPC message: the schema and metadata),
/// without its rows: cheap enough for a reader that decodes the part fully next.
pub fn inspect_header(bytes: &[u8]) -> Result<RowExchangeHeaderV1> {
    check_schema(&schema_message(bytes, PART)?, None)
}

/// Decodes only a part's first IPC message (its header checked first), which must be the
/// stream schema, for a codec sharing the row exchange's framing (`what` names it in errors).
pub(crate) fn schema_message(bytes: &[u8], what: &str) -> Result<SchemaRef> {
    let corrupt = |message: String| corrupt_as(what, message);
    check_messages(bytes, Some(1), what)?;
    let length = bytes
        .get(4..8)
        .filter(|_| bytes.get(..4) == Some(&IPC_EOS[..4]))
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("no schema message".into()))?;
    let end = usize::try_from(length)
        .ok()
        .and_then(|n| n.checked_add(8))
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| corrupt("the schema message exceeds the part".into()))?;
    let mut buffer = Buffer::from_slice_ref(&bytes[..end]);
    let mut decoder = StreamDecoder::new();
    if decoder
        .decode(&mut buffer)
        .map_err(|e| corrupt(format!("Arrow IPC: {e}")))?
        .is_some()
    {
        return Err(corrupt("a record batch before the schema".into()));
    }
    decoder
        .schema()
        .ok_or_else(|| corrupt("no schema message".into()))
}

/// The part inspector of a reader that decodes every part fully itself (a join): it checks the
/// header against the manifest entry's partition and returns the declared fingerprint; the
/// reader's [`decode_part`] then checks every row and the row count.
#[derive(Debug, Default, Clone, Copy)]
pub struct RowExchangeHeaderInspector;

impl PartInspector for RowExchangeHeaderInspector {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        if codec != PartCodecV3::RowExchangeV1 {
            return Err(format!("{codec:?} parts are not row exchange parts"));
        }
        inspect_header(bytes)
            .map(|h| h.schema_fingerprint)
            .map_err(|e| e.message)
    }

    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        if entry.codec != PartCodecV3::RowExchangeV1 {
            return Err(format!(
                "{:?} parts are not row exchange parts",
                entry.codec
            ));
        }
        let header = inspect_header(bytes).map_err(|e| e.message)?;
        if header.partition != entry.partition {
            return Err(format!(
                "the part declares partition {}, its entry {}",
                header.partition, entry.partition
            ));
        }
        Ok(header.schema_fingerprint)
    }
}

/// The consumer's part inspector for row exchange parts: decodes and verifies the whole part
/// ([`decode_part`]: header, schema, every row's partition), then checks it against its
/// manifest entry (partition, rows) and returns its declared fingerprint.
#[derive(Debug, Default, Clone, Copy)]
pub struct RowExchangePartInspector;

impl PartInspector for RowExchangePartInspector {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        if codec != PartCodecV3::RowExchangeV1 {
            return Err(format!("{codec:?} parts are not row exchange parts"));
        }
        decode_part(&Bytes::copy_from_slice(bytes), None)
            .map(|p| p.header.schema_fingerprint)
            .map_err(|e| e.message)
    }

    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        if entry.codec != PartCodecV3::RowExchangeV1 {
            return Err(format!(
                "{:?} parts are not row exchange parts",
                entry.codec
            ));
        }
        let part = decode_part(&Bytes::copy_from_slice(bytes), None).map_err(|e| e.message)?;
        if part.header.partition != entry.partition {
            return Err(format!(
                "the part declares partition {}, its entry {}",
                part.header.partition, entry.partition
            ));
        }
        if part.rows != entry.rows {
            return Err(format!(
                "the part holds {} rows, its entry records {}",
                part.rows, entry.rows
            ));
        }
        Ok(part.header.schema_fingerprint)
    }
}
