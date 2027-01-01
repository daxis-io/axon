//! Admission and session accounting for caller-supplied Arrow IPC tables.

use std::{collections::BTreeSet, io::Cursor, mem::size_of};

use arrow_array::{
    types::{Decimal128Type, DecimalType},
    Decimal128Array, RecordBatch,
};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::{root_as_message, DateUnit, Endianness, Field, MessageHeader, Precision, Type};
use arrow_schema::SchemaRef;
use query_contract::{
    QueryError, QueryErrorCode, QueryResource, QueryResourceDetails, QueryResourceReason,
};
use wasm_datafusion_poc::WasmDataFusionEngine;
use wasm_query_runtime::runtime_target;

use crate::BrowserDataFusionSession;

/// Largest input accepted by default. This matches the browser-safe Arrow IPC result bound.
pub const DEFAULT_ARROW_IPC_TABLE_MAX_INPUT_BYTES: u64 = 8 * 1024 * 1024;
/// Largest decoded, in-memory size of one table by default.
pub const DEFAULT_ARROW_IPC_TABLE_MAX_RETAINED_BYTES: u64 = 32 * 1024 * 1024;
/// Largest row count of one table by default.
pub const DEFAULT_ARROW_IPC_TABLE_MAX_ROWS: u64 = 1_000_000;
/// Largest decoded size summed over every Arrow IPC table in one session by default.
pub const DEFAULT_ARROW_IPC_TABLE_AGGREGATE_RETAINED_BYTES: u64 = 64 * 1024 * 1024;
/// Largest flatbuffer message metadata accepted. Real schema and record-batch headers are far
/// smaller, so a larger declared length is treated as malformed before any allocation.
pub const MAX_ARROW_IPC_TABLE_METADATA_BYTES: u64 = 1024 * 1024;
/// Longest accepted table name.
pub const MAX_ARROW_IPC_TABLE_NAME_BYTES: usize = 63;

const MAX_TABLES: usize = 32;
const MAX_COLUMNS: usize = 256;
const MAX_BATCHES: u64 = 1024;
const CONTINUATION_MARKER: [u8; 4] = [0xff; 4];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArrowIpcTableLimits {
    /// Largest accepted input stream, in bytes.
    pub max_input_bytes: u64,
    /// Largest decoded size of this table, in bytes.
    pub max_retained_bytes: u64,
    /// Largest row count of this table.
    pub max_rows: u64,
    /// Largest decoded size summed over every Arrow IPC table in the session, in bytes.
    pub max_aggregate_retained_bytes: u64,
}

impl Default for ArrowIpcTableLimits {
    fn default() -> Self {
        Self {
            max_input_bytes: DEFAULT_ARROW_IPC_TABLE_MAX_INPUT_BYTES,
            max_retained_bytes: DEFAULT_ARROW_IPC_TABLE_MAX_RETAINED_BYTES,
            max_rows: DEFAULT_ARROW_IPC_TABLE_MAX_ROWS,
            max_aggregate_retained_bytes: DEFAULT_ARROW_IPC_TABLE_AGGREGATE_RETAINED_BYTES,
        }
    }
}

impl ArrowIpcTableLimits {
    /// Checks the upload size before the browser copies the input into Wasm.
    pub fn validate_input_bytes(&self, input_bytes: u64) -> Result<(), QueryError> {
        if input_bytes > self.max_input_bytes {
            return Err(resource_exhausted(format!(
                "Arrow IPC table input is {input_bytes} bytes, above the {} byte limit",
                self.max_input_bytes
            )));
        }
        Ok(())
    }

    fn validate(&self) -> Result<(), QueryError> {
        if self.max_input_bytes == 0
            || self.max_retained_bytes == 0
            || self.max_rows == 0
            || self.max_aggregate_retained_bytes == 0
        {
            return Err(invalid_request(
                "Arrow IPC table limits must all be positive",
            ));
        }
        let maximum = Self::default();
        if self.max_input_bytes > maximum.max_input_bytes
            || self.max_retained_bytes > maximum.max_retained_bytes
            || self.max_rows > maximum.max_rows
            || self.max_aggregate_retained_bytes > maximum.max_aggregate_retained_bytes
        {
            return Err(invalid_request(
                "Arrow IPC table limits may only lower the default limits",
            ));
        }
        if self.max_retained_bytes > self.max_aggregate_retained_bytes {
            return Err(invalid_request(
                "Arrow IPC table max_retained_bytes must not exceed max_aggregate_retained_bytes",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArrowIpcTableSummary {
    pub name: String,
    pub row_count: u64,
    pub batch_count: u64,
    /// Decoded in-memory size counted against the session aggregate.
    pub retained_bytes: u64,
    pub input_bytes: u64,
}

struct DecodedTable {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    row_count: u64,
    batch_count: u64,
    retained_bytes: u64,
}

impl BrowserDataFusionSession {
    /// Registers a table from a complete Arrow IPC stream.
    ///
    /// Every check runs before the table is registered. A rejected stream leaves no partial table
    /// and does not disturb an existing table with the same name.
    pub async fn register_arrow_ipc_table(
        &mut self,
        name: &str,
        ipc_bytes: &[u8],
        limits: ArrowIpcTableLimits,
    ) -> Result<ArrowIpcTableSummary, QueryError> {
        validate_arrow_ipc_table_name(name)?;
        limits.validate()?;
        self.ensure_table_name_available(name)?;

        let input_bytes = ipc_bytes.len() as u64;
        limits.validate_input_bytes(input_bytes)?;

        if self.arrow_ipc_tables.len() >= MAX_TABLES {
            return Err(resource_exhausted(format!(
                "Arrow IPC table count exceeds the {MAX_TABLES} table session limit"
            )));
        }
        let admission = validate_stream(ipc_bytes, limits.max_rows)?;
        let remaining = limits
            .max_aggregate_retained_bytes
            .saturating_sub(self.arrow_ipc_retained_bytes());
        let decoded = decode_stream(
            ipc_bytes,
            admission,
            limits.max_retained_bytes.min(remaining),
        )?;

        let summary = ArrowIpcTableSummary {
            name: name.to_string(),
            row_count: decoded.row_count,
            batch_count: decoded.batch_count,
            retained_bytes: decoded.retained_bytes,
            input_bytes,
        };
        self.datafusion
            .register_record_batches(name, decoded.schema, decoded.batches)
            .await?;
        self.arrow_ipc_tables
            .insert(name.to_string(), summary.clone());
        Ok(summary)
    }

    /// Returns the admission summary for an open Arrow IPC table.
    pub fn arrow_ipc_table(&self, name: &str) -> Option<&ArrowIpcTableSummary> {
        self.arrow_ipc_tables.get(name)
    }

    pub fn arrow_ipc_table_count(&self) -> usize {
        self.arrow_ipc_tables.len()
    }

    /// Total decoded size of every registered Arrow IPC table.
    pub fn arrow_ipc_retained_bytes(&self) -> u64 {
        self.arrow_ipc_tables
            .values()
            .map(|summary| summary.retained_bytes)
            .sum()
    }

    /// Disposes an Arrow IPC table: it is removed from the session and deregistered from
    /// DataFusion, so later SQL that names it fails as a missing table. Returns `false` when no
    /// Arrow IPC table has this name.
    ///
    /// If deregistration fails, the table is restored and the error is returned.
    pub fn dispose_arrow_ipc_table(&mut self, name: &str) -> Result<bool, QueryError> {
        let Some(record) = self.arrow_ipc_tables.remove(name) else {
            return Ok(false);
        };
        match self.datafusion.deregister_table(name) {
            Ok(_) => Ok(true),
            Err(error) => {
                self.arrow_ipc_tables.insert(name.to_string(), record);
                Err(error)
            }
        }
    }

    pub(crate) fn ensure_snapshot_name_available(&self, name: &str) -> Result<(), QueryError> {
        if self
            .arrow_ipc_tables
            .keys()
            .chain(
                self.tables
                    .keys()
                    .chain(self.canonical_tables.keys())
                    .filter(|key| key.as_str() != name),
            )
            .any(|registered| WasmDataFusionEngine::table_names_match(registered, name))
        {
            return Err(duplicate_table(name));
        }
        Ok(())
    }

    fn ensure_table_name_available(&self, name: &str) -> Result<(), QueryError> {
        if self
            .tables
            .keys()
            .chain(self.canonical_tables.keys())
            .any(|registered| WasmDataFusionEngine::table_names_match(registered, name))
            || self.arrow_ipc_tables.contains_key(name)
            || self
                .datafusion
                .table_names()
                .iter()
                .any(|registered| registered == name)
        {
            return Err(duplicate_table(name));
        }
        Ok(())
    }
}

fn validate_arrow_ipc_table_name(name: &str) -> Result<(), QueryError> {
    let mut bytes = name.bytes();
    let first_ok = matches!(bytes.next(), Some(b'a'..=b'z' | b'_'));
    let valid = first_ok
        && name.len() <= MAX_ARROW_IPC_TABLE_NAME_BYTES
        && bytes.all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_'));
    if valid {
        return Ok(());
    }
    Err(invalid_request(format!(
        "Arrow IPC table name must be 1 to {MAX_ARROW_IPC_TABLE_NAME_BYTES} characters: \
         a lower-case ASCII letter or underscore, then lower-case letters, digits, or underscores"
    )))
}

struct StreamAdmission {
    rows: u64,
    batches: u64,
    schema_bytes: u64,
}

// Arrow's reader allocates from declared lengths and assumes valid schema types and buffer
// ranges. Check those before it sees the stream, and reject compression before any decode.
fn validate_stream(bytes: &[u8], max_rows: u64) -> Result<StreamAdmission, QueryError> {
    let mut offset = 0;
    let mut columns = Vec::new();
    let mut admission = StreamAdmission {
        rows: 0,
        batches: 0,
        schema_bytes: 0,
    };
    loop {
        let mut prefix = take_array::<4>(bytes, offset, "message length prefix")?;
        offset += 4;
        if prefix == CONTINUATION_MARKER {
            prefix = take_array::<4>(bytes, offset, "message length prefix")?;
            offset += 4;
        }
        let meta_len = usize::try_from(i32::from_le_bytes(prefix))
            .map_err(|_| invalid_request("Arrow IPC message has a negative metadata length"))?;
        if meta_len == 0 {
            if offset != bytes.len() || columns.is_empty() {
                return Err(invalid_request(
                    "Arrow IPC stream needs one schema and an end marker with no trailing bytes",
                ));
            }
            return Ok(admission);
        }
        if meta_len as u64 > MAX_ARROW_IPC_TABLE_METADATA_BYTES {
            return Err(resource_exhausted(
                "Arrow IPC message metadata exceeds 1 MiB",
            ));
        }
        let metadata = take_slice(bytes, offset, meta_len, "message metadata")?;
        offset += meta_len;
        let message = root_as_message(metadata).map_err(map_arrow_ipc_error)?;
        let body_len = usize::try_from(message.bodyLength())
            .map_err(|_| invalid_request("Arrow IPC message body length is out of range"))?;
        take_slice(bytes, offset, body_len, "message body")?;
        offset += body_len;

        match message.header_type() {
            MessageHeader::Schema if columns.is_empty() && body_len == 0 => {
                let schema = message
                    .header_as_schema()
                    .ok_or_else(|| invalid_request("Arrow IPC message has no schema header"))?;
                let fields = schema
                    .fields()
                    .ok_or_else(|| invalid_request("Arrow IPC schema has no field vector"))?;
                if fields.is_empty() || fields.len() > MAX_COLUMNS {
                    return Err(invalid_request(format!(
                        "Arrow IPC schema must have 1 to {MAX_COLUMNS} columns"
                    )));
                }
                if schema.endianness() != Endianness::Little
                    || schema.custom_metadata().is_some_and(|m| !m.is_empty())
                {
                    return Err(unsupported(
                        "Arrow IPC requires little-endian data without custom schema metadata",
                    ));
                }
                let mut names = BTreeSet::new();
                for field in fields {
                    let name = field
                        .name()
                        .filter(|name| !name.is_empty())
                        .ok_or_else(|| invalid_request("Arrow IPC column name is empty"))?;
                    if !names.insert(name) {
                        return Err(invalid_request("Arrow IPC column names must be unique"));
                    }
                    columns.push(column_buffers(field)?);
                    admission.schema_bytes +=
                        (size_of::<arrow_schema::Field>() + name.len()) as u64;
                }
                admission.schema_bytes += size_of::<arrow_schema::Schema>() as u64;
            }
            MessageHeader::RecordBatch if !columns.is_empty() => {
                let batch = message.header_as_record_batch().ok_or_else(|| {
                    invalid_request("Arrow IPC message has no record batch header")
                })?;
                if batch.compression().is_some() {
                    return Err(unsupported(
                        "compressed Arrow IPC record batches are not supported",
                    ));
                }
                let rows = u64::try_from(batch.length())
                    .map_err(|_| invalid_request("Arrow IPC batch row count is negative"))?;
                admission.rows = admission
                    .rows
                    .checked_add(rows)
                    .filter(|total| *total <= max_rows)
                    .ok_or_else(|| {
                        resource_exhausted(format!(
                            "Arrow IPC table exceeds the {max_rows} row limit"
                        ))
                    })?;
                admission.batches += 1;
                if admission.batches > MAX_BATCHES {
                    return Err(resource_exhausted(format!(
                        "Arrow IPC table exceeds the {MAX_BATCHES} batch limit"
                    )));
                }
                validate_batch(batch, &columns, body_len)?;
            }
            MessageHeader::Schema | MessageHeader::RecordBatch => {
                return Err(invalid_request(
                    "Arrow IPC stream requires one schema before any record batches",
                ));
            }
            other => {
                return Err(unsupported(format!(
                    "Arrow IPC message type {other:?} is not supported"
                )))
            }
        }
    }
}

// Restrict the flat schema before fb_to_schema, which panics on invalid scalar parameters.
fn column_buffers(field: Field<'_>) -> Result<usize, QueryError> {
    if field.dictionary().is_some()
        || field
            .children()
            .is_some_and(|children| !children.is_empty())
        || field
            .custom_metadata()
            .is_some_and(|metadata| !metadata.is_empty())
    {
        return Err(unsupported(
            "Arrow IPC input requires flat, dictionary-free columns without custom metadata",
        ));
    }
    let count = match field.type_type() {
        Type::Null => 0,
        Type::Bool => 2,
        Type::Int
            if field
                .type_as_int()
                .is_some_and(|t| matches!(t.bitWidth(), 8 | 16 | 32 | 64)) =>
        {
            2
        }
        Type::FloatingPoint
            if field.type_as_floating_point().is_some_and(|t| {
                matches!(t.precision(), Precision::SINGLE | Precision::DOUBLE)
            }) =>
        {
            2
        }
        Type::Date
            if field
                .type_as_date()
                .is_some_and(|t| t.unit() == DateUnit::DAY) =>
        {
            2
        }
        Type::Decimal
            if field.type_as_decimal().is_some_and(|t| {
                t.bitWidth() == 128
                    && (1..=38).contains(&t.precision())
                    && (-128..=t.precision()).contains(&t.scale())
            }) =>
        {
            2
        }
        Type::Utf8 | Type::LargeUtf8 | Type::Binary | Type::LargeBinary => 3,
        other => {
            return Err(unsupported(format!(
                "Arrow IPC column type {other:?} or its parameters are not supported"
            )))
        }
    };
    Ok(count)
}

fn validate_batch(
    batch: arrow_ipc::RecordBatch<'_>,
    columns: &[usize],
    body_len: usize,
) -> Result<(), QueryError> {
    let invalid = || invalid_request("Arrow IPC record batch has invalid nodes or buffer ranges");
    let nodes = batch.nodes().ok_or_else(invalid)?;
    let buffers = batch.buffers().ok_or_else(invalid)?;
    if nodes.len() != columns.len()
        || buffers.len() != columns.iter().sum::<usize>()
        || batch
            .variadicBufferCounts()
            .is_some_and(|counts| !counts.is_empty())
    {
        return Err(invalid());
    }

    let mut end = 0;
    for buffer in buffers {
        let start = usize::try_from(buffer.offset()).map_err(|_| invalid())?;
        let length = usize::try_from(buffer.length()).map_err(|_| invalid())?;
        // A malformed stream could otherwise alias one body range into many decoded buffers.
        if start < end {
            return Err(invalid());
        }
        end = start
            .checked_add(length)
            .filter(|end| *end <= body_len)
            .ok_or_else(invalid)?;
    }

    let mut index = 0;
    for (node, count) in nodes.iter().zip(columns) {
        let rows = node.length();
        let nulls = node.null_count();
        if rows != batch.length()
            || !(0..=rows).contains(&nulls)
            || (*count != 0 && nulls > 0 && buffers.get(index).length() < (rows + 7) / 8)
        {
            return Err(invalid());
        }
        index += count;
    }
    Ok(())
}

fn decode_stream(
    bytes: &[u8],
    admission: StreamAdmission,
    max_retained_bytes: u64,
) -> Result<DecodedTable, QueryError> {
    // The safe reader builds each flat array with validate_data, including all variable-width
    // offsets and UTF-8. The record-batch loop adds the Decimal128 precision check.
    let mut reader =
        StreamReader::try_new(Cursor::new(bytes), None).map_err(map_arrow_ipc_error)?;
    let schema = reader.schema();
    let mut batches = Vec::new();
    let mut retained_bytes = admission.schema_bytes;
    let limit_error = || {
        resource_exhausted(format!(
            "Arrow IPC table exceeds the {max_retained_bytes} available retained bytes",
        ))
    };
    if retained_bytes > max_retained_bytes {
        return Err(limit_error());
    }
    for batch in &mut reader {
        let batch = batch.map_err(map_arrow_ipc_error)?;
        retained_bytes = retained_bytes
            .checked_add((size_of::<RecordBatch>() + batch.get_array_memory_size()) as u64)
            .filter(|total| *total <= max_retained_bytes)
            .ok_or_else(limit_error)?;
        for column in batch.columns() {
            if let Some(decimal) = column.as_any().downcast_ref::<Decimal128Array>() {
                if decimal.iter().flatten().any(|value| {
                    !Decimal128Type::is_valid_decimal_precision(value, decimal.precision())
                }) {
                    return Err(invalid_request(
                        "Arrow IPC Decimal128 value exceeds its declared precision",
                    ));
                }
            }
        }
        batches.push(batch);
    }
    Ok(DecodedTable {
        schema,
        batches,
        row_count: admission.rows,
        batch_count: admission.batches,
        retained_bytes,
    })
}

fn take_slice<'a>(
    bytes: &'a [u8],
    offset: usize,
    len: usize,
    what: &str,
) -> Result<&'a [u8], QueryError> {
    let end = offset
        .checked_add(len)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| invalid_request(format!("Arrow IPC stream is truncated in {what}")))?;
    Ok(&bytes[offset..end])
}

fn take_array<const N: usize>(
    bytes: &[u8],
    offset: usize,
    what: &str,
) -> Result<[u8; N], QueryError> {
    let mut array = [0_u8; N];
    array.copy_from_slice(take_slice(bytes, offset, N, what)?);
    Ok(array)
}

fn map_arrow_ipc_error(error: impl std::fmt::Display) -> QueryError {
    invalid_request(format!("malformed Arrow IPC stream: {error}"))
}

fn duplicate_table(name: &str) -> QueryError {
    invalid_request(format!(
        "browser DataFusion session already has a table named '{name}'"
    ))
}

fn invalid_request(message: impl Into<String>) -> QueryError {
    QueryError::new(QueryErrorCode::InvalidRequest, message, runtime_target())
}

fn unsupported(message: impl Into<String>) -> QueryError {
    QueryError::new(
        QueryErrorCode::UnsupportedFeature,
        message,
        runtime_target(),
    )
}

fn resource_exhausted(message: impl Into<String>) -> QueryError {
    QueryError::new(QueryErrorCode::ResourceExhausted, message, runtime_target())
        .with_resource_details(QueryResourceDetails {
            resource: QueryResource::OperatorMemory,
            reason: QueryResourceReason::QuotaExceeded,
        })
}
