//! Reading export parts back: the schema a part declares and its rows.
//!
//! [`inspect_part`] trusts nothing the part says without checking it: it recomputes the schema
//! fingerprint from the embedded output schema and partition columns, and checks that the
//! file's own Arrow schema is exactly the output schema without the partition columns.
//! [`decode_part`] returns the part's rows in the full output schema, rebuilding column
//! partitions from the manifest's typed partition values (Delta style: they are not in the file).
use std::sync::Arc;

use arrow_array::{
    new_null_array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use axon_scan_task::ScalarV1;
use base64::Engine as _;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::metadata::ParquetMetaDataReader;

use super::encoder::{META_OUTPUT_SCHEMA, META_PARTITION_COLUMNS, META_SCHEMA_FINGERPRINT};
use super::schema::{canonical_schema, schema_fingerprint};
use crate::error::{LeafError, Result};

/// What a verified part declares.
#[derive(Debug, Clone, PartialEq)]
pub struct PartSchema {
    pub fingerprint: String,
    /// The full output schema (partition columns included).
    pub output: SchemaRef,
    pub partition_columns: Vec<String>,
}

/// Reads and verifies the schema a Parquet export part declares.
///
/// Cheap: it decodes only the footer (the last `8 + footer length` bytes, borrowed, never the
/// column data), so acceptance can inspect every part. Size and SHA-256 are the caller's checks.
pub fn inspect_part(bytes: &[u8]) -> std::result::Result<PartSchema, String> {
    let n = bytes.len();
    if n < 12 || &bytes[..4] != b"PAR1" || &bytes[n - 4..] != b"PAR1" {
        return Err("not a Parquet file (magic)".into());
    }
    let footer = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().expect("4 bytes")) as usize;
    let start = n
        .checked_sub(8 + footer)
        .filter(|s| *s >= 4)
        .ok_or("Parquet footer length exceeds the file")?;
    let metadata = ParquetMetaDataReader::decode_metadata(&bytes[start..n - 8])
        .map_err(|e| format!("parquet footer: {e}"))?;
    let file = metadata.file_metadata();
    let kv = file.key_value_metadata();
    let get = |key: &str| {
        kv.and_then(|kv| kv.iter().find(|e| e.key == key))
            .and_then(|e| e.value.clone())
            .ok_or_else(|| format!("missing {key} metadata"))
    };
    let declared = get(META_SCHEMA_FINGERPRINT)?;
    let output = decode_schema(&get(META_OUTPUT_SCHEMA)?)?;
    let partition_columns: Vec<String> = serde_json::from_str(&get(META_PARTITION_COLUMNS)?)
        .map_err(|e| format!("{META_PARTITION_COLUMNS}: {e}"))?;
    let actual =
        schema_fingerprint(output.fields(), &partition_columns).map_err(|e| e.to_string())?;
    if actual != declared {
        return Err(format!(
            "declared fingerprint {declared} is not its schema's fingerprint {actual}"
        ));
    }
    let file_schema = parquet_to_arrow_schema(file.schema_descr(), kv)
        .map_err(|e| format!("part schema: {e}"))?;
    let expected: Fields = output
        .fields()
        .iter()
        .filter(|f| !partition_columns.contains(f.name()))
        .cloned()
        .collect();
    if expected.len() + partition_columns.len() != output.fields().len() {
        return Err("partition columns are not all output columns".into());
    }
    let file_text = canonical_schema(file_schema.fields(), &[]).map_err(|e| e.to_string())?;
    let expected_text = canonical_schema(&expected, &[]).map_err(|e| e.to_string())?;
    if file_text != expected_text {
        return Err(
            "the file schema is not the output schema without its partition columns".into(),
        );
    }
    Ok(PartSchema {
        fingerprint: actual,
        output: Arc::new(Schema::new(
            output
                .fields()
                .iter()
                .map(|f| {
                    f.as_ref()
                        .clone()
                        .with_metadata(std::collections::HashMap::new())
                })
                .collect::<Vec<Field>>(),
        )),
        partition_columns,
    })
}

fn decode_schema(encoded: &str) -> std::result::Result<Schema, String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|e| format!("{META_OUTPUT_SCHEMA}: {e}"))?;
    arrow_ipc::convert::try_schema_from_ipc_buffer(&bytes)
        .map_err(|e| format!("{META_OUTPUT_SCHEMA}: {e}"))
}

/// The part's rows in its full output schema. `partition_values` are the manifest entry's
/// values, one per partition column (column partitioning only).
pub fn decode_part(
    bytes: Bytes,
    partition_values: Option<&[ScalarV1]>,
) -> Result<(PartSchema, Vec<RecordBatch>)> {
    let schema = inspect_part(&bytes).map_err(LeafError::corrupt)?;
    let values = partition_values.unwrap_or_default();
    if values.len() != schema.partition_columns.len() {
        return Err(LeafError::corrupt(format!(
            "{} partition values for {} partition columns",
            values.len(),
            schema.partition_columns.len()
        )));
    }
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch?;
        let n = batch.num_rows();
        let columns = schema
            .output
            .fields()
            .iter()
            .map(
                |f| match schema.partition_columns.iter().position(|c| c == f.name()) {
                    Some(j) => scalar_column(&values[j], f.data_type(), n),
                    None => batch.column_by_name(f.name()).cloned().ok_or_else(|| {
                        LeafError::corrupt(format!("part has no column {}", f.name()))
                    }),
                },
            )
            .collect::<Result<Vec<_>>>()?;
        out.push(RecordBatch::try_new(schema.output.clone(), columns)?);
    }
    Ok((schema, out))
}

/// `n` copies of a partition value as a column of type `dt`.
pub fn scalar_column(value: &ScalarV1, dt: &DataType, n: usize) -> Result<ArrayRef> {
    let array: ArrayRef = match value {
        ScalarV1::Null => return Ok(new_null_array(dt, n)),
        ScalarV1::Boolean(b) => Arc::new(BooleanArray::from(vec![*b; n])),
        ScalarV1::Int64(v) => Arc::new(Int64Array::from_value(*v, n)),
        ScalarV1::Decimal128 {
            value,
            precision,
            scale,
        } => {
            let v: i128 = value
                .parse()
                .map_err(|_| LeafError::corrupt(format!("decimal partition value {value}")))?;
            Arc::new(
                Decimal128Array::from_value(v, n).with_precision_and_scale(*precision, *scale)?,
            )
        }
        ScalarV1::Utf8(s) => Arc::new(StringArray::from_iter_values(std::iter::repeat_n(s, n))),
        ScalarV1::Binary(b) => {
            let b = base64::engine::general_purpose::STANDARD
                .decode(b)
                .map_err(|e| LeafError::corrupt(format!("binary partition value: {e}")))?;
            Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(b, n)))
        }
        ScalarV1::Date32(d) => Arc::new(Date32Array::from_value(*d, n)),
        ScalarV1::TimestampMicros { value, tz } => {
            Arc::new(TimestampMicrosecondArray::from_value(*value, n).with_timezone_opt(tz.clone()))
        }
        ScalarV1::Float64(_) => {
            return Err(LeafError::unsupported("float partition values"));
        }
    };
    if array.data_type() == dt {
        return Ok(array);
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(&array, dt, &options)
        .map_err(|e| LeafError::corrupt(format!("partition value for a {dt} column: {e}")))
}
