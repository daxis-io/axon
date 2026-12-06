//! Reading export parts back: the schema and rows a part declares, and its rows.
//!
//! [`inspect_part`] trusts nothing the part says without checking it: it recomputes the schema
//! fingerprint from the embedded output schema and partition columns, checks that the file's own
//! Arrow schema is exactly the output schema without the partition columns (or the row
//! placeholder when nothing else remains), and reports the footer's row count, which callers
//! compare with the manifest entry. [`decode_part`] returns the part's rows in the full output
//! schema, rebuilding column partitions from the manifest's typed partition values (Delta style:
//! they are not in the file), with each value's variant checked against its column's type.
use std::sync::Arc;

use arrow_array::{
    new_null_array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Int16Array,
    Int32Array, Int64Array, Int8Array, RecordBatch, RecordBatchOptions, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use axon_scan_task::v3::PartEntryV3;
use axon_scan_task::ScalarV1;
use base64::Engine as _;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::metadata::ParquetMetaDataReader;

use super::encoder::{
    META_OUTPUT_SCHEMA, META_PARTITION_COLUMNS, META_SCHEMA_FINGERPRINT, ROW_PLACEHOLDER,
};
use super::schema::{canonical_schema, schema_fingerprint};
use crate::error::{LeafError, Result};

/// What a verified part declares.
#[derive(Debug, Clone, PartialEq)]
pub struct PartSchema {
    pub fingerprint: String,
    /// The full output schema (partition columns included).
    pub output: SchemaRef,
    pub partition_columns: Vec<String>,
    /// The rows the Parquet footer records (every row group's rows, summed).
    pub rows: u64,
}

/// The footer bytes of a Parquet file, with overflow-free bounds: the 8-byte trailer is
/// subtracted first, then the footer length (a `u32`, which fits `usize` on every target).
fn footer(bytes: &[u8]) -> std::result::Result<&[u8], String> {
    let n = bytes.len();
    if n < 12 || bytes.get(..4) != Some(b"PAR1") || bytes.get(n - 4..) != Some(b"PAR1") {
        return Err("not a Parquet file (magic)".into());
    }
    let trailer = n - 8;
    let length = bytes
        .get(trailer..n - 4)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(u32::from_le_bytes)
        .ok_or("Parquet trailer is unreadable")?;
    let length = usize::try_from(length).map_err(|_| "Parquet footer length overflows")?;
    let start = trailer
        .checked_sub(length)
        .filter(|start| *start >= 4)
        .ok_or("Parquet footer length exceeds the file")?;
    bytes
        .get(start..trailer)
        .ok_or_else(|| "Parquet footer is out of bounds".into())
}

/// Reads and verifies the schema and row count a Parquet export part declares.
///
/// Cheap: it decodes only the footer (borrowed, never the column data), so acceptance can
/// inspect every part. Size and SHA-256 are the caller's checks.
pub fn inspect_part(bytes: &[u8]) -> std::result::Result<PartSchema, String> {
    let metadata = ParquetMetaDataReader::decode_metadata(footer(bytes)?)
        .map_err(|e| format!("parquet footer: {e}"))?;
    let file = metadata.file_metadata();
    let rows = u64::try_from(file.num_rows()).map_err(|_| "negative Parquet row count")?;
    let mut group_rows = 0u64;
    for group in metadata.row_groups() {
        let n = u64::try_from(group.num_rows()).map_err(|_| "negative row group row count")?;
        group_rows = group_rows
            .checked_add(n)
            .ok_or("row group row counts overflow")?;
    }
    if group_rows != rows {
        return Err(format!(
            "the footer records {rows} rows but its row groups hold {group_rows}"
        ));
    }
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
    let mut expected: Fields = output
        .fields()
        .iter()
        .filter(|f| !partition_columns.contains(f.name()))
        .cloned()
        .collect();
    if expected.len() + partition_columns.len() != output.fields().len() {
        return Err("partition columns are not all output columns".into());
    }
    if expected.is_empty() {
        expected = Fields::from(vec![Field::new(ROW_PLACEHOLDER, DataType::Null, true)]);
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
        rows,
    })
}

/// [`inspect_part`] plus the checks a manifest entry allows: the footer's rows are the entry's
/// `rows`, and the entry carries one partition value per partition column (none otherwise).
pub fn inspect_entry(entry: &PartEntryV3, bytes: &[u8]) -> std::result::Result<PartSchema, String> {
    let schema = inspect_part(bytes)?;
    if schema.rows != entry.rows {
        return Err(format!(
            "the Parquet footer records {} rows, the manifest entry {}",
            schema.rows, entry.rows
        ));
    }
    if schema.rows == 0 {
        return Err("a part has at least one row".into());
    }
    let values = entry.partition_values.as_deref().unwrap_or_default();
    if values.len() != schema.partition_columns.len() {
        return Err(format!(
            "{} partition values for {} partition columns",
            values.len(),
            schema.partition_columns.len()
        ));
    }
    // Each value must rebuild its column exactly as the decoder will (the same check).
    for (value, column) in values.iter().zip(&schema.partition_columns) {
        let field = schema
            .output
            .field_with_name(column)
            .map_err(|_| format!("partition column {column} is not an output column"))?;
        check_partition_value(value, field)?;
    }
    Ok(schema)
}

/// Whether a partition value can rebuild `field` exactly: the variant the export writes for the
/// field's type, integers within the field's width, decimals with the field's precision and
/// scale (and digits within it), timestamps with the field's zone, and nulls only for nullable
/// fields. [`inspect_entry`] (so acceptance) and [`decode_part`] apply the same rule.
pub fn check_partition_value(value: &ScalarV1, field: &Field) -> std::result::Result<(), String> {
    let dt = field.data_type();
    let fits = match (value, dt) {
        (ScalarV1::Null, _) => field.is_nullable(),
        (ScalarV1::Boolean(_), DataType::Boolean) => true,
        (ScalarV1::Int64(_), DataType::Int64) => true,
        (ScalarV1::Int64(v), DataType::Int32) => i32::try_from(*v).is_ok(),
        (ScalarV1::Int64(v), DataType::Int16) => i16::try_from(*v).is_ok(),
        (ScalarV1::Int64(v), DataType::Int8) => i8::try_from(*v).is_ok(),
        (
            ScalarV1::Decimal128 {
                value,
                precision,
                scale,
            },
            DataType::Decimal128(p, s),
        ) => {
            precision == p
                && scale == s
                && value.parse::<i128>().is_ok_and(|v| {
                    let digits = v.unsigned_abs().checked_ilog10().map_or(1, |d| d + 1);
                    digits <= u32::from(*p)
                })
        }
        (ScalarV1::Utf8(_), DataType::Utf8) => true,
        (ScalarV1::Binary(b), DataType::Binary) => {
            base64::engine::general_purpose::STANDARD.decode(b).is_ok()
        }
        (ScalarV1::Date32(_), DataType::Date32) => true,
        (ScalarV1::TimestampMicros { tz, .. }, DataType::Timestamp(TimeUnit::Microsecond, z)) => {
            tz.as_deref() == z.as_deref()
        }
        _ => false,
    };
    if fits {
        Ok(())
    } else {
        Err(format!(
            "partition value {value:?} does not fit column {} of type {dt}{}",
            field.name(),
            if field.is_nullable() {
                ""
            } else {
                " (not null)"
            }
        ))
    }
}

fn decode_schema(encoded: &str) -> std::result::Result<Schema, String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|e| format!("{META_OUTPUT_SCHEMA}: {e}"))?;
    arrow_ipc::convert::try_schema_from_ipc_buffer(&bytes)
        .map_err(|e| format!("{META_OUTPUT_SCHEMA}: {e}"))
}

/// The part's rows in its full output schema. `partition_values` are the manifest entry's
/// values, one per partition column (column partitioning only). The decoded rows must be the
/// footer's.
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
    let mut decoded = 0u64;
    for batch in reader {
        let batch = batch?;
        let n = batch.num_rows();
        decoded = decoded.saturating_add(n as u64);
        let columns = schema
            .output
            .fields()
            .iter()
            .map(
                |f| match schema.partition_columns.iter().position(|c| c == f.name()) {
                    Some(j) => scalar_column(&values[j], f, n),
                    None => batch.column_by_name(f.name()).cloned().ok_or_else(|| {
                        LeafError::corrupt(format!("part has no column {}", f.name()))
                    }),
                },
            )
            .collect::<Result<Vec<_>>>()?;
        out.push(RecordBatch::try_new_with_options(
            schema.output.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )?);
    }
    if decoded != schema.rows {
        return Err(LeafError::corrupt(format!(
            "decoded {decoded} rows, the footer records {}",
            schema.rows
        )));
    }
    Ok((schema, out))
}

/// `n` copies of a partition value as a column of `field`'s type. The value's variant must be
/// the one the export writes for that type, exactly: integers are `Int64`, narrowed to the
/// field's width only when the value fits; decimals must carry the field's precision and scale;
/// timestamps the field's zone. A null needs a nullable field.
pub fn scalar_column(value: &ScalarV1, field: &Field, n: usize) -> Result<ArrayRef> {
    check_partition_value(value, field).map_err(LeafError::corrupt)?;
    let dt = field.data_type();
    let mismatch = || {
        LeafError::corrupt(format!(
            "partition value {value:?} does not fit column {} of type {dt}",
            field.name()
        ))
    };
    Ok(match (value, dt) {
        (ScalarV1::Null, _) if field.is_nullable() => new_null_array(dt, n),
        (ScalarV1::Boolean(b), DataType::Boolean) => Arc::new(BooleanArray::from(vec![*b; n])),
        (ScalarV1::Int64(v), DataType::Int64) => Arc::new(Int64Array::from_value(*v, n)),
        (ScalarV1::Int64(v), DataType::Int32) => Arc::new(Int32Array::from_value(
            i32::try_from(*v).map_err(|_| mismatch())?,
            n,
        )),
        (ScalarV1::Int64(v), DataType::Int16) => Arc::new(Int16Array::from_value(
            i16::try_from(*v).map_err(|_| mismatch())?,
            n,
        )),
        (ScalarV1::Int64(v), DataType::Int8) => Arc::new(Int8Array::from_value(
            i8::try_from(*v).map_err(|_| mismatch())?,
            n,
        )),
        (
            ScalarV1::Decimal128 {
                value,
                precision,
                scale,
            },
            DataType::Decimal128(p, s),
        ) if precision == p && scale == s => {
            let v: i128 = value.parse().map_err(|_| mismatch())?;
            let array = Decimal128Array::from_value(v, n).with_precision_and_scale(*p, *s)?;
            array
                .validate_decimal_precision(*p)
                .map_err(|_| mismatch())?;
            Arc::new(array)
        }
        (ScalarV1::Utf8(s), DataType::Utf8) => {
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(s, n)))
        }
        (ScalarV1::Binary(b), DataType::Binary) => {
            let b = base64::engine::general_purpose::STANDARD
                .decode(b)
                .map_err(|_| mismatch())?;
            Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(b, n)))
        }
        (ScalarV1::Date32(d), DataType::Date32) => Arc::new(Date32Array::from_value(*d, n)),
        (
            ScalarV1::TimestampMicros { value, tz },
            DataType::Timestamp(TimeUnit::Microsecond, z),
        ) if tz.as_deref() == z.as_deref() => {
            Arc::new(TimestampMicrosecondArray::from_value(*value, n).with_timezone_opt(z.clone()))
        }
        _ => return Err(mismatch()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_footers_fail_without_overflow() {
        let mut file = b"PAR1".to_vec();
        file.extend_from_slice(&[0; 8]);
        // Lengths past the file, including the u32 boundary that wraps a 32-bit `8 + length`.
        for length in [u32::MAX, u32::MAX - 7, 9, 1 << 31] {
            let mut bytes = file.clone();
            bytes.extend_from_slice(&length.to_le_bytes());
            bytes.extend_from_slice(b"PAR1");
            assert!(footer(&bytes).is_err(), "{length}");
            assert!(inspect_part(&bytes).is_err(), "{length}");
        }
        for bytes in [&b""[..], b"PAR1", b"PAR1PAR1", b"PAR1\0\0\0\0PAR1"] {
            assert!(inspect_part(bytes).is_err());
        }
        // A footer that fits exactly, but is not metadata.
        let mut bytes = file.clone();
        bytes.extend_from_slice(&8u32.to_le_bytes());
        bytes.extend_from_slice(b"PAR1");
        assert_eq!(footer(&bytes).unwrap().len(), 8);
        assert!(inspect_part(&bytes).is_err());
    }

    #[test]
    fn partition_values_must_match_their_column_type() {
        let field = |dt: DataType, nullable: bool| Field::new("c", dt, nullable);
        let ok = |v: ScalarV1, f: Field| scalar_column(&v, &f, 2).unwrap();
        assert_eq!(
            ok(ScalarV1::Int64(7), field(DataType::Int8, false)).data_type(),
            &DataType::Int8
        );
        assert!(scalar_column(&ScalarV1::Int64(300), &field(DataType::Int8, false), 1).is_err());
        assert!(scalar_column(&ScalarV1::Int64(1), &field(DataType::Utf8, false), 1).is_err());
        assert!(scalar_column(
            &ScalarV1::Utf8("1".into()),
            &field(DataType::Int64, false),
            1
        )
        .is_err());
        assert!(scalar_column(&ScalarV1::Null, &field(DataType::Utf8, false), 1).is_err());
        assert_eq!(
            ok(ScalarV1::Null, field(DataType::Utf8, true)).null_count(),
            2
        );
        let dec = |p, s| ScalarV1::Decimal128 {
            value: "12345".into(),
            precision: p,
            scale: s,
        };
        ok(dec(10, 2), field(DataType::Decimal128(10, 2), true));
        assert!(scalar_column(&dec(9, 2), &field(DataType::Decimal128(10, 2), true), 1).is_err());
        assert!(scalar_column(&dec(10, 3), &field(DataType::Decimal128(10, 2), true), 1).is_err());
        let digits = ScalarV1::Decimal128 {
            value: "123456".into(),
            precision: 5,
            scale: 0,
        };
        assert!(scalar_column(&digits, &field(DataType::Decimal128(5, 0), true), 1).is_err());
        let ts = |tz: Option<&str>| ScalarV1::TimestampMicros {
            value: 1,
            tz: tz.map(Into::into),
        };
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        ok(ts(Some("UTC")), field(utc.clone(), true));
        assert!(scalar_column(&ts(None), &field(utc, true), 1).is_err());
        assert!(
            scalar_column(&ScalarV1::Float64(1.0), &field(DataType::Float64, true), 1).is_err()
        );
    }
}
