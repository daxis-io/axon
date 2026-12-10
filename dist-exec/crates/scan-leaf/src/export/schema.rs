//! The export schema contract: the canonical text of an output schema and its fingerprint.
//!
//! A version 3 sink names its output by `schema_fingerprint`, the SHA-256 (lowercase hex) of
//! [`canonical_schema`]: the output columns in projection order (name, nullability and type,
//! recursively; field metadata is ignored) followed by the partition columns that column
//! partitioning moves out of the part files. The text is built by hand, never through a JSON map,
//! so it does not depend on `serde_json` features that may differ between the Worker (wasm32)
//! and native builds.
//!
//! ```text
//! {"fields":[{"name":"id","nullable":true,"type":"int64"}, ...],"partition_columns":["day"]}
//! ```
//!
//! Types: `boolean`, `int8`..`int64`, `float32`, `float64`, `date32`, `utf8`, `binary`,
//! `{"decimal128":{"precision":p,"scale":s}}`, `{"decimal256":{"precision":p,"scale":s}}` (finalized
//! aggregates only), `{"timestamp":{"unit":"us","tz":null|"UTC"}}`,
//! `{"list":<field>}`, `{"map":{"entries":<field>,"sorted":b}}` and `{"struct":[<field>...]}`
//! (the types a leaf produces for Delta columns). Any other type is unsupported.
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use sha2::{Digest, Sha256};

use crate::error::{LeafError, Result};

/// The canonical text of an output schema whose `partition_columns` are carried as manifest
/// partition values instead of part-file columns.
pub fn canonical_schema(fields: &Fields, partition_columns: &[String]) -> Result<String> {
    let mut out = String::from("{\"fields\":[");
    for (i, f) in fields.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        field(&mut out, f)?;
    }
    out.push_str("],\"partition_columns\":[");
    for (i, c) in partition_columns.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        string(&mut out, c);
    }
    out.push_str("]}");
    Ok(out)
}

/// The SHA-256 of [`canonical_schema`], 64 lowercase hex digits.
pub fn schema_fingerprint(fields: &Fields, partition_columns: &[String]) -> Result<String> {
    Ok(sha256_hex(
        canonical_schema(fields, partition_columns)?.as_bytes(),
    ))
}

/// The canonical text of one Arrow type (the `type` of [`canonical_schema`]'s fields), for
/// columns whose type is fingerprinted but whose values are never exchanged (`COUNT` of a list,
/// map or struct column).
pub fn canonical_type(t: &DataType) -> Result<String> {
    let mut out = String::new();
    data_type(&mut out, t)?;
    Ok(out)
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest.iter() {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    out
}

fn string(out: &mut String, s: &str) {
    // A JSON string literal; serde_json's string escaping has no feature-dependent behaviour.
    out.push_str(&serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into()));
}

fn field(out: &mut String, f: &Field) -> Result<()> {
    out.push_str("{\"name\":");
    string(out, f.name());
    out.push_str(",\"nullable\":");
    out.push_str(if f.is_nullable() { "true" } else { "false" });
    out.push_str(",\"type\":");
    data_type(out, f.data_type())?;
    out.push('}');
    Ok(())
}

fn data_type(out: &mut String, t: &DataType) -> Result<()> {
    let simple = match t {
        // Only the row placeholder of a part file without output columns has this type.
        DataType::Null => "\"null\"",
        DataType::Boolean => "\"boolean\"",
        DataType::Int8 => "\"int8\"",
        DataType::Int16 => "\"int16\"",
        DataType::Int32 => "\"int32\"",
        DataType::Int64 => "\"int64\"",
        // Never a Delta column type: only a window's `ROW_NUMBER()` column (DataFusion 56's
        // non-null `UInt64`) has it, in a RowNumber task's Parquet parts.
        DataType::UInt64 => "\"uint64\"",
        DataType::Float32 => "\"float32\"",
        DataType::Float64 => "\"float64\"",
        DataType::Date32 => "\"date32\"",
        DataType::Utf8 => "\"utf8\"",
        DataType::Binary => "\"binary\"",
        DataType::Decimal128(p, s) => {
            out.push_str(&format!(
                "{{\"decimal128\":{{\"precision\":{p},\"scale\":{s}}}}}"
            ));
            return Ok(());
        }
        // Never a Delta column type: only finalized aggregates (DataFusion 56's `AVG` of a
        // decimal with precision above 34) produce it, in a FinalAggregate's Parquet parts.
        DataType::Decimal256(p, s) => {
            out.push_str(&format!(
                "{{\"decimal256\":{{\"precision\":{p},\"scale\":{s}}}}}"
            ));
            return Ok(());
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            out.push_str("{\"timestamp\":{\"unit\":\"us\",\"tz\":");
            match tz {
                Some(tz) => string(out, tz),
                None => out.push_str("null"),
            }
            out.push_str("}}");
            return Ok(());
        }
        DataType::List(f) => {
            out.push_str("{\"list\":");
            field(out, f)?;
            out.push('}');
            return Ok(());
        }
        DataType::Map(f, sorted) => {
            out.push_str("{\"map\":{\"entries\":");
            field(out, f)?;
            out.push_str(if *sorted {
                ",\"sorted\":true}}"
            } else {
                ",\"sorted\":false}}"
            });
            return Ok(());
        }
        DataType::Struct(fields) => {
            out.push_str("{\"struct\":[");
            for (i, f) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                field(out, f)?;
            }
            out.push_str("]}");
            return Ok(());
        }
        other => {
            return Err(LeafError::unsupported(format!(
                "exporting a {other} column (no canonical export type)"
            )))
        }
    };
    out.push_str(simple);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn canonical_text_is_stable_and_ignores_metadata() {
        let fields = Fields::from(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            )
            .with_metadata(std::collections::HashMap::from([(
                "k".to_string(),
                "v".to_string(),
            )])),
            Field::new(
                "l",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                true,
            ),
            Field::new("d", DataType::Decimal128(10, 2), true),
        ]);
        let text = canonical_schema(&fields, &["d".into()]).unwrap();
        assert_eq!(
            text,
            r#"{"fields":[{"name":"id","nullable":false,"type":"int64"},{"name":"ts","nullable":true,"type":{"timestamp":{"unit":"us","tz":"UTC"}}},{"name":"l","nullable":true,"type":{"list":{"name":"element","nullable":true,"type":"utf8"}}},{"name":"d","nullable":true,"type":{"decimal128":{"precision":10,"scale":2}}}],"partition_columns":["d"]}"#
        );
        let fp = schema_fingerprint(&fields, &["d".into()]).unwrap();
        assert_eq!(fp.len(), 64);
        assert_ne!(fp, schema_fingerprint(&fields, &[]).unwrap());
        assert!(canonical_schema(
            &Fields::from(vec![Field::new("x", DataType::LargeUtf8, true)]),
            &[]
        )
        .is_err());
    }
}
