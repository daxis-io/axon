//! Baseline-only comparison of query IPC against independently typed literals.
//! Reuses the pinned Variant decoder; the framing guard also rejects ignored suffixes.
use arrow::array::{Array, BinaryArray, Int32Array, StructArray};
use arrow_ipc::reader::StreamReader;
use parquet::variant::{Variant, VariantMetadata};
use serde_json::{Map, Value, json};
use std::{
    error::Error,
    fs::File,
    io::{Cursor, Read},
    path::Path,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn little(bytes: &[u8], start: usize, width: usize) -> Result<usize> {
    let end = start.checked_add(width).ok_or("Variant length overflow")?;
    Ok(bytes
        .get(start..end)
        .ok_or("truncated Variant framing")?
        .iter()
        .enumerate()
        .fold(0, |n, (i, b)| n | (usize::from(*b) << (i * 8))))
}

// Only framing is inspected here. The pinned decoder owns strings, keys and values.
fn exact_value(bytes: &[u8], depth: usize) -> Result<()> {
    if depth > 64 {
        return Err("Variant nesting exceeds comparator bound".into());
    }
    let h = *bytes.first().ok_or("empty Variant value")?;
    let size = match h & 3 {
        0 => match h >> 2 {
            0..=2 => 1,
            3 => 2,
            4 => 3,
            5 | 11 => 5,
            6 | 7 => 9,
            16 => 5usize
                .checked_add(little(bytes, 1, 4)?)
                .ok_or("Variant length overflow")?,
            _ => return Err("undeclared Variant subtype in comparator".into()),
        },
        1 => 1 + usize::from(h >> 2),
        kind => {
            let object = kind == 2;
            let count_width = if h & (if object { 64 } else { 16 }) != 0 {
                4
            } else {
                1
            };
            let count = little(bytes, 1, count_width)?;
            let offset_width = usize::from((h >> 2) & 3) + 1;
            let ids_bytes = if object {
                count
                    .checked_mul(usize::from((h >> 4) & 3) + 1)
                    .ok_or("Variant length overflow")?
            } else {
                0
            };
            let offsets_start = (1 + count_width)
                .checked_add(ids_bytes)
                .ok_or("Variant length overflow")?;
            let entries = count.checked_add(1).ok_or("Variant length overflow")?;
            let values_start = offsets_start
                .checked_add(
                    entries
                        .checked_mul(offset_width)
                        .ok_or("Variant length overflow")?,
                )
                .ok_or("Variant length overflow")?;
            let values = bytes
                .get(values_start..)
                .ok_or("truncated Variant offsets")?;
            let mut offsets = (0..entries)
                .map(|i| little(bytes, offsets_start + i * offset_width, offset_width))
                .collect::<Result<Vec<_>>>()?;
            if offsets[count] != values.len() {
                return Err("Variant value has trailing or missing bytes".into());
            }
            if object {
                offsets[..count].sort_unstable();
            }
            if offsets[0] != 0 {
                return Err("Variant child spans contain padding".into());
            }
            for pair in offsets.windows(2) {
                if pair[0] >= pair[1] {
                    return Err("invalid Variant child span".into());
                }
                exact_value(
                    values
                        .get(pair[0]..pair[1])
                        .ok_or("invalid Variant child bounds")?,
                    depth + 1,
                )?;
            }
            bytes.len()
        }
    };
    if bytes.len() != size {
        return Err("Variant value has trailing or missing bytes".into());
    }
    Ok(())
}

fn logical(value: Variant<'_, '_>, depth: usize) -> Result<Value> {
    if depth > 64 {
        return Err("Variant nesting exceeds comparator bound".into());
    }
    Ok(match value {
        Variant::Null => json!({"type":"null"}),
        Variant::Int8(n) => json!({"type":"integer","value":n.to_string()}),
        Variant::Int16(n) => json!({"type":"integer","value":n.to_string()}),
        Variant::Int32(n) => json!({"type":"integer","value":n.to_string()}),
        Variant::Int64(n) => json!({"type":"integer","value":n.to_string()}),
        Variant::BooleanTrue => json!({"type":"boolean","value":true}),
        Variant::BooleanFalse => json!({"type":"boolean","value":false}),
        Variant::Double(n) => json!({"type":"double","ieee754_be":format!("{:016x}",n.to_bits())}),
        Variant::Date(n) => json!({"type":"date","value":n.to_string()}),
        Variant::String(n) => json!({"type":"string","value":n}),
        Variant::ShortString(n) => json!({"type":"string","value":n.as_str()}),
        Variant::List(n) => {
            json!({"type":"array","elements":n.iter().map(|v|logical(v,depth+1)).collect::<Result<Vec<_>>>()?})
        }
        Variant::Object(n) => {
            let mut fields = Map::new();
            for (k, v) in n.iter() {
                if fields.insert(k.into(), logical(v, depth + 1)?).is_some() {
                    return Err("duplicate Variant field".into());
                }
            }
            json!({"type":"object","fields":fields})
        }
        _ => return Err("undeclared Variant subtype in comparator".into()),
    })
}

fn bounded(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err("comparator input must be a regular file".into());
    }
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err("comparator input byte bound exceeded".into());
    }
    Ok(bytes)
}

fn check(packets: &Path, id: &str, ipc: &Path) -> Result<Value> {
    let document: Value = serde_json::from_slice(&bounded(packets, 4 * 1024 * 1024)?)?;
    let cells = document["cells"].as_array().ok_or("missing packet cells")?;
    let mut matching = cells.iter().filter(|c| c["id"].as_str() == Some(id));
    let cell = matching.next().ok_or("unknown packet cell")?;
    if matching.next().is_some() {
        return Err("duplicate packet cell".into());
    }
    let expected = cell["expected_logical_rows"]
        .as_array()
        .ok_or("missing typed rows")?;
    if expected.len() > 100_000 {
        return Err("comparator row bound exceeded".into());
    }
    let bytes = bounded(ipc, 8 * 1024 * 1024)?;
    let mut cursor = Cursor::new(bytes.as_slice());
    let mut reader = StreamReader::try_new(&mut cursor, None)?;
    let schema = reader.schema();
    if serde_json::to_value(schema.as_ref())? != cell["expected_output_schema"]
        || schema.fields().len() != 2
        || schema.field(0).name() != "id"
    {
        return Err("full Arrow output schema mismatch".into());
    }
    let column = schema.field(1).name();
    let mut count = 0;
    for batch in reader.by_ref() {
        let batch = batch?;
        if batch.schema() != schema {
            return Err("batch schema mismatch".into());
        }
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("ID column is not Int32")?;
        let variants = batch
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("Variant column is not a struct")?;
        let metadata = variants
            .column_by_name("metadata")
            .and_then(|a| a.as_any().downcast_ref::<BinaryArray>())
            .ok_or("missing Variant metadata")?;
        let values = variants
            .column_by_name("value")
            .and_then(|a| a.as_any().downcast_ref::<BinaryArray>())
            .ok_or("missing Variant value")?;
        for index in 0..batch.num_rows() {
            let reference = expected.get(count).ok_or("unexpected extra row")?;
            let value = if variants.is_null(index) {
                json!({"sql_null":true})
            } else {
                if metadata.is_null(index) || values.is_null(index) {
                    return Err("null Variant child in nonnull value".into());
                }
                let m = metadata.value(index);
                let v = values.value(index);
                if VariantMetadata::try_new(m)?.size() != m.len() {
                    return Err("Variant metadata has trailing bytes".into());
                }
                exact_value(v, 0)?;
                logical(Variant::try_new(m, v)?, 0)?
            };
            let mut row = Map::new();
            row.insert(
                "id".into(),
                if ids.is_null(index) {
                    Value::Null
                } else {
                    json!(ids.value(index))
                },
            );
            row.insert(column.clone(), value);
            if Value::Object(row) != *reference {
                return Err(format!("typed logical row mismatch at {count}").into());
            }
            count += 1;
        }
    }
    drop(reader);
    if cursor.position() != bytes.len() as u64 {
        return Err("trailing Arrow IPC bytes".into());
    }
    if count != expected.len() {
        return Err("missing result rows".into());
    }
    Ok(
        json!({"status":"passed","cell_id":id,"rows":count,"full_schema_verified":true,"typed_values_verified":true}),
    )
}

fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 3 {
        return Err("usage: variant_ipc_oracle <packets.json> <cell-id> <result.arrow>".into());
    }
    println!(
        "{}",
        check(Path::new(&args[0]), &args[1], Path::new(&args[2]))?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ignored_variant_suffixes_are_rejected() {
        for valid in [
            vec![12, 34],
            vec![5, b'x'],
            vec![64, 1, 0, 0, 0, b'x'],
            vec![3, 1, 0, 2, 12, 34],
            vec![2, 1, 0, 0, 2, 12, 34],
        ] {
            exact_value(&valid, 0).unwrap();
            let mut padded = valid;
            padded.push(0);
            assert!(exact_value(&padded, 0).is_err());
        }
        assert!(exact_value(&[3, 1, 0, 3, 12, 34, 0], 0).is_err());
        assert!(exact_value(&[2, 1, 0, 0, 3, 12, 34, 0], 0).is_err());
        exact_value(&[24, 34, 0, 0, 0, 0, 0, 0, 0], 0).unwrap();
        // Object fields may refer to values in a different physical order.
        exact_value(&[2, 2, 0, 1, 2, 0, 4, 12, 34, 12, 35], 0).unwrap();
        let mut nested = vec![0];
        for _ in 0..65 {
            let size = nested.len() as u32;
            let mut parent = vec![15, 1, 0, 0, 0, 0];
            parent.extend_from_slice(&size.to_le_bytes());
            parent.extend(nested);
            nested = parent;
        }
        assert!(exact_value(&nested, 0).is_err());
    }
    #[test]
    fn logical_values_preserve_types_and_ignore_integer_storage_width() {
        assert_eq!(
            logical(Variant::Int8(34), 0).unwrap(),
            json!({"type":"integer","value":"34"})
        );
        assert_eq!(
            logical(Variant::Int8(34), 0).unwrap(),
            logical(Variant::Int64(34), 0).unwrap()
        );
        assert_eq!(logical(Variant::Null, 0).unwrap(), json!({"type":"null"}));
        assert_ne!(
            logical(Variant::Double(-0.0), 0).unwrap(),
            logical(Variant::Double(0.0), 0).unwrap()
        );
        assert_eq!(
            logical(Variant::String("iceberg"), 0).unwrap(),
            json!({"type":"string","value":"iceberg"})
        );
        assert!(logical(Variant::Int8(1), 65).is_err());
        assert!(logical(Variant::Binary(b"unsupported"), 0).is_err());
    }
}
