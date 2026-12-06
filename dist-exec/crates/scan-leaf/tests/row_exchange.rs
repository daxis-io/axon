//! `axon-row-exchange-v1` parts: the pinned golden part (Arrow IPC bytes), fail-closed decoding
//! (a foreign fingerprint or partition, a wrong-partition row, a changed schema, a truncated or
//! extended stream, an empty part), the part inspectors against manifest entries, and
//! deterministic encoding.
//!
//! The golden lives with the other version 3 fixtures (`scan-task/tests/fixtures/v3/`);
//! regenerate it deliberately with `BLESS_V3_GOLDENS=1` and review the diff.
use std::sync::Arc;

use arrow_array::{
    BooleanArray, Decimal128Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use axon_object_commit::PartInspector;
use axon_scan_leaf::export::row_exchange::{
    decode_part, encode_part, exchange_schema, inspect_header, ExpectedPart,
};
use axon_scan_leaf::export::{RowExchangeHeaderInspector, RowExchangePartInspector};
use axon_scan_task::v3::*;
use axon_scan_task::{partition_of, KeyHashV2, LeafErrorKindV1, ScalarV1};
use bytes::Bytes;

const P: u32 = 4;

/// `k bigint, s string, d decimal(10,2), t timestamp UTC, b boolean`, keyed on `(k, s)`.
fn spec() -> RowExchangeSpecV3 {
    let field = |name: &str, data_type| RowFieldV3 {
        name: name.into(),
        nullable: true,
        data_type,
    };
    RowExchangeSpecV3 {
        fields: vec![
            field("k", RowTypeV3::Int64),
            field("s", RowTypeV3::Utf8),
            field(
                "d",
                RowTypeV3::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
            ),
            field(
                "t",
                RowTypeV3::TimestampMicros {
                    tz: Some("UTC".into()),
                },
            ),
            field("b", RowTypeV3::Boolean),
        ],
        key_columns: vec!["k".into(), "s".into()],
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types: vec![JoinKeyTypeV3::Int64, JoinKeyTypeV3::Utf8],
            num_partitions: P,
        },
    }
}

/// `n` rows whose `(k, s)` keys hash to `partition` (NULL keys included when they land there).
fn rows(partition: u32, n: usize) -> RecordBatch {
    let mut k = Vec::new();
    let mut s = Vec::new();
    for i in 0i64.. {
        if k.len() == n {
            break;
        }
        let key = (i % 5 != 3).then_some(i);
        let text = (i % 7 != 2).then(|| format!("s{}", i % 13));
        let scalars = [
            key.map_or(ScalarV1::Null, ScalarV1::Int64),
            text.clone().map_or(ScalarV1::Null, ScalarV1::Utf8),
        ];
        if partition_of(&scalars, P) == partition {
            k.push(key);
            s.push(text);
        }
    }
    let n = k.len() as i64;
    RecordBatch::try_new(
        exchange_schema(&spec()),
        vec![
            Arc::new(Int64Array::from(k)),
            Arc::new(StringArray::from(s)),
            Arc::new(
                Decimal128Array::from(
                    (0..n)
                        .map(|i| Some(i128::from(i) * 101 - 50))
                        .collect::<Vec<_>>(),
                )
                .with_precision_and_scale(10, 2)
                .unwrap(),
            ),
            Arc::new(
                TimestampMicrosecondArray::from((0..n).map(|i| i * 1_000_003).collect::<Vec<_>>())
                    .with_timezone("UTC"),
            ),
            Arc::new(BooleanArray::from(
                (0..n)
                    .map(|i| (i % 3 != 0).then_some(i % 2 == 0))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn corrupt(
    r: Result<axon_scan_leaf::export::row_exchange::DecodedPart, axon_scan_leaf::LeafError>,
) -> String {
    let e = r.expect_err("refused");
    assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{}", e.message);
    e.message
}

fn entry(partition: u32, rows: u64, bytes: &[u8]) -> PartEntryV3 {
    PartEntryV3 {
        key: "x/0000000002/00000000000000000000.rows".into(),
        partition,
        partition_values: None,
        sequence: 0,
        codec: PartCodecV3::RowExchangeV1,
        rows,
        bytes: bytes.len() as u64,
        checksum: ChecksumV3::sha256("0".repeat(64)),
    }
}

#[test]
fn golden_part_is_pinned_and_decodes_to_its_rows() {
    let path = format!(
        "{}/../scan-task/tests/fixtures/v3/row-exchange-part.rows",
        env!("CARGO_MANIFEST_DIR")
    );
    let batches = vec![rows(2, 5), rows(2, 3)];
    let encoded = encode_part(&spec(), 2, &batches).unwrap();
    if std::env::var_os("BLESS_V3_GOLDENS").is_some() {
        std::fs::write(&path, &encoded).unwrap();
    }
    let fixture = Bytes::from(std::fs::read(&path).unwrap());
    assert_eq!(fixture, encoded, "encoding changed");
    let decoded = decode_part(
        &fixture,
        Some(ExpectedPart {
            spec: &spec(),
            partition: 2,
        }),
    )
    .unwrap();
    assert_eq!(decoded.header, RowExchangeHeaderV1::new(&spec(), 2));
    assert_eq!(decoded.rows, 8);
    assert_eq!(decoded.batches.len(), 2);
    for (got, want) in decoded.batches.iter().zip(&batches) {
        assert_eq!(got.columns(), want.columns());
        assert_eq!(got.schema().fields(), want.schema().fields());
    }
    assert_eq!(inspect_header(&fixture).unwrap(), decoded.header);
    // Both inspectors accept it against its entry and return the spec's fingerprint.
    for inspector in [
        &RowExchangePartInspector as &dyn PartInspector,
        &RowExchangeHeaderInspector,
    ] {
        assert_eq!(
            inspector
                .inspect_entry(&entry(2, 8, &fixture), &fixture)
                .unwrap(),
            spec().fingerprint()
        );
        assert_eq!(
            inspector
                .schema_fingerprint(PartCodecV3::RowExchangeV1, &fixture)
                .unwrap(),
            spec().fingerprint()
        );
        assert!(inspector
            .schema_fingerprint(PartCodecV3::Parquet, &fixture)
            .is_err());
    }
    // Encoding is deterministic: the same rows give the same bytes.
    assert_eq!(encode_part(&spec(), 2, &batches).unwrap(), encoded);
}

#[test]
fn decoding_fails_closed() {
    let expected = |partition| {
        Some(ExpectedPart {
            spec: Box::leak(Box::new(spec())),
            partition,
        })
    };
    let good = encode_part(&spec(), 1, &[rows(1, 6)]).unwrap();
    decode_part(&good, expected(1)).unwrap();
    // Another partition, or another spec (so another fingerprint), than the reader's.
    assert!(corrupt(decode_part(&good, expected(2))).contains("partition"));
    let mut other = spec();
    other.routing.num_partitions = 8;
    let foreign = encode_part(&other, 1, &[rows(1, 1)]).unwrap();
    assert!(corrupt(decode_part(&foreign, expected(1))).contains("fingerprint"));
    // A row whose key hashes elsewhere, under a header that claims this partition.
    let wrong = encode_part(&spec(), 1, &[rows(1, 3), rows(3, 1)]).unwrap();
    let message = corrupt(decode_part(&wrong, expected(1)));
    assert!(message.contains("row 3 hashes to partition 3"), "{message}");
    assert!(corrupt(decode_part(&wrong, None)).contains("hashes to partition"));
    // Truncated, extended, empty and headerless streams.
    assert!(
        corrupt(decode_part(&good.slice(..good.len() - 8), expected(1))).contains("end-of-stream")
    );
    assert!(!corrupt(decode_part(&good.slice(..good.len() - 40), expected(1))).is_empty());
    let mut longer = good.to_vec();
    longer.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]);
    corrupt(decode_part(&Bytes::from(longer), expected(1)));
    let empty = encode_part(&spec(), 1, &[]).unwrap();
    assert!(corrupt(decode_part(&empty, expected(1))).contains("at least one row"));
    corrupt(decode_part(&Bytes::new(), None));
    corrupt(decode_part(
        &Bytes::from_static(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]),
        None,
    ));
    // A changed header text (not canonical, so the header is refused).
    let text = RowExchangeHeaderV1::new(&spec(), 1).to_json();
    let at = good
        .windows(text.len())
        .position(|w| w == text.as_bytes())
        .unwrap();
    let mut edited = good.to_vec();
    edited[at + 2] = b'K';
    corrupt(decode_part(&Bytes::from(edited), None));
    // A stream whose schema is not the spec's fields (a type changed) or carries extra metadata.
    let schema = |metadata: std::collections::HashMap<String, String>, decimal: bool| {
        let mut fields: Vec<arrow_schema::Field> = exchange_schema(&spec())
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        if !decimal {
            fields[2] =
                arrow_schema::Field::new("d", arrow_schema::DataType::Decimal128(12, 2), true);
        }
        Arc::new(arrow_schema::Schema::new_with_metadata(fields, metadata))
    };
    let header =
        std::collections::HashMap::from([(ROW_EXCHANGE_HEADER_KEY.to_string(), text.clone())]);
    let write = |schema: Arc<arrow_schema::Schema>| {
        let batch = rows(1, 2);
        let batch = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(schema.fields().clone())),
            batch
                .columns()
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    if i == 2 && schema.field(2).data_type() != c.data_type() {
                        arrow_cast::cast(c, schema.field(2).data_type()).unwrap()
                    } else {
                        c.clone()
                    }
                })
                .collect(),
        )
        .unwrap();
        let mut w = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &schema).unwrap();
        w.write(&batch).unwrap();
        w.finish().unwrap();
        Bytes::from(w.into_inner().unwrap())
    };
    write(schema(header.clone(), true));
    assert!(decode_part(&write(schema(header.clone(), true)), expected(1)).is_ok());
    assert!(corrupt(decode_part(
        &write(schema(header.clone(), false)),
        expected(1)
    ))
    .contains("schema"));
    let mut extra = header.clone();
    extra.insert("other".into(), "x".into());
    assert!(corrupt(decode_part(&write(schema(extra, true)), expected(1))).contains("metadata"));
    assert!(
        corrupt(decode_part(&write(schema(Default::default(), true)), None)).contains("metadata")
    );
}

#[test]
fn inspectors_check_parts_against_their_entries() {
    let part = encode_part(&spec(), 3, &[rows(3, 4)]).unwrap();
    for inspector in [
        &RowExchangePartInspector as &dyn PartInspector,
        &RowExchangeHeaderInspector,
    ] {
        // The entry's partition must be the header's.
        assert!(inspector.inspect_entry(&entry(2, 4, &part), &part).is_err());
        let mut parquet = entry(3, 4, &part);
        parquet.codec = PartCodecV3::Parquet;
        assert!(inspector.inspect_entry(&parquet, &part).is_err());
    }
    // The full inspector also checks the row count (the header inspector leaves it to the
    // reader, which decodes the part in full) and every row's partition.
    assert!(RowExchangePartInspector
        .inspect_entry(&entry(3, 5, &part), &part)
        .is_err());
    let wrong = encode_part(&spec(), 3, &[rows(3, 2), rows(0, 1)]).unwrap();
    assert!(RowExchangePartInspector
        .inspect_entry(&entry(3, 3, &wrong), &wrong)
        .is_err());
    assert!(RowExchangeHeaderInspector
        .inspect_entry(&entry(3, 3, &wrong), &wrong)
        .is_ok());
    // The exchange inspector of the coordinator dispatches row exchange parts to the full one.
    assert!(axon_scan_leaf::export::ExchangePartInspector
        .inspect_entry(&entry(3, 3, &wrong), &wrong)
        .is_err());
    assert_eq!(
        axon_scan_leaf::export::ExchangePartInspector
            .inspect_entry(&entry(3, 4, &part), &part)
            .unwrap(),
        spec().fingerprint()
    );
}

/// A part has one accepted byte form, and every value is checked against its field: the same
/// rows written with another IPC alignment, an empty record batch, or a NULL in a non-nullable
/// field are refused.
#[test]
fn one_byte_form_and_values_checked_against_the_schema() {
    let spec = spec();
    let header = RowExchangeHeaderV1::new(&spec, 1).to_json();
    let schema = |spec: &RowExchangeSpecV3, header: String| {
        arrow_schema::Schema::new_with_metadata(
            exchange_schema(spec).fields().clone(),
            std::collections::HashMap::from([(ROW_EXCHANGE_HEADER_KEY.to_string(), header)]),
        )
    };
    let expected = Some(ExpectedPart {
        spec: &spec,
        partition: 1,
    });
    // The same rows at 8-byte alignment decode but are not the canonical (64-byte) encoding.
    let options =
        arrow_ipc::writer::IpcWriteOptions::try_new(8, false, arrow_ipc::MetadataVersion::V5)
            .unwrap();
    let mut w = arrow_ipc::writer::StreamWriter::try_new_with_options(
        Vec::new(),
        &schema(&spec, header.clone()),
        options,
    )
    .unwrap();
    w.write(&rows(1, 7)).unwrap();
    w.finish().unwrap();
    let aligned8 = Bytes::from(w.into_inner().unwrap());
    assert_ne!(aligned8, encode_part(&spec, 1, &[rows(1, 7)]).unwrap());
    assert!(corrupt(decode_part(&aligned8, expected)).contains("canonical"));
    // An empty record batch between two others.
    let with_empty = encode_part(
        &spec,
        1,
        &[
            rows(1, 2),
            RecordBatch::new_empty(exchange_schema(&spec)),
            rows(1, 2),
        ],
    )
    .unwrap();
    assert!(corrupt(decode_part(&with_empty, expected)).contains("empty record batch"));
    // A NULL in a field the spec declares non-nullable.
    let mut strict = spec.clone();
    strict.fields[2].nullable = false;
    let header = RowExchangeHeaderV1::new(&strict, 1).to_json();
    let batch = rows(1, 3);
    let mut values = batch.columns().to_vec();
    values[2] = Arc::new(
        Decimal128Array::from(vec![Some(1i128), None, Some(3)])
            .with_precision_and_scale(10, 2)
            .unwrap(),
    );
    let batch = RecordBatch::try_new(batch.schema(), values).unwrap();
    let mut w =
        arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &schema(&strict, header)).unwrap();
    w.write(&batch).unwrap();
    w.finish().unwrap();
    let nulls = Bytes::from(w.into_inner().unwrap());
    let message = corrupt(decode_part(
        &nulls,
        Some(ExpectedPart {
            spec: &strict,
            partition: 1,
        }),
    ));
    assert!(message.contains("non-nullable"), "{message}");
}

/// J2: a value under a NULL has one physical form (zeroed or empty): a part with the same
/// visible rows but other bytes under a NULL is refused, while the encoder writes the canonical
/// form whatever the input buffers hold.
#[test]
fn values_under_null_have_one_byte_form() {
    use arrow_array::Array;
    use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    let spec = spec();
    let clean = rows(1, 40);
    let n = clean.num_rows();
    // Same visible values, other bytes under NULLs: the decimal `d` gets NULLs (with values
    // under them) on odd rows; the string key `s` keeps its NULLs (a key's nullity decides its
    // partition) with text under them.
    let d = clean
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    let dirty_d = Decimal128Array::new(
        ScalarBuffer::from((0..n).map(|i| d.value(i) + 777).collect::<Vec<i128>>()),
        Some(NullBuffer::from(
            (0..n).map(|i| i % 2 == 0).collect::<Vec<_>>(),
        )),
    )
    .with_precision_and_scale(10, 2)
    .unwrap();
    let s = clean
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(s.null_count() > 0, "the key has NULLs to put bytes under");
    let texts: Vec<String> = (0..n)
        .map(|i| {
            if s.is_null(i) {
                "garbage".into()
            } else {
                s.value(i).into()
            }
        })
        .collect();
    let dirty_s = StringArray::new(
        OffsetBuffer::from_lengths(texts.iter().map(String::len)),
        texts.concat().into_bytes().into(),
        s.nulls().cloned(),
    );
    let mut columns = clean.columns().to_vec();
    columns[1] = Arc::new(dirty_s);
    columns[2] = Arc::new(dirty_d);
    let dirty = RecordBatch::try_new(clean.schema(), columns).unwrap();
    // The encoder writes the canonical form: zeroed and empty under every NULL.
    let canonical = encode_part(&spec, 1, std::slice::from_ref(&dirty)).unwrap();
    let decoded = decode_part(
        &canonical,
        Some(ExpectedPart {
            spec: &spec,
            partition: 1,
        }),
    )
    .unwrap();
    let back = &decoded.batches[0];
    let d = back
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    let s = back
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    for i in 0..n {
        if d.is_null(i) {
            assert_eq!(d.values()[i], 0, "row {i}");
        }
        if s.is_null(i) {
            assert_eq!(s.value_length(i), 0, "row {i}");
        }
    }
    // The raw writer keeps the bytes under the NULLs: the same visible rows, refused.
    let header = RowExchangeHeaderV1::new(&spec, 1).to_json();
    let schema = arrow_schema::Schema::new_with_metadata(
        exchange_schema(&spec).fields().clone(),
        std::collections::HashMap::from([(ROW_EXCHANGE_HEADER_KEY.to_string(), header)]),
    );
    let mut w = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &schema).unwrap();
    w.write(&dirty).unwrap();
    w.finish().unwrap();
    let raw = Bytes::from(w.into_inner().unwrap());
    assert_ne!(raw, canonical);
    let message = corrupt(decode_part(
        &raw,
        Some(ExpectedPart {
            spec: &spec,
            partition: 1,
        }),
    ));
    assert!(message.contains("canonical"), "{message}");
}

/// J3: every decimal value must fit its field's precision.
#[test]
fn decimals_must_fit_their_precision() {
    let mut spec = spec();
    spec.fields[2].data_type = RowTypeV3::Decimal128 {
        precision: 2,
        scale: 0,
    };
    let batch = rows(1, 3);
    let mut columns = batch.columns().to_vec();
    columns[2] = Arc::new(
        Decimal128Array::from(vec![Some(1i128), Some(100), Some(-99)])
            .with_precision_and_scale(2, 0)
            .unwrap(),
    );
    let schema = exchange_schema(&spec);
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    let part = encode_part(&spec, 1, &[batch]).unwrap();
    let message = corrupt(decode_part(
        &part,
        Some(ExpectedPart {
            spec: &spec,
            partition: 1,
        }),
    ));
    assert!(message.contains("precision"), "{message}");
    assert!(RowExchangePartInspector
        .inspect_entry(&entry(1, 3, &part), &part)
        .is_err());
}

/// J4: message headers are checked before any body: a compressed record batch and a dictionary
/// batch are refused.
#[test]
fn compressed_and_dictionary_messages_are_refused_before_their_bodies() {
    let spec = spec();
    let header = RowExchangeHeaderV1::new(&spec, 1).to_json();
    let schema = arrow_schema::Schema::new_with_metadata(
        exchange_schema(&spec).fields().clone(),
        std::collections::HashMap::from([(ROW_EXCHANGE_HEADER_KEY.to_string(), header.clone())]),
    );
    let options = arrow_ipc::writer::IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType::LZ4_FRAME))
        .unwrap();
    let mut w = arrow_ipc::writer::StreamWriter::try_new_with_options(Vec::new(), &schema, options)
        .unwrap();
    w.write(&rows(1, 5)).unwrap();
    w.finish().unwrap();
    let compressed = Bytes::from(w.into_inner().unwrap());
    let message = corrupt(decode_part(&compressed, None));
    assert!(message.contains("compressed"), "{message}");
    // A dictionary-encoded column puts a dictionary batch before the record batch.
    let dict_schema = arrow_schema::Schema::new_with_metadata(
        vec![arrow_schema::Field::new_dictionary(
            "s",
            arrow_schema::DataType::Int32,
            arrow_schema::DataType::Utf8,
            true,
        )],
        std::collections::HashMap::from([(ROW_EXCHANGE_HEADER_KEY.to_string(), header)]),
    );
    let dict: arrow_array::DictionaryArray<arrow_array::types::Int32Type> =
        vec!["a", "b", "a"].into_iter().collect();
    let batch = RecordBatch::try_new(Arc::new(dict_schema.clone()), vec![Arc::new(dict)]).unwrap();
    let mut w = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &dict_schema).unwrap();
    w.write(&batch).unwrap();
    w.finish().unwrap();
    let with_dictionary = Bytes::from(w.into_inner().unwrap());
    let message = corrupt(decode_part(&with_dictionary, None));
    assert!(message.contains("DictionaryBatch"), "{message}");
}
