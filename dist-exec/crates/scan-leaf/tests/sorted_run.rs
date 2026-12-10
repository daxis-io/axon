//! `axon-sorted-run-v1`: the sorted-run part codec (the row exchange's Arrow IPC framing with
//! the run's order declared in the header). The golden part is pinned here (it needs Arrow);
//! the header and specs are pinned in `crates/scan-task/tests/contract_v3_sort.rs`.
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_object_commit::PartInspector;
use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits};
use axon_scan_leaf::export::row_exchange::encode_part;
use axon_scan_leaf::export::sorted_run::{encode_run_part, inspect_run_header};
use axon_scan_leaf::export::{
    decode_row_exchange_part, decode_run_part, run_schema, PartFormat, RunOrder,
    SortedRunHeaderInspector, SortedRunPartInspector,
};
use axon_scan_task::v3::*;
use axon_scan_task::{KeyHashV2, LeafErrorKindV1};
use bytes::Bytes;

fn field(name: &str, data_type: RowTypeV3) -> RowFieldV3 {
    RowFieldV3 {
        name: name.into(),
        nullable: true,
        data_type,
    }
}

/// `(id bigint, score double, name string)` ordered by `score DESC NULLS FIRST, id ASC`.
fn spec() -> SortedRunSpecV3 {
    SortedRunSpecV3 {
        fields: vec![
            field("id", RowTypeV3::Int64),
            field("score", RowTypeV3::Float64),
            field("name", RowTypeV3::Utf8),
        ],
        order: vec![
            SortKeyV3 {
                column: "score".into(),
                descending: true,
                nulls_first: true,
            },
            SortKeyV3 {
                column: "id".into(),
                descending: false,
                nulls_first: false,
            },
        ],
    }
}

fn batch(scores: &[Option<f64>], ids: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Float64Array::from(scores.to_vec())),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|i| Some(format!("n{i}")))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// Rows in the declared order: NULL first (descending, NULLS FIRST), then NaN (the greatest
/// float), +inf, 2.5 twice (ties broken by id), 0.0 before -0.0 (total order, descending), -inf.
fn ordered() -> Vec<RecordBatch> {
    vec![
        batch(&[None, Some(f64::NAN), Some(f64::INFINITY)], &[9, 3, 4]),
        batch(
            &[
                Some(2.5),
                Some(2.5),
                Some(0.0),
                Some(-0.0),
                Some(f64::NEG_INFINITY),
            ],
            &[1, 7, 2, 2, 5],
        ),
    ]
}

fn kind(e: axon_scan_leaf::LeafError) -> (LeafErrorKindV1, String) {
    (e.kind, e.message)
}

#[test]
fn golden_part_is_pinned_and_decodes_in_order() {
    let path = format!(
        "{}/../scan-task/tests/fixtures/v3/sorted-run-part.run",
        env!("CARGO_MANIFEST_DIR")
    );
    let encoded = encode_run_part(&spec(), &ordered()).unwrap();
    if std::env::var_os("BLESS_V3_GOLDENS").is_some() {
        std::fs::write(&path, &encoded).unwrap();
    }
    let fixture = Bytes::from(std::fs::read(&path).unwrap());
    assert_eq!(fixture, encoded, "encoding changed");
    let decoded = decode_run_part(&fixture, Some(&spec())).unwrap();
    assert_eq!(decoded.header, SortedRunHeaderV1::new(&spec(), 0));
    assert_eq!(decoded.rows, 8);
    assert_eq!(decoded.batches.len(), 2);
    assert_eq!(inspect_run_header(&fixture).unwrap(), decoded.header);
    // The acceptance inspector decodes it fully against its entry.
    let entry = PartEntryV3 {
        key: "k".into(),
        partition: 0,
        partition_values: None,
        sequence: 0,
        codec: PartCodecV3::SortedRunV1,
        rows: 8,
        bytes: fixture.len() as u64,
        checksum: ChecksumV3::sha256("0".repeat(64)),
    };
    assert_eq!(
        SortedRunPartInspector
            .inspect_entry(&entry, &fixture)
            .unwrap(),
        spec().fingerprint()
    );
    assert_eq!(
        SortedRunHeaderInspector
            .inspect_entry(&entry, &fixture)
            .unwrap(),
        spec().fingerprint()
    );
    let wrong_rows = PartEntryV3 {
        rows: 7,
        ..entry.clone()
    };
    assert!(SortedRunPartInspector
        .inspect_entry(&wrong_rows, &fixture)
        .is_err());
    let wrong_partition = PartEntryV3 {
        partition: 1,
        ..entry
    };
    assert!(SortedRunPartInspector
        .inspect_entry(&wrong_partition, &fixture)
        .is_err());
}

#[test]
fn rows_out_of_the_declared_order_are_corrupt() {
    // Within a batch: -inf before 0.0 under DESC.
    let swapped = batch(&[Some(f64::NEG_INFINITY), Some(0.0)], &[1, 2]);
    let part = encode_run_part(&spec(), &[swapped]).unwrap();
    let (k, m) = kind(decode_run_part(&part, None).unwrap_err());
    assert_eq!(k, LeafErrorKindV1::Corrupt, "{m}");
    assert!(m.contains("declared order"), "{m}");
    // Across batches of one part: the second batch starts above the first's end.
    let part = encode_run_part(
        &spec(),
        &[batch(&[Some(1.0)], &[1]), batch(&[Some(2.0)], &[2])],
    )
    .unwrap();
    assert_eq!(
        kind(decode_run_part(&part, None).unwrap_err()).0,
        LeafErrorKindV1::Corrupt
    );
    // A tie broken the wrong way (ids descending under ASC).
    let part = encode_run_part(&spec(), &[batch(&[Some(1.0), Some(1.0)], &[5, 4])]).unwrap();
    assert_eq!(
        kind(decode_run_part(&part, None).unwrap_err()).0,
        LeafErrorKindV1::Corrupt
    );
    // -0.0 before 0.0 under DESC (total order: 0.0 > -0.0).
    let part = encode_run_part(&spec(), &[batch(&[Some(-0.0), Some(0.0)], &[1, 2])]).unwrap();
    assert_eq!(
        kind(decode_run_part(&part, None).unwrap_err()).0,
        LeafErrorKindV1::Corrupt
    );
    // A NULL after a value under NULLS FIRST.
    let part = encode_run_part(&spec(), &[batch(&[Some(1.0), None], &[1, 2])]).unwrap();
    assert_eq!(
        kind(decode_run_part(&part, None).unwrap_err()).0,
        LeafErrorKindV1::Corrupt
    );
    // Equal keys may repeat.
    let part = encode_run_part(&spec(), &[batch(&[Some(1.0), Some(1.0)], &[4, 4])]).unwrap();
    decode_run_part(&part, None).unwrap();
}

#[test]
fn a_run_is_checked_across_its_parts_in_sequence() {
    let first = decode_run_part(&encode_run_part(&spec(), &ordered()[..1]).unwrap(), None).unwrap();
    let second =
        decode_run_part(&encode_run_part(&spec(), &ordered()[1..]).unwrap(), None).unwrap();
    let mut order = RunOrder::new(&spec()).unwrap();
    order.follow(&first, "part 0").unwrap();
    order.follow(&second, "part 1").unwrap();
    // The same parts in the wrong sequence: part 1 ends below part 0's start.
    let mut order = RunOrder::new(&spec()).unwrap();
    order.follow(&second, "part 0").unwrap();
    let (k, m) = kind(order.follow(&first, "part 1").unwrap_err());
    assert_eq!(k, LeafErrorKindV1::Corrupt, "{m}");
    assert!(m.contains("starts before the end"), "{m}");
    // The checker keeps a one-row copy, never a view of a part.
    assert!(order.held_bytes() < 4096);
}

#[test]
fn foreign_headers_specs_and_bytes_are_refused() {
    let part = encode_run_part(&spec(), &ordered()).unwrap();
    // Another spec (another order) than the expected one.
    let mut other = spec();
    other.order[0].descending = false;
    let (k, m) = kind(decode_run_part(&part, Some(&other)).unwrap_err());
    assert_eq!(k, LeafErrorKindV1::Corrupt, "{m}");
    // A row exchange part is not a sorted run, and the reverse.
    let exchange = RowExchangeSpecV3 {
        fields: spec().fields,
        key_columns: vec!["id".into()],
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types: vec![JoinKeyTypeV3::Int64],
            num_partitions: 1,
        },
    };
    let rows_part = encode_part(&exchange, 0, &ordered()).unwrap();
    assert_eq!(
        kind(decode_run_part(&rows_part, None).unwrap_err()).0,
        LeafErrorKindV1::Corrupt
    );
    assert_eq!(
        decode_row_exchange_part(&part, None).unwrap_err().kind,
        LeafErrorKindV1::Corrupt
    );
    // Bytes after the stream, and a flipped body byte (not the canonical form).
    let mut extra = part.to_vec();
    extra.extend_from_slice(&[0; 8]);
    assert!(decode_run_part(&Bytes::from(extra), None).is_err());
    let mut flipped = part.to_vec();
    let at = flipped.len() - 40;
    flipped[at] ^= 0x01;
    assert!(decode_run_part(&Bytes::from(flipped), None).is_err());
    // An empty part (no record batch) is refused.
    let empty = encode_run_part(&spec(), &[]).unwrap();
    assert!(decode_run_part(&empty, None).is_err());
}

/// The export encoder writes runs: rows in the order written, parts closed at the target and
/// numbered in that order, every part decoding as a run of the spec and the whole run in order.
#[test]
fn the_encoder_writes_runs_in_order_across_parts() {
    let spec = spec();
    let schema = run_schema(&spec);
    let limits = EncoderLimits {
        task_limit: 16 << 20,
        budget: 16 << 20,
        part_target: 2 << 10,
        max_part_bytes: EncoderLimits::part_ceiling(2 << 10, 1 << 30),
        max_open_partitions: 1,
        max_parts: 10_000,
        max_bytes: 1 << 30,
    };
    let mut encoder = Encoder::with_format(
        &schema,
        &PartitioningSpecV3::single(),
        &spec.fingerprint(),
        limits,
        PartFormat::SortedRun(spec.clone()),
    )
    .unwrap();
    // A sorted run: scores descending, ids ascending within ties.
    let n = 2000i64;
    let ids: Vec<i64> = (0..n).collect();
    let scores: Vec<Option<f64>> = ids.iter().map(|i| Some(((n - i) / 7) as f64)).collect();
    let rows = batch(&scores, &ids);
    let mut parts = Vec::new();
    for slice in encoder.slices(&rows) {
        let mut routed = encoder.route(&slice, 0).unwrap();
        while let Some((p, piece)) = routed.next(&mut encoder, routed.held()).unwrap() {
            for fitted in encoder.fit(piece) {
                while let Some(part) = encoder.make_room(p, &fitted, 0).unwrap() {
                    parts.push(part);
                }
                if let Some(part) = encoder.write(p, &fitted, 0).unwrap() {
                    parts.push(part);
                }
            }
        }
    }
    while let Some(part) = encoder.close_next(0).unwrap() {
        parts.push(part);
    }
    assert!(parts.len() > 3, "several parts");
    let mut order = RunOrder::new(&spec).unwrap();
    let mut total = 0;
    for part in &parts {
        assert_eq!(part.partition, 0);
        let decoded = decode_run_part(&part.bytes, Some(&spec)).unwrap();
        order.follow(&decoded, "part").unwrap();
        total += decoded.rows;
    }
    assert_eq!(total, n as u64);
    // A sorted-run encoder writes one partition of its spec's fingerprint.
    let hash = RowExchangeSpecV3 {
        fields: spec.fields.clone(),
        key_columns: vec!["id".into()],
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types: vec![JoinKeyTypeV3::Int64],
            num_partitions: 2,
        },
    }
    .partitioning();
    assert!(Encoder::with_format(
        &schema,
        &hash,
        &spec.fingerprint(),
        limits,
        PartFormat::SortedRun(spec.clone())
    )
    .is_err());
    assert!(Encoder::with_format(
        &schema,
        &PartitioningSpecV3::single(),
        &"0".repeat(64),
        limits,
        PartFormat::SortedRun(spec)
    )
    .is_err());
}

/// The offset of the first record batch's body in an IPC stream part: after the schema message
/// (framed) and the batch's own framed header.
fn first_body_offset(part: &[u8]) -> usize {
    let framed = |at: usize| {
        let length = u32::from_le_bytes(part[at + 4..at + 8].try_into().unwrap()) as usize;
        at + 8 + length
    };
    // The schema message has no body; the batch's body follows its header.
    framed(framed(0))
}

/// Header first: a part whose header is foreign (another run spec; for a row exchange, another
/// partition) is refused from its schema message alone, before any record batch body is handed
/// to Arrow. The batch body here is deliberately undecodable (its first offset points far past
/// its values), so any body decode would fail with an Arrow IPC error first: the refusal must be
/// the header's.
#[test]
fn foreign_headers_are_refused_before_any_batch_body_is_decoded() {
    use axon_scan_leaf::export::row_exchange::{decode_part, ExpectedPart};
    let string_spec = SortedRunSpecV3 {
        fields: vec![field("s", RowTypeV3::Utf8)],
        order: vec![SortKeyV3 {
            column: "s".into(),
            descending: false,
            nulls_first: false,
        }],
    };
    let rows = RecordBatch::try_new(
        run_schema(&string_spec),
        vec![Arc::new(StringArray::from(vec!["a", "b", "c"]))],
    )
    .unwrap();
    let poison = |part: Bytes| {
        let mut bytes = part.to_vec();
        // The body's first buffer is the offsets (no validity bitmap without NULLs): offset 1
        // becomes 2^30, far past the values.
        let at = first_body_offset(&bytes) + 4;
        bytes[at..at + 4].copy_from_slice(&(1i32 << 30).to_le_bytes());
        Bytes::from(bytes)
    };
    // The poisoned body alone is an Arrow IPC failure under the right header.
    let part = poison(encode_run_part(&string_spec, std::slice::from_ref(&rows)).unwrap());
    let (k, m) = kind(decode_run_part(&part, Some(&string_spec)).unwrap_err());
    assert_eq!(k, LeafErrorKindV1::Corrupt, "{m}");
    assert!(m.contains("Arrow IPC"), "the body is undecodable: {m}");
    // A foreign run header: refused from the header, the body never decoded.
    let mut foreign = string_spec.clone();
    foreign.order[0].descending = true;
    let (k, m) = kind(decode_run_part(&part, Some(&foreign)).unwrap_err());
    assert_eq!(k, LeafErrorKindV1::Corrupt, "{m}");
    assert!(
        m.contains("fingerprint") && !m.contains("Arrow IPC"),
        "header first: {m}"
    );
    // The same with a valid body: refused by its header.
    let valid = encode_run_part(&string_spec, std::slice::from_ref(&rows)).unwrap();
    let (_, m) = kind(decode_run_part(&valid, Some(&foreign)).unwrap_err());
    assert!(m.contains("fingerprint"), "{m}");
    // A row exchange part of another partition, with an undecodable body: refused by its header.
    let exchange = RowExchangeSpecV3 {
        fields: string_spec.fields.clone(),
        key_columns: vec!["s".into()],
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types: vec![JoinKeyTypeV3::Utf8],
            num_partitions: 1,
        },
    };
    let part = poison(encode_part(&exchange, 0, std::slice::from_ref(&rows)).unwrap());
    let e = decode_row_exchange_part(
        &part,
        Some(ExpectedPart {
            spec: &exchange,
            partition: 0,
        }),
    )
    .unwrap_err();
    assert!(
        e.message.contains("Arrow IPC"),
        "the body is undecodable: {}",
        e.message
    );
    let mut other = exchange.clone();
    other.routing.num_partitions = 2;
    let e = decode_part(
        &part,
        Some(ExpectedPart {
            spec: &other,
            partition: 0,
        }),
    )
    .unwrap_err();
    assert!(
        e.message.contains("fingerprint") && !e.message.contains("Arrow IPC"),
        "header first: {}",
        e.message
    );
}
