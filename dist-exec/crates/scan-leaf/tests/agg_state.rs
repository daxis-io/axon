//! Contract version 3 `ScanToObjects` with the aggregate-state exchange sink: the parts decode
//! (with the versioned codec) to exactly the version 2 inline payload, are deterministic,
//! respect the hard part ceiling and the sink caps, and fail typed on the deadline and on a
//! foreign fingerprint.
mod common;

use std::sync::Arc;

use axon_object_commit::{CommitStore, MemoryCommitStore, PartInspector};
use axon_scan_leaf::export::{agg_state_spec, AggStatePartInspector, ExchangePartInspector};
use axon_scan_leaf::{
    execute_scan_to_objects, execute_task_v2, ExportOptions, ExportOutcome, ManualClock,
};
use axon_scan_task::key_hash::cmp_canonical_keys;
use axon_scan_task::v3::agg_state::AggStatePartDecoder;
use axon_scan_task::v3::*;
use axon_scan_task::*;
use common::*;

const NOW: u64 = 1_800_000_000_000;
const OUT: &str = "s3://exports/state/";

fn scan(dir: &std::path::Path, partitions: Option<u32>) -> ScanTaskV2 {
    let (task, _) = table_task(dir, &["letter", "number"]);
    ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "exec-1".into(),
        task_id: "task-1".into(),
        attempt: 1,
        table: task.table.clone(),
        physical_schema: task.physical_schema.clone(),
        logical_schema: task.logical_schema.clone(),
        physical_predicate: task.physical_predicate.clone(),
        files: task.files.clone(),
        projection: task.projection.clone(),
        residual_filter: None,
        aggregate: Some(PartialAggSpecV2 {
            group_by: vec!["number".into()],
            aggs: vec![
                AggSpecV2 {
                    func: AggFuncV2::CountStar,
                    column: None,
                    alias: "n".into(),
                },
                AggSpecV2 {
                    func: AggFuncV2::CountDistinct,
                    column: Some("letter".into()),
                    alias: "d".into(),
                },
                AggSpecV2 {
                    func: AggFuncV2::Max,
                    column: Some("letter".into()),
                    alias: "m".into(),
                },
            ],
        }),
        output_partitioning: partitions.map(|num_partitions| OutputPartitioningV2 {
            num_partitions,
            hash: KeyHashV2::AxonKeyHashV1,
        }),
        limits: TaskLimitsV2::from_v1(&task.limits, 1 << 20),
    }
}

fn partitioning(scan: &ScanTaskV2) -> PartitioningSpecV3 {
    match scan.output_partitioning {
        Some(p) => PartitioningSpecV3 {
            version: PARTITIONING_VERSION_V3,
            scheme: PartitionSchemeV3::Hash {
                hash: KeyHashV2::AxonKeyHashV1,
                columns: vec!["number".into()],
                num_partitions: p.num_partitions,
            },
        },
        None => PartitioningSpecV3::single(),
    }
}

fn envelope(scan: ScanTaskV2, target: u64, limits: SinkLimitsV3, inv: &str) -> TaskEnvelopeV3 {
    let sink = SinkSpecV3 {
        output: OutputKindV3::AggregateStateExchange,
        output_root: OUT.into(),
        partitioning: partitioning(&scan),
        schema_fingerprint: agg_state_spec(&scan).unwrap().fingerprint(),
        part_target_bytes: target,
        limits,
    };
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: "exec-1".into(),
            plan_digest: "a".repeat(64),
            stage_id: "partial".into(),
            task_id: "task-1".into(),
            fence: 1,
            invocation_id: inv.into(),
        },
        deadline_at_ms: NOW + 60_000,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink,
        },
    }
}

fn limits() -> SinkLimitsV3 {
    SinkLimitsV3 {
        max_parts: 1000,
        max_open_partitions: 1,
        max_bytes: 1 << 30,
    }
}

fn store() -> MemoryCommitStore {
    MemoryCommitStore::new(Arc::new(axon_object_commit::ManualClock::new(NOW)))
}

fn run(
    task: &TaskEnvelopeV3,
    store: &dyn CommitStore,
    io: &dyn axon_scan_leaf::RangeReader,
) -> ExportOutcome {
    let authorized = OutputRootV3::parse("s3://exports/").unwrap();
    let outcome = futures::executor::block_on(execute_scan_to_objects(
        task,
        io,
        store,
        &authorized,
        &ManualClock::new(NOW),
        ExportOptions::default(),
    ))
    .expect("identity accepted");
    outcome.result.validate_for(task).expect("valid result");
    outcome
}

fn get(store: &dyn CommitStore, key: &str, bytes: u64) -> bytes::Bytes {
    futures::executor::block_on(store.get(key, bytes))
        .unwrap()
        .expect("object exists")
        .bytes
}

/// Every part of the invocation's manifest (one page), with its bytes.
fn parts(store: &dyn CommitStore, outcome: &ExportOutcome) -> Vec<(PartEntryV3, bytes::Bytes)> {
    let Ok(TaskOutputV3::ObjectsWritten { receipt }) = &outcome.result.outcome else {
        panic!("expected a receipt: {:?}", outcome.result.outcome)
    };
    let bytes = get(store, &receipt.receipt.key, receipt.receipt.bytes);
    let receipt = CompletionReceiptV3::from_json(std::str::from_utf8(&bytes).unwrap()).unwrap();
    assert_eq!(receipt.output, OutputKindV3::AggregateStateExchange);
    let Some(page) = receipt.first_page else {
        return Vec::new();
    };
    let bytes = get(store, &page.key, page.bytes);
    let page = ManifestPageV3::from_json(std::str::from_utf8(&bytes).unwrap()).unwrap();
    page.entries
        .into_iter()
        .map(|e| {
            let bytes = get(store, &e.key, e.bytes);
            (e, bytes)
        })
        .collect()
}

fn error(outcome: &ExportOutcome) -> LeafErrorV1 {
    outcome
        .result
        .outcome
        .clone()
        .expect_err("expected an error")
}

#[test]
fn state_parts_decode_to_the_inline_v2_payload_and_are_deterministic() {
    let dir = table_dir("basic_partitioned");
    let io = memory_reader(&dir);
    for partitions in [None, Some(4)] {
        let scan = scan(&dir, partitions);
        let spec = agg_state_spec(&scan).unwrap();
        let inline =
            futures::executor::block_on(execute_task_v2(&scan, &io, &ManualClock::new(NOW)))
                .unwrap();
        let mut expected: Vec<(u32, GroupStateV2)> = match inline.outcome.unwrap() {
            LeafPayloadV2::PartitionedAggregates { partitions, .. } => partitions
                .into_iter()
                .flat_map(|p| p.groups.into_iter().map(move |g| (p.partition, g)))
                .collect(),
            LeafPayloadV2::PartialAggregates { groups } => {
                groups.into_iter().map(|g| (0, g)).collect()
            }
            other => panic!("{other:?}"),
        };
        expected.sort_by(|a, b| a.0.cmp(&b.0).then(cmp_canonical_keys(&a.1.keys, &b.1.keys)));
        assert!(expected.len() >= 3, "several groups");
        let n = partitions.unwrap_or(1);
        // A 200-byte target (ceiling 400) closes a part after every group.
        for (target, inv) in [(200u64, "inv-a"), (200, "inv-b"), (4 << 20, "inv-c")] {
            let store = store();
            let outcome = run(&envelope(scan.clone(), target, limits(), inv), &store, &io);
            let parts = parts(&store, &outcome);
            if target == 200 {
                assert_eq!(parts.len(), expected.len(), "one group per part");
                assert!(parts.iter().all(|(e, _)| e.bytes <= 400), "hard ceiling");
            }
            let mut decoded = Vec::new();
            for (entry, bytes) in &parts {
                assert_eq!(entry.codec, PartCodecV3::AggStateV1);
                assert!(entry.key.ends_with(".aggstate"));
                assert_eq!(
                    AggStatePartInspector.inspect_entry(entry, bytes).unwrap(),
                    spec.fingerprint()
                );
                assert_eq!(
                    ExchangePartInspector.inspect_entry(entry, bytes).unwrap(),
                    spec.fingerprint()
                );
                let mut decoder =
                    AggStatePartDecoder::new(bytes, &spec, entry.partition, n).unwrap();
                let mut count = 0;
                while let Some(group) = decoder.next_group().unwrap() {
                    decoded.push((entry.partition, group));
                    count += 1;
                }
                assert_eq!(count, entry.rows);
            }
            assert_eq!(
                decoded, expected,
                "partitions={partitions:?} target={target}"
            );
            assert_eq!(outcome.metrics.rows, expected.len() as u64);
            if inv == "inv-b" {
                // A second invocation writes byte-identical parts (other keys, same checksums).
                let again = run(
                    &envelope(scan.clone(), target, limits(), "inv-a"),
                    &store,
                    &io,
                );
                let first: Vec<_> = parts.iter().map(|(e, _)| e.checksum.clone()).collect();
                let second: Vec<_> = self::parts(&store, &again)
                    .iter()
                    .map(|(e, _)| e.checksum.clone())
                    .collect();
                assert_eq!(first, second);
            }
        }
        // The Parquet inspector refuses a state part.
        let store = store();
        let outcome = run(
            &envelope(scan.clone(), 4 << 20, limits(), "inv-p"),
            &store,
            &io,
        );
        let (entry, bytes) = &parts(&store, &outcome)[0];
        assert!(axon_scan_leaf::export::ParquetPartInspector
            .inspect_entry(entry, bytes)
            .is_err());
        let mut wrong = entry.clone();
        wrong.rows += 1;
        assert!(AggStatePartInspector.inspect_entry(&wrong, bytes).is_err());
    }
}

#[test]
fn state_sink_caps_ceiling_deadline_and_fingerprint_fail_typed() {
    let dir = table_dir("basic_partitioned");
    let io = memory_reader(&dir);
    let scan = scan(&dir, Some(4));
    // A hard ceiling below one group's line (max_bytes caps the ceiling).
    let store = store();
    let tiny = SinkLimitsV3 {
        max_bytes: 160,
        ..limits()
    };
    let e = error(&run(&envelope(scan.clone(), 80, tiny, "inv"), &store, &io));
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{}", e.message);
    assert!(e.message.contains("part ceiling"), "{}", e.message);
    // max_parts.
    let one = SinkLimitsV3 {
        max_parts: 1,
        ..limits()
    };
    let e = error(&run(&envelope(scan.clone(), 200, one, "inv"), &store, &io));
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
    assert!(e.message.contains("max_parts"), "{}", e.message);
    // The deadline.
    let mut late = envelope(scan.clone(), 200, limits(), "inv");
    late.deadline_at_ms = NOW;
    let e = error(&run(&late, &store, &io));
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
    assert!(e.message.contains("deadline"), "{}", e.message);
    // A buffer that cannot hold a state part (the scan itself fits).
    let mut small = scan.clone();
    small.limits.max_buffered_bytes = 6_000;
    let e = error(&run(
        &envelope(small, 1 << 20, limits(), "inv"),
        &store,
        &io,
    ));
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{}", e.message);
    // A sink naming another aggregate's fingerprint.
    let mut foreign = envelope(scan.clone(), 1, limits(), "inv");
    if let TaskKindV3::ScanToObjects { sink, .. } = &mut foreign.task {
        sink.schema_fingerprint = "b".repeat(64);
    }
    let e = error(&run(&foreign, &store, &io));
    assert_eq!(e.kind, LeafErrorKindV1::InvalidTask);
    // A partitioned scan with a single-partition sink fails validation.
    let mut single = envelope(scan, 1, limits(), "inv");
    if let TaskKindV3::ScanToObjects { sink, .. } = &mut single.task {
        sink.partitioning = PartitioningSpecV3::single();
    }
    assert_eq!(
        error(&run(&single, &store, &io)).kind,
        LeafErrorKindV1::InvalidTask
    );
}

/// One file: `f` (double) holds `-0.0`, `0.0`, NaN and `1.5`, `v` a long.
fn float_key_table() -> std::path::PathBuf {
    use arrow_array::{Float64Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir("state-float-keys");
    let schema = Arc::new(Schema::new(vec![
        Field::new("f", DataType::Float64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Float64Array::from(vec![
                -0.0,
                0.0,
                f64::NAN,
                f64::from_bits(0xFFF8_0000_0000_0001),
                1.5,
                -0.0,
            ])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
        ],
    )
    .unwrap();
    let file = dir.join("part-0.parquet");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&file).unwrap(), schema, None)
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": 6}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "f", "type": "double", "nullable": true, "metadata": {}},
        {"name": "v", "type": "long", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

#[test]
fn float_keys_are_written_only_in_canonical_form() {
    let dir = float_key_table();
    let io = memory_reader(&dir);
    let (task, _) = table_task(&dir, &["f", "v"]);
    let mut scan = scan(&table_dir("basic_partitioned"), None);
    scan.table = task.table.clone();
    scan.physical_schema = task.physical_schema.clone();
    scan.logical_schema = task.logical_schema.clone();
    scan.files = task.files.clone();
    scan.projection = task.projection.clone();
    scan.aggregate = Some(PartialAggSpecV2 {
        group_by: vec!["f".into()],
        aggs: vec![AggSpecV2 {
            func: AggFuncV2::Sum,
            column: Some("v".into()),
            alias: "s".into(),
        }],
    });
    let sink = SinkSpecV3 {
        output: OutputKindV3::AggregateStateExchange,
        output_root: OUT.into(),
        partitioning: PartitioningSpecV3::single(),
        schema_fingerprint: agg_state_spec(&scan).unwrap().fingerprint(),
        part_target_bytes: 4 << 20,
        limits: limits(),
    };
    let task = TaskEnvelopeV3 {
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan.clone()),
            sink,
        },
        ..envelope(scan.clone(), 4 << 20, limits(), "inv-f")
    };
    let store = store();
    let outcome = run(&task, &store, &io);
    let parts = parts(&store, &outcome);
    let text = String::from_utf8(parts[0].1.to_vec()).unwrap();
    // `-0.0` and `0.0` are one group (sum 1 + 2 + 6), both NaNs one group (3 + 4).
    assert!(!text.contains("-0.0"), "{text}");
    assert!(
        text.contains(r#"{"keys":[{"Float64":0.0}],"states":[{"Sum":{"Int64":9}}]}"#),
        "{text}"
    );
    assert!(
        text.contains(r#"{"keys":[{"Float64":"NaN"}],"states":[{"Sum":{"Int64":7}}]}"#),
        "{text}"
    );
    assert_eq!(outcome.metrics.rows, 3);
}

#[test]
fn part_boundaries_depend_on_the_sink_spec_only() {
    let dir = table_dir("basic_partitioned");
    let io = memory_reader(&dir);
    let authorized = OutputRootV3::parse("s3://exports/").unwrap();
    let run_with = |sink_cap: Option<u64>| {
        let store = store();
        let outcome = futures::executor::block_on(execute_scan_to_objects(
            &envelope(scan(&dir, None), 400, limits(), "inv"),
            &io,
            &store,
            &authorized,
            &ManualClock::new(NOW),
            ExportOptions {
                max_sink_bytes: sink_cap,
                ..ExportOptions::default()
            },
        ))
        .unwrap();
        match &outcome.result.outcome {
            Ok(_) => Ok(parts(&store, &outcome)
                .into_iter()
                .map(|(e, _)| (e.rows, e.bytes, e.checksum))
                .collect::<Vec<_>>()),
            Err(e) => Err(e.clone()),
        }
    };
    // The task's 400-byte target (800-byte ceiling), one partition, with the executor's full
    // budget: several groups per part (a header of about 150 bytes, groups of about 110).
    let reference = run_with(None).unwrap();
    eprintln!(
        "parts (groups, bytes): {:?}",
        reference.iter().map(|p| (p.0, p.1)).collect::<Vec<_>>()
    );
    assert!(reference.len() > 1 && reference.iter().any(|p| p.0 > 2));
    // An executor sink cap that still affords the ceiling writes the same parts.
    assert_eq!(run_with(Some(1 << 20)).unwrap(), reference);
    // A 600-byte cap cannot hold the 800-byte ceiling. The old clamping cut the target to 300
    // (half the cap) and the ceiling to 600 here, closing parts after fewer groups; now the
    // executor refuses, typed, and never writes parts other than the task's.
    match run_with(Some(600)) {
        Ok(checksums) => assert_eq!(checksums, reference, "other part boundaries"),
        Err(e) => {
            assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
            assert!(e.message.contains("does not fit"), "{}", e.message);
        }
    }
}
