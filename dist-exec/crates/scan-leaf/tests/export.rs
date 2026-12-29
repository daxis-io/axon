//! Contract version 3 `ScanToObjects` with the Parquet export sink: parts read back exactly
//! (checksums, schema fingerprint, partition values), routing, the shared byte budget, the
//! open-partition cap, sink caps, deadlines and fail-closed rejections.
mod common;

use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use axon_object_commit::checksum::verifies;
use axon_object_commit::{CommitStore, MemoryCommitStore};
use axon_scan_leaf::export::{
    decode_part, export_fingerprint, inspect_part, DEFAULT_PART_TARGET_BYTES_WORKER,
};
use axon_scan_leaf::{
    execute_scan_to_objects, ExportOptions, ExportOutcome, ManualClock, MemoryRangeReader,
};
use axon_scan_task::v3::*;
use axon_scan_task::*;
use common::*;

const NOW: u64 = 1_800_000_000_000;
const OUT: &str = "s3://exports/out/";

fn v2(task: &ScanTaskV1) -> ScanTaskV2 {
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
        residual_filter: task.residual_filter.clone(),
        aggregate: None,
        output_partitioning: None,
        limits: TaskLimitsV2::from_v1(&task.limits, 1 << 20),
    }
}

fn sink(partitioning: PartitioningSpecV3) -> SinkSpecV3 {
    SinkSpecV3 {
        output: OutputKindV3::ParquetExport,
        output_root: OUT.into(),
        partitioning,
        schema_fingerprint: "0".repeat(64),
        part_target_bytes: DEFAULT_PART_TARGET_BYTES_WORKER,
        limits: SinkLimitsV3 {
            max_parts: 1000,
            max_open_partitions: 64,
            max_bytes: 1 << 30,
        },
    }
}

fn envelope(scan: ScanTaskV2, mut sink: SinkSpecV3, invocation: &str) -> TaskEnvelopeV3 {
    sink.schema_fingerprint = export_fingerprint(&scan, &sink).unwrap();
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: "exec-1".into(),
            plan_digest: "a".repeat(64),
            stage_id: "export".into(),
            task_id: "task-1".into(),
            fence: 1,
            invocation_id: invocation.into(),
        },
        deadline_at_ms: NOW + 60_000,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink,
        },
    }
}

fn new_store() -> MemoryCommitStore {
    MemoryCommitStore::new(Arc::new(axon_object_commit::ManualClock::new(NOW)))
}

fn export(
    task: &TaskEnvelopeV3,
    io: &dyn axon_scan_leaf::RangeReader,
    store: &dyn CommitStore,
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
    let json = serde_json::to_string(&outcome.result).unwrap();
    assert_eq!(TaskResultV3::from_json(&json).unwrap(), outcome.result);
    outcome
}

fn receipt(outcome: &ExportOutcome) -> CompletionReceiptRefV3 {
    match &outcome.result.outcome {
        Ok(TaskOutputV3::ObjectsWritten { receipt }) => receipt.clone(),
        Err(e) => panic!("export failed: {e:?}"),
    }
}

fn error(outcome: &ExportOutcome) -> LeafErrorV1 {
    match &outcome.result.outcome {
        Ok(_) => panic!("expected an error"),
        Err(e) => e.clone(),
    }
}

fn get(store: &dyn CommitStore, object: &ObjectRefV3) -> bytes::Bytes {
    let stored = futures::executor::block_on(store.get(&object.key, object.bytes))
        .unwrap()
        .expect("object exists");
    assert!(verifies(&stored.bytes, object), "{} verifies", object.key);
    stored.bytes
}

/// Walks a receipt's manifest (last page first), verifying every page and part checksum, and
/// decodes every part into full output rows.
fn read_back(
    store: &dyn CommitStore,
    reference: &CompletionReceiptRefV3,
) -> (Vec<PartEntryV3>, Vec<RecordBatch>) {
    let receipt = CompletionReceiptV3::from_json(
        std::str::from_utf8(&get(store, &reference.receipt)).unwrap(),
    )
    .unwrap();
    receipt.validate().unwrap();
    assert_eq!(receipt.totals, reference.totals);
    let mut entries = Vec::new();
    let mut next = receipt.first_page.clone();
    while let Some(page_ref) = next {
        let page = ManifestPageV3::from_json(std::str::from_utf8(&get(store, &page_ref)).unwrap())
            .unwrap();
        page.validate().unwrap();
        let mut page_entries = page.entries.clone();
        page_entries.extend(entries);
        entries = page_entries;
        next = page.next;
    }
    assert_eq!(entries.len() as u64, receipt.totals.parts);
    let mut batches = Vec::new();
    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(entry.sequence, i as u64);
        let bytes = get(
            store,
            &ObjectRefV3 {
                key: entry.key.clone(),
                bytes: entry.bytes,
                checksum: entry.checksum.clone(),
            },
        );
        let schema = inspect_part(&bytes).unwrap();
        assert_eq!(schema.fingerprint, receipt.schema_fingerprint);
        let (_, decoded) = decode_part(bytes, entry.partition_values.as_deref()).unwrap();
        assert_eq!(
            decoded.iter().map(|b| b.num_rows() as u64).sum::<u64>(),
            entry.rows
        );
        batches.extend(decoded);
    }
    (entries, batches)
}

#[test]
fn export_reads_back_exactly_with_deletion_vectors_and_column_mapping() {
    for (table, projection) in [
        ("table-with-dv-small", &["value"][..]),
        ("table-without-dv-small", &["value"][..]),
        (
            "table-with-columnmapping-mode-name",
            &["ByteType", "decimal", "StringType", "nested_struct"][..],
        ),
        (
            "table-with-columnmapping-mode-id",
            &["ByteType", "decimal", "TimestampType"][..],
        ),
    ] {
        let dir = table_dir(table);
        let (task, kernel) = table_task(&dir, projection);
        let io = memory_reader(&dir);
        let store = new_store();
        let task = envelope(v2(&task), sink(PartitioningSpecV3::single()), "inv-1");
        let outcome = export(&task, &io, &store);
        let reference = receipt(&outcome);
        let (entries, batches) = read_back(&store, &reference);
        assert!(entries
            .iter()
            .all(|e| e.partition == 0 && e.partition_values.is_none()));
        assert_same_rows(&batches, &kernel.rows);
        assert_eq!(
            outcome.metrics.rows,
            total_rows(&kernel.rows) as u64,
            "{table}"
        );
        let scan = outcome.metrics.scan.unwrap();
        assert_eq!(scan.rows_after_filter, outcome.metrics.rows);
        assert!(scan.peak_buffered_bytes <= TaskLimitsV2::from_v1(&limits(), 1).max_buffered_bytes);

        // A duplicate of the same invocation writes identical bytes and converges.
        let again = export(&task, &io, &store);
        assert_eq!(receipt(&again), reference, "{table}");
    }
}

#[test]
fn column_partitions_move_out_of_the_files_and_come_back_typed() {
    let dir = table_dir("basic_partitioned");
    let (task, kernel) = table_task(&dir, &["letter", "number", "a_float"]);
    let io = memory_reader(&dir);
    let store = new_store();
    let partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["letter".into()],
        },
    };
    let task = envelope(v2(&task), sink(partitioning), "inv-1");
    let outcome = export(&task, &io, &store);
    let (entries, batches) = read_back(&store, &receipt(&outcome));
    assert_same_rows(&batches, &kernel.rows);
    let mut seen = std::collections::BTreeSet::new();
    for entry in &entries {
        let values = entry.partition_values.as_ref().unwrap();
        assert_eq!(values.len(), 1);
        // Ordinals are dense and every ordinal names one value tuple.
        assert!(seen.insert((entry.partition, format!("{values:?}"))));
        let bytes = store.peek(&entry.key).unwrap();
        let schema = inspect_part(&bytes).unwrap();
        assert_eq!(schema.partition_columns, ["letter"]);
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        assert!(
            reader.schema().field_with_name("letter").is_err(),
            "partition column is not in the file"
        );
    }
    let ordinals: std::collections::BTreeSet<u32> = entries.iter().map(|e| e.partition).collect();
    assert_eq!(
        ordinals.into_iter().collect::<Vec<_>>(),
        (0..seen.len() as u32).collect::<Vec<_>>()
    );
    // A float partition column is refused before any I/O.
    let (task, _) = table_task(&dir, &["letter", "a_float"]);
    let partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["a_float".into()],
        },
    };
    let task = envelope(v2(&task), sink(partitioning), "inv-2");
    let reader = memory_reader(&dir);
    let e = error(&export(&task, &reader, &store));
    assert_eq!(e.kind, LeafErrorKindV1::UnsupportedFeature);
    assert!(reader.requests().is_empty());
}

#[test]
fn hash_partitions_route_like_group_keys() {
    let dir = table_dir("basic_partitioned");
    let (task, kernel) = table_task(&dir, &["letter", "number"]);
    let io = memory_reader(&dir);
    let store = new_store();
    let partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["number".into()],
            num_partitions: 4,
        },
    };
    let task = envelope(v2(&task), sink(partitioning), "inv-1");
    let outcome = export(&task, &io, &store);
    let (entries, _) = read_back(&store, &receipt(&outcome));
    let mut all = Vec::new();
    for entry in &entries {
        assert!(entry.partition_values.is_none());
        let (_, batches) = decode_part(store.peek(&entry.key).unwrap(), None).unwrap();
        for batch in &batches {
            let numbers = batch
                .column_by_name("number")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            for i in 0..numbers.len() {
                let key = if numbers.is_null(i) {
                    ScalarV1::Null
                } else {
                    ScalarV1::Int64(numbers.value(i))
                };
                assert_eq!(partition_of(&[key], 4), entry.partition);
            }
        }
        all.extend(batches);
    }
    assert_same_rows(&all, &kernel.rows);
}

/// A one-file table of `rows` rows (`id`, `bucket = id % 7`, a 40-byte `payload`) in row groups
/// of 4,096, with an inline deletion vector that spans row groups.
fn generated_table(name: &str, rows: i64) -> std::path::PathBuf {
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("bucket", DataType::Int64, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows)),
            Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 7))),
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|i| format!("{i:08}-{}", "p".repeat(31))),
            )),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(4096))
        .build();
    let file = dir.join("part-0.parquet");
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        schema,
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let deleted = [0u64, 4095, 4096, 4097, (rows - 1) as u64];
    let (dv, size) = inline_dv(&deleted);
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": rows}).to_string(),
        "deletionVector": {"storageType": "i", "pathOrInlineDv": dv, "sizeInBytes": size,
                           "cardinality": deleted.len()}});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "bucket", "type": "long", "nullable": true, "metadata": {}},
        {"name": "payload", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

#[test]
fn the_shared_budget_and_open_partition_cap_flush_small_parts() {
    let dir = generated_table("export-budget", 40_000);
    let (task, kernel) = table_task(&dir, &["id", "bucket", "payload"]);
    let io = memory_reader(&dir);
    let expected_rows = 40_000 - 5;
    assert_eq!(total_rows(&kernel.rows), expected_rows);

    // A 2 MiB buffer: the sink budget is 1 MiB; writers share half of it, which caps the 4 MiB
    // part target at 512 KiB.
    let store = new_store();
    let mut scan = v2(&task);
    scan.limits.max_buffered_bytes = 2 << 20;
    let task1 = envelope(scan, sink(PartitioningSpecV3::single()), "inv-1");
    let outcome = export(&task1, &io, &store);
    let (entries, batches) = read_back(&store, &receipt(&outcome));
    assert_same_rows(&batches, &kernel.rows);
    let m = &outcome.metrics;
    assert_eq!((m.sink_budget, m.part_target), (1 << 20, 512 << 10));
    assert!(entries.len() > 1, "{} parts", entries.len());
    // `part_target_bytes` is advisory; the hard ceiling is min(2 x target, max_bytes, 256 MiB).
    assert!(m.encoder.max_part_bytes <= m.max_part_bytes, "{m:?}");
    assert!(
        m.encoder.peak_held_bytes <= m.sink_budget + m.sink_budget / 16,
        "{m:?}"
    );
    assert!(
        m.scan.as_ref().unwrap().peak_buffered_bytes <= 2 << 20,
        "{m:?}"
    );

    // Eight hash partitions under a 512 KiB sink budget (256 KiB for writers): the shared budget
    // closes the largest open writer early, so parts stay small and the peak stays near the
    // budget. The decoder keeps the other half of the 1 MiB buffer.
    let store = new_store();
    let mut scan = v2(&task);
    scan.limits.max_buffered_bytes = 1 << 20;
    let hash = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["id".into()],
            num_partitions: 8,
        },
    };
    let task2 = envelope(scan, sink(hash), "inv-2");
    let outcome = export(&task2, &io, &store);
    let (_, batches) = read_back(&store, &receipt(&outcome));
    assert_same_rows(&batches, &kernel.rows);
    let m = &outcome.metrics;
    assert_eq!(m.sink_budget, 512 << 10);
    assert!(m.encoder.budget_flushes > 0, "{m:?}");
    assert_eq!(m.encoder.peak_open_partitions, 8);
    assert!(
        m.encoder.peak_held_bytes <= m.sink_budget + m.sink_budget / 16,
        "{m:?}"
    );

    // One open column partition at a time: every switch of `bucket` closes the open writer.
    let store = new_store();
    let mut s = sink(PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["bucket".into()],
        },
    });
    s.limits.max_open_partitions = 1;
    s.limits.max_parts = 1_000_000;
    let mut scan = v2(&task);
    scan.files[0].row_groups.truncate(1);
    let task3 = envelope(scan, s, "inv-3");
    let outcome = export(&task3, &io, &store);
    let (entries, batches) = read_back(&store, &receipt(&outcome));
    assert_eq!(total_rows(&batches), 4096 - 2);
    assert!(entries.iter().all(|e| e.partition_values.is_some()));
    let m = &outcome.metrics;
    assert_eq!(m.encoder.peak_open_partitions, 1);
    assert!(m.encoder.open_partition_flushes > 0, "{m:?}");
}

#[test]
fn caps_deadlines_and_authorization_fail_closed() {
    let dir = table_dir("basic_partitioned");
    let (task, _) = table_task(&dir, &["letter", "number"]);
    let io = memory_reader(&dir);
    let hash = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["number".into()],
            num_partitions: 8,
        },
    };
    for (what, cap) in [("max_parts", 1u64), ("max_bytes", 400)] {
        let store = new_store();
        let mut s = sink(hash.clone());
        match what {
            "max_parts" => s.limits.max_parts = cap,
            _ => {
                s.limits.max_bytes = cap;
                s.part_target_bytes = cap;
            }
        }
        let task = envelope(v2(&task), s, "inv-1");
        let e = error(&export(&task, &io, &store));
        assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{what}: {e:?}");
        assert!(
            !store.keys().iter().any(|k| k.ends_with("_receipt.json")),
            "{what}: no receipt"
        );
    }
    // A sink fingerprint that is not the scan's output schema.
    let store = new_store();
    let mut task1 = envelope(v2(&task), sink(PartitioningSpecV3::single()), "inv-1");
    if let TaskKindV3::ScanToObjects { sink, .. } = &mut task1.task {
        sink.schema_fingerprint = "b".repeat(64);
    }
    let e = error(&export(&task1, &io, &store));
    assert_eq!(e.kind, LeafErrorKindV1::InvalidTask);
    assert!(e.message.contains("fingerprint"), "{e:?}");
    // An output root outside the executor's authorized root.
    let mut task2 = envelope(v2(&task), sink(PartitioningSpecV3::single()), "inv-1");
    if let TaskKindV3::ScanToObjects { sink, .. } = &mut task2.task {
        sink.output_root = "s3://elsewhere/out/".into();
    }
    let e = error(&export(&task2, &io, &store));
    assert_eq!(e.kind, LeafErrorKindV1::InvalidTask);
    // The absolute deadline has passed: nothing is read or written.
    let mut task3 = envelope(v2(&task), sink(PartitioningSpecV3::single()), "inv-1");
    task3.deadline_at_ms = NOW;
    let reader = memory_reader(&dir);
    let e = error(&export(&task3, &reader, &store));
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
    assert!(reader.requests().is_empty());
    assert!(store.keys().is_empty());
    // Identity that cannot be echoed is rejected outright.
    let mut task4 = envelope(v2(&task), sink(PartitioningSpecV3::single()), "inv-1");
    task4.identity.invocation_id = "_reserved".into();
    let authorized = OutputRootV3::parse("s3://exports/").unwrap();
    assert!(futures::executor::block_on(execute_scan_to_objects(
        &task4,
        &io,
        &store,
        &authorized,
        &ManualClock::new(NOW),
        ExportOptions::default(),
    ))
    .is_err());
}

#[test]
fn an_empty_result_writes_a_receipt_without_parts() {
    let dir = table_dir("table-with-dv-small");
    let (mut task, _) = table_task(&dir, &["value"]);
    task.residual_filter = Some(bin("LessThan", col("value"), lit_long(i64::MIN)));
    let io = memory_reader(&dir);
    let store = new_store();
    let outcome = export(
        &envelope(v2(&task), sink(PartitioningSpecV3::single()), "inv-1"),
        &io,
        &store,
    );
    let reference = receipt(&outcome);
    assert_eq!(reference.totals.parts, 0);
    assert_eq!(reference.totals.pages, 0);
    let (entries, batches) = read_back(&store, &reference);
    assert!(entries.is_empty() && batches.is_empty());
}

/// A one-file table of the given `(id, payload)` rows (`bucket = id % 7`), in row groups of
/// 1,024 rows, without a deletion vector.
fn rows_table(name: &str, rows: &[(i64, String)]) -> std::path::PathBuf {
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("bucket", DataType::Int64, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0 % 7))),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.1.as_str()),
            )),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(1024))
        .build();
    let file = dir.join("part-0.parquet");
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        schema,
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": rows.len()}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "bucket", "type": "long", "nullable": true, "metadata": {}},
        {"name": "payload", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

#[test]
fn partition_only_and_empty_projections_keep_their_rows() {
    // Before the row placeholder, a part file with no column left recorded zero rows while the
    // manifest claimed N.
    let dir = generated_table("export-rows", 5_000);
    let io = memory_reader(&dir);
    let (task, kernel) = table_task(&dir, &["bucket"]);
    let store = new_store();
    let partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["bucket".into()],
        },
    };
    let outcome = export(
        &envelope(v2(&task), sink(partitioning), "inv-1"),
        &io,
        &store,
    );
    let (entries, batches) = read_back(&store, &receipt(&outcome));
    assert_eq!(entries.len(), 7);
    // Duplicate-preserving: every row of every bucket comes back.
    assert_same_rows(&batches, &kernel.rows);
    assert_eq!(total_rows(&batches), 5_000 - 5);
    for entry in &entries {
        let bytes = store.peek(&entry.key).unwrap();
        let schema = inspect_part(&bytes).unwrap();
        assert_eq!(
            schema.rows, entry.rows,
            "the footer records the entry's rows"
        );
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
                .unwrap();
        let names: Vec<_> = reader
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["_axon_rows"]);
        // The inspector compares the footer with the manifest entry.
        let mut wrong = entry.clone();
        wrong.rows += 1;
        assert!(axon_scan_leaf::export::inspect_entry(&wrong, &bytes).is_err());
        assert!(axon_scan_leaf::export::inspect_entry(entry, &bytes).is_ok());
    }

    // Nothing projected, one partition: the rows still come back. (The kernel helper cannot
    // scan an empty projection, so the task is the one above without columns.)
    let mut task = task;
    task.projection.clear();
    let store = new_store();
    let outcome = export(
        &envelope(v2(&task), sink(PartitioningSpecV3::single()), "inv-2"),
        &io,
        &store,
    );
    let (entries, batches) = read_back(&store, &receipt(&outcome));
    assert_eq!(total_rows(&batches), 5_000 - 5);
    assert_eq!(entries.iter().map(|e| e.rows).sum::<u64>(), 5_000 - 5);
}

#[test]
fn sink_roots_with_reserved_segments_or_physical_overlap_are_refused() {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let store = new_store();
    for root in [
        "s3://exports/_control/",
        "s3://exports/out/_x/",
        "s3://exports/_y/z/",
    ] {
        let mut task = envelope(v2(&task), sink(PartitioningSpecV3::single()), "inv-1");
        if let TaskKindV3::ScanToObjects { sink, .. } = &mut task.task {
            sink.output_root = root.into();
        }
        let reader = memory_reader(&dir);
        let e = error(&export(&task, &reader, &store));
        assert_eq!(e.kind, LeafErrorKindV1::InvalidTask, "{root}");
        assert!(e.message.contains("reserved"), "{root}: {e:?}");
        assert!(
            reader.requests().is_empty() && store.keys().is_empty(),
            "{root}"
        );
    }
    // `r2://` and `s3://` name the same bucket: an output under the table is refused even when
    // the spellings differ (contract validation compares spellings only).
    let mut scan = v2(&task);
    scan.table.root_uri = "s3://tables/t/".into();
    for file in &mut scan.files {
        let name = file.path.rsplit('/').next().unwrap().to_string();
        file.path = format!("s3://tables/t/{name}");
        file.deletion_vector = None;
    }
    let mut task = envelope(scan, sink(PartitioningSpecV3::single()), "inv-1");
    if let TaskKindV3::ScanToObjects { sink, .. } = &mut task.task {
        sink.output_root = "r2://tables/t/out/".into();
    }
    task.validate().expect("the contract compares spellings");
    let authorized = OutputRootV3::parse("r2://tables/").unwrap();
    let outcome = futures::executor::block_on(execute_scan_to_objects(
        &task,
        &MemoryRangeReader::new(),
        &store,
        &authorized,
        &ManualClock::new(NOW),
        ExportOptions::default(),
    ))
    .unwrap();
    let e = error(&outcome);
    assert_eq!(e.kind, LeafErrorKindV1::InvalidTask);
    assert!(e.message.contains("shares objects"), "{e:?}");
}

#[test]
fn the_task_budget_is_reserved_before_every_allocation() {
    // Variable-width rows (0..4,000 bytes) into 64 hash partitions.
    let rows: Vec<(i64, String)> = (0..6_000i64)
        .map(|i| (i, "w".repeat(((i * 7_919) % 4_000) as usize)))
        .collect();
    let dir = rows_table("export-budget-wide", &rows);
    let io = memory_reader(&dir);
    let (task, kernel) = table_task(&dir, &["id", "payload"]);
    let hash = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["id".into()],
            num_partitions: 64,
        },
    };
    let mut s = sink(hash);
    s.limits.max_parts = 100_000;
    for (budget, fits) in [(24u64 << 20, true), (8 << 20, true), (1 << 20, false)] {
        let mut scan = v2(&task);
        scan.limits.max_buffered_bytes = budget;
        let store = new_store();
        let outcome = export(&envelope(scan, s.clone(), "inv-1"), &io, &store);
        let m = &outcome.metrics;
        // At 8 MiB the next row group's input and decode reservation
        // cannot coexist with all the preceding group's open writers.
        assert_eq!(m.decode_flushes > 0, budget == 8 << 20, "{m:?}");
        let header: serde_json::Value = serde_json::from_str(&m.header_json(&[])).unwrap();
        assert_eq!(header["decode_flushes"], m.decode_flushes);
        let peak = m.scan.as_ref().unwrap().peak_buffered_bytes;
        assert!(peak <= budget, "budget {budget}: peak {peak} {m:?}");
        assert!(m.encoder.peak_task_bytes <= budget, "{m:?}");
        match &outcome.result.outcome {
            Ok(TaskOutputV3::ObjectsWritten { receipt }) => {
                assert!(fits, "budget {budget} unexpectedly fits");
                let (_, batches) = read_back(&store, receipt);
                assert_same_rows(&batches, &kernel.rows);
            }
            Err(e) => {
                assert_eq!(m.parts, 0, "oversized first group wrote output");
                assert!(!fits, "budget {budget}: {e:?}");
                assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{e:?}");
            }
        }
    }
}

#[test]
fn an_oversized_next_group_does_not_flush_the_previous_group() {
    // The small first group leaves an open writer. The next group cannot
    // fit even with an empty sink, so uploading the first part cannot help.
    let rows: Vec<_> = (0..2048i64)
        .map(|i| {
            let payload = if i < 1024 {
                "small".to_owned()
            } else {
                "w".repeat(i as usize)
            };
            (i, payload)
        })
        .collect();
    let dir = rows_table("export-budget-mixed", &rows);
    let io = memory_reader(&dir);
    let (task, _) = table_task(&dir, &["id", "payload"]);
    let mut scan = v2(&task);
    scan.limits.max_buffered_bytes = 1 << 20;
    let outcome = export(
        &envelope(scan, sink(PartitioningSpecV3::single()), "inv-1"),
        &io,
        &new_store(),
    );
    assert_eq!(error(&outcome).kind, LeafErrorKindV1::LimitExceeded);
    let m = &outcome.metrics;
    assert_eq!(m.scan.as_ref().unwrap().rows_read, 1024, "{m:?}");
    assert_eq!(m.decode_flushes, 0, "{m:?}");
    assert_eq!(m.parts, 0, "{m:?}");
}

#[test]
fn the_hard_part_ceiling_splits_parts_or_fails_typed() {
    let dir = generated_table("export-ceiling", 40_000);
    let io = memory_reader(&dir);
    let (task, kernel) = table_task(&dir, &["id", "bucket", "payload"]);
    // A 64 KiB advisory target: the hard ceiling is 128 KiB and no part exceeds it.
    let store = new_store();
    let mut s = sink(PartitioningSpecV3::single());
    s.part_target_bytes = 64 << 10;
    let outcome = export(&envelope(v2(&task), s.clone(), "inv-1"), &io, &store);
    let (entries, batches) = read_back(&store, &receipt(&outcome));
    assert_same_rows(&batches, &kernel.rows);
    let m = &outcome.metrics;
    assert_eq!(m.max_part_bytes, 128 << 10);
    assert!(entries.len() > 2);
    assert!(entries.iter().all(|e| e.bytes <= 128 << 10), "{m:?}");

    // A single row larger than the ceiling cannot be split: LimitExceeded, nothing committed.
    // High-entropy text, so compression cannot shrink the row below the ceiling.
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let noisy: String = (0..400 << 10)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'!' + (state % 90) as u8)
        })
        .collect();
    let rows = vec![(1i64, "x".repeat(64)), (2, noisy), (3, "z".into())];
    let dir = rows_table("export-ceiling-row", &rows);
    let io = memory_reader(&dir);
    let (task, _) = table_task(&dir, &["id", "payload"]);
    let store = new_store();
    let mut scan = v2(&task);
    scan.limits.max_buffered_bytes = 16 << 20;
    let e = error(&export(&envelope(scan, s, "inv-1"), &io, &store));
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
    assert!(e.message.contains("hard part ceiling"), "{e:?}");
    assert!(!store.keys().iter().any(|k| k.ends_with("_receipt.json")));
}

/// Deterministic high-entropy text (compression cannot shrink it).
fn noise(len: usize, seed: u64) -> String {
    let mut state = seed | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'!' + (state % 90) as u8)
        })
        .collect()
}

#[test]
fn skewed_widths_split_parts_instead_of_failing() {
    // Two adjacent incompressible 90 KiB rows among short rows: by the batch's average width
    // they land in one slice, but each fits the 128 KiB ceiling alone. They must go to separate
    // parts, not fail.
    let mut rows: Vec<(i64, String)> = (0..2_000).map(|i| (i, format!("s{i}"))).collect();
    rows.push((2_000, noise(90 << 10, 1)));
    rows.push((2_001, noise(90 << 10, 2)));
    rows.extend((2_002..4_000).map(|i| (i, format!("s{i}"))));
    let dir = rows_table("export-skew", &rows);
    let io = memory_reader(&dir);
    let (task, kernel) = table_task(&dir, &["id", "payload"]);
    let store = new_store();
    let mut s = sink(PartitioningSpecV3::single());
    s.part_target_bytes = 64 << 10;
    let mut scan = v2(&task);
    scan.limits.max_buffered_bytes = 64 << 20;
    let outcome = export(&envelope(scan, s, "inv-1"), &io, &store);
    let (entries, batches) = read_back(&store, &receipt(&outcome));
    assert_same_rows(&batches, &kernel.rows);
    assert!(entries.len() >= 2, "{} parts", entries.len());
    assert!(entries.iter().all(|e| e.bytes <= 128 << 10), "{entries:?}");
}

#[test]
fn partition_values_over_the_manifest_limit_fail_before_they_are_kept() {
    let columns_by_payload = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["payload".into()],
        },
    };
    for (case, value, fits) in [
        // `[{"Utf8":"..."}]` is 12 bytes of framing: 1,000 plain bytes fit 1,024.
        ("fits", "q".repeat(1_000), true),
        // Over the limit by its own bytes: refused before the value is cloned.
        ("long", "q".repeat(1_100), false),
        // 600 bytes that JSON escapes to 1,200: refused by the exact (non-allocating) count.
        ("escaped", "\"".repeat(600), false),
    ] {
        let rows: Vec<(i64, String)> = (0..20).map(|i| (i, value.clone())).collect();
        let dir = rows_table(&format!("export-pv-{case}"), &rows);
        let io = memory_reader(&dir);
        let (task, _) = table_task(&dir, &["id", "payload"]);
        let store = new_store();
        let outcome = export(
            &envelope(v2(&task), sink(columns_by_payload.clone()), "inv-1"),
            &io,
            &store,
        );
        if fits {
            let (entries, _) = read_back(&store, &receipt(&outcome));
            assert_eq!(
                entries[0].partition_values,
                Some(vec![ScalarV1::Utf8(value.clone())]),
                "{case}"
            );
        } else {
            let e = error(&outcome);
            assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{case}: {e:?}");
            assert!(e.message.contains("1024 bytes"), "{case}: {e:?}");
            assert!(store.keys().is_empty(), "{case}: nothing written");
        }
    }
}

#[test]
fn a_footer_dominated_multi_row_part_is_split_and_encoded_again() {
    use arrow_array::{ArrayRef, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits, ReadyPart};
    // Many columns make the footer (column chunk metadata, statistics, page indexes and the
    // embedded schemas) a large share of every part.
    let columns = 150;
    let schema = Arc::new(Schema::new(
        (0..columns)
            .map(|c| Field::new(format!("c{c}"), DataType::Utf8, true))
            .collect::<Vec<_>>(),
    ));
    let ceiling: u64 = 128 << 10;
    let limits = |target: u64, max_part: u64| EncoderLimits {
        task_limit: 256 << 20,
        budget: 128 << 20,
        part_target: target,
        max_part_bytes: max_part,
        max_open_partitions: 4,
        max_parts: 64,
        max_bytes: 1 << 30,
    };
    let rows = |width: usize| {
        let mut seed = 0u64;
        RecordBatch::try_new(
            schema.clone(),
            (0..columns)
                .map(|_| {
                    seed += 1;
                    Arc::new(StringArray::from(vec![
                        noise(width, seed * 4 + 1),
                        noise(width, seed * 4 + 3),
                    ])) as ArrayRef
                })
                .collect(),
        )
        .unwrap()
    };
    // Every part `encoder` produces for `batch` (routed, fitted and written as the sink does).
    let encode = |encoder: &mut Encoder, batch: &RecordBatch| -> Vec<ReadyPart> {
        let mut parts = Vec::new();
        let mut routed = encoder.route(batch, 0).unwrap();
        while let Some((p, piece)) = routed.next(encoder, 0).unwrap() {
            for fitted in encoder.fit(piece) {
                while let Some(part) = encoder.make_room(p, &fitted, 0).unwrap() {
                    parts.push(part);
                }
                parts.extend(encoder.write(p, &fitted, 0).unwrap());
            }
        }
        while let Some(part) = encoder.close_next(0).unwrap() {
            parts.push(part);
        }
        parts
    };
    let single = PartitioningSpecV3::single();
    let fingerprint = axon_scan_leaf::export::schema_fingerprint(schema.fields(), &[]).unwrap();
    // A cell width at which one row and the footer fit the ceiling, and two rows do not.
    let width = (100..2_000)
        .step_by(10)
        .find(|width| {
            let batch = rows(*width);
            let size = |batch: &RecordBatch| {
                let mut e =
                    Encoder::new(&schema, &single, &fingerprint, limits(64 << 20, 64 << 20))
                        .unwrap();
                encode(&mut e, batch)[0].bytes.len() as u64
            };
            size(&batch.slice(0, 1)) <= ceiling
                && size(&batch.slice(1, 1)) <= ceiling
                && size(&batch) > ceiling
        })
        .expect("a footer-dominated width");
    let batch = rows(width);
    let mut encoder =
        Encoder::new(&schema, &single, &fingerprint, limits(ceiling / 2, ceiling)).unwrap();
    let parts = encode(&mut encoder, &batch);
    assert_eq!(encoder.stats().split_parts, 1, "the two-row part was split");
    assert_eq!(parts.len(), 2);
    let mut decoded = Vec::new();
    for part in &parts {
        assert!(part.bytes.len() as u64 <= ceiling, "{}", part.bytes.len());
        assert_eq!(part.rows, 1);
        decoded.extend(decode_part(part.bytes.clone(), None).unwrap().1);
    }
    // Row order and content survive the re-encoding.
    let concat = arrow_select::concat::concat_batches(&schema, &decoded).unwrap();
    assert_eq!(concat, batch);
}

#[cfg(unix)]
#[test]
fn a_local_sink_aliasing_the_table_directory_is_refused() {
    use axon_scan_leaf::export::check_sink_root;
    let base = scratch_dir("export-local-identity").canonicalize().unwrap();
    let table = base.join("table");
    let out = base.join("out");
    let elsewhere = base.join("elsewhere");
    for dir in [&table, &elsewhere, &out.join("real"), &out.join("_control")] {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::os::unix::fs::symlink(&table, out.join("to-table")).unwrap();
    std::os::unix::fs::symlink(&elsewhere, out.join("to-elsewhere")).unwrap();
    std::os::unix::fs::symlink(out.join("_control"), out.join("to-control")).unwrap();
    let url = |p: &std::path::Path| format!("file://{}/", p.display());
    let check = |authorized: &std::path::Path, sink_dir: &str| {
        let mut s = sink(PartitioningSpecV3::single());
        s.output_root = format!("{}{sink_dir}", url(authorized));
        check_sink_root(
            &s,
            &OutputRootV3::parse(&url(authorized)).unwrap(),
            &url(&table),
        )
        .map(|_| ())
        .map_err(|e| e.to_string())
    };
    // The task-selected sink directory is resolved (through symlinks) before it is accepted,
    // though its spelling lies inside the authorized root with no reserved segment.
    let e = check(&out, "to-table/run/").unwrap_err();
    assert!(e.contains("outside the authorized output root"), "{e}");
    let e = check(&out, "to-elsewhere/run/").unwrap_err();
    assert!(e.contains("outside the authorized output root"), "{e}");
    let e = check(&out, "to-control/run/").unwrap_err();
    assert!(e.contains("reserved segment"), "{e}");
    // Authorized above the table too: the alias resolves inside it, and the table identity check
    // refuses it.
    let e = check(&base, "out/to-table/run/").unwrap_err();
    assert!(e.contains("same local directory"), "{e}");
    // A real directory is fine.
    check(&out, "real/run/").unwrap();
}

#[test]
fn routing_state_is_counted_once() {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits};
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..1_000))],
    )
    .unwrap();
    let partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["id".into()],
            num_partitions: 8,
        },
    };
    let encoder = |task_limit: u64| {
        Encoder::new(
            &schema,
            &partitioning,
            &"f".repeat(64),
            EncoderLimits {
                task_limit,
                budget: 1 << 20,
                part_target: 1 << 20,
                max_part_bytes: 2 << 20,
                max_open_partitions: 8,
                max_parts: 64,
                max_bytes: 1 << 30,
            },
        )
        .unwrap()
    };
    let probe = encoder(u64::MAX).route(&batch, 0).unwrap();
    let (held, take) = (probe.held(), probe.take_bytes());
    // Room for the routing state once (in `outside`, as the sink passes it) and one group.
    let mut e = encoder(held + take);
    let mut routed = e.route(&batch, 0).unwrap();
    assert!(routed.next(&mut e, routed.held()).unwrap().is_some());
    // One byte less is refused.
    let mut e = encoder(held + take - 1);
    let mut routed = e.route(&batch, 0).unwrap();
    assert!(routed.next(&mut e, routed.held()).is_err());
}

#[test]
fn nested_fields_added_after_a_file_was_written_export_in_ranges() {
    // 512 nullable longs added to a struct after 8,192 rows were written: 32 MiB of nulls if
    // rebuilt at once. Exported in admitted ranges, identical to the kernel's read.
    let dir = evolved_table("export-evolved", 8_192, 512);
    let io = memory_reader(&dir);
    let (task, kernel) = table_task(&dir, &["id", "s"]);
    let store = new_store();
    let mut scan = v2(&task);
    scan.limits.max_buffered_bytes = 16 << 20;
    let outcome = export(
        &envelope(scan, sink(PartitioningSpecV3::single()), "inv-1"),
        &io,
        &store,
    );
    let (_, batches) = read_back(&store, &receipt(&outcome));
    assert_same_rows(&batches, &kernel.rows);
    let scan = outcome.metrics.scan.unwrap();
    assert!(scan.peak_buffered_bytes <= 16 << 20);
}

#[test]
fn nested_fields_added_to_list_elements_rebuild_only_visible_elements() {
    // 1,024 lists of 32 structs that gained 128 nullable longs: decoded batches are split into
    // ranges (slices whose child array extends beyond what they reference), and each range
    // rebuilds only its own elements.
    let dir = list_evolved_table("export-list-evolved", 1_024, 32, 128);
    let io = memory_reader(&dir);
    let (task, kernel) = table_task(&dir, &["id", "l"]);
    let store = new_store();
    let mut scan = v2(&task);
    scan.limits.max_buffered_bytes = 4 << 20;
    let outcome = export(
        &envelope(scan, sink(PartitioningSpecV3::single()), "inv-1"),
        &io,
        &store,
    );
    let (_, batches) = read_back(&store, &receipt(&outcome));
    assert_same_rows(&batches, &kernel.rows);
    assert!(outcome.metrics.scan.unwrap().peak_buffered_bytes <= 4 << 20);
}
