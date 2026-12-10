//! A row exchange task's bytes depend on the planned task alone: a retry under another
//! invocation id (its length too: the id is part of every part key the manifest charges) writes
//! byte-identical parts, even when the budget is tight enough for manifest charges to decide
//! where parts close.
mod common;

use std::sync::Arc;

use axon_object_commit::{CommitStore, MemoryCommitStore};
use axon_scan_leaf::export::sink_row_exchange_spec;
use axon_scan_leaf::{execute_scan_to_objects, ExportOptions, ManualClock};
use axon_scan_task::v3::*;
use axon_scan_task::*;
use common::*;

/// `id bigint`, `key string` (`k{id % 997}`), and a `payload` of 0..200 characters, in row
/// groups of 256 rows.
fn table(name: &str, rows: usize) -> std::path::PathBuf {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("key", DataType::Utf8, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(StringArray::from(
                (0..rows)
                    .map(|i| format!("k{}", i % 997))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                (0..rows)
                    .map(|i| "p".repeat((i * 7919) % 200))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(256))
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
        "stats": serde_json::json!({"numRecords": rows}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "key", "type": "string", "nullable": true, "metadata": {}},
        {"name": "payload", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

/// Runs the same exchange task under `invocation` and returns its parts' bytes in sequence
/// order (keys relative to the attempt prefix).
fn run(
    dir: &std::path::Path,
    store: &MemoryCommitStore,
    invocation: &str,
    budget: u64,
    target: u64,
) -> Option<Vec<(String, bytes::Bytes)>> {
    let (task, _) = table_task(dir, &["id", "key", "payload"]);
    let io = memory_reader(dir);
    let scan = ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "e".into(),
        task_id: "t".into(),
        attempt: 1,
        table: task.table.clone(),
        physical_schema: task.physical_schema.clone(),
        logical_schema: task.logical_schema.clone(),
        physical_predicate: None,
        files: task.files.clone(),
        projection: task.projection.clone(),
        residual_filter: None,
        aggregate: None,
        output_partitioning: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: budget,
            max_groups: 1,
            max_output_bytes: 1,
            deadline_ms: 600_000,
            max_distinct_values: 1,
        },
    };
    let mut sink = SinkSpecV3 {
        output: OutputKindV3::RowExchange,
        output_root: "s3://exports/out/".into(),
        partitioning: PartitioningSpecV3 {
            version: PARTITIONING_VERSION_V3,
            scheme: PartitionSchemeV3::Hash {
                hash: KeyHashV2::AxonKeyHashV1,
                columns: vec!["key".into()],
                num_partitions: 64,
            },
        },
        schema_fingerprint: String::new(),
        part_target_bytes: target,
        limits: SinkLimitsV3 {
            max_parts: 1_000_000,
            max_open_partitions: 64,
            max_bytes: 1 << 40,
        },
    };
    sink.schema_fingerprint = sink_row_exchange_spec(&scan, &sink).unwrap().fingerprint();
    let envelope = TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: "e".into(),
            plan_digest: "a".repeat(64),
            stage_id: "s".into(),
            task_id: "t".into(),
            fence: 1,
            invocation_id: invocation.into(),
        },
        deadline_at_ms: u64::MAX / 2,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink,
        },
    };
    let authorized = OutputRootV3::parse("s3://exports/").unwrap();
    let outcome = futures::executor::block_on(execute_scan_to_objects(
        &envelope,
        &io,
        store,
        &authorized,
        &ManualClock::new(1),
        ExportOptions::default(),
    ))
    .unwrap();
    let receipt = outcome.result.outcome.ok()?;
    assert!(receipt_parts(&receipt) > 0);
    let prefix = OutputRootV3::parse("s3://exports/out/")
        .unwrap()
        .attempt_prefix(&envelope.identity)
        .unwrap();
    let mut listed = futures::executor::block_on(store.list(&prefix)).unwrap();
    listed.sort_by(|a, b| a.key.cmp(&b.key));
    listed
        .into_iter()
        .filter(|o| o.key.ends_with(".rows"))
        .map(|o| {
            let bytes = futures::executor::block_on(store.get(&o.key, 1 << 30))
                .unwrap()
                .unwrap()
                .bytes;
            (o.key[prefix.len()..].to_string(), bytes)
        })
        .collect::<Vec<_>>()
        .into()
}

fn receipt_parts(output: &TaskOutputV3) -> u64 {
    match output {
        TaskOutputV3::ObjectsWritten { receipt } => receipt.totals.parts,
    }
}

#[test]
fn retries_under_other_invocation_ids_write_identical_parts() {
    let dir = table("rx-identity", 6_000);
    let store = MemoryCommitStore::new(Arc::new(axon_object_commit::ManualClock::new(1)));
    let mut succeeded = 0;
    // 1.25 MiB was the discriminating case: a 1-byte id succeeded with 3,283 parts while a
    // 128-byte id failed, when the manifest was charged by the actual key length.
    for budget in [1 << 20, 1280 << 10, 1536 << 10, 2 << 20] {
        let short = run(&dir, &store, "a", budget, 16 << 10);
        let long = run(&dir, &store, &"b".repeat(MAX_ID_BYTES_V3), budget, 16 << 10);
        eprintln!(
            "budget {budget}: {:?} and {:?} parts",
            short.as_ref().map(Vec::len),
            long.as_ref().map(Vec::len)
        );
        assert!(
            short == long,
            "budget {budget}: the outcome depends on the invocation id"
        );
        succeeded += usize::from(short.is_some());
    }
    assert!(succeeded >= 2, "the comparison covers successful tasks");
}
