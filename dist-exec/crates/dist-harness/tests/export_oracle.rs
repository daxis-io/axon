//! Workload 4 (manifest-only Parquet export) against the independent oracle: every manifest part
//! of the published export is read back and verified (seal, receipts, pages, part SHA-256 and
//! schema fingerprint), its rows are unioned (column partitions rebuilt from the manifest's
//! typed values) and compared as a duplicate-preserving multiset with Delta Kernel
//! `Scan::execute` at the pinned snapshot run through DataFusion 56 SQL.
#[path = "../examples/qualify_support/mod.rs"]
#[allow(dead_code)]
mod qualify_support;

use std::future::IntoFuture;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use axon_dist_harness::export::VerifiedExportPart;
use axon_dist_harness::{
    read_export, run_export, Executor, ExportError, ExportFaults, ExportOptions, ExportSummary,
    SealedExport,
};
use axon_leaf_client::LeafClient;
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{ExportSpec, ScanRequest};
use axon_scan_leaf::export::decode_part;
use axon_scan_task::v3::{
    ExecutionRecordV3, ExecutionStateV3, OutputRootV3, PartitionSchemeV3, PartitioningSpecV3,
    StageClosedV3, StageSealV3, PARTITIONING_VERSION_V3,
};
use axon_scan_task::{partition_of, KeyHashV2, LeafErrorKindV1, ScalarV1, TaskLimitsV2};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{engine::arrow_data::ArrowEngineData, Predicate, Snapshot};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use object_store::ObjectStore;

const AUTHORIZED: &str = "s3://exports/";
const SECRET: &str = "export-oracle-test";

fn fixture(table: &str) -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data")
        .join(table)
        .canonicalize()
        .unwrap();
    format!("file://{}/", dir.display())
}

fn table_store(uri: &str) -> Arc<dyn ObjectStore> {
    store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap()
}

/// A generated qualification table (split deletion vectors, no min/max statistics).
fn generated(rows_per_file: usize) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    qualify_support::write_table(
        dir.path(),
        &uri,
        4,
        rows_per_file,
        rows_per_file / 2,
        16,
        rows_per_file,
    )
    .unwrap();
    (dir, uri)
}

/// The oracle: kernel `Scan::execute` of the whole table at its latest version, then SQL.
async fn oracle(uri: &str, sql: &str) -> Vec<Vec<String>> {
    let url = delta_kernel::try_parse_uri(uri).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
    let snapshot = Snapshot::builder_for(uri).build(engine.as_ref()).unwrap();
    let batches: Vec<RecordBatch> = snapshot
        .scan_builder()
        .build()
        .unwrap()
        .execute(engine)
        .unwrap()
        .map(|d| RecordBatch::from(*ArrowEngineData::try_from_engine_data(d.unwrap()).unwrap()))
        .collect();
    let context = SessionContext::new();
    context
        .register_table(
            "t",
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
        )
        .unwrap();
    qualify_support::rows(&context.sql(sql).await.unwrap().collect().await.unwrap())
}

fn request(query: &str, projection: &[&str], predicate: Option<Predicate>) -> ScanRequest {
    ScanRequest {
        query_id: query.into(),
        snapshot_version: None,
        projection: projection.iter().map(|c| c.to_string()).collect(),
        predicate,
        aggregate: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1,
            max_output_bytes: 1,
            deadline_ms: 60_000,
            max_distinct_values: 1,
        },
        output_partitions: None,
        target_task_bytes: 1,
    }
}

fn spec(case: &str, partitioning: PartitioningSpecV3) -> ExportSpec {
    ExportSpec::new(format!("{AUTHORIZED}{case}/"), partitioning)
}

fn columns(names: &[&str]) -> PartitioningSpecV3 {
    PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: names.iter().map(|c| c.to_string()).collect(),
        },
    }
}

fn hash(column: &str, n: u32) -> PartitioningSpecV3 {
    PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec![column.into()],
            num_partitions: n,
        },
    }
}

fn output() -> (Arc<dyn CommitStore>, OutputRootV3) {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    (store, OutputRootV3::parse(AUTHORIZED).unwrap())
}

struct Exported {
    sealed: SealedExport,
    summary: ExportSummary,
    parts: Vec<VerifiedExportPart>,
    batches: Vec<RecordBatch>,
}

async fn export(
    uri: &str,
    request: ScanRequest,
    spec: ExportSpec,
    options: ExportOptions,
    out: &(Arc<dyn CommitStore>, OutputRootV3),
) -> Result<Exported, ExportError> {
    let (sealed, summary) = run_export(
        uri,
        request,
        spec,
        options,
        table_store(uri),
        out.0.clone(),
        out.1.clone(),
    )
    .await?;
    let mut parts = Vec::new();
    let mut batches = Vec::new();
    let totals = read_export(out.0.as_ref(), &sealed, &out.1, |part| {
        let (_, decoded) = decode_part(part.bytes.clone(), part.entry.partition_values.as_deref())
            .map_err(|e| e.to_string())?;
        batches.extend(decoded);
        parts.push(part);
        Ok(())
    })
    .await
    .expect("verified readback");
    assert_eq!(
        (totals.tasks, totals.parts, totals.rows, totals.bytes),
        (summary.tasks, summary.parts, summary.rows, summary.bytes),
        "readback totals are the seal's"
    );
    assert_eq!(
        summary.accepted, summary.tasks,
        "one accepted receipt per task"
    );
    Ok(Exported {
        sealed,
        summary,
        parts,
        batches,
    })
}

fn assert_bounded(summary: &ExportSummary) {
    // Results carry a receipt reference, never rows.
    assert!(summary.max_result_bytes < 2048, "{summary:?}");
    assert!(summary.coordinator_payload_bytes <= summary.invocations * summary.max_result_bytes);
}

#[tokio::test]
async fn plain_split_dv_and_column_mapping_exports_match_the_oracle() {
    for (table, projection, target) in [
        ("table-without-dv-small", &["value"][..], 1u64),
        ("table-with-dv-small", &["value"][..], 1),
        ("multi-rg-dv", &["id", "value"][..], 1),
        ("multi-rg-dv", &["id", "value"][..], u64::MAX),
        (
            "table-with-columnmapping-mode-name",
            &[
                "ByteType",
                "decimal",
                "StringType",
                "DateType",
                "TimestampType",
            ][..],
            1,
        ),
        (
            "table-with-columnmapping-mode-id",
            &["ByteType", "decimal", "BinaryType", "nested_struct"][..],
            1,
        ),
        ("dv-with-columnmapping", &["part", "col1", "col2"][..], 1),
        ("v2-checkpoints-parquet-with-sidecars", &["id"][..], 1),
    ] {
        let uri = fixture(table);
        let mut req = request(&format!("plain-{table}-{target}"), projection, None);
        req.target_task_bytes = target;
        if table == "multi-rg-dv" && target == 1 {
            let plan = axon_scan_coordinator::plan_scan(&uri, req.clone())
                .await
                .unwrap();
            assert!(plan.stats.split_files > 0, "deletion vectors span tasks");
        }
        let out = output();
        let got = export(
            &uri,
            req,
            spec(&format!("plain-{target}"), PartitioningSpecV3::single()),
            ExportOptions::default(),
            &out,
        )
        .await
        .unwrap_or_else(|e| panic!("{table}: {e}"));
        let quoted: Vec<String> = projection.iter().map(|c| format!("\"{c}\"")).collect();
        let expected = oracle(&uri, &format!("SELECT {} FROM t", quoted.join(", "))).await;
        assert_eq!(
            qualify_support::rows(&got.batches),
            expected,
            "{table} target={target}"
        );
        assert!(got
            .parts
            .iter()
            .all(|p| p.entry.partition == 0 && p.entry.partition_values.is_none()));
        assert_bounded(&got.summary);
        assert_eq!(got.summary.refused + got.summary.dropped, 0);
    }
}

#[tokio::test]
async fn column_and_hash_partitioned_exports_match_the_oracle() {
    // Column partitions: the column leaves the part files and comes back from the manifest.
    for (table, projection, partition_by) in [
        (
            "basic_partitioned",
            &["letter", "number", "a_float"][..],
            "letter",
        ),
        (
            "dv-with-columnmapping",
            &["part", "col1", "col2"][..],
            "part",
        ),
        ("multi-rg-dv", &["id", "value"][..], "value"),
    ] {
        let uri = fixture(table);
        let out = output();
        let got = export(
            &uri,
            request(&format!("columns-{table}"), projection, None),
            spec("columns", columns(&[partition_by])),
            ExportOptions::default(),
            &out,
        )
        .await
        .unwrap_or_else(|e| panic!("{table}: {e}"));
        let quoted: Vec<String> = projection.iter().map(|c| format!("\"{c}\"")).collect();
        let expected = oracle(&uri, &format!("SELECT {} FROM t", quoted.join(", "))).await;
        assert_eq!(qualify_support::rows(&got.batches), expected, "{table}");
        for part in &got.parts {
            let values = part.entry.partition_values.as_ref().expect("typed values");
            assert_eq!(values.len(), 1);
            let schema = axon_scan_leaf::export::inspect_part(&part.bytes).unwrap();
            assert_eq!(schema.partition_columns, [partition_by]);
        }
        assert_bounded(&got.summary);
    }

    // Hash partitions: every row of a part hashes (axon-key-hash-v1) to the part's partition.
    let uri = fixture("multi-rg-dv");
    let out = output();
    let got = export(
        &uri,
        request("hash-multi-rg-dv", &["id", "value"], None),
        spec("hash", hash("id", 8)),
        ExportOptions::default(),
        &out,
    )
    .await
    .unwrap();
    assert_eq!(
        qualify_support::rows(&got.batches),
        oracle(&uri, "SELECT id, value FROM t").await
    );
    let mut partitions = std::collections::BTreeSet::new();
    for part in &got.parts {
        partitions.insert(part.entry.partition);
        let (_, batches) = decode_part(part.bytes.clone(), None).unwrap();
        for batch in batches {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone();
            for i in 0..ids.len() {
                let key = if ids.is_null(i) {
                    ScalarV1::Null
                } else {
                    ScalarV1::Int64(ids.value(i))
                };
                assert_eq!(partition_of(&[key], 8), part.entry.partition);
            }
        }
    }
    assert!(partitions.len() > 1, "{partitions:?}");
    let _ = &got.sealed;
}

#[tokio::test]
async fn empty_output_seals_and_publishes_an_empty_stage() {
    let (_dir, uri) = generated(400);
    use delta_kernel::expressions::{Expression, Scalar};
    let predicate = Predicate::lt(
        Expression::column(["id"]),
        Expression::Literal(Scalar::Long(0)),
    );
    let out = output();
    let got = export(
        &uri,
        request("empty", &["id", "payload"], Some(predicate)),
        spec("empty", hash("id", 4)),
        ExportOptions::default(),
        &out,
    )
    .await
    .unwrap();
    assert!(got.summary.tasks > 1);
    assert_eq!((got.summary.parts, got.summary.rows), (0, 0));
    assert!(got.parts.is_empty() && got.batches.is_empty());
    assert!(oracle(&uri, "SELECT id, payload FROM t WHERE id < 0")
        .await
        .is_empty());
}

async fn execution_state(
    out: &(Arc<dyn CommitStore>, OutputRootV3),
    case: &str,
    execution: &str,
) -> ExecutionStateV3 {
    let root = OutputRootV3::parse(&format!("{AUTHORIZED}{case}/")).unwrap();
    let key = root.execution_record(execution).unwrap().object_key;
    let bytes = out.0.get(&key, 1 << 20).await.unwrap().unwrap().bytes;
    ExecutionRecordV3::from_json(std::str::from_utf8(&bytes).unwrap())
        .unwrap()
        .state
}

#[tokio::test]
async fn exceeded_caps_fail_typed_and_publish_nothing() {
    let uri = fixture("multi-rg-dv");
    for (case, mutate) in [
        (
            "max-parts",
            (|s: &mut ExportSpec| s.limits.max_parts = 1) as fn(&mut ExportSpec),
        ),
        ("max-bytes", |s: &mut ExportSpec| {
            s.limits.max_bytes = 512;
            s.part_target_bytes = Some(512);
        }),
        ("column-partitions-over-max-parts", |s: &mut ExportSpec| {
            s.partitioning = columns(&["id"]);
            s.limits.max_parts = 2;
        }),
    ] {
        let out = output();
        let mut s = spec(case, hash("id", 8));
        mutate(&mut s);
        let execution = format!("caps-{case}");
        let error = export(
            &uri,
            request(&execution, &["id", "value"], None),
            s,
            ExportOptions::default(),
            &out,
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("{case}: expected a failure"));
        assert!(
            matches!(
                &error,
                ExportError::Task {
                    kind: LeafErrorKindV1::LimitExceeded,
                    ..
                }
            ),
            "{case}: {error}"
        );
        // Nothing is published: the execution is cancelled and no seal exists.
        assert!(
            matches!(
                execution_state(&out, case, &execution).await,
                ExecutionStateV3::Cancelled { .. }
            ),
            "{case}"
        );
        let root = OutputRootV3::parse(&format!("{AUTHORIZED}{case}/")).unwrap();
        // The stage outcome is absent or a closure, never a seal.
        let seal = root.stage_seal(&execution, "export").unwrap().object_key;
        if let Some(outcome) = out.0.get(&seal, 64 << 20).await.unwrap() {
            let text = std::str::from_utf8(&outcome.bytes).unwrap();
            assert!(StageSealV3::from_json(text).is_err(), "{case}: no seal");
            StageClosedV3::from_json(text).expect("a stage closure");
        }
    }
}

#[tokio::test]
async fn retries_and_duplicate_invocations_accept_exactly_one_receipt_per_task() {
    let (_dir, uri) = generated(400);
    let req = request("faults", &["id", "bucket", "payload"], None);
    let plan = axon_scan_coordinator::plan_scan(&uri, req.clone())
        .await
        .unwrap();
    let ids: Vec<String> = plan
        .tasks
        .iter()
        .map(|t| t.task.task_id().to_string())
        .collect();
    assert!(ids.len() >= 4);
    let options = ExportOptions {
        max_concurrency: 3,
        faults: ExportFaults {
            duplicate_invocation: ids.iter().cloned().collect(),
            duplicate_delivery: ids.iter().cloned().collect(),
            lose_first_answer: ids.iter().step_by(2).cloned().collect(),
        },
        ..ExportOptions::default()
    };
    let out = output();
    let got = export(&uri, req, spec("faults", hash("bucket", 4)), options, &out)
        .await
        .unwrap();
    let s = &got.summary;
    let tasks = ids.len() as u64;
    let lost_first = ids.iter().step_by(2).count() as u64;
    assert_eq!(s.accepted, tasks);
    assert_eq!(s.attempts, tasks + lost_first, "{s:?}");
    assert_eq!(s.invocations, 2 * s.attempts);
    assert_eq!(s.dropped, 2 * lost_first);
    // Each accepted attempt's second copy loses, and each winner's redelivery is idempotent.
    assert_eq!(s.refused, 2 * tasks, "{s:?}");
    assert_eq!(s.redelivered, tasks);
    // Every receipt exists in the store (4 per lost-first task, 2 otherwise), only the sealed
    // winners are visible, and the rows are exactly the oracle's: no duplicates.
    let receipts = out
        .0
        .list("faults/")
        .await
        .unwrap()
        .into_iter()
        .filter(|o| o.key.ends_with("_receipt.json"))
        .count() as u64;
    assert_eq!(receipts, 2 * s.attempts);
    assert_eq!(
        qualify_support::rows(&got.batches),
        oracle(&uri, "SELECT id, bucket, payload FROM t").await
    );
    let winners: std::collections::BTreeSet<&str> =
        got.parts.iter().map(|p| p.task_id.as_str()).collect();
    assert!(winners.len() as u64 <= tasks);
}

#[tokio::test]
async fn coordinator_payload_stays_flat_as_output_grows() {
    let mut measured = Vec::new();
    for rows_per_file in [200usize, 6400] {
        let (_dir, uri) = generated(rows_per_file);
        let out = output();
        let got = export(
            &uri,
            request("flat", &["id", "payload"], None),
            spec("flat", PartitioningSpecV3::single()),
            ExportOptions::default(),
            &out,
        )
        .await
        .unwrap();
        assert_eq!(
            qualify_support::rows(&got.batches),
            oracle(&uri, "SELECT id, payload FROM t").await
        );
        assert_bounded(&got.summary);
        // Metadata the readback held at once: one page, whatever the output.
        let totals = read_export(out.0.as_ref(), &got.sealed, &out.1, |_| Ok(()))
            .await
            .unwrap();
        assert!(totals.max_entries_held <= 1_024 && totals.max_page_bytes <= 8 << 20);
        measured.push(got.summary);
    }
    let (small, large) = (&measured[0], &measured[1]);
    assert_eq!(small.tasks, large.tasks, "same task count");
    assert!(
        large.bytes >= 8 * small.bytes,
        "{} vs {}",
        large.bytes,
        small.bytes
    );
    // 32x the rows and over 8x the bytes: the coordinator's per-task payload grows only by the
    // digits of the totals it reports.
    assert!(
        large.max_result_bytes <= small.max_result_bytes + 16,
        "{} vs {}",
        large.max_result_bytes,
        small.max_result_bytes
    );
    assert!(large.coordinator_payload_bytes <= small.coordinator_payload_bytes + 16 * large.tasks);
}

#[tokio::test]
async fn http_executors_write_to_one_shared_output_store() {
    use axon_native_executor::{app, Config, OutputConfig};
    let (_dir, uri) = generated(400);
    let (store, authorized) = output();
    let prefix = {
        // The table directory's parent, so the executor's table prefix holds the table.
        let path = uri.trim_end_matches('/');
        format!("{}/", &path[..path.rfind('/').unwrap()])
    };
    let mut servers = Vec::new();
    for _ in 0..3 {
        let mut config = Config::new(
            SECRET.into(),
            axon_scan_leaf::ObjectStoreRangeReader::local(),
            prefix.clone(),
        );
        config.set_concurrency(2);
        config.output = Some(OutputConfig {
            root: authorized.clone(),
            store: store.clone(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
        servers.push(url);
    }
    let leaf_pool = Arc::new(LeafClient::new(servers[..2].to_vec(), SECRET.into(), 1).unwrap());
    let native_pool =
        Arc::new(LeafClient::new(vec![servers[2].clone()], SECRET.into(), 2).unwrap());
    let options = ExportOptions {
        executor: Executor::Http {
            leaf_pool,
            native_pool: Some(native_pool),
        },
        native_every: Some(3),
        faults: ExportFaults {
            duplicate_invocation: Default::default(),
            duplicate_delivery: Default::default(),
            lose_first_answer: Default::default(),
        },
        ..ExportOptions::default()
    };
    let out = (store.clone(), authorized.clone());
    let got = export(
        &uri,
        request("http", &["id", "bucket", "payload"], None),
        spec("http", columns(&["bucket"])),
        options,
        &out,
    )
    .await
    .unwrap();
    assert_eq!(
        qualify_support::rows(&got.batches),
        oracle(&uri, "SELECT id, bucket, payload FROM t").await
    );
    assert!(got.summary.placement.native > 0 && got.summary.placement.leaf > 0);
    for url in &servers {
        let stats = got
            .summary
            .endpoints
            .get(&format!("{url}/v3/tasks"))
            .unwrap_or_else(|| panic!("{url} served no export"));
        assert!(stats.receipts > 0 && stats.peak_sink_bytes > 0);
    }
    assert_bounded(&got.summary);
}

/// Rows rendered with their types: nulls are `NULL`, strings and binaries are quoted and
/// escaped, so `NULL` and `""` (and special characters) stay distinct, unlike display strings.
fn typed_rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType;
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(
                batch
                    .columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(row) {
                            return "NULL".to_string();
                        }
                        match c.data_type() {
                            DataType::Utf8 => format!("{:?}", c.as_string::<i32>().value(row)),
                            DataType::Binary => format!("{:?}", c.as_binary::<i32>().value(row)),
                            t => format!(
                                "{t}:{}",
                                arrow_cast::display::array_value_to_string(c.as_ref(), row)
                                    .unwrap()
                            ),
                        }
                    })
                    .collect(),
            );
        }
    }
    out.sort();
    out
}

fn types(batches: &[RecordBatch]) -> Vec<arrow_schema::DataType> {
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect()
}

/// A table whose columns exercise typed partition values: strings with NULL, "", separators,
/// percent signs and non-ASCII; binary; decimal(10,3); timestamp (UTC); date; int.
fn typed_table() -> (tempfile::TempDir, String) {
    use arrow_array::{
        BinaryArray, Date32Array, Decimal128Array, Int32Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    std::fs::create_dir_all(dir.path().join("_delta_log")).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Binary, true),
        Field::new("d", DataType::Decimal128(10, 3), true),
        Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("day", DataType::Date32, true),
        Field::new("n", DataType::Int32, true),
    ]));
    let strings = [
        None,
        Some(""),
        Some("a/b=c %2F"),
        Some("ünï code"),
        Some(""),
        None,
    ];
    let n = 60;
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from_iter((0..n).map(|i| strings[i % 6]))),
            Arc::new(BinaryArray::from_iter((0..n).map(|i| match i % 4 {
                0 => None,
                1 => Some(&b""[..]),
                2 => Some(&b"\x00\xff/="[..]),
                _ => Some(&b"bin"[..]),
            }))),
            Arc::new(
                Decimal128Array::from_iter(
                    (0..n).map(|i| (i % 5 != 0).then_some((i as i128 % 7) * 1_001 - 2_500)),
                )
                .with_precision_and_scale(10, 3)
                .unwrap(),
            ),
            Arc::new(
                TimestampMicrosecondArray::from_iter(
                    (0..n).map(|i| (i % 7 != 0).then_some((i as i64 % 3) * 86_400_000_000 - 1)),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Date32Array::from_iter(
                (0..n).map(|i| (i % 9 != 0).then_some(i as i32 % 4 - 1)),
            )),
            Arc::new(Int32Array::from_iter(
                (0..n).map(|i| (i % 8 != 0).then_some(i as i32)),
            )),
        ],
    )
    .unwrap();
    let path = dir.path().join("part-0.parquet");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None)
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let schema_json = serde_json::json!({"type":"struct","fields":[
        {"name":"s","type":"string","nullable":true,"metadata":{}},
        {"name":"b","type":"binary","nullable":true,"metadata":{}},
        {"name":"d","type":"decimal(10,3)","nullable":true,"metadata":{}},
        {"name":"t","type":"timestamp","nullable":true,"metadata":{}},
        {"name":"day","type":"date","nullable":true,"metadata":{}},
        {"name":"n","type":"integer","nullable":true,"metadata":{}}]})
    .to_string();
    let actions = [
        serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        serde_json::json!({"metaData":{"id":"typed","format":{"provider":"parquet","options":{}},"schemaString":schema_json,"partitionColumns":[],"configuration":{}}}),
        serde_json::json!({"add":{"path":"part-0.parquet","partitionValues":{},"size":std::fs::metadata(&path).unwrap().len(),"modificationTime":0,"dataChange":true,"stats":serde_json::json!({"numRecords":n}).to_string()}}),
    ];
    std::fs::write(
        dir.path().join("_delta_log/00000000000000000000.json"),
        actions
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )
    .unwrap();
    (dir, uri)
}

/// An empty table: metadata, no files.
fn empty_table() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    std::fs::create_dir_all(dir.path().join("_delta_log")).unwrap();
    let schema_json = serde_json::json!({"type":"struct","fields":[
        {"name":"id","type":"long","nullable":true,"metadata":{}},
        {"name":"v","type":"string","nullable":true,"metadata":{}},
        {"name":"f","type":"double","nullable":true,"metadata":{}}]})
    .to_string();
    let actions = [
        serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        serde_json::json!({"metaData":{"id":"empty","format":{"provider":"parquet","options":{}},"schemaString":schema_json,"partitionColumns":[],"configuration":{}}}),
    ];
    std::fs::write(
        dir.path().join("_delta_log/00000000000000000000.json"),
        actions
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )
    .unwrap();
    (dir, uri)
}

#[tokio::test]
async fn typed_partition_values_round_trip_exactly() {
    let (_dir, uri) = typed_table();
    let all = ["s", "b", "d", "t", "day", "n"];
    let expected_batches = {
        let url = delta_kernel::try_parse_uri(&uri).unwrap();
        let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
        let snapshot = Snapshot::builder_for(&uri).build(engine.as_ref()).unwrap();
        let batches: Vec<RecordBatch> = snapshot
            .scan_builder()
            .build()
            .unwrap()
            .execute(engine)
            .unwrap()
            .map(|d| RecordBatch::from(*ArrowEngineData::try_from_engine_data(d.unwrap()).unwrap()))
            .collect();
        let context = SessionContext::new();
        context
            .register_table(
                "t",
                Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
            )
            .unwrap();
        context
            .sql("SELECT s, b, d, t, day, n FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
    };
    // Display strings cannot tell NULL from "": the typed rendering can, and the table has both.
    let typed = typed_rows(&expected_batches);
    assert!(typed.iter().any(|r| r[0] == "NULL") && typed.iter().any(|r| r[0] == "\"\""));
    assert!(typed.iter().any(|r| r[1] == "NULL") && typed.iter().any(|r| r[1] == "[]"));
    for column in all {
        let out = output();
        let got = export(
            &uri,
            request(&format!("typed-{column}"), &all, None),
            spec(&format!("typed-{column}"), columns(&[column])),
            ExportOptions::default(),
            &out,
        )
        .await
        .unwrap_or_else(|e| panic!("{column}: {e}"));
        assert_eq!(types(&got.batches), types(&expected_batches), "{column}");
        assert_eq!(
            typed_rows(&got.batches),
            typed_rows(&expected_batches),
            "{column}"
        );
        let values: std::collections::BTreeSet<String> = got
            .parts
            .iter()
            .map(|p| format!("{:?}", p.entry.partition_values))
            .collect();
        assert!(values.len() > 2, "{column}: {values:?}");
    }
}

#[tokio::test]
async fn bounded_leaf_http_export_reaches_the_verified_typed_seal() {
    use arrow_schema::{DataType, TimeUnit};
    use axon_native_executor::{app, Config, OutputConfig};

    let (_dir, uri) = typed_table();
    let out = output();
    let mut config = Config::new(
        SECRET.into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        uri.clone(),
    );
    config.output = Some(OutputConfig {
        root: out.1.clone(),
        store: out.0.clone(),
    });
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", peer.local_addr().unwrap());
    let mock_leaf = tokio::spawn(axum::serve(peer, app(Arc::new(config))).into_future());
    let allowance = Arc::new(axon_leaf_client::SendBudget::new(1, 1 << 20));
    let leaf = LeafClient::private_export(endpoint, SECRET.into(), 1, allowance.clone()).unwrap();
    let mut input = request("private-w2", &["s", "b", "d", "t", "day", "n"], None);
    input.snapshot_version = Some(0);
    let result = export(
        &uri,
        input,
        spec(
            "private-w2",
            PartitioningSpecV3 {
                version: PARTITIONING_VERSION_V3,
                scheme: PartitionSchemeV3::Single,
            },
        ),
        ExportOptions {
            executor: Executor::Http {
                leaf_pool: Arc::new(leaf),
                native_pool: None,
            },
            max_retries: 0,
            ..ExportOptions::default()
        },
        &out,
    )
    .await
    .unwrap();
    assert_eq!(result.summary.placement.native, 0);
    assert_eq!(result.summary.placement.leaf, 1);
    assert_eq!(result.summary.rows, 60);
    assert_eq!(allowance.remaining().0, 0);
    assert_eq!(
        types(&result.batches),
        vec![
            DataType::Utf8,
            DataType::Binary,
            DataType::Decimal128(10, 3),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            DataType::Date32,
            DataType::Int32,
        ]
    );
    assert_eq!(
        qualify_support::rows(&result.batches),
        oracle(&uri, "SELECT s, b, d, t, day, n FROM t").await
    );
    mock_leaf.abort();
}

#[tokio::test]
async fn partition_only_projection_keeps_every_row() {
    // Projecting only the partition column: the parts hold the row placeholder, and the
    // duplicate-preserving multiset of rows is the oracle's.
    let (_dir, uri) = generated(400);
    let out = output();
    let got = export(
        &uri,
        request("bucket-only", &["bucket"], None),
        spec("bucket-only", columns(&["bucket"])),
        ExportOptions::default(),
        &out,
    )
    .await
    .unwrap();
    let expected = oracle(&uri, "SELECT bucket FROM t").await;
    assert_eq!(qualify_support::rows(&got.batches), expected);
    assert_eq!(got.summary.rows as usize, expected.len());
    assert!(expected.len() > 16, "duplicates are preserved");
}

#[tokio::test]
async fn empty_and_fully_pruned_inputs_publish_verified_empty_exports() {
    use delta_kernel::expressions::{Expression, Scalar};
    let (_dir, empty_uri) = empty_table();
    let out = output();
    let got = export(
        &empty_uri,
        request("empty-table", &["id", "v"], None),
        spec("empty-table", PartitioningSpecV3::single()),
        ExportOptions::default(),
        &out,
    )
    .await
    .unwrap();
    assert_eq!((got.summary.tasks, got.summary.accepted), (1, 1));
    assert_eq!((got.summary.parts, got.summary.rows), (0, 0));
    assert!(got.parts.is_empty());

    // Statistics prune every file of the table.
    let uri = fixture("table-with-dv-small");
    let predicate = Predicate::gt(
        Expression::column(["value"]),
        Expression::Literal(Scalar::Integer(1_000_000)),
    );
    let mut req = request("pruned", &["value"], Some(predicate));
    let plan = axon_scan_coordinator::plan_scan(&uri, req.clone())
        .await
        .unwrap();
    assert!(plan.tasks.is_empty(), "every file is pruned");
    req.query_id = "pruned".into();
    let out = output();
    let got = export(
        &uri,
        req,
        spec("pruned", hash("value", 4)),
        ExportOptions::default(),
        &out,
    )
    .await
    .unwrap();
    assert_eq!((got.summary.tasks, got.summary.rows), (1, 0));
    assert!(oracle(&uri, "SELECT value FROM t WHERE value > 1000000")
        .await
        .is_empty());
}

#[tokio::test]
async fn readback_is_page_bounded_and_rejects_mismatched_references() {
    // One task writing over two pages of parts (column partitions by id).
    let (_dir, uri) = generated(1_100);
    let mut req = request("pages", &["id", "item"], None);
    req.target_task_bytes = u64::MAX;
    let mut s = spec("pages", columns(&["id"]));
    s.limits.max_parts = 100_000;
    s.limits.max_open_partitions = 4;
    let out = output();
    let got = export(&uri, req, s, ExportOptions::default(), &out)
        .await
        .unwrap();
    assert!(got.summary.parts > 1_024);
    let totals = read_export(out.0.as_ref(), &got.sealed, &out.1, |_| Ok(()))
        .await
        .unwrap();
    assert!(totals.pages >= 2, "{totals:?}");
    assert!(totals.max_entries_held <= 1_024, "{totals:?}");
    assert!(totals.max_page_bytes <= 8 << 20, "{totals:?}");

    // Mismatched references fail before anything else is read.
    let mut wrong = got.sealed.clone();
    wrong.plan_digest = "f".repeat(64);
    assert!(read_export(out.0.as_ref(), &wrong, &out.1, |_| Ok(()))
        .await
        .is_err());
    let mut wrong = got.sealed.clone();
    wrong.seal.key = format!("{}x", wrong.seal.key);
    let error = read_export(out.0.as_ref(), &wrong, &out.1, |_| Ok(()))
        .await
        .unwrap_err();
    assert!(
        error.contains("not published") || error.contains("derived"),
        "{error}"
    );
}

#[tokio::test]
async fn hash_exports_agree_with_the_published_consumer() {
    // Cross-check: each hash partition read through the commit protocol's published consumer
    // holds exactly the rows read_export finds in that partition.
    use axon_object_commit::{ConsumerOptions, SealedInput};
    let (_dir, uri) = generated(400);
    let out = output();
    let got = export(
        &uri,
        request("consumer", &["id", "key"], None),
        spec("consumer", hash("key", 4)),
        ExportOptions::default(),
        &out,
    )
    .await
    .unwrap();
    let _ = ConsumerOptions::default();
    let root = OutputRootV3::parse(&got.sealed.output_root).unwrap();
    let inspector = axon_scan_leaf::export::ParquetPartInspector;
    for partition in 0..4u32 {
        // read_export's rows of this partition, duplicate-preserving.
        let mut expected = Vec::new();
        for part in got.parts.iter().filter(|p| p.entry.partition == partition) {
            expected.extend(decode_part(part.bytes.clone(), None).unwrap().1);
        }
        let input = SealedInput::open_published(
            out.0.as_ref(),
            &root,
            &got.sealed.execution_id,
            &got.sealed.plan_digest,
            &got.sealed.schema_fingerprint,
            partition,
            &out.1,
        )
        .await
        .unwrap();
        let mut consumed = Vec::new();
        let mut cursor = input.parts();
        while let Some(part) = cursor.next().await.unwrap() {
            let bytes = input.read_part(&part, &inspector).await.unwrap();
            consumed.extend(decode_part(bytes, None).unwrap().1);
        }
        assert_eq!(
            qualify_support::rows(&consumed),
            qualify_support::rows(&expected),
            "partition {partition}"
        );
    }
}

#[tokio::test]
async fn prerequisites_and_reserved_roots_fail_before_the_execution_starts() {
    let (_dir, uri) = generated(200);
    let record = |out: &(Arc<dyn CommitStore>, OutputRootV3), case: &str, execution: &str| {
        let root = OutputRootV3::parse(&format!("{AUTHORIZED}{case}/")).unwrap();
        let key = root.execution_record(execution).unwrap().object_key;
        let store = out.0.clone();
        async move { store.get(&key, 1 << 20).await.unwrap() }
    };
    // A native placement without a native pool.
    let leaf_pool =
        Arc::new(LeafClient::new(vec!["http://127.0.0.1:9".into()], SECRET.into(), 1).unwrap());
    let options = ExportOptions {
        executor: Executor::Http {
            leaf_pool,
            native_pool: None,
        },
        native_every: Some(1),
        ..ExportOptions::default()
    };
    let out = output();
    let error = export(
        &uri,
        request("no-pool", &["id"], None),
        spec("no-pool", PartitioningSpecV3::single()),
        options,
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(error, ExportError::MissingNativePool), "{error}");
    assert!(
        record(&out, "no-pool", "no-pool").await.is_none(),
        "never started"
    );

    // A reserved segment below the authorized root.
    let out = output();
    let error = export(
        &uri,
        request("reserved", &["id"], None),
        ExportSpec::new(
            format!("{AUTHORIZED}_control/"),
            PartitioningSpecV3::single(),
        ),
        ExportOptions::default(),
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(&error, ExportError::Plan(m) if m.contains("reserved")),
        "{error}"
    );
    assert!(out.0.list("").await.unwrap().is_empty(), "nothing written");
}

#[tokio::test]
async fn permanent_http_errors_are_not_retried_at_a_new_fence() {
    use axon_native_executor::{app, Config, OutputConfig};
    let (_dir, uri) = generated(200);
    let (store, authorized) = output();
    let prefix = {
        let path = uri.trim_end_matches('/');
        format!("{}/", &path[..path.rfind('/').unwrap()])
    };
    let mut config = Config::new(
        SECRET.into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        prefix,
    );
    config.output = Some(OutputConfig {
        root: authorized.clone(),
        store: store.clone(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let wrong = Arc::new(LeafClient::new(vec![url], "wrong-secret".into(), 1).unwrap());
    let options = ExportOptions {
        executor: Executor::Http {
            leaf_pool: wrong,
            native_pool: None,
        },
        max_concurrency: 1,
        ..ExportOptions::default()
    };
    let out = (store.clone(), authorized);
    let req = request("auth", &["id"], None);
    let first = axon_scan_coordinator::plan_scan(&uri, req.clone())
        .await
        .unwrap()
        .tasks[0]
        .task
        .task_id()
        .to_string();
    let error = export(
        &uri,
        req,
        spec("auth", PartitioningSpecV3::single()),
        options,
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(
            &error,
            ExportError::Http(axon_leaf_client::ClientError::Http { status: 401, .. })
        ),
        "{error}"
    );
    let root = OutputRootV3::parse(&format!("{AUTHORIZED}auth/")).unwrap();
    let key = root
        .task_fence("auth", "export", &first)
        .unwrap()
        .object_key;
    let fence = store.get(&key, 1 << 20).await.unwrap().unwrap();
    let fence = axon_scan_task::v3::TaskFenceRecordV3::from_json(
        std::str::from_utf8(&fence.bytes).unwrap(),
    )
    .unwrap();
    assert_eq!(fence.fence, 1, "one attempt: a 401 is not retried");
    assert!(matches!(
        execution_state(&out, "auth", "auth").await,
        ExecutionStateV3::Cancelled { .. }
    ));
}

/// A coordinator over `out` for tests that drive the commit protocol directly.
fn coordinator<'a>(
    out: &'a (Arc<dyn CommitStore>, OutputRootV3),
    root: &str,
    clock: &'a dyn axon_object_commit::Clock,
    inspector: &'a dyn axon_object_commit::PartInspector,
) -> axon_object_commit::Coordinator<'a, dyn CommitStore> {
    axon_object_commit::Coordinator::new(
        out.0.as_ref(),
        OutputRootV3::parse(root).unwrap(),
        clock,
        inspector,
        axon_object_commit::CoordinatorOptions::new("test-coordinator"),
    )
}

#[tokio::test]
async fn a_second_caller_never_cancels_another_execution() {
    let (_dir, uri) = generated(200);
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = axon_scan_leaf::export::ParquetPartInspector;
    // Another caller's live execution under the same id (its own deadline, so another start).
    let out = output();
    coordinator(&out, &format!("{AUTHORIZED}owner/"), &clock, &inspector)
        .start_execution("owned", &"d".repeat(64), u64::MAX / 2)
        .await
        .unwrap();
    let error = export(
        &uri,
        request("owned", &["id"], None),
        spec("owner", PartitioningSpecV3::single()),
        ExportOptions::default(),
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(&error, ExportError::Conflict(_)), "{error}");
    assert_eq!(
        execution_state(&out, "owner", "owned").await,
        ExecutionStateV3::Running,
        "the other caller's execution is untouched"
    );

    // A published execution stays published when a second run reuses its id.
    let out = output();
    let first = export(
        &uri,
        request("twice", &["id"], None),
        spec("twice", PartitioningSpecV3::single()),
        ExportOptions::default(),
        &out,
    )
    .await
    .unwrap();
    let error = export(
        &uri,
        request("twice", &["id"], None),
        spec("twice", PartitioningSpecV3::single()),
        ExportOptions::default(),
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(&error, ExportError::Conflict(_)), "{error}");
    match execution_state(&out, "twice", "twice").await {
        ExecutionStateV3::Published { seal, .. } => assert_eq!(seal, first.sealed.seal),
        other => panic!("{other:?}"),
    }
    read_export(out.0.as_ref(), &first.sealed, &out.1, |_| Ok(()))
        .await
        .unwrap();
}

#[tokio::test]
async fn totals_are_read_before_publication_and_nothing_follows_it() {
    use axon_object_commit::{Fault, FaultRule, FaultyStore, MemoryCommitStore, Op};
    let (_dir, uri) = generated(200);
    let authorized = OutputRootV3::parse(AUTHORIZED).unwrap();
    let new_store = || {
        Arc::new(FaultyStore::new(MemoryCommitStore::new(Arc::new(
            axon_object_commit::ManualClock::new(1),
        ))))
    };
    let req = || {
        let mut r = request("order", &["id"], None);
        r.target_task_bytes = u64::MAX;
        r
    };
    let store = new_store();
    run_export(
        &uri,
        req(),
        spec("order", PartitioningSpecV3::single()),
        ExportOptions::default(),
        table_store(&uri),
        store.clone(),
        authorized.clone(),
    )
    .await
    .unwrap();
    let log = store.log();
    let publish = log
        .iter()
        .rposition(|op| op.op == Op::PutIfMatch && op.key.ends_with("_execution.json"))
        .expect("the publication CAS");
    let seal_get = |op: &axon_object_commit::faults::OpRecord| {
        op.op == Op::Get && op.key.ends_with("_seal.json")
    };
    // The adapter's totals read is the first read of the seal after it was created; the
    // protocol's own publish reads it again later (its verification), which is not the target.
    let created = log
        .iter()
        .position(|op| op.op == Op::PutIfAbsent && op.key.ends_with("_seal.json"))
        .expect("the seal is created");
    let totals_read = created
        + 1
        + log[created + 1..]
            .iter()
            .position(seal_get)
            .expect("the totals read");
    assert!(
        totals_read < publish,
        "the seal is read for totals before publication"
    );
    assert!(
        log[totals_read + 1..publish].iter().any(seal_get),
        "the protocol's publish reads the seal itself, after the totals read"
    );
    assert!(
        log[publish + 1..]
            .iter()
            .all(|op| !op.key.ends_with("_seal.json")),
        "nothing reads the seal after publication"
    );

    // A failed totals read (exactly the adapter's: every seal read before it passes) happens
    // before publication: the execution is cancelled and nothing is published.
    let before = log[..totals_read].iter().filter(|op| seal_get(op)).count();
    let store = new_store();
    store.add_rule(
        FaultRule::new(Op::Get, "_seal.json", Fault::FailBefore)
            .skip(before as u32)
            .times(1),
    );
    let out: (Arc<dyn CommitStore>, OutputRootV3) = (store.clone(), authorized.clone());
    let error = run_export(
        &uri,
        req(),
        spec("order", PartitioningSpecV3::single()),
        ExportOptions::default(),
        table_store(&uri),
        store.clone(),
        authorized,
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(&error, ExportError::Commit(m) if m.contains("reading the sealed totals")),
        "{error}"
    );
    assert!(matches!(
        execution_state(&out, "order", "order").await,
        ExecutionStateV3::Cancelled { .. }
    ));
}

#[tokio::test]
async fn accept_and_readback_refuse_partition_values_that_cannot_rebuild_their_column() {
    use arrow_array::Int8Array;
    use arrow_schema::{DataType, Field, Schema};
    use axon_object_commit::{AttemptWriter, PartInspector, WriterOptions};
    use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits};
    use axon_scan_task::v3::{
        CompletionReceiptRefV3, OutputKindV3, PlannedTaskV3, SinkLimitsV3, SinkSpecV3, StagePlanV3,
        TaskIdentityV3, CONTRACT_VERSION_V3,
    };
    // A real part of an Int8 column partition `p` = 1 ...
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("p", DataType::Int8, true),
    ]));
    let partitioning = columns(&["p"]);
    let fingerprint =
        axon_scan_leaf::export::schema_fingerprint(schema.fields(), &["p".into()]).unwrap();
    let limits = EncoderLimits {
        task_limit: 64 << 20,
        budget: 32 << 20,
        part_target: 1 << 20,
        max_part_bytes: 2 << 20,
        max_open_partitions: 4,
        max_parts: 16,
        max_bytes: 1 << 30,
    };
    let mut encoder = Encoder::new(&schema, &partitioning, &fingerprint, limits).unwrap();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int8Array::from(vec![1, 1, 1])),
        ],
    )
    .unwrap();
    let mut routed = encoder.route(&batch, 0).unwrap();
    while let Some((p, piece)) = routed.next(&mut encoder, 0).unwrap() {
        assert!(encoder.make_room(p, &piece, 0).unwrap().is_none());
        assert!(encoder.write(p, &piece, 0).unwrap().is_none());
    }
    let part = encoder.close_next(0).unwrap().unwrap();
    assert_eq!(part.partition_values, Some(vec![ScalarV1::Int64(1)]));

    // ... committed with a value that passes arity and standalone scalar checks but cannot
    // rebuild an Int8 column.
    let commit = |case: &'static str, inspector: &'static dyn PartInspector| {
        let part = part.clone();
        let fingerprint = fingerprint.clone();
        let partitioning = partitioning.clone();
        async move {
            let out = output();
            let root = format!("{AUTHORIZED}{case}/");
            let clock = axon_object_commit::clock::SystemClock;
            let c = coordinator(&out, &root, &clock, inspector);
            let digest = "e".repeat(64);
            let sink = SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: root.clone(),
                partitioning: partitioning.clone(),
                schema_fingerprint: fingerprint.clone(),
                part_target_bytes: 1 << 20,
                limits: SinkLimitsV3 {
                    max_parts: 16,
                    max_open_partitions: 4,
                    max_bytes: 1 << 30,
                },
            };
            c.start_execution(case, &digest, u64::MAX / 2)
                .await
                .unwrap();
            c.register_stage(&StagePlanV3 {
                contract_version: CONTRACT_VERSION_V3,
                execution_id: case.into(),
                plan_digest: digest.clone(),
                stage_id: "export".into(),
                output_root: root,
                output: OutputKindV3::ParquetExport,
                schema_fingerprint: fingerprint,
                partitioning,
                limits: sink.limits.clone(),
                tasks: vec![PlannedTaskV3 {
                    task_id: "t".into(),
                    output_partition: None,
                }],
            })
            .await
            .unwrap();
            let grant = c.begin_attempt(case, "export", "t").await.unwrap();
            let identity: TaskIdentityV3 = grant.identity("inv-1");
            let mut writer = AttemptWriter::for_sink(
                out.0.as_ref(),
                identity.clone(),
                &sink,
                &out.1,
                WriterOptions::default(),
            )
            .unwrap();
            writer
                .write_part(0, Some(vec![ScalarV1::Int64(300)]), part.rows, part.bytes)
                .await
                .unwrap();
            let receipt: CompletionReceiptRefV3 = writer.finish().await.unwrap();
            let accepted = c.accept(&identity, &receipt).await;
            (out, accepted.map(|_| ()).map_err(|e| e.to_string()), digest)
        }
    };
    // Through acceptance: the Parquet inspector refuses it before a winner is frozen.
    static PARQUET: axon_scan_leaf::export::ParquetPartInspector =
        axon_scan_leaf::export::ParquetPartInspector;
    let (_, accepted, _) = commit("through-accept", &PARQUET).await;
    let error = accepted.unwrap_err();
    assert!(error.contains("does not fit"), "{error}");

    // Through readback: accepted by an inspector that only checks fingerprints, then refused by
    // read_export even with a visitor that never decodes.
    struct FingerprintOnly;
    impl PartInspector for FingerprintOnly {
        fn schema_fingerprint(
            &self,
            codec: axon_scan_task::v3::PartCodecV3,
            bytes: &[u8],
        ) -> Result<String, String> {
            PARQUET.schema_fingerprint(codec, bytes)
        }
    }
    static LENIENT: FingerprintOnly = FingerprintOnly;
    let (out, accepted, digest) = commit("through-readback", &LENIENT).await;
    accepted.unwrap();
    let clock = axon_object_commit::clock::SystemClock;
    let c = coordinator(
        &out,
        &format!("{AUTHORIZED}through-readback/"),
        &clock,
        &LENIENT,
    );
    let seal = c.seal_stage("through-readback", "export").await.unwrap();
    c.publish("through-readback", "export", &seal)
        .await
        .unwrap();
    let sealed = SealedExport {
        execution_id: "through-readback".into(),
        plan_digest: digest,
        stage_id: "export".into(),
        output_root: format!("{AUTHORIZED}through-readback/"),
        schema_fingerprint: fingerprint.clone(),
        seal,
    };
    let error = read_export(out.0.as_ref(), &sealed, &out.1, |_| Ok(()))
        .await
        .unwrap_err();
    assert!(error.contains("does not fit"), "{error}");
}

#[tokio::test]
async fn invalid_partitioning_fails_whatever_the_input() {
    use delta_kernel::expressions::{Expression, Scalar};
    let populated = fixture("basic_partitioned");
    let (_dir, empty) = empty_table();
    let pruned_predicate = || {
        Predicate::gt(
            Expression::column(["number"]),
            Expression::Literal(Scalar::Long(1_000_000)),
        )
    };
    let pruned_plan = axon_scan_coordinator::plan_scan(
        &populated,
        request(
            "pruned-check",
            &["number", "a_float"],
            Some(pruned_predicate()),
        ),
    )
    .await
    .unwrap();
    assert!(pruned_plan.tasks.is_empty(), "every file is pruned");
    for (input, uri, projection, float, predicate) in [
        (
            "populated",
            &populated,
            ["number", "a_float"],
            "a_float",
            None,
        ),
        ("empty", &empty, ["id", "f"], "f", None),
        (
            "pruned",
            &populated,
            ["number", "a_float"],
            "a_float",
            Some(pruned_predicate()),
        ),
    ] {
        for (case, partitioning) in [
            ("float", columns(&[float])),
            ("unprojected", hash("not_projected", 4)),
        ] {
            let out = output();
            let name = format!("invalid-{input}-{case}");
            let error = export(
                uri,
                request(&name, &projection, predicate.clone()),
                spec(&name, partitioning),
                ExportOptions::default(),
                &out,
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("{name}: an invalid spec must fail"));
            assert!(matches!(&error, ExportError::Plan(_)), "{name}: {error}");
            assert!(
                out.0.list("").await.unwrap().is_empty(),
                "{name}: nothing written"
            );
        }
    }
}

#[tokio::test]
async fn structured_503s_are_not_retried_at_a_new_fence() {
    use axon_native_executor::{app, Config};
    let (_dir, uri) = generated(200);
    let (store, authorized) = output();
    let prefix = {
        let path = uri.trim_end_matches('/');
        format!("{}/", &path[..path.rfind('/').unwrap()])
    };
    let mut config = Config::new(
        SECRET.into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        prefix,
    );
    config.output_error = Some("invalid OUTPUT_URI_PREFIX".into());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let pool = Arc::new(LeafClient::new(vec![url], SECRET.into(), 1).unwrap());
    let options = ExportOptions {
        executor: Executor::Http {
            leaf_pool: pool,
            native_pool: None,
        },
        max_concurrency: 1,
        ..ExportOptions::default()
    };
    let out = (store.clone(), authorized);
    let req = request("misconfigured", &["id"], None);
    let first = axon_scan_coordinator::plan_scan(&uri, req.clone())
        .await
        .unwrap()
        .tasks[0]
        .task
        .task_id()
        .to_string();
    let error = export(
        &uri,
        req,
        spec("misconfigured", PartitioningSpecV3::single()),
        options,
        &out,
    )
    .await
    .err()
    .unwrap();
    // An unusable output fails the executor closed (its STOP record cannot be read): a
    // structured `503 stop_unknown`, which no new fence changes either.
    assert!(
        matches!(&error, ExportError::Http(axon_leaf_client::ClientError::Http { status: 503, code }) if code == "stop_unknown"),
        "{error}"
    );
    let root = OutputRootV3::parse(&format!("{AUTHORIZED}misconfigured/")).unwrap();
    let key = root
        .task_fence("misconfigured", "export", &first)
        .unwrap()
        .object_key;
    let fence = store.get(&key, 1 << 20).await.unwrap().unwrap();
    let fence = axon_scan_task::v3::TaskFenceRecordV3::from_json(
        std::str::from_utf8(&fence.bytes).unwrap(),
    )
    .unwrap();
    assert_eq!(fence.fence, 1, "a configuration 503 is not retried");
}

/// Holds the seal's creation until released, so another caller can act while the first run's
/// execution is live.
struct GatedStore {
    inner: Arc<dyn CommitStore>,
    open: tokio::sync::watch::Sender<bool>,
}

impl CommitStore for GatedStore {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
        Box::pin(async move {
            if key.ends_with("_seal.json") {
                let mut open = self.open.subscribe();
                let _ = open.wait_for(|open| *open).await;
            }
            self.inner.put_if_absent(key, bytes).await
        })
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        max: u64,
    ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
        self.inner.get(key, max)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        self.inner.put_if_match(key, bytes, etag)
    }
    fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "gated".into()
    }
}

#[tokio::test]
async fn an_identical_concurrent_run_never_touches_the_live_execution() {
    let (_dir, uri) = generated(200);
    let (base, authorized) = output();
    let gate = Arc::new(GatedStore {
        inner: base,
        open: tokio::sync::watch::channel(false).0,
    });
    let out: (Arc<dyn CommitStore>, OutputRootV3) = (gate.clone(), authorized.clone());
    // The creator, and an observer with the same request, spec and options: both live at once
    // (the creator's seal is held at the gate until the observer is done).
    let creator = run_export(
        &uri,
        request("twin", &["id"], None),
        spec("twin", PartitioningSpecV3::single()),
        ExportOptions::default(),
        table_store(&uri),
        out.0.clone(),
        authorized.clone(),
    );
    let observe = async {
        let record = OutputRootV3::parse(&format!("{AUTHORIZED}twin/"))
            .unwrap()
            .execution_record("twin")
            .unwrap()
            .object_key;
        while out.0.get(&record, 1 << 20).await.unwrap().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let observer = export(
            &uri,
            request("twin", &["id"], None),
            spec("twin", PartitioningSpecV3::single()),
            ExportOptions::default(),
            &out,
        )
        .await
        .err()
        .unwrap();
        assert!(matches!(&observer, ExportError::Conflict(_)), "{observer}");
        assert_eq!(
            execution_state(&out, "twin", "twin").await,
            ExecutionStateV3::Running,
            "the observer's failure leaves the live execution untouched"
        );
        gate.open.send_replace(true);
    };
    let (creator, ()) = tokio::join!(creator, observe);
    let (sealed, _) = creator.unwrap();
    match execution_state(&out, "twin", "twin").await {
        ExecutionStateV3::Published { seal, .. } => assert_eq!(seal, sealed.seal),
        other => panic!("{other:?}"),
    }
    read_export(out.0.as_ref(), &sealed, &authorized, |_| Ok(()))
        .await
        .unwrap();
}

/// How the publication CAS of the execution record fails.
#[derive(Debug, Clone, Copy, PartialEq)]
enum PublishFault {
    /// Its first attempt is ambiguous and lands only after the protocol gave up and the caller
    /// read the record back (still `Running`).
    LandsLate,
    /// It fails cleanly; the record stays reachable.
    Fails,
    /// It fails cleanly, and from then on the record can be neither read nor written.
    Unreachable,
}

/// The outstanding publication (key, body, etag) and whether the protocol saw it fail.
type PublishState = (
    Option<(String, bytes::Bytes, axon_object_commit::ETag)>,
    bool,
);

struct PublishFaultStore {
    inner: Arc<dyn CommitStore>,
    fault: PublishFault,
    state: std::sync::Mutex<PublishState>,
}

fn store_failure(op: &'static str, key: &str) -> axon_object_commit::StoreError {
    axon_object_commit::StoreError::Failed {
        op,
        key: key.into(),
        message: "injected".into(),
    }
}

impl CommitStore for PublishFaultStore {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
        self.inner.put_if_absent(key, bytes)
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        max: u64,
    ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
        Box::pin(async move {
            let record = key.ends_with("_execution.json");
            let (late, failed) = {
                let mut state = self.state.lock().unwrap();
                let late = if record && state.1 && self.fault == PublishFault::LandsLate {
                    state.0.take()
                } else {
                    None
                };
                (late, state.1)
            };
            if record && failed && self.fault == PublishFault::Unreachable {
                return Err(store_failure("get", key));
            }
            let current = self.inner.get(key, max).await;
            if let Some((key, bytes, etag)) = late {
                // The outstanding publication lands right after this read.
                let landed = self.inner.put_if_match(&key, bytes, &etag).await.unwrap();
                assert!(matches!(landed, axon_object_commit::PutIfMatch::Updated(_)));
            }
            current
        })
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        Box::pin(async move {
            if key.ends_with("_execution.json") {
                let publishing = std::str::from_utf8(&bytes)
                    .unwrap()
                    .contains("\"Published\"");
                let mut state = self.state.lock().unwrap();
                if state.1 && self.fault == PublishFault::Unreachable {
                    return Err(store_failure("put_if_match", key));
                }
                if publishing && !state.1 {
                    if self.fault == PublishFault::LandsLate && state.0.is_none() {
                        state.0 = Some((key.to_string(), bytes, etag.clone()));
                        return Err(axon_object_commit::StoreError::Ambiguous {
                            op: "put_if_match",
                            key: key.into(),
                            message: "injected timeout".into(),
                        });
                    }
                    state.1 = true;
                    return Err(store_failure("put_if_match", key));
                }
            }
            self.inner.put_if_match(key, bytes, etag).await
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "publish-faults".into()
    }
}

#[tokio::test]
async fn publication_settles_late_landings_failures_and_unknown_outcomes() {
    let (_dir, uri) = generated(200);
    for fault in [
        PublishFault::LandsLate,
        PublishFault::Fails,
        PublishFault::Unreachable,
    ] {
        let (base, authorized) = output();
        let store = Arc::new(PublishFaultStore {
            inner: base.clone(),
            fault,
            state: std::sync::Mutex::new((None, false)),
        });
        let result = run_export(
            &uri,
            request("settle", &["id"], None),
            spec("settle", PartitioningSpecV3::single()),
            ExportOptions::default(),
            table_store(&uri),
            store.clone(),
            authorized.clone(),
        )
        .await;
        let out = (base, authorized.clone());
        let state = execution_state(&out, "settle", "settle").await;
        match fault {
            // The creator's cancellation found this very seal published: the export succeeds
            // and reads back.
            PublishFault::LandsLate => {
                let (sealed, summary) = result.unwrap_or_else(|e| panic!("{fault:?}: {e}"));
                assert!(
                    matches!(&state, ExecutionStateV3::Published { seal, .. } if *seal == sealed.seal),
                    "{state:?}"
                );
                assert_eq!(summary.accepted, summary.tasks);
                read_export(out.0.as_ref(), &sealed, &authorized, |_| Ok(()))
                    .await
                    .unwrap();
            }
            // The creator cancelled: definitively not published.
            PublishFault::Fails => {
                let error = result.err().unwrap();
                assert!(matches!(&error, ExportError::Commit(_)), "{error}");
                assert!(
                    matches!(state, ExecutionStateV3::Cancelled { .. }),
                    "{state:?}"
                );
            }
            // Neither terminal state could be established.
            PublishFault::Unreachable => {
                let error = result.err().unwrap();
                assert!(matches!(&error, ExportError::OutcomeUnknown(_)), "{error}");
                assert_eq!(state, ExecutionStateV3::Running);
            }
        }
    }
}

#[tokio::test]
async fn deadlines_are_bounded_instants() {
    let (_dir, uri) = generated(200);
    for deadline_ms in [
        0,
        u64::MAX,
        axon_dist_harness::export::MAX_EXPORT_DEADLINE_MS + 1,
    ] {
        let out = output();
        let error = export(
            &uri,
            request("deadline", &["id"], None),
            spec("deadline", PartitioningSpecV3::single()),
            ExportOptions {
                deadline_ms,
                ..ExportOptions::default()
            },
            &out,
        )
        .await
        .err()
        .unwrap();
        assert!(matches!(&error, ExportError::Execution(_)), "{error}");
        assert!(out.0.list("").await.unwrap().is_empty(), "nothing started");
    }
}

/// While the creator's publication CAS is in flight, another coordinator cancels the execution
/// (fully, fenced) and the CAS fails; right after the creator's first read of the record (which
/// sees `Cancelled`), storage becomes unavailable.
struct RacingCancelStore {
    inner: Arc<dyn CommitStore>,
    root: OutputRootV3,
    /// 0: before the publication; 1: cancelled and the CAS failed; 2: the record was read once
    /// since, and storage is unavailable.
    phase: std::sync::atomic::AtomicU8,
}

impl RacingCancelStore {
    fn unavailable(&self, op: &'static str, key: &str) -> Option<axon_object_commit::StoreError> {
        (self.phase.load(std::sync::atomic::Ordering::SeqCst) == 2).then(|| store_failure(op, key))
    }
}

impl CommitStore for RacingCancelStore {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
        Box::pin(async move {
            if let Some(e) = self.unavailable("put_if_absent", key) {
                return Err(e);
            }
            self.inner.put_if_absent(key, bytes).await
        })
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        max: u64,
    ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
        Box::pin(async move {
            if let Some(e) = self.unavailable("get", key) {
                return Err(e);
            }
            let read = self.inner.get(key, max).await;
            if key.ends_with("_execution.json") {
                // The first read of the record after the failed publication succeeds; then
                // storage goes away.
                let _ = self.phase.compare_exchange(
                    1,
                    2,
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                );
            }
            read
        })
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        Box::pin(async move {
            if let Some(e) = self.unavailable("put_if_match", key) {
                return Err(e);
            }
            let publishing = key.ends_with("_execution.json")
                && std::str::from_utf8(&bytes)
                    .unwrap()
                    .contains("\"Published\"");
            if publishing && self.phase.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                let clock = axon_object_commit::clock::SystemClock;
                let inspector = axon_scan_leaf::export::ParquetPartInspector;
                let racer = axon_object_commit::Coordinator::new(
                    self.inner.as_ref(),
                    self.root.clone(),
                    &clock,
                    &inspector,
                    axon_object_commit::CoordinatorOptions::new("racer"),
                );
                racer
                    .cancel("racing", "a racing cancellation")
                    .await
                    .unwrap();
                self.phase.store(1, std::sync::atomic::Ordering::SeqCst);
                return Err(store_failure("put_if_match", key));
            }
            self.inner.put_if_match(key, bytes, etag).await
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "racing-cancel".into()
    }
}

#[tokio::test]
async fn a_terminal_record_settles_a_failed_publication_without_cancelling() {
    let (_dir, uri) = generated(200);
    let (base, authorized) = output();
    let store = Arc::new(RacingCancelStore {
        inner: base.clone(),
        root: OutputRootV3::parse(&format!("{AUTHORIZED}racing/")).unwrap(),
        phase: std::sync::atomic::AtomicU8::new(0),
    });
    let error = run_export(
        &uri,
        request("racing", &["id"], None),
        spec("racing", PartitioningSpecV3::single()),
        ExportOptions::default(),
        table_store(&uri),
        store.clone(),
        authorized.clone(),
    )
    .await
    .err()
    .unwrap();
    // The first successful read showed a terminal state other than this seal published: a
    // definitive failure, not an unknown outcome, though storage failed right after it (a
    // cancellation attempt would have hit that failure).
    assert!(matches!(&error, ExportError::Commit(_)), "{error}");
    assert_eq!(store.phase.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert!(matches!(
        execution_state(&(base, authorized), "racing", "racing").await,
        ExecutionStateV3::Cancelled { .. }
    ));
}

/// Another coordinator cancels the execution while the creator reads its sealed totals (after
/// the seal is created, before publication); right after the creator's publish reads the record
/// (`Cancelled`), storage becomes unavailable.
struct CancelAfterTotalsStore {
    inner: Arc<dyn CommitStore>,
    root: OutputRootV3,
    sealed: std::sync::atomic::AtomicBool,
    /// 0: before the totals read; 1: cancelled; 2: the record was read once since, and storage
    /// is unavailable.
    phase: std::sync::atomic::AtomicU8,
}

impl CancelAfterTotalsStore {
    fn unavailable(&self, op: &'static str, key: &str) -> Option<axon_object_commit::StoreError> {
        (self.phase.load(std::sync::atomic::Ordering::SeqCst) == 2).then(|| store_failure(op, key))
    }
}

impl CommitStore for CancelAfterTotalsStore {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
        Box::pin(async move {
            if let Some(e) = self.unavailable("put_if_absent", key) {
                return Err(e);
            }
            let created = self.inner.put_if_absent(key, bytes).await;
            if key.ends_with("_seal.json") {
                self.sealed.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            created
        })
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        max: u64,
    ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
        Box::pin(async move {
            use std::sync::atomic::Ordering::SeqCst;
            if let Some(e) = self.unavailable("get", key) {
                return Err(e);
            }
            if key.ends_with("_seal.json")
                && self.sealed.load(SeqCst)
                && self.phase.load(SeqCst) == 0
            {
                // The creator's totals read: a racing cancellation wins meanwhile.
                let clock = axon_object_commit::clock::SystemClock;
                let inspector = axon_scan_leaf::export::ParquetPartInspector;
                axon_object_commit::Coordinator::new(
                    self.inner.as_ref(),
                    self.root.clone(),
                    &clock,
                    &inspector,
                    axon_object_commit::CoordinatorOptions::new("racer"),
                )
                .cancel("late", "a racing cancellation")
                .await
                .unwrap();
                self.phase.store(1, SeqCst);
            }
            let read = self.inner.get(key, max).await;
            if key.ends_with("_execution.json") {
                let _ = self.phase.compare_exchange(1, 2, SeqCst, SeqCst);
            }
            read
        })
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        Box::pin(async move {
            if let Some(e) = self.unavailable("put_if_match", key) {
                return Err(e);
            }
            self.inner.put_if_match(key, bytes, etag).await
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "cancel-after-totals".into()
    }
}

#[tokio::test]
async fn a_terminal_answer_from_publish_settles_it_without_rereading() {
    let (_dir, uri) = generated(200);
    let (base, authorized) = output();
    let store = Arc::new(CancelAfterTotalsStore {
        inner: base.clone(),
        root: OutputRootV3::parse(&format!("{AUTHORIZED}late/")).unwrap(),
        sealed: std::sync::atomic::AtomicBool::new(false),
        phase: std::sync::atomic::AtomicU8::new(0),
    });
    let error = run_export(
        &uri,
        request("late", &["id"], None),
        spec("late", PartitioningSpecV3::single()),
        ExportOptions::default(),
        table_store(&uri),
        store.clone(),
        authorized.clone(),
    )
    .await
    .err()
    .unwrap();
    // The protocol's publish answered `ExecutionTerminal(Cancelled)`: a definitive failure,
    // settled from that answer, though storage failed right after it (a re-read or a
    // cancellation would have hit that failure and reported an unknown outcome).
    assert!(
        matches!(&error, ExportError::Commit(m) if m.contains("publishing refused")),
        "{error}"
    );
    assert_eq!(store.phase.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert!(matches!(
        execution_state(&(base, authorized), "late", "late").await,
        ExecutionStateV3::Cancelled { .. }
    ));
}

/// Every write of an execution record fails after its creation (a closure's CAS among them).
struct RecordWritesFail(Arc<dyn CommitStore>);

impl CommitStore for RecordWritesFail {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
        self.0.put_if_absent(key, bytes)
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        max: u64,
    ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
        self.0.get(key, max)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        if key.ends_with("_execution.json") {
            return Box::pin(async move { Err(store_failure("put_if_match", key)) });
        }
        self.0.put_if_match(key, bytes, etag)
    }
    fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
        self.0.delete(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
        self.0.list(prefix)
    }
    fn backend(&self) -> String {
        "record-writes-fail".into()
    }
}

/// The state name of `execution_id`'s record under `<AUTHORIZED><case>/`.
async fn record_state(
    store: &Arc<dyn CommitStore>,
    case: &str,
    execution_id: &str,
) -> serde_json::Value {
    let root = OutputRootV3::parse(&format!("{AUTHORIZED}{case}/")).unwrap();
    let key = root.execution_record(execution_id).unwrap().object_key;
    let stored = store.get(&key, 1 << 20).await.unwrap().expect("a record");
    serde_json::from_slice(&stored.bytes).unwrap()
}

/// An interrupted run whose closure fails (and whose record still reads `Running`) never claims
/// `Cancelled`: it returns the closure failure.
#[tokio::test]
async fn an_interrupted_run_whose_closure_fails_never_claims_cancelled() {
    let (_dir, uri) = generated(200);
    let (base, authorized) = output();
    let store: Arc<dyn CommitStore> = Arc::new(RecordWritesFail(base.clone()));
    let control = axon_dist_harness::RunControl::new();
    control.cancel("ops stop");
    let error = export(
        &uri,
        request("closefail", &["id"], None),
        spec("closefail", PartitioningSpecV3::single()),
        ExportOptions {
            control,
            ..ExportOptions::default()
        },
        &(store, authorized.clone()),
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(&error, ExportError::CloseFailed(m) if m.contains("ops stop") && m.contains("Running")),
        "{error}"
    );
    let record = record_state(&base, "closefail", "closefail").await;
    assert_eq!(record["state"], "Running", "{record}");
    // With a working store the same interruption is a confirmed `Cancelled`.
    let out = output();
    let control = axon_dist_harness::RunControl::new();
    control.cancel("ops stop");
    let error = export(
        &uri,
        request("closeok", &["id"], None),
        spec("closeok", PartitioningSpecV3::single()),
        ExportOptions {
            control,
            ..ExportOptions::default()
        },
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(&error, ExportError::Cancelled(_)), "{error}");
    let record = record_state(&out.0, "closeok", "closeok").await;
    assert!(record["state"].get("Cancelled").is_some(), "{record}");
}

/// The publication gate runs immediately before the publication CAS; its refusal cancels the
/// execution through the adapter instead of publishing.
#[tokio::test]
async fn a_publication_gate_refusal_cancels_instead_of_publishing() {
    let (_dir, uri) = generated(200);
    let out = output();
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let seen = calls.clone();
    let control = axon_dist_harness::RunControl::new().with_publish_gate(Arc::new(move || {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Err("stopped: read at the gate".to_string()) })
    }));
    let error = export(
        &uri,
        request("gate", &["id"], None),
        spec("gate", PartitioningSpecV3::single()),
        ExportOptions {
            control,
            ..ExportOptions::default()
        },
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(&error, ExportError::Cancelled(r) if r.contains("read at the gate")),
        "{error}"
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    let record = record_state(&out.0, "gate", "gate").await;
    assert!(record["state"].get("Cancelled").is_some(), "{record}");
    // A gate that admits lets it publish.
    let out = output();
    let control = axon_dist_harness::RunControl::new()
        .with_publish_gate(Arc::new(|| Box::pin(async { Ok(()) })));
    export(
        &uri,
        request("open-gate", &["id"], None),
        spec("open-gate", PartitioningSpecV3::single()),
        ExportOptions {
            control,
            ..ExportOptions::default()
        },
        &out,
    )
    .await
    .unwrap();
}

/// The caller's absolute deadline is recorded unchanged (never recomputed from a relative one).
#[tokio::test]
async fn an_absolute_deadline_is_carried_unchanged() {
    let (_dir, uri) = generated(200);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let at = now + 120_000;
    let out = output();
    export(
        &uri,
        request("absolute", &["id"], None),
        spec("absolute", PartitioningSpecV3::single()),
        ExportOptions {
            deadline_at_ms: Some(at),
            deadline_ms: 1,
            ..ExportOptions::default()
        },
        &out,
    )
    .await
    .unwrap();
    let record = record_state(&out.0, "absolute", "absolute").await;
    assert_eq!(record["deadline_at_ms"].as_u64(), Some(at), "{record}");
    // Too far ahead is refused before anything starts.
    let out = output();
    let error = export(
        &uri,
        request("too-far", &["id"], None),
        spec("too-far", PartitioningSpecV3::single()),
        ExportOptions {
            deadline_at_ms: Some(now + axon_dist_harness::export::MAX_EXPORT_DEADLINE_MS + 60_000),
            ..ExportOptions::default()
        },
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(&error, ExportError::Execution(_)), "{error}");
    assert!(out.0.list("").await.unwrap().is_empty(), "nothing started");
}

/// Another closer wins the execution record first: on this run's first compare-and-swap of the
/// record (its closure), a racer expires the deadline or cancels, then the stale CAS goes on.
struct ClosureRace {
    inner: Arc<dyn CommitStore>,
    root: OutputRootV3,
    expire: bool,
    raced: std::sync::atomic::AtomicBool,
}

impl CommitStore for ClosureRace {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
        self.inner.put_if_absent(key, bytes)
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        max: u64,
    ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
        self.inner.get(key, max)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        Box::pin(async move {
            if key.ends_with("_execution.json")
                && !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                let clock = axon_object_commit::clock::SystemClock;
                let inspector = axon_scan_leaf::export::ParquetPartInspector;
                let racer = axon_object_commit::Coordinator::new(
                    self.inner.as_ref(),
                    self.root.clone(),
                    &clock,
                    &inspector,
                    axon_object_commit::CoordinatorOptions::new("racer"),
                );
                let id = self.root.url();
                let id = id
                    .trim_end_matches('/')
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .to_string();
                if self.expire {
                    racer.expire_deadline(&id).await.unwrap();
                } else {
                    racer
                        .cancel(&id, "stopped: fenced by the STOP")
                        .await
                        .unwrap();
                }
            }
            self.inner.put_if_match(key, bytes, etag).await
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "closure-race".into()
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// A cancelled run whose record the deadline closed first reports what the record says:
/// `DeadlineExceeded`, not the cancellation it attempted.
#[tokio::test]
async fn an_interrupt_reports_the_deadline_that_closed_the_record_first() {
    let (_dir, uri) = generated(200);
    let (base, authorized) = output();
    let store: Arc<dyn CommitStore> = Arc::new(ClosureRace {
        inner: base.clone(),
        root: OutputRootV3::parse(&format!("{AUTHORIZED}expired/")).unwrap(),
        expire: true,
        raced: Default::default(),
    });
    let control = axon_dist_harness::RunControl::new();
    control.cancel("client cancel");
    let at = now_ms().saturating_sub(10);
    let error = export(
        &uri,
        request("expired", &["id"], None),
        spec("expired", PartitioningSpecV3::single()),
        ExportOptions {
            control,
            deadline_at_ms: Some(at),
            ..ExportOptions::default()
        },
        &(store, authorized),
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(&error, ExportError::DeadlineExceeded { deadline_at_ms } if *deadline_at_ms == at),
        "{error}"
    );
    let record = record_state(&base, "expired", "expired").await;
    assert!(
        record["state"].get("DeadlineExceeded").is_some(),
        "{record}"
    );
}

/// A deadline interrupt whose record a concurrent cancellation (the STOP fence) closed first
/// stays `Cancelled`, with the record's reason.
#[tokio::test]
async fn an_interrupt_reports_the_cancellation_that_closed_the_record_first() {
    let (_dir, uri) = generated(200);
    for client_cancel in [false, true] {
        let (base, authorized) = output();
        let store: Arc<dyn CommitStore> = Arc::new(ClosureRace {
            inner: base.clone(),
            root: OutputRootV3::parse(&format!("{AUTHORIZED}fenced/")).unwrap(),
            expire: false,
            raced: Default::default(),
        });
        let control = axon_dist_harness::RunControl::new();
        let deadline_ms = if client_cancel {
            control.cancel("local cancellation");
            60_000
        } else {
            50
        };
        let error = export(
            &uri,
            request("fenced", &["id"], None),
            spec("fenced", PartitioningSpecV3::single()),
            ExportOptions {
                control,
                deadline_at_ms: Some(now_ms() + deadline_ms),
                ..ExportOptions::default()
            },
            &(store, authorized),
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(&error, ExportError::Cancelled(reason) if reason.contains("stopped: fenced by the STOP")),
            "{error}"
        );
        let record = record_state(&base, "fenced", "fenced").await;
        assert!(record["state"].get("Cancelled").is_some(), "{record}");
    }
}
