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
        {"name":"v","type":"string","nullable":true,"metadata":{}}]})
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
    let mut consumed = Vec::new();
    for partition in 0..4 {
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
        let mut cursor = input.parts();
        while let Some(part) = cursor.next().await.unwrap() {
            let bytes = input.read_part(&part, &inspector).await.unwrap();
            let (_, batches) = decode_part(bytes, None).unwrap();
            consumed.extend(batches);
        }
    }
    assert_eq!(
        qualify_support::rows(&consumed),
        qualify_support::rows(&got.batches)
    );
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
