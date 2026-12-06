//! Distributed inner equijoins (contract version 3: hash exchange through object storage, then
//! one native DataFusion hash join per partition) against DataFusion 56 SQL over the Delta
//! Kernel's own `Scan::execute` of both pinned snapshots: many-to-many keys, NULL keys on
//! either side, integer keys of different widths, string and multi-column keys, deletion
//! vectors on split row groups, column mapping, an empty side and an empty result, P = 1, 8 and
//! 64, faults in both stages, typed admission and limit failures that publish nothing, corrupt
//! exchange bytes, deterministic exchange retries, time travel (each side pinned to a
//! historical version), NULL and empty strings kept apart, and both stages over HTTP executors.
//! Rows are compared as typed values (the `arrow-row` encoding: values and null-ness), never as
//! display strings.
use std::future::IntoFuture;
use std::sync::Arc;

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{
    read_join, run_join, ExchangeFaults, Executor, JoinFaults, JoinInput, JoinOptions,
    JoinRunError, JoinSummary, JoinedPart, ReadJoinError, SealedJoin,
};
use axon_leaf_client::LeafClient;
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{JoinSpec, PlanError, ScanRequest};
use axon_scan_task::v3::{
    ExecutionRecordV3, ExecutionStateV3, HashJoinLimitsV3, JoinSideV3, OutputRootV3,
};
use axon_scan_task::{partition_of, LeafErrorKindV1, ScalarV1, TaskLimitsV2};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{
    actions::deletion_vector_writer::{KernelDeletionVector, StreamingDeletionVectorWriter},
    engine::arrow_data::ArrowEngineData,
    Snapshot,
};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use object_store::ObjectStore;
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::{json, Value};

const AUTHORIZED: &str = "s3://exchange/";
const SECRET: &str = "join-secret";

/// Every row as its typed `arrow-row` encoding (each value and its null-ness under `schema`'s
/// types; no display rendering, so NULL and "" differ), sorted: equal row multisets compare
/// equal.
fn typed_rows(schema: &Schema, batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    use datafusion::arrow::row::{RowConverter, SortField};
    let converter = RowConverter::new(
        schema
            .fields()
            .iter()
            .map(|f| SortField::new(f.data_type().clone()))
            .collect(),
    )
    .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let converted = converter.convert_columns(batch.columns()).unwrap();
        rows.extend(converted.iter().map(|row| row.as_ref().to_vec()));
    }
    rows.sort();
    rows
}

fn types(schema: &Schema) -> Vec<(String, DataType, bool)> {
    schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
        .collect()
}

/// The kernel's own scan of `uri` at `version` (the latest when `None`; deletion vectors
/// applied, column mapping resolved).
fn kernel_scan(uri: &str, version: Option<u64>) -> Vec<RecordBatch> {
    let url = delta_kernel::try_parse_uri(uri).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
    let mut builder = Snapshot::builder_for(uri);
    if let Some(version) = version {
        builder = builder.at_version(version);
    }
    let snapshot = builder.build(engine.as_ref()).unwrap();
    snapshot
        .scan_builder()
        .build()
        .unwrap()
        .execute(engine)
        .unwrap()
        .map(|d| RecordBatch::from(*ArrowEngineData::try_from_engine_data(d.unwrap()).unwrap()))
        .collect()
}

/// DataFusion 56 SQL over the kernel scans of `left` (table `l`) and `right` (table `r`).
async fn oracle(left: &str, right: &str, sql: &str) -> Vec<RecordBatch> {
    oracle_at((left, None), (right, None), sql).await
}

/// [`oracle`] over the snapshots at the given versions (the latest when `None`).
async fn oracle_at(
    left: (&str, Option<u64>),
    right: (&str, Option<u64>),
    sql: &str,
) -> Vec<RecordBatch> {
    let context = SessionContext::new();
    for (name, (uri, version)) in [("l", left), ("r", right)] {
        let batches = kernel_scan(uri, version);
        let schema = batches
            .first()
            .map(|b| b.schema())
            .expect("a non-empty table");
        context
            .register_table(
                name,
                Arc::new(MemTable::try_new(schema, vec![batches]).unwrap()),
            )
            .unwrap();
    }
    let frame = context.sql(sql).await.unwrap();
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let mut batches = frame.collect().await.unwrap();
    if batches.is_empty() {
        // An empty result still has its typed schema.
        batches.push(RecordBatch::new_empty(schema));
    }
    batches
}

/// The join result equals the oracle's: the same duplicate-preserving row multiset and the
/// same typed schema (names, types, nullability).
fn assert_identical(label: &str, got: &RecordBatch, expected: &[RecordBatch]) {
    let schema = expected
        .first()
        .map(|b| b.schema())
        .expect("the oracle returns a schema");
    assert_eq!(
        types(&got.schema()),
        types(&schema),
        "{label}: typed schema"
    );
    assert!(
        typed_rows(&schema, std::slice::from_ref(got)) == typed_rows(&schema, expected),
        "{label}: typed rows differ ({} rows, the oracle {})",
        got.num_rows(),
        expected.iter().map(RecordBatch::num_rows).sum::<usize>()
    );
}

/// A Delta table of one Parquet file per batch (row groups of `row_group` rows). When `deleted`
/// is set, the first file carries an absolute-path deletion vector over those rows.
fn write_table(
    batches: &[RecordBatch],
    delta_schema: Value,
    row_group: usize,
    deleted: Option<&[u64]>,
) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    let mut actions = vec![
        json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors"]}}),
        json!({"metaData":{"id":"v3-join-oracle","format":{"provider":"parquet","options":{}},"schemaString":delta_schema.to_string(),"partitionColumns":[],"configuration":{"delta.enableDeletionVectors":"true"}}}),
    ];
    for (i, batch) in batches.iter().enumerate() {
        let path = format!("part-{i:05}.parquet");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(dir.path().join(&path)).unwrap(),
            batch.schema(),
            Some(props),
        )
        .unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        let size = std::fs::metadata(dir.path().join(&path)).unwrap().len();
        let mut add = json!({"path":path,"partitionValues":{},"size":size,"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":batch.num_rows()}).to_string()});
        if let (0, Some(deleted)) = (i, deleted) {
            let mut bytes = Vec::new();
            let mut writer = StreamingDeletionVectorWriter::new(&mut bytes);
            let mut dv = KernelDeletionVector::new();
            dv.add_deleted_row_indexes(deleted.iter().copied());
            let desc = writer.write_deletion_vector(dv).unwrap();
            writer.finalize().unwrap();
            std::fs::write(dir.path().join("dv.bin"), bytes).unwrap();
            add["deletionVector"] = json!({"storageType":"p","pathOrInlineDv":format!("{uri}dv.bin"),"offset":desc.offset,"sizeInBytes":desc.size_in_bytes,"cardinality":desc.cardinality});
        }
        actions.push(json!({ "add": add }));
    }
    let log: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(
        dir.path().join("_delta_log/00000000000000000000.json"),
        log.join("\n") + "\n",
    )
    .unwrap();
    (dir, uri)
}

fn delta_schema(columns: &[(&str, &str)]) -> Value {
    json!({"type":"struct","fields": columns.iter().map(|(c, t)| json!({"name":c,"type":t,"nullable":true,"metadata":{}})).collect::<Vec<_>>()})
}

fn request(query_id: &str, projection: &[&str]) -> ScanRequest {
    ScanRequest {
        query_id: query_id.into(),
        snapshot_version: None,
        projection: projection.iter().map(|s| s.to_string()).collect(),
        predicate: None,
        aggregate: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 16 << 20,
            max_groups: 1,
            max_output_bytes: 256 << 20,
            deadline_ms: 120_000,
            max_distinct_values: 1,
        },
        output_partitions: None,
        // One task per row group.
        target_task_bytes: 1,
    }
}

fn table_store(uri: &str) -> Arc<dyn ObjectStore> {
    store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap()
}

fn input(uri: &str, request: ScanRequest) -> JoinInput {
    JoinInput {
        table_uri: uri.into(),
        request,
        store: table_store(uri),
    }
}

fn output() -> (Arc<dyn CommitStore>, OutputRootV3) {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    (store, OutputRootV3::parse(AUTHORIZED).unwrap())
}

fn fixture(table: &str) -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data")
        .join(table)
        .canonicalize()
        .unwrap();
    format!("file://{}/", dir.display())
}

/// The planned exchange task ids of each input (fault injection targets them).
async fn task_ids(
    left: &str,
    right: &str,
    requests: (ScanRequest, ScanRequest),
    spec: JoinSpec,
) -> (Vec<String>, Vec<String>) {
    use axon_scan_coordinator::{plan_join, ScanCoordinator};
    let coordinator = |uri: &str| {
        let engine = Arc::new(DefaultEngineBuilder::new(table_store(uri)).build());
        ScanCoordinator::new(uri, engine, table_store(uri))
    };
    let (lc, rc) = (coordinator(left), coordinator(right));
    let plan = plan_join((&lc, requests.0), (&rc, requests.1), spec)
        .await
        .unwrap();
    let ids = |side| {
        plan.stage(side)
            .tasks
            .iter()
            .map(|t| t.task_id().to_string())
            .collect()
    };
    (ids(JoinSideV3::Left), ids(JoinSideV3::Right))
}

struct Joined {
    sealed: SealedJoin,
    summary: JoinSummary,
    batch: RecordBatch,
    parts: Vec<JoinedPart>,
}

/// The coerced key scalars of `row` in `columns` (integers as `Int64`, strings as `Utf8`).
fn key(batch: &RecordBatch, columns: &[usize], row: usize) -> Vec<ScalarV1> {
    columns
        .iter()
        .map(|c| {
            let array = batch.column(*c);
            if array.is_null(row) {
                return ScalarV1::Null;
            }
            match array.data_type() {
                DataType::Int64 => ScalarV1::Int64(
                    array
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(row),
                ),
                DataType::Int32 => ScalarV1::Int64(i64::from(
                    array
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .value(row),
                )),
                DataType::Int16 => ScalarV1::Int64(i64::from(
                    array
                        .as_any()
                        .downcast_ref::<arrow_array::Int16Array>()
                        .unwrap()
                        .value(row),
                )),
                DataType::Int8 => ScalarV1::Int64(i64::from(
                    array
                        .as_any()
                        .downcast_ref::<arrow_array::Int8Array>()
                        .unwrap()
                        .value(row),
                )),
                DataType::Utf8 => ScalarV1::Utf8(
                    array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(row)
                        .into(),
                ),
                other => panic!("unexpected key type {other}"),
            }
        })
        .collect()
}

/// Runs a join on the **hash route** (these are its tests; the planner's route choice and the
/// broadcast route are tested in `broadcast_oracle.rs`) and reads it back, verified.
async fn join(
    left: JoinInput,
    right: JoinInput,
    mut spec: JoinSpec,
    options: JoinOptions,
    out: &(Arc<dyn CommitStore>, OutputRootV3),
) -> Result<Joined, JoinRunError> {
    spec.route = axon_scan_coordinator::JoinRoute::Hash;
    let (sealed, summary) =
        run_join(left, right, spec, options, out.0.clone(), out.1.clone()).await?;
    let (batch, parts, totals) = read_join(out.0.as_ref(), &sealed, &out.1)
        .await
        .expect("verified readback");
    let j = &summary.join_stage;
    assert_eq!(
        (totals.tasks, totals.parts, totals.rows, totals.bytes),
        (j.tasks, j.parts, j.rows, j.bytes),
        "readback totals are the join seal's"
    );
    // Exactly one accepted receipt per planned task of each stage.
    for stage in [&summary.left, &summary.right, j] {
        assert_eq!(stage.accepted, stage.tasks, "{stage:?}");
        // Results carry receipt references, never rows.
        assert!(stage.max_result_bytes < 2048, "{stage:?}");
    }
    assert_eq!(j.tasks, u64::from(sealed.num_partitions));
    // Every output part is its join's partition, and every row's left key hashes there.
    let key_columns: Vec<usize> = sealed
        .spec
        .output_key_columns()
        .iter()
        .map(|name| batch.schema().index_of(name).unwrap())
        .collect();
    for part in &parts {
        assert_eq!(part.task_id, summary.joins[part.partition as usize].task_id);
        for b in &part.batches {
            for row in 0..b.num_rows() {
                assert_eq!(
                    partition_of(&key(b, &key_columns, row), sealed.num_partitions),
                    part.partition
                );
            }
        }
    }
    Ok(Joined {
        sealed,
        summary,
        batch,
        parts,
    })
}

fn print_joins(label: &str, s: &JoinSummary) {
    eprintln!(
        "{label}: build={:?} | left tasks={} attempts={} parts={} rows={} bytes={} | right \
         tasks={} attempts={} parts={} rows={} bytes={} | join partitions={} attempts={} \
         parts={} rows={} bytes={} max_pool_bytes={} wall_ms={}",
        s.build_side,
        s.left.tasks,
        s.left.attempts,
        s.left.parts,
        s.left.rows,
        s.left.bytes,
        s.right.tasks,
        s.right.attempts,
        s.right.parts,
        s.right.rows,
        s.right.bytes,
        s.join_stage.tasks,
        s.join_stage.attempts,
        s.join_stage.parts,
        s.join_stage.rows,
        s.join_stage.bytes,
        s.max_pool_bytes(),
        s.wall.as_millis()
    );
}

/// A failed run published nothing: its execution record (under the run's root) is cancelled.
async fn assert_not_published(
    out: &(Arc<dyn CommitStore>, OutputRootV3),
    root: &str,
    execution: &str,
) {
    let key = OutputRootV3::parse(root)
        .unwrap()
        .execution_record(execution)
        .unwrap()
        .object_key;
    let stored = out
        .0
        .get(&key, 1 << 20)
        .await
        .unwrap()
        .expect("the execution started");
    let record = ExecutionRecordV3::from_json(std::str::from_utf8(&stored.bytes).unwrap()).unwrap();
    assert!(
        matches!(record.state, ExecutionStateV3::Cancelled { .. }),
        "{:?}",
        record.state
    );
}

/// Nothing started: no execution record exists under `root`.
async fn assert_not_started(out: &(Arc<dyn CommitStore>, OutputRootV3), root: &str, id: &str) {
    let key = OutputRootV3::parse(root)
        .unwrap()
        .execution_record(id)
        .unwrap()
        .object_key;
    assert!(out.0.get(&key, 1 << 20).await.unwrap().is_none());
}

const LEFT_FILES: usize = 3;
const LEFT_ROWS: usize = 3000;
const RIGHT_FILES: usize = 2;
const RIGHT_ROWS: usize = 2500;

/// Left: `k bigint` (`id % 700`, NULL every 37th row), `a bigint` (`id`), row groups of 500
/// (split across tasks), a deletion vector on the first file. Right: `k int` (`(3 id) % 900`,
/// NULL every 41st row), `b string`. Keys repeat on both sides (many-to-many), the key types
/// differ in width (coerced to `bigint`), and NULL keys exist on both sides.
fn many_to_many_tables() -> ((tempfile::TempDir, String), (tempfile::TempDir, String)) {
    let left = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("a", DataType::Int64, true),
    ]));
    let batches: Vec<RecordBatch> = (0..LEFT_FILES)
        .map(|f| {
            let ids: Vec<i64> = (0..LEFT_ROWS).map(|r| (f * LEFT_ROWS + r) as i64).collect();
            let k: Vec<Option<i64>> = ids
                .iter()
                .map(|id| (id % 37 != 5).then_some(id % 700))
                .collect();
            RecordBatch::try_new(
                left.clone(),
                vec![
                    Arc::new(Int64Array::from(k)),
                    Arc::new(Int64Array::from(ids)),
                ],
            )
            .unwrap()
        })
        .collect();
    let deleted: Vec<u64> = (0..LEFT_ROWS as u64).filter(|r| r % 9 == 4).collect();
    let l = write_table(
        &batches,
        delta_schema(&[("k", "long"), ("a", "long")]),
        500,
        Some(&deleted),
    );
    let right = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let batches: Vec<RecordBatch> = (0..RIGHT_FILES)
        .map(|f| {
            let ids: Vec<i64> = (0..RIGHT_ROWS)
                .map(|r| (f * RIGHT_ROWS + r) as i64)
                .collect();
            let k: Vec<Option<i32>> = ids
                .iter()
                .map(|id| (id % 41 != 7).then_some(((id * 3) % 900) as i32))
                .collect();
            let b: Vec<String> = ids.iter().map(|id| format!("r{id}")).collect();
            RecordBatch::try_new(
                right.clone(),
                vec![
                    Arc::new(Int32Array::from(k)),
                    Arc::new(StringArray::from(b)),
                ],
            )
            .unwrap()
        })
        .collect();
    let r = write_table(
        &batches,
        delta_schema(&[("k", "integer"), ("b", "string")]),
        400,
        None,
    );
    (l, r)
}

const MANY_SQL: &str =
    "SELECT l.k AS lk, l.a AS la, r.k AS rk, r.b AS rb FROM l JOIN r ON l.k = r.k";

fn many_spec(root: &str, partitions: u32) -> JoinSpec {
    let mut spec = JoinSpec::new(format!("{AUTHORIZED}{root}/"), partitions, &["k"], &["k"]);
    spec.output_names = Some(vec!["lk".into(), "la".into(), "rk".into(), "rb".into()]);
    spec
}

#[tokio::test(flavor = "multi_thread")]
async fn many_to_many_null_and_coerced_keys_match_datafusion_at_p1_p8_p64() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let expected = oracle(&left, &right, MANY_SQL).await;
    let expected_rows: usize = expected.iter().map(RecordBatch::num_rows).sum();
    assert!(expected_rows > 40_000, "{expected_rows}");
    for p in [1u32, 8, 64] {
        let out = output();
        let got = join(
            input(&left, request(&format!("many-{p}"), &["k", "a"])),
            input(&right, request(&format!("many-{p}"), &["k", "b"])),
            many_spec(&format!("many-{p}"), p),
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        print_joins(&format!("many-to-many P={p}"), &got.summary);
        assert_identical(&format!("P={p}"), &got.batch, &expected);
        let s = &got.summary;
        // The smaller (right) side builds; deletion vectors and split row groups are applied.
        assert_eq!(s.build_side, Some(JoinSideV3::Right));
        assert_eq!(s.left.tasks, (LEFT_FILES * LEFT_ROWS / 500) as u64);
        assert_eq!(s.left.rows, (LEFT_FILES * LEFT_ROWS) as u64 - 333);
        assert_eq!(s.right.rows, (RIGHT_FILES * RIGHT_ROWS) as u64);
        assert_eq!(s.join_stage.rows, expected_rows as u64);
        assert_eq!(
            s.joins.iter().map(|j| j.metrics.output_rows).sum::<u64>(),
            expected_rows as u64
        );
        // Each join read only its own partition of both inputs.
        assert_eq!(
            s.joins.iter().map(|j| j.metrics.build_rows).sum::<u64>(),
            s.right.rows
        );
        assert_eq!(
            s.joins.iter().map(|j| j.metrics.probe_rows).sum::<u64>(),
            s.left.rows
        );
        assert!(s.max_pool_bytes() > 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn faults_in_both_stages_rerun_only_what_failed() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let expected = oracle(&left, &right, MANY_SQL).await;
    let out = output();
    let mut spec = many_spec("faults", 8);
    // Small output parts, so the killed join attempt leaves a part behind.
    spec.part_target_bytes = Some(16 << 10);
    let requests = || {
        (
            request("faults", &["k", "a"]),
            request("faults", &["k", "b"]),
        )
    };
    let (left_ids, right_ids) = task_ids(&left, &right, requests(), spec.clone()).await;
    let options = JoinOptions {
        faults: JoinFaults {
            left: ExchangeFaults {
                duplicate_invocation: [left_ids[0].clone()].into(),
                lose_first_answer: [left_ids[1].clone()].into(),
                duplicate_delivery: [left_ids[2].clone()].into(),
                ..ExchangeFaults::default()
            },
            right: ExchangeFaults {
                duplicate_invocation: [right_ids[1].clone()].into(),
                duplicate_delivery: [right_ids[0].clone()].into(),
                ..ExchangeFaults::default()
            },
            kill_join: [3].into(),
            lose_first_join_answer: [5].into(),
            duplicate_join_invocation: [1].into(),
            duplicate_join_delivery: [6].into(),
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let (left_request, right_request) = requests();
    let got = join(
        input(&left, left_request),
        input(&right, right_request),
        spec,
        options,
        &out,
    )
    .await
    .unwrap();
    print_joins("faults P=8", &got.summary);
    assert_identical("faults", &got.batch, &expected);
    let s = &got.summary;
    // The exchanges: one lost answer reran (fence 2), duplicates lost or were redelivered.
    assert_eq!(s.left.attempts, s.left.tasks + 1);
    assert_eq!((s.left.dropped, s.left.redelivered), (1, 1));
    assert_eq!(s.left.refused, 1, "the duplicate invocation's receipt lost");
    assert_eq!(s.right.attempts, s.right.tasks);
    assert_eq!((s.right.refused, s.right.redelivered), (1, 1));
    // Only partitions 3 (killed mid-run) and 5 (answer lost) reran, each at fence 2.
    for j in &s.joins {
        let rerun = j.partition == 3 || j.partition == 5;
        let fence = if rerun { 2 } else { 1 };
        assert_eq!(
            (j.attempts, j.fence),
            (fence, fence),
            "partition {}",
            j.partition
        );
    }
    assert_eq!((s.join_stage.failed, s.join_stage.dropped), (1, 1));
    assert_eq!(s.join_stage.attempts, 10);
    assert_eq!(s.join_stage.redelivered, 1);
    assert_eq!(
        s.join_stage.refused, 1,
        "the duplicate join invocation lost"
    );
    // The killed attempt's part is in the store under fence 1 but no receipt names it: the
    // published seal's winner for partition 3 is fence 2.
    let prefix = OutputRootV3::parse(&got.sealed.output_root)
        .unwrap()
        .object_prefix();
    let killed = out
        .0
        .list(&format!(
            "{prefix}{}/join/join-00003/",
            got.sealed.execution_id
        ))
        .await
        .unwrap();
    let fence1: Vec<_> = killed
        .iter()
        .filter(|o| o.key.contains("/00000000000000000001/"))
        .collect();
    assert!(
        fence1.iter().any(|o| o.key.ends_with(".parquet")),
        "the killed attempt left a part: {killed:?}"
    );
    assert!(fence1.iter().all(|o| !o.key.ends_with("_receipt.json")));
    assert!(got
        .parts
        .iter()
        .filter(|p| p.partition == 3)
        .all(|p| p.task_id == "join-00003"));
}

/// Left: `s string`, `g bigint`, `x bigint`; right: `s string`, `g int`, `y string`. Keys
/// `(s, g)` repeat, and each key column is NULL on some rows of each side.
fn multi_key_tables() -> ((tempfile::TempDir, String), (tempfile::TempDir, String)) {
    let left = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("g", DataType::Int64, true),
        Field::new("x", DataType::Int64, true),
    ]));
    let ids: Vec<i64> = (0..4000).collect();
    let l = RecordBatch::try_new(
        left,
        vec![
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|i| (i % 53 != 1).then(|| format!("key-{}", i % 40)))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                ids.iter()
                    .map(|i| (i % 47 != 2).then_some(i % 3))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(ids.clone())),
        ],
    )
    .unwrap();
    let right = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("g", DataType::Int32, true),
        Field::new("y", DataType::Utf8, true),
    ]));
    let ids: Vec<i64> = (0..1500).collect();
    let r = RecordBatch::try_new(
        right,
        vec![
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|i| (i % 31 != 3).then(|| format!("key-{}", (i * 7) % 60)))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                ids.iter()
                    .map(|i| (i % 29 != 4).then_some((i % 4) as i32))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter().map(|i| format!("y{i}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    (
        write_table(
            &[l],
            delta_schema(&[("s", "string"), ("g", "long"), ("x", "long")]),
            700,
            Some(&[3, 700, 701, 2222]),
        ),
        write_table(
            &[r],
            delta_schema(&[("s", "string"), ("g", "integer"), ("y", "string")]),
            300,
            None,
        ),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn string_and_multi_column_keys_match_datafusion() {
    let ((_l, left), (_r, right)) = multi_key_tables();
    let names = |n: &[&str]| Some(n.iter().map(|s| s.to_string()).collect::<Vec<_>>());
    // A single string key.
    let expected = oracle(
        &left,
        &right,
        "SELECT l.s AS ls, l.g AS lg, l.x AS lx, r.s AS rs, r.g AS rg, r.y AS ry FROM l JOIN r \
         ON l.s = r.s",
    )
    .await;
    assert!(expected.iter().map(RecordBatch::num_rows).sum::<usize>() > 10_000);
    let out = output();
    let mut spec = JoinSpec::new(format!("{AUTHORIZED}string/"), 8, &["s"], &["s"]);
    spec.output_names = names(&["ls", "lg", "lx", "rs", "rg", "ry"]);
    let got = join(
        input(&left, request("string", &["s", "g", "x"])),
        input(&right, request("string", &["s", "g", "y"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_joins("string key P=8", &got.summary);
    assert_identical("string key", &got.batch, &expected);
    // Two key columns of mixed types (string and integer of different widths), with the left
    // side explicitly the build side; NULL in either key column never matches.
    let expected = oracle(
        &left,
        &right,
        "SELECT l.x AS lx, l.g AS lg, l.s AS ls, r.y AS ry FROM l JOIN r ON l.s = r.s AND l.g \
         = r.g",
    )
    .await;
    let rows_expected: usize = expected.iter().map(RecordBatch::num_rows).sum();
    assert!(rows_expected > 2_000, "{rows_expected}");
    for p in [1u32, 8] {
        let out = output();
        let mut spec = JoinSpec::new(
            format!("{AUTHORIZED}multi-{p}/"),
            p,
            &["s", "g"],
            &["s", "g"],
        );
        spec.output_names = names(&["lx", "lg", "ls", "ry", "rs", "rg"]);
        spec.build_side = Some(JoinSideV3::Left);
        let got = join(
            input(&left, request(&format!("multi-{p}"), &["x", "g", "s"])),
            input(&right, request(&format!("multi-{p}"), &["y", "s", "g"])),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        print_joins(&format!("multi-column keys P={p}"), &got.summary);
        assert_eq!(got.summary.build_side, Some(JoinSideV3::Left));
        // Drop the right key columns the oracle query does not select.
        let batch = got.batch.project(&[0, 1, 2, 3]).unwrap();
        assert_identical(&format!("multi-column keys P={p}"), &batch, &expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn delta_fixtures_with_split_dv_row_groups_and_column_mapping_match_datafusion() {
    // Split row groups with a deletion vector on both sides (a self join), on an integer key
    // and on a string key whose values include 1000-byte strings.
    let multi = fixture("multi-rg-dv");
    for (key, p) in [("id", 4u32), ("value", 8)] {
        let expected = oracle(
            &multi,
            &multi,
            &format!(
                "SELECT l.id AS lid, l.value AS lv, r.id AS rid FROM l JOIN r ON l.{key} = r.{key}"
            ),
        )
        .await;
        let n: usize = expected.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(n, 105, "every live row matches itself");
        let out = output();
        let mut spec = JoinSpec::new(format!("{AUTHORIZED}multi-rg-{key}/"), p, &[key], &[key]);
        let mut names: Vec<String> = vec!["lid".into(), "lv".into(), "rid".into()];
        let mut right_projection = vec!["id"];
        if key == "value" {
            names.push("rv".into());
            right_projection.push("value");
        }
        spec.output_names = Some(names);
        let got = join(
            input(&multi, request(&format!("mrg-{key}"), &["id", "value"])),
            input(&multi, request(&format!("mrg-{key}"), &right_projection)),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        print_joins(&format!("multi-rg-dv {key} P={p}"), &got.summary);
        let batch = got.batch.project(&[0, 1, 2]).unwrap();
        assert_identical(&format!("multi-rg-dv on {key}"), &batch, &expected);
        assert!(got.summary.left.tasks > 2, "row groups split across tasks");
    }
    // Column mapping (name mode) with deletion vectors and a partition column, joined to a
    // column-mapped table (name mode) on integer keys of different widths and on a string key.
    let dv_cm = fixture("dv-with-columnmapping");
    let named = fixture("table-with-columnmapping-mode-name");
    let by_id = fixture("table-with-columnmapping-mode-id");
    for (label, left, right, lk, rk, lp, rp, sql) in [
        (
            "dv-cm-self-string",
            &dv_cm,
            &dv_cm,
            "col2",
            "col2",
            vec!["part", "col1", "col2"],
            vec!["col1", "col2"],
            "SELECT l.part AS lp, l.col1 AS l1, l.col2 AS l2, r.col1 AS r1, r.col2 AS r2 FROM l \
             JOIN r ON l.col2 = r.col2",
        ),
        (
            "name-id-int",
            &named,
            &by_id,
            "IntegerType",
            "IntegerType",
            vec!["IntegerType", "StringType", "LongType"],
            vec!["IntegerType", "ShortType", "DateType"],
            "SELECT l.\"IntegerType\" AS li, l.\"StringType\" AS ls, l.\"LongType\" AS ll, \
             r.\"IntegerType\" AS ri, r.\"ShortType\" AS rs, r.\"DateType\" AS rd FROM l JOIN r \
             ON l.\"IntegerType\" = r.\"IntegerType\"",
        ),
        (
            "name-id-short-long",
            &named,
            &by_id,
            "ShortType",
            "LongType",
            vec!["ShortType", "BooleanType"],
            vec!["LongType", "decimal"],
            "SELECT l.\"ShortType\" AS ls, l.\"BooleanType\" AS lb, r.\"LongType\" AS rl, \
             r.decimal AS rdec FROM l JOIN r ON l.\"ShortType\" = r.\"LongType\"",
        ),
    ] {
        let expected = oracle(left, right, sql).await;
        let n: usize = expected.iter().map(RecordBatch::num_rows).sum();
        let out = output();
        let names: Vec<String> = expected[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let mut spec = JoinSpec::new(format!("{AUTHORIZED}{label}/"), 4, &[lk], &[rk]);
        spec.output_names = Some(names);
        let got = join(
            input(left, request(label, &lp)),
            input(right, request(label, &rp)),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        print_joins(&format!("{label} rows={n}"), &got.summary);
        assert_identical(label, &got.batch, &expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_side_and_an_empty_result_publish_verified_results() {
    use delta_kernel::expressions::{Expression, Scalar};
    let ((_l, left), (_r, right)) = many_to_many_tables();
    // The right side's predicate prunes every file by its statistics: one known-empty exchange
    // task, completed by the coordinator with an empty receipt.
    let small = fixture("table-with-dv-small");
    let mut pruned = request("empty-pruned", &["value"]);
    pruned.predicate = Some(delta_kernel::Predicate::gt(
        Expression::column(["value"]),
        Expression::Literal(Scalar::Integer(1_000_000)),
    ));
    let out = output();
    let mut spec = JoinSpec::new(format!("{AUTHORIZED}empty-pruned/"), 4, &["k"], &["value"]);
    spec.output_names = Some(vec!["lk".into(), "la".into(), "rv".into()]);
    let got = join(
        input(&left, request("empty-pruned", &["k", "a"])),
        input(&small, pruned),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_joins("empty pruned side", &got.summary);
    assert_eq!(got.summary.right.tasks, 1, "one known-empty task");
    assert_eq!(got.summary.right.parts, 0);
    let expected = oracle(
        &left,
        &small,
        "SELECT l.k AS lk, l.a AS la, r.value AS rv FROM l JOIN r ON l.k = r.value WHERE \
         r.value > 1000000",
    )
    .await;
    assert_identical("empty pruned side", &got.batch, &expected);
    // The right side's predicate filters every row at the leaves (no file statistics): every
    // exchange task runs and writes no part.
    let mut filtered = request("empty-side", &["k", "b"]);
    filtered.predicate = Some(delta_kernel::Predicate::gt(
        Expression::column(["k"]),
        Expression::Literal(Scalar::Integer(1_000_000)),
    ));
    let out = output();
    let got = join(
        input(&left, request("empty-side", &["k", "a"])),
        input(&right, filtered),
        many_spec("empty-side", 4),
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_joins("empty side", &got.summary);
    assert_eq!((got.summary.right.parts, got.summary.right.rows), (0, 0));
    assert_eq!(got.batch.num_rows(), 0);
    let expected = oracle(
        &left,
        &right,
        "SELECT l.k AS lk, l.a AS la, r.k AS rk, r.b AS rb FROM l JOIN r ON l.k = r.k WHERE r.k \
         > 1000000",
    )
    .await;
    assert_identical("empty side", &got.batch, &expected);
    // Both sides non-empty but no key in common: an empty result.
    let mut left_only = request("empty-result", &["k", "a"]);
    left_only.predicate = Some(delta_kernel::Predicate::gt(
        Expression::column(["a"]),
        Expression::Literal(Scalar::Long(8_990)),
    ));
    let mut right_only = request("empty-result", &["k", "b"]);
    right_only.predicate = Some(delta_kernel::Predicate::lt(
        Expression::column(["k"]),
        Expression::Literal(Scalar::Integer(3)),
    ));
    let out = output();
    let got = join(
        input(&left, left_only),
        input(&right, right_only),
        many_spec("empty-result", 4),
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_joins("empty result", &got.summary);
    assert!(got.summary.left.rows > 0 && got.summary.right.rows > 0);
    let expected = oracle(
        &left,
        &right,
        "SELECT l.k AS lk, l.a AS la, r.k AS rk, r.b AS rb FROM l JOIN r ON l.k = r.k WHERE l.a \
         > 8990 AND r.k < 3",
    )
    .await;
    assert_eq!(expected.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    assert_identical("empty result", &got.batch, &expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn key_types_are_checked_before_anything_starts() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let named = fixture("table-with-columnmapping-mode-name");
    let out = output();
    // An integer key against a string key: typed mismatch, nothing started.
    let err = join(
        input(&left, request("mismatch", &["k", "a"])),
        input(&right, request("mismatch", &["k", "b"])),
        JoinSpec::new(format!("{AUTHORIZED}mismatch/"), 4, &["k"], &["b"]),
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(err, JoinRunError::Plan(PlanError::JoinKeyMismatch { .. })),
        "{err}"
    );
    assert_not_started(&out, &format!("{AUTHORIZED}mismatch/"), "mismatch").await;
    // Unsupported key types (float, double, decimal, boolean, date, timestamp, binary).
    for column in [
        "FloatType",
        "DoubleType",
        "decimal",
        "BooleanType",
        "DateType",
        "TimestampType",
        "BinaryType",
    ] {
        let err = join(
            input(&named, request("unsupported", &[column])),
            input(&named, request("unsupported", &[column])),
            JoinSpec::new(format!("{AUTHORIZED}unsupported/"), 4, &[column], &[column]),
            JoinOptions::default(),
            &out,
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(&err, JoinRunError::Plan(PlanError::UnsupportedJoinKey { column: c, .. }) if c == column),
            "{column}: {err}"
        );
    }
    // A key that is not projected, and a nested column (no exchange type).
    let err = join(
        input(&left, request("unprojected", &["a"])),
        input(&right, request("unprojected", &["k", "b"])),
        JoinSpec::new(format!("{AUTHORIZED}unprojected/"), 4, &["k"], &["k"]),
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(
            err,
            JoinRunError::Plan(PlanError::UnsupportedJoinKey { .. })
        ),
        "{err}"
    );
    let err = join(
        input(&named, request("nested", &["IntegerType", "nested_struct"])),
        input(&named, request("nested", &["IntegerType"])),
        JoinSpec::new(
            format!("{AUTHORIZED}nested/"),
            4,
            &["IntegerType"],
            &["IntegerType"],
        ),
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(&err, JoinRunError::Plan(PlanError::InvalidRequest(m)) if m.contains("cannot be exchanged")),
        "{err}"
    );
    // Duplicate output names (the same column on both sides, no aliases).
    let err = join(
        input(&left, request("dup", &["k", "a"])),
        input(&right, request("dup", &["k", "b"])),
        JoinSpec::new(format!("{AUTHORIZED}dup/"), 4, &["k"], &["k"]),
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(err, JoinRunError::Plan(_)), "{err}");
    assert_not_started(&out, &format!("{AUTHORIZED}dup/"), "dup").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_exchange_part_fails_closed_and_publishes_nothing() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let out = output();
    let err = join(
        input(&left, request("corrupt", &["k", "a"])),
        input(&right, request("corrupt", &["k", "b"])),
        many_spec("corrupt", 4),
        JoinOptions {
            faults: JoinFaults {
                corrupt_left_part: true,
                ..JoinFaults::default()
            },
            ..JoinOptions::default()
        },
        &out,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::Corrupt), "{err}");
    assert_not_published(&out, &format!("{AUTHORIZED}corrupt/"), "corrupt").await;
}

/// Keys concentrated on one value, so one partition holds most of the build side.
fn skewed_tables() -> ((tempfile::TempDir, String), (tempfile::TempDir, String)) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]));
    let make = |n: i64, hot: i64| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    (0..n)
                        .map(|i| if i % 10 < hot { 7 } else { i })
                        .collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    (0..n).map(|i| format!("{i:0>64}")).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let cols = [("k", "long"), ("v", "string")];
    (
        write_table(&[make(20_000, 0)], delta_schema(&cols), 5000, None),
        write_table(&[make(12_000, 9)], delta_schema(&cols), 3000, None),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn over_budget_build_sides_and_outputs_fail_typed_and_publish_nothing() {
    let ((_l, left), (_r, right)) = skewed_tables();
    let names = Some(vec!["lk".into(), "lv".into(), "rk".into(), "rv".into()]);
    let run = |label: &'static str, limits: HashJoinLimitsV3, build: Option<JoinSideV3>| {
        let (left, right, names) = (left.clone(), right.clone(), names.clone());
        async move {
            let out = output();
            let mut spec = JoinSpec::new(format!("{AUTHORIZED}{label}/"), 8, &["k"], &["k"]);
            spec.output_names = names;
            spec.join = Some(limits);
            spec.build_side = build;
            let result = join(
                input(&left, request(label, &["k", "v"])),
                input(&right, request(label, &["k", "v"])),
                spec,
                JoinOptions::default(),
                &out,
            )
            .await;
            (result, out)
        }
    };
    // Within budget: identical (the hot key is many-to-many: 1 left row x 10,800 right rows).
    let (ok, _) = run("in-budget", JoinSpec::default_join_limits(), None).await;
    let ok = ok.unwrap();
    let expected = oracle(
        &left,
        &right,
        "SELECT l.k AS lk, l.v AS lv, r.k AS rk, r.v AS rv FROM l JOIN r ON l.k = r.k",
    )
    .await;
    assert_identical("in budget", &ok.batch, &expected);
    print_joins("skewed in budget", &ok.summary);
    let build_bytes = ok.summary.right.bytes;
    let hot = ok
        .summary
        .joins
        .iter()
        .max_by_key(|j| j.metrics.build_bytes)
        .unwrap();
    eprintln!(
        "hot partition {} build_bytes={} pool_peak={} (build stage {build_bytes} bytes)",
        hot.partition, hot.metrics.build_bytes, hot.metrics.peak_pool_bytes
    );
    assert_eq!(ok.summary.build_side, Some(JoinSideV3::Right));
    let limits = JoinSpec::default_join_limits;
    // 1. A DataFusion memory pool below the hot build side: typed LimitExceeded from the pool
    //    (DataFusion's hash join does not spill), not an abort; nothing is published.
    let (err, out) = run(
        "pool",
        HashJoinLimitsV3 {
            max_pool_bytes: hot.metrics.peak_pool_bytes / 2,
            ..limits()
        },
        None,
    )
    .await;
    let err = err.err().unwrap();
    assert_eq!(
        err.task_kind(),
        Some(&LeafErrorKindV1::LimitExceeded),
        "{err}"
    );
    assert!(err.to_string().contains("memory pool"), "{err}");
    assert_not_published(&out, &format!("{AUTHORIZED}pool/"), "pool").await;
    // 2. The sealed build stage exceeds P x max_build_bytes: declined by the coordinator before
    //    any join starts.
    let (err, out) = run(
        "declined",
        HashJoinLimitsV3 {
            max_build_bytes: build_bytes / 16,
            ..limits()
        },
        None,
    )
    .await;
    let err = err.err().unwrap();
    assert_eq!(
        err.task_kind(),
        Some(&LeafErrorKindV1::LimitExceeded),
        "{err}"
    );
    assert!(err.to_string().contains("declined at admission"), "{err}");
    assert_not_published(&out, &format!("{AUTHORIZED}declined/"), "declined").await;
    // 3. Within P x max_build_bytes, but the hot partition alone is over: that join declines it
    //    from its manifests before reading a part.
    let (err, out) = run(
        "hot",
        HashJoinLimitsV3 {
            max_build_bytes: hot.metrics.build_bytes / 2,
            ..limits()
        },
        None,
    )
    .await;
    let err = err.err().unwrap();
    assert_eq!(
        err.task_kind(),
        Some(&LeafErrorKindV1::LimitExceeded),
        "{err}"
    );
    assert!(
        err.to_string().contains(&format!(
            "the build side of partition {} holds",
            hot.partition
        )),
        "{err}"
    );
    assert_not_published(&out, &format!("{AUTHORIZED}hot/"), "hot").await;
    // 4. A many-to-many blow-up over the output caps (rows, then bytes).
    for (label, limits) in [
        (
            "out-rows",
            HashJoinLimitsV3 {
                max_output_rows: 5_000,
                ..limits()
            },
        ),
        (
            "out-bytes",
            HashJoinLimitsV3 {
                max_output_bytes: 256 << 10,
                ..limits()
            },
        ),
    ] {
        let (err, out) = run(label, limits, None).await;
        let err = err.err().unwrap();
        assert_eq!(
            err.task_kind(),
            Some(&LeafErrorKindV1::LimitExceeded),
            "{err}"
        );
        assert!(err.to_string().contains("max_output"), "{err}");
        assert_not_published(&out, &format!("{AUTHORIZED}{label}/"), label).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retried_exchange_task_writes_byte_identical_parts() {
    use axon_scan_coordinator::{plan_join, ScanCoordinator};
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let coordinator = |uri: &str| {
        let engine = Arc::new(DefaultEngineBuilder::new(table_store(uri)).build());
        ScanCoordinator::new(uri, engine, table_store(uri))
    };
    let (lc, rc) = (coordinator(&left), coordinator(&right));
    let plan = plan_join(
        (&lc, request("retry", &["k", "a"])),
        (&rc, request("retry", &["k", "b"])),
        many_spec("retry", 8),
    )
    .await
    .unwrap();
    let out = output();
    let reader =
        |uri: &str| axon_scan_leaf::ObjectStoreRangeReader::new(table_store(uri), "file:///");
    let mut attempts = Vec::new();
    // The same task under two executors' options (no caps; a Worker-like store with two
    // upload copies and generous caps): the plan fixed its buffer, so the bytes are the same.
    let generous = axon_scan_leaf::ExportOptions {
        upload_copies: 2,
        max_task_bytes: Some(1 << 30),
        max_sink_bytes: Some(1 << 30),
    };
    for (fence, invocation, options) in [
        (1, "a", axon_scan_leaf::ExportOptions::default()),
        (2, "b", generous),
    ] {
        let envelope = plan
            .exchange_envelope(JoinSideV3::Left, 0, fence, invocation, u64::MAX / 2)
            .unwrap();
        let outcome = axon_scan_leaf::execute_scan_to_objects(
            &envelope,
            &reader(&left),
            out.0.as_ref(),
            &out.1,
            &axon_scan_leaf::EpochClock,
            options,
        )
        .await
        .unwrap();
        outcome.result.outcome.as_ref().unwrap();
        let prefix = OutputRootV3::parse(&plan.output_root)
            .unwrap()
            .attempt_prefix(&envelope.identity)
            .unwrap();
        let mut parts = Vec::new();
        let mut listed = out.0.list(&prefix).await.unwrap();
        listed.sort_by(|a, b| a.key.cmp(&b.key));
        for object in listed.iter().filter(|o| o.key.ends_with(".rows")) {
            let bytes = out
                .0
                .get(&object.key, 1 << 30)
                .await
                .unwrap()
                .unwrap()
                .bytes;
            parts.push((object.key[prefix.len()..].to_string(), bytes));
        }
        attempts.push(parts);
    }
    assert!(attempts[0].len() > 1, "{}", attempts[0].len());
    assert_eq!(
        attempts[0], attempts[1],
        "a retried exchange task rewrites identical parts"
    );
    // The plan fixed the task's buffer by placement (a Worker task at most 16 MiB).
    let task = &plan.stage(JoinSideV3::Left).tasks[0];
    assert_eq!(task.placement, axon_scan_coordinator::Placement::Leaf);
    assert_eq!(task.scan.limits.max_buffered_bytes, 16 << 20);
    // An executor whose share (or sink cap) is below the task's budget refuses it, typed, and
    // writes nothing, rather than shrinking it into other bytes.
    for (fence, options) in [
        (
            3,
            axon_scan_leaf::ExportOptions {
                max_task_bytes: Some(8 << 20),
                ..axon_scan_leaf::ExportOptions::default()
            },
        ),
        (
            4,
            axon_scan_leaf::ExportOptions {
                max_sink_bytes: Some(4 << 20),
                ..axon_scan_leaf::ExportOptions::default()
            },
        ),
    ] {
        let envelope = plan
            .exchange_envelope(JoinSideV3::Left, 0, fence, "c", u64::MAX / 2)
            .unwrap();
        let outcome = axon_scan_leaf::execute_scan_to_objects(
            &envelope,
            &reader(&left),
            out.0.as_ref(),
            &out.1,
            &axon_scan_leaf::EpochClock,
            options,
        )
        .await
        .unwrap();
        let error = outcome.result.outcome.unwrap_err();
        assert_eq!(
            error.kind,
            LeafErrorKindV1::LimitExceeded,
            "{}",
            error.message
        );
        assert!(
            error.message.contains("refused rather than shrunk"),
            "{}",
            error.message
        );
        let prefix = OutputRootV3::parse(&plan.output_root)
            .unwrap()
            .attempt_prefix(&envelope.identity)
            .unwrap();
        assert!(out.0.list(&prefix).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_worker_leaf_refuses_a_join_and_a_join_refuses_a_scan() {
    use axon_scan_coordinator::{plan_join, ScanCoordinator};
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let coordinator = |uri: &str| {
        let engine = Arc::new(DefaultEngineBuilder::new(table_store(uri)).build());
        ScanCoordinator::new(uri, engine, table_store(uri))
    };
    let (lc, rc) = (coordinator(&left), coordinator(&right));
    let plan = plan_join(
        (&lc, request("refuse", &["k", "a"])),
        (&rc, request("refuse", &["k", "b"])),
        many_spec("refuse", 4),
    )
    .await
    .unwrap();
    let seal = |stage: &str| axon_scan_task::v3::ObjectRefV3 {
        key: OutputRootV3::parse(&plan.output_root)
            .unwrap()
            .stage_seal(&plan.execution_id, stage)
            .unwrap()
            .object_key,
        bytes: 1,
        checksum: axon_scan_task::v3::ChecksumV3::sha256("0".repeat(64)),
    };
    let envelope = plan
        .join_envelope(0, 1, "inv", u64::MAX / 2, &seal("left"), &seal("right"))
        .unwrap();
    let out = output();
    // The leaf executor (what a Worker runs) answers a HashJoin with a typed error.
    let outcome = axon_scan_leaf::execute_scan_to_objects(
        &envelope,
        &axon_scan_leaf::MemoryRangeReader::default(),
        out.0.as_ref(),
        &out.1,
        &axon_scan_leaf::ManualClock::new(1),
        axon_scan_leaf::ExportOptions::default(),
    )
    .await
    .unwrap();
    let error = outcome.result.outcome.unwrap_err();
    assert_eq!(error.kind, LeafErrorKindV1::UnsupportedFeature);
    assert!(
        error.message.contains("native placement"),
        "{}",
        error.message
    );
    // A join refuses a scan, and a reducer refuses a join.
    let scan = plan
        .exchange_envelope(JoinSideV3::Left, 0, 1, "inv", u64::MAX / 2)
        .unwrap();
    let outcome = axon_join_task::execute_run_partition(
        &scan,
        out.0.as_ref(),
        &out.1,
        &axon_scan_leaf::ManualClock::new(1),
        axon_join_task::JoinOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome.result.outcome.unwrap_err().kind,
        LeafErrorKindV1::UnsupportedFeature
    );
    let outcome = axon_reduce_task::execute_run_partition(
        &envelope,
        out.0.as_ref(),
        &out.1,
        &axon_scan_leaf::ManualClock::new(1),
        axon_reduce_task::ReduceOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome.result.outcome.unwrap_err().kind,
        LeafErrorKindV1::UnsupportedFeature
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn both_stages_run_over_http_executors_into_one_store() {
    use axon_native_executor::{app, Config, OutputConfig};
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let (store, authorized) = output();
    // Both temporary tables live under the system temp directory: one table prefix covers both.
    let parent = |uri: &str| {
        let path = uri.trim_end_matches('/');
        format!("{}/", &path[..path.rfind('/').unwrap()])
    };
    assert_eq!(parent(&left), parent(&right));
    let prefix = parent(&left);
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
    let (left_ids, _) = task_ids(
        &left,
        &right,
        (request("http", &["k", "a"]), request("http", &["k", "b"])),
        many_spec("http", 8),
    )
    .await;
    let options = JoinOptions {
        executor: Executor::Http {
            leaf_pool,
            native_pool: Some(native_pool),
        },
        native_every: Some(3),
        faults: JoinFaults {
            left: ExchangeFaults {
                lose_first_answer: [left_ids[2].clone()].into(),
                ..ExchangeFaults::default()
            },
            lose_first_join_answer: [2].into(),
            duplicate_join_delivery: [0].into(),
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let out = (store, authorized);
    let got = join(
        input(&left, request("http", &["k", "a"])),
        input(&right, request("http", &["k", "b"])),
        many_spec("http", 8),
        options,
        &out,
    )
    .await
    .unwrap();
    print_joins("http P=8", &got.summary);
    let expected = oracle(&left, &right, MANY_SQL).await;
    assert_identical("http", &got.batch, &expected);
    let s = &got.summary;
    assert!(s.left.placement.leaf > 0 && s.left.placement.native > 0);
    // Every join ran on the native pool.
    let native = format!("{}/v3/tasks", servers[2]);
    assert!(s
        .joins
        .iter()
        .all(|j| j.endpoint.as_deref() == Some(native.as_str())));
    assert_eq!(s.joins[2].attempts, 2);
    assert_eq!(s.join_stage.redelivered, 1);
    assert_eq!(s.left.attempts, s.left.tasks + 1);
    for url in &servers {
        assert!(
            s.endpoints
                .get(&format!("{url}/v3/tasks"))
                .copied()
                .unwrap_or(0)
                > 0,
            "{url} answered an exchange task"
        );
    }
}

/// TEST GAP 1: NULL and "" are distinct values, as keys (a "" key matches "", a NULL key never
/// matches) and as payloads; the typed comparison tells them apart where display strings do
/// not. NB1: a reference whose spec derives another output fingerprint is refused typed.
#[tokio::test(flavor = "multi_thread")]
async fn null_and_empty_strings_stay_distinct() {
    // The comparison itself: a NULL and a "" encode differently.
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let one = |v: Option<&str>| {
        RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(StringArray::from(vec![v]))],
        )
        .unwrap()
    };
    assert_ne!(
        typed_rows(&schema, &[one(None)]),
        typed_rows(&schema, &[one(Some(""))])
    );
    let text = |values: Vec<Option<String>>| Arc::new(StringArray::from(values));
    let left = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("p", DataType::Utf8, true),
        ])),
        vec![
            text(
                (0..40)
                    .map(|i| match i % 4 {
                        0 => Some(String::new()),
                        1 => None,
                        2 => Some("a".into()),
                        _ => Some("b".into()),
                    })
                    .collect(),
            ),
            text(
                (0..40)
                    .map(|i| match i % 3 {
                        0 => None,
                        1 => Some(String::new()),
                        _ => Some(format!("x{i}")),
                    })
                    .collect(),
            ),
        ],
    )
    .unwrap();
    let right = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("q", DataType::Utf8, true),
        ])),
        vec![
            text(
                (0..30)
                    .map(|i| match i % 3 {
                        0 => Some(String::new()),
                        1 => Some("a".into()),
                        _ => None,
                    })
                    .collect(),
            ),
            text((0..30).map(|i| (i % 2 == 1).then(String::new)).collect()),
        ],
    )
    .unwrap();
    let (_l, left_uri) = write_table(
        &[left],
        delta_schema(&[("s", "string"), ("p", "string")]),
        16,
        None,
    );
    let (_r, right_uri) = write_table(
        &[right],
        delta_schema(&[("s", "string"), ("q", "string")]),
        16,
        None,
    );
    let expected = oracle(
        &left_uri,
        &right_uri,
        "SELECT l.s AS ls, l.p AS lp, r.s AS rs, r.q AS rq FROM l JOIN r ON l.s = r.s",
    )
    .await;
    let out = output();
    let mut spec = JoinSpec::new(format!("{AUTHORIZED}null-empty/"), 4, &["s"], &["s"]);
    spec.output_names = Some(["ls", "lp", "rs", "rq"].map(String::from).to_vec());
    let got = join(
        input(&left_uri, request("null-empty", &["s", "p"])),
        input(&right_uri, request("null-empty", &["s", "q"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    assert_identical("NULL and empty strings", &got.batch, &expected);
    // "" keys matched; NULL and "" payloads both reached the output.
    let column = |name: &str| {
        got.batch
            .column(got.batch.schema().index_of(name).unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone()
    };
    let (ls, lp, rq) = (column("ls"), column("lp"), column("rq"));
    assert!((0..ls.len()).any(|i| ls.is_valid(i) && ls.value(i).is_empty()));
    assert_eq!(ls.null_count(), 0, "a NULL key never matches");
    for payload in [&lp, &rq] {
        assert!(payload.null_count() > 0);
        assert!((0..payload.len()).any(|i| payload.is_valid(i) && payload.value(i).is_empty()));
    }
    // NB1: the caller's spec must derive the reference's output fingerprint.
    let mut renamed = got.sealed.clone();
    renamed.spec.output_names[1] = "other".into();
    let refused = read_join(out.0.as_ref(), &renamed, &out.1).await;
    assert!(
        matches!(refused, Err(ReadJoinError::FingerprintMismatch { .. })),
        "{:?}",
        refused.err()
    );
}

/// Writes version `version` of the table at `dir`: removes `remove` and adds one file of
/// `batch`.
fn append_version(dir: &std::path::Path, version: u64, batch: &RecordBatch, remove: &[&str]) {
    let path = format!("v{version}.parquet");
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(dir.join(&path)).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    let size = std::fs::metadata(dir.join(&path)).unwrap().len();
    let mut actions: Vec<Value> = remove
        .iter()
        .map(|p| json!({"remove":{"path":p,"deletionTimestamp":version,"dataChange":true}}))
        .collect();
    actions.push(json!({"add":{"path":path,"partitionValues":{},"size":size,"modificationTime":version,"dataChange":true,"stats":json!({"numRecords":batch.num_rows()}).to_string()}}));
    let log: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(
        dir.join(format!("_delta_log/{version:020}.json")),
        log.join("\n") + "\n",
    )
    .unwrap();
}

/// TEST GAP 3: time travel. Each side is a two-version table (version 1 replaces version 0's
/// rows); requests pinned to a historical version on each side join exactly those snapshots,
/// against the oracle at the same versions.
#[tokio::test(flavor = "multi_thread")]
async fn time_travel_pins_each_side_to_its_version() {
    let table = |keys: &[i64], tag: &str| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, true),
                Field::new("p", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(keys.to_vec())),
                Arc::new(StringArray::from(
                    keys.iter()
                        .map(|k| format!("{tag}-{k}"))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let schema = delta_schema(&[("k", "long"), ("p", "string")]);
    let l0: Vec<i64> = (0..300).collect();
    let l1: Vec<i64> = (150..450).collect();
    let r0: Vec<i64> = (0..300).step_by(2).collect();
    let r1: Vec<i64> = (0..600).step_by(3).collect();
    let (left_dir, left_uri) = write_table(&[table(&l0, "l0")], schema.clone(), 64, None);
    append_version(
        left_dir.path(),
        1,
        &table(&l1, "l1"),
        &["part-00000.parquet"],
    );
    let (right_dir, right_uri) = write_table(&[table(&r0, "r0")], schema, 64, None);
    append_version(
        right_dir.path(),
        1,
        &table(&r1, "r1"),
        &["part-00000.parquet"],
    );
    let sql = "SELECT l.k AS lk, l.p AS lp, r.k AS rk, r.p AS rp FROM l JOIN r ON l.k = r.k";
    let latest = oracle(&left_uri, &right_uri, sql).await;
    for (lv, rv) in [(0u64, 0u64), (0, 1), (1, 0)] {
        let expected = oracle_at((&left_uri, Some(lv)), (&right_uri, Some(rv)), sql).await;
        assert!(
            typed_rows(&expected[0].schema(), &expected)
                != typed_rows(&expected[0].schema(), &latest),
            "versions {lv}/{rv} differ from the latest"
        );
        let pinned = |version: u64, projection: &[&str]| ScanRequest {
            snapshot_version: Some(version),
            ..request(&format!("tt-{lv}-{rv}"), projection)
        };
        let out = output();
        let mut spec = JoinSpec::new(format!("{AUTHORIZED}tt-{lv}-{rv}/"), 4, &["k"], &["k"]);
        spec.output_names = Some(["lk", "lp", "rk", "rp"].map(String::from).to_vec());
        let got = join(
            input(&left_uri, pinned(lv, &["k", "p"])),
            input(&right_uri, pinned(rv, &["k", "p"])),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        assert_identical(&format!("left v{lv}, right v{rv}"), &got.batch, &expected);
    }
}

/// K3: a partition with an empty side joins nothing, so it skips the output admission and
/// publishes the empty result whatever the output caps. The build side's (`bigint`) keys all
/// hash to partition 0 and the probe side's (`bigint`) to the others, so every partition has an
/// empty side; under `max_output_bytes = 1` the join publishes the oracle's empty result with
/// the joined schema.
#[tokio::test(flavor = "multi_thread")]
async fn empty_sides_publish_the_empty_result_under_any_output_cap() {
    const P: u32 = 4;
    let keyed = |keys: Vec<i64>, payload: &str| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, true),
                Field::new(payload, DataType::Int64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(keys.clone())),
                Arc::new(Int64Array::from(
                    keys.iter().map(|k| k * 10).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let in_partition = |want: fn(u32) -> bool, n: usize| -> Vec<i64> {
        (0i64..)
            .filter(|k| want(partition_of(&[ScalarV1::Int64(*k)], P)))
            .take(n)
            .collect()
    };
    let probe_keys = in_partition(|p| p != 0, 300);
    let build_keys = in_partition(|p| p == 0, 100);
    let (_l, left) = write_table(
        &[keyed(probe_keys, "a")],
        delta_schema(&[("k", "long"), ("a", "long")]),
        64,
        None,
    );
    let (_r, right) = write_table(
        &[keyed(build_keys, "b")],
        delta_schema(&[("k", "long"), ("b", "long")]),
        64,
        None,
    );
    let expected = oracle(
        &left,
        &right,
        "SELECT l.k AS lk, l.a AS la, r.k AS rk, r.b AS rb FROM l JOIN r ON l.k = r.k",
    )
    .await;
    assert_eq!(expected.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    let out = output();
    let mut spec = JoinSpec::new(format!("{AUTHORIZED}empty-sides/"), P, &["k"], &["k"]);
    spec.output_names = Some(["lk", "la", "rk", "rb"].map(String::from).to_vec());
    spec.build_side = Some(JoinSideV3::Right);
    spec.join = Some(HashJoinLimitsV3 {
        max_output_bytes: 1,
        ..JoinSpec::default_join_limits()
    });
    let got = join(
        input(&left, request("empty-sides", &["k", "a"])),
        input(&right, request("empty-sides", &["k", "b"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    assert_identical(
        "empty sides under a 1-byte output cap",
        &got.batch,
        &expected,
    );
    // Every partition joined (and verified) its non-empty side.
    let (build, probe): (u64, u64) = got
        .summary
        .joins
        .iter()
        .map(|t| (t.metrics.build_rows, t.metrics.probe_rows))
        .fold((0, 0), |(b, p), (x, y)| (b + x, p + y));
    assert_eq!((build, probe), (100, 300));
}
