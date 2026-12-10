//! Fixtures and oracle helpers shared by the join tests that are not the hash route's own
//! (`broadcast_oracle.rs`): copied from `join_oracle.rs`, which keeps its own. Rows are
//! compared as typed values (the `arrow-row` encoding: values and null-ness), never as display
//! strings.
#![allow(dead_code)]
use std::sync::Arc;

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::JoinInput;
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{JoinSpec, ScanRequest};
use axon_scan_task::v3::{ExecutionRecordV3, ExecutionStateV3, OutputRootV3};
use axon_scan_task::{ScalarV1, TaskLimitsV2};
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

pub const AUTHORIZED: &str = "s3://exchange/";
pub const SECRET: &str = "join-secret";

/// Every row as its typed `arrow-row` encoding (each value and its null-ness under `schema`'s
/// types; no display rendering, so NULL and "" differ), sorted: equal row multisets compare
/// equal.
pub fn typed_rows(schema: &Schema, batches: &[RecordBatch]) -> Vec<Vec<u8>> {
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

pub fn types(schema: &Schema) -> Vec<(String, DataType, bool)> {
    schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
        .collect()
}

/// The kernel's own scan of `uri` at `version` (the latest when `None`; deletion vectors
/// applied, column mapping resolved).
pub fn kernel_scan(uri: &str, version: Option<u64>) -> Vec<RecordBatch> {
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
pub async fn oracle(left: &str, right: &str, sql: &str) -> Vec<RecordBatch> {
    oracle_at((left, None), (right, None), sql).await
}

/// [`oracle`] over the snapshots at the given versions (the latest when `None`).
pub async fn oracle_at(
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
pub fn assert_identical(label: &str, got: &RecordBatch, expected: &[RecordBatch]) {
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
pub fn write_table(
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

pub fn delta_schema(columns: &[(&str, &str)]) -> Value {
    json!({"type":"struct","fields": columns.iter().map(|(c, t)| json!({"name":c,"type":t,"nullable":true,"metadata":{}})).collect::<Vec<_>>()})
}

pub fn request(query_id: &str, projection: &[&str]) -> ScanRequest {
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

pub fn table_store(uri: &str) -> Arc<dyn ObjectStore> {
    store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap()
}

pub fn input(uri: &str, request: ScanRequest) -> JoinInput {
    JoinInput {
        table_uri: uri.into(),
        request,
        store: table_store(uri),
    }
}

pub fn output() -> (Arc<dyn CommitStore>, OutputRootV3) {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    (store, OutputRootV3::parse(AUTHORIZED).unwrap())
}

pub fn fixture(table: &str) -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data")
        .join(table)
        .canonicalize()
        .unwrap();
    format!("file://{}/", dir.display())
}

/// The coerced key scalars of `row` in `columns` (integers as `Int64`, strings as `Utf8`).
pub fn key(batch: &RecordBatch, columns: &[usize], row: usize) -> Vec<ScalarV1> {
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

/// A failed run published nothing: its execution record (under the run's root) is cancelled.
pub async fn assert_not_published(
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
pub async fn assert_not_started(out: &(Arc<dyn CommitStore>, OutputRootV3), root: &str, id: &str) {
    let key = OutputRootV3::parse(root)
        .unwrap()
        .execution_record(id)
        .unwrap()
        .object_key;
    assert!(out.0.get(&key, 1 << 20).await.unwrap().is_none());
}

pub const LEFT_FILES: usize = 3;
pub const LEFT_ROWS: usize = 3000;
pub const RIGHT_FILES: usize = 2;
pub const RIGHT_ROWS: usize = 2500;

/// Left: `k bigint` (`id % 700`, NULL every 37th row), `a bigint` (`id`), row groups of 500
/// (split across tasks), a deletion vector on the first file. Right: `k int` (`(3 id) % 900`,
/// NULL every 41st row), `b string`. Keys repeat on both sides (many-to-many), the key types
/// differ in width (coerced to `bigint`), and NULL keys exist on both sides.
pub fn many_to_many_tables() -> ((tempfile::TempDir, String), (tempfile::TempDir, String)) {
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

pub const MANY_SQL: &str =
    "SELECT l.k AS lk, l.a AS la, r.k AS rk, r.b AS rb FROM l JOIN r ON l.k = r.k";

pub fn many_spec(root: &str, partitions: u32) -> JoinSpec {
    let mut spec = JoinSpec::new(format!("{AUTHORIZED}{root}/"), partitions, &["k"], &["k"]);
    spec.output_names = Some(vec!["lk".into(), "la".into(), "rk".into(), "rb".into()]);
    spec
}

pub fn multi_key_tables() -> ((tempfile::TempDir, String), (tempfile::TempDir, String)) {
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

/// Keys concentrated on one value, so one partition holds most of the build side.
pub fn skewed_tables() -> ((tempfile::TempDir, String), (tempfile::TempDir, String)) {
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

/// Writes version `version` of the table at `dir`: removes `remove` and adds one file of
/// `batch`.
pub fn append_version(dir: &std::path::Path, version: u64, batch: &RecordBatch, remove: &[&str]) {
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
