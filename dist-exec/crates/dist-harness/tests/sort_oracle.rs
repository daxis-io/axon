//! Distributed `ORDER BY`, top-k and `ROW_NUMBER()` (Milestone 3 PR 6) against the oracle:
//! DataFusion 56 SQL over Delta Kernel `Scan::execute` at the pinned version, compared as typed
//! rows (`arrow-row` encodings: values and null-ness, never display strings). A total order
//! (tie keys included) must match the oracle's **sequence** exactly; otherwise each run of equal
//! sort keys must match as a multiset, in order.
use std::sync::Arc;

use arrow_array::{
    Array, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{
    read_row_number, read_sorted, run_order_by, run_row_number, SealedSort, SortFaults, SortInput,
    SortRunError, SortRunOptions, SortSummary,
};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{OrderBySpec, PlanError, RowNumberSpec, ScanRequest};
use axon_scan_task::v3::{OutputRootV3, SortKeyV3, SortLimitsV3};
use axon_scan_task::{LeafErrorKindV1, TaskLimitsV2};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{engine::arrow_data::ArrowEngineData, Snapshot};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use object_store::ObjectStore;
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::{json, Value};

const AUTHORIZED: &str = "s3://sorted/";

/// Every row as its typed `arrow-row` encoding, in sequence.
fn typed_sequence(schema: &Schema, batches: &[RecordBatch]) -> Vec<Vec<u8>> {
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
    rows
}

fn types(schema: &Schema) -> Vec<(String, DataType, bool)> {
    schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
        .collect()
}

/// The kernel's own scan of `uri` at `version` (the latest when `None`).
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

/// DataFusion 56 SQL over the kernel scan of `uri` (table `t`) at `version`.
async fn oracle(uri: &str, version: Option<u64>, sql: &str) -> Vec<RecordBatch> {
    let context = SessionContext::new();
    let batches = kernel_scan(uri, version);
    let schema = batches
        .first()
        .map(|b| b.schema())
        .expect("a non-empty table");
    context
        .register_table(
            "t",
            Arc::new(MemTable::try_new(schema, vec![batches]).unwrap()),
        )
        .unwrap();
    let frame = context.sql(sql).await.unwrap();
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let mut batches = frame.collect().await.unwrap();
    if batches.is_empty() {
        batches.push(RecordBatch::new_empty(schema));
    }
    batches
}

/// The result equals the oracle's **sequence** (a total order) and typed schema.
fn assert_same_sequence(label: &str, got: &RecordBatch, expected: &[RecordBatch]) {
    let schema = expected[0].schema();
    assert_eq!(
        types(&got.schema()),
        types(&schema),
        "{label}: typed schema"
    );
    let (g, e) = (
        typed_sequence(&schema, std::slice::from_ref(got)),
        typed_sequence(&schema, expected),
    );
    assert_eq!(g.len(), e.len(), "{label}: row count");
    assert!(g == e, "{label}: the typed row sequence differs");
}

/// The result equals the oracle's runs of equal sort keys (`key_columns`), each as a multiset,
/// in order: the comparison for an order with ties.
fn assert_same_tie_groups(
    label: &str,
    got: &RecordBatch,
    expected: &[RecordBatch],
    key_columns: &[&str],
) {
    let schema = expected[0].schema();
    assert_eq!(
        types(&got.schema()),
        types(&schema),
        "{label}: typed schema"
    );
    let groups = |batches: &[RecordBatch]| {
        let rows = typed_sequence(&schema, batches);
        let key_schema = Schema::new(
            key_columns
                .iter()
                .map(|c| schema.field_with_name(c).unwrap().clone())
                .collect::<Vec<_>>(),
        );
        let keys = typed_sequence(
            &key_schema,
            &batches
                .iter()
                .map(|b| {
                    b.project(
                        &key_columns
                            .iter()
                            .map(|c| schema.index_of(c).unwrap())
                            .collect::<Vec<_>>(),
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>(),
        );
        let mut out: Vec<(Vec<u8>, Vec<Vec<u8>>)> = Vec::new();
        for (key, row) in keys.into_iter().zip(rows) {
            match out.last_mut() {
                Some((k, group)) if *k == key => group.push(row),
                _ => out.push((key, vec![row])),
            }
        }
        for (_, group) in &mut out {
            group.sort();
        }
        out
    };
    let (g, e) = (groups(std::slice::from_ref(got)), groups(expected));
    assert_eq!(g.len(), e.len(), "{label}: tie groups");
    assert!(g == e, "{label}: the tie groups differ");
}

/// A Delta table of one Parquet file per batch (row groups of `row_group` rows). When `deleted`
/// is set, the first file carries an absolute-path deletion vector over those rows.
fn write_table(
    batches: &[RecordBatch],
    delta_schema: Value,
    row_group: usize,
    deleted: Option<&[u64]>,
) -> (tempfile::TempDir, String) {
    use delta_kernel::actions::deletion_vector_writer::{
        KernelDeletionVector, StreamingDeletionVectorWriter,
    };
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    let mut actions = vec![
        json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors"]}}),
        json!({"metaData":{"id":"v3-sort-oracle","format":{"provider":"parquet","options":{}},"schemaString":delta_schema.to_string(),"partitionColumns":[],"configuration":{"delta.enableDeletionVectors":"true"}}}),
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

fn input(uri: &str, request: ScanRequest) -> SortInput {
    SortInput {
        table_uri: uri.into(),
        request,
        store: store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap(),
    }
}

fn output() -> (Arc<dyn CommitStore>, OutputRootV3) {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    (store, OutputRootV3::parse(AUTHORIZED).unwrap())
}

fn key(column: &str, descending: bool, nulls_first: bool) -> SortKeyV3 {
    SortKeyV3 {
        column: column.into(),
        descending,
        nulls_first,
    }
}

fn asc(column: &str) -> SortKeyV3 {
    key(column, false, false)
}

/// A scratch root that must be empty after every run.
struct Scratch(tempfile::TempDir);

impl Scratch {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn options(&self) -> SortRunOptions {
        SortRunOptions {
            scratch_root: Some(self.0.path().to_path_buf()),
            ..SortRunOptions::default()
        }
    }

    fn assert_clean(&self, label: &str) {
        let left: Vec<_> = std::fs::read_dir(self.0.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert!(left.is_empty(), "{label}: scratch left behind: {left:?}");
    }
}

/// Per-task caps: a small pool (forced spill), a generous scratch quota.
fn small_limits(pool: u64) -> SortLimitsV3 {
    SortLimitsV3 {
        max_part_bytes: 64 << 20,
        max_pool_bytes: pool,
        max_scratch_bytes: 1 << 30,
        batch_rows: 1024,
        max_buffered_bytes: 32 << 20,
    }
}

async fn order_by(
    uri: &str,
    projection: &[&str],
    spec: OrderBySpec,
    options: SortRunOptions,
    out: &(Arc<dyn CommitStore>, OutputRootV3),
) -> Result<(RecordBatch, SealedSort, SortSummary), SortRunError> {
    let id = format!("sort-{}", spec.output_root.len() ^ projection.len());
    let _ = id;
    let (sealed, summary) = run_order_by(
        input(uri, request("order-by", projection)),
        spec,
        options,
        out.0.clone(),
        out.1.clone(),
    )
    .await?;
    let (batch, parts, totals) = read_sorted(out.0.as_ref(), &sealed, &out.1).await.unwrap();
    assert_eq!(totals.rows, batch.num_rows() as u64);
    assert!(parts.windows(2).all(|w| w[0].sequence + 1 == w[1].sequence));
    Ok((batch, sealed, summary))
}

fn print(label: &str, s: &SortSummary) {
    println!(
        "{label}: runs={} merge_passes={} spill_count={} spilled_bytes={} max_pool_bytes={} \
         exchange_tasks={} exchange_parts={}",
        s.runs,
        s.merge_passes,
        s.spill_count(),
        s.spilled_bytes(),
        s.max_pool_bytes(),
        s.exchange.tasks,
        s.exchange.parts
    );
    for (stage, summary) in &s.stages {
        println!(
            "  stage={stage} tasks={} attempts={} parts={} rows={} bytes={}",
            summary.tasks, summary.attempts, summary.parts, summary.rows, summary.bytes
        );
    }
}

/// The typed table: every sort key type, NULLs in each, NaN, -0.0 and 0.0, ties, and a unique id.
fn typed_table(files: usize, rows: usize, deleted: Option<&[u64]>) -> (tempfile::TempDir, String) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("i", DataType::Int32, true),
        Field::new("d", DataType::Float64, true),
        Field::new("dec", DataType::Decimal128(10, 2), true),
        Field::new("day", DataType::Date32, true),
        Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]));
    let batches: Vec<RecordBatch> = (0..files)
        .map(|f| {
            let ids: Vec<i64> = (0..rows).map(|r| (f * rows + r) as i64).collect();
            let mix = |id: i64| (id.wrapping_mul(2_654_435_761) % 1000).unsigned_abs() as i64;
            let s: StringArray = ids
                .iter()
                .map(|&id| match mix(id) % 11 {
                    0 => None,
                    1 => Some(String::new()),
                    m => Some(format!("s{:03}", (mix(id) * 7 + m) % 97)),
                })
                .collect();
            let i: Int32Array = ids
                .iter()
                .map(|&id| (mix(id) % 13 != 0).then(|| (mix(id) % 50) as i32 - 25))
                .collect();
            let d: Float64Array = ids
                .iter()
                .map(|&id| match mix(id) % 17 {
                    0 => None,
                    1 => Some(f64::NAN),
                    2 => Some(-0.0),
                    3 => Some(0.0),
                    4 => Some(f64::INFINITY),
                    5 => Some(f64::NEG_INFINITY),
                    m => Some((mix(id) as f64 - 500.0) / (m as f64)),
                })
                .collect();
            let dec = Decimal128Array::from(
                ids.iter()
                    .map(|&id| (mix(id) % 19 != 0).then(|| mix(id) as i128 * 37 - 9000))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(10, 2)
            .unwrap();
            let day: Date32Array = ids
                .iter()
                .map(|&id| (mix(id) % 23 != 0).then(|| 18_000 + (mix(id) % 40) as i32))
                .collect();
            let ts = TimestampMicrosecondArray::from(
                ids.iter()
                    .map(|&id| {
                        (mix(id) % 29 != 0).then(|| 1_700_000_000_000_000 + mix(id) * 1_000_003)
                    })
                    .collect::<Vec<_>>(),
            )
            .with_timezone("UTC");
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(s),
                    Arc::new(i),
                    Arc::new(d),
                    Arc::new(dec),
                    Arc::new(day),
                    Arc::new(ts),
                ],
            )
            .unwrap()
        })
        .collect();
    write_table(
        &batches,
        delta_schema(&[
            ("id", "long"),
            ("s", "string"),
            ("i", "integer"),
            ("d", "double"),
            ("dec", "decimal(10,2)"),
            ("day", "date"),
            ("ts", "timestamp"),
        ]),
        rows / 4,
        deleted,
    )
}

const ALL: &[&str] = &["id", "s", "i", "d", "dec", "day", "ts"];

/// Forced spill and multi-pass merge: 4 files of 4,000 rows (16 row-group tasks, a DV on the
/// first file's split row groups), 6 sort tasks under a 128 KiB pool, fan-in 2 (merge passes
/// 6 → 3 → 2 → 1), ordered by a float (NaN, ±0.0, ±inf, NULLs first) then id: a total order, so
/// the sequence must be the oracle's exactly.
#[tokio::test(flavor = "multi_thread")]
async fn forced_spill_and_multi_pass_merge_match_the_oracle_sequence() {
    let deleted: Vec<u64> = (0..4000)
        .filter(|r| r % 7 == 3 || (980..1020).contains(r))
        .collect();
    let (_dir, uri) = typed_table(4, 4000, Some(&deleted));
    let out = output();
    let scratch = Scratch::new();
    let mut spec = OrderBySpec::new(
        format!("{AUTHORIZED}spill/"),
        vec![key("d", false, true), asc("id")],
        6,
    );
    spec.fan_in = 2;
    spec.sort = Some(small_limits(128 << 10));
    let (got, sealed, summary) = order_by(&uri, ALL, spec, scratch.options(), &out)
        .await
        .unwrap();
    print("forced spill", &summary);
    let expected = oracle(
        &uri,
        None,
        "SELECT id, s, i, d, dec, day, ts FROM t ORDER BY d ASC NULLS FIRST, id ASC",
    )
    .await;
    assert_same_sequence("forced spill", &got, &expected);
    assert_eq!(summary.runs, 6);
    assert_eq!(
        summary.merge_passes, 3,
        "6 runs at fan-in 2: 3, then 2, then the result"
    );
    assert!(
        summary.spill_count() > 0 && summary.spilled_bytes() > 0,
        "the sort spilled"
    );
    assert_eq!(sealed.stages.len(), 5);
    scratch.assert_clean("forced spill");
}
