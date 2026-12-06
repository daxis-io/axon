//! Distributed `ORDER BY`, top-k and `ROW_NUMBER()` (Milestone 3 PR 6) against the oracle:
//! DataFusion 56 SQL over Delta Kernel `Scan::execute` at the pinned version, compared as typed
//! rows (`arrow-row` encodings: values and null-ness, never display strings). A total order
//! (tie keys included) must match the oracle's **sequence** exactly; otherwise each run of equal
//! sort keys must match as a multiset, in order.
use std::sync::Arc;

use arrow_array::{
    Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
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

fn sql_key(key: &SortKeyV3) -> String {
    format!(
        "\"{}\" {} NULLS {}",
        key.column,
        if key.descending { "DESC" } else { "ASC" },
        if key.nulls_first { "FIRST" } else { "LAST" }
    )
}

fn order_sql(columns: &[&str], order: &[SortKeyV3]) -> String {
    format!(
        "SELECT {} FROM t ORDER BY {}",
        columns
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(", "),
        order.iter().map(sql_key).collect::<Vec<_>>().join(", ")
    )
}

/// Every key type (string, int, double with NaN/±0.0/±inf, decimal, date, timestamp) in both
/// directions and both NULL orders, each with `id` as the tie key (a total order: the sequence
/// must be the oracle's), and multi-column keys of mixed directions.
#[tokio::test(flavor = "multi_thread")]
async fn every_key_type_direction_and_null_order_matches_the_oracle_sequence() {
    let (_dir, uri) = typed_table(2, 1200, None);
    let scratch = Scratch::new();
    let mut cases: Vec<Vec<SortKeyV3>> = Vec::new();
    for column in ["s", "i", "d", "dec", "day", "ts"] {
        for (descending, nulls_first) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            cases.push(vec![key(column, descending, nulls_first), asc("id")]);
        }
    }
    cases.push(vec![
        key("s", true, true),
        key("dec", false, false),
        key("d", true, false),
        asc("id"),
    ]);
    cases.push(vec![
        key("day", true, false),
        key("i", false, true),
        key("id", true, false),
    ]);
    for (n, order) in cases.into_iter().enumerate() {
        let out = output();
        let mut spec = OrderBySpec::new(format!("{AUTHORIZED}matrix-{n}/"), order.clone(), 3);
        spec.fan_in = 2;
        spec.sort = Some(small_limits(256 << 10));
        let (got, _, _) = order_by(&uri, ALL, spec, scratch.options(), &out)
            .await
            .unwrap();
        let expected = oracle(&uri, None, &order_sql(ALL, &order)).await;
        assert_same_sequence(&format!("{order:?}"), &got, &expected);
    }
    scratch.assert_clean("matrix");
}

/// An order with ties (no tie key): each run of equal keys matches the oracle's as a multiset,
/// in order.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_with_ties_matches_the_oracle_tie_groups() {
    let (_dir, uri) = typed_table(3, 1000, None);
    let scratch = Scratch::new();
    for order in [
        vec![key("i", true, false)],
        vec![key("s", false, true), key("day", true, true)],
    ] {
        let out = output();
        let label = format!("{order:?}");
        let mut spec = OrderBySpec::new(
            format!("{AUTHORIZED}ties-{}/", order.len()),
            order.clone(),
            4,
        );
        spec.fan_in = 3;
        spec.sort = Some(small_limits(192 << 10));
        let (got, _, summary) = order_by(&uri, ALL, spec, scratch.options(), &out)
            .await
            .unwrap();
        print(&label, &summary);
        let expected = oracle(&uri, None, &order_sql(ALL, &order)).await;
        let keys: Vec<&str> = order.iter().map(|k| k.column.as_str()).collect();
        assert_same_tie_groups(&label, &got, &expected, &keys);
    }
    scratch.assert_clean("ties");
}

fn fixture(table: &str) -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data")
        .join(table)
        .canonicalize()
        .unwrap();
    format!("file://{}/", dir.display())
}

/// Delta fixtures: split row groups with a deletion vector (`multi-rg-dv`, 1000-byte strings),
/// DVs with column mapping and a partition column, and column mapping by name and by id over
/// every scalar type (byte through timestamp, float, boolean, binary).
#[tokio::test(flavor = "multi_thread")]
async fn delta_fixtures_with_dvs_and_column_mapping_match_the_oracle() {
    let scratch = Scratch::new();
    let mapped = [
        "LongType",
        "ByteType",
        "ShortType",
        "IntegerType",
        "FloatType",
        "DoubleType",
        "decimal",
        "BooleanType",
        "StringType",
        "BinaryType",
        "DateType",
        "TimestampType",
    ];
    let cases: Vec<(&str, Vec<&str>, Vec<SortKeyV3>)> = vec![
        (
            "multi-rg-dv",
            vec!["id", "value"],
            vec![key("value", true, false), asc("id")],
        ),
        (
            "dv-with-columnmapping",
            vec!["part", "col1", "col2"],
            vec![key("col2", true, true), asc("col1"), asc("part")],
        ),
        (
            "table-with-columnmapping-mode-name",
            mapped.to_vec(),
            vec![
                key("FloatType", true, true),
                asc("BinaryType"),
                key("BooleanType", true, false),
                asc("LongType"),
            ],
        ),
        (
            "table-with-columnmapping-mode-id",
            mapped.to_vec(),
            vec![
                key("TimestampType", false, true),
                key("decimal", true, false),
                asc("ByteType"),
            ],
        ),
    ];
    for (table, columns, order) in cases {
        let uri = fixture(table);
        let out = output();
        let mut spec = OrderBySpec::new(
            format!("{AUTHORIZED}{}/", table.to_lowercase()),
            order.clone(),
            3,
        );
        spec.fan_in = 2;
        spec.sort = Some(small_limits(64 << 10));
        let (got, _, summary) = order_by(&uri, &columns, spec, scratch.options(), &out)
            .await
            .unwrap();
        print(table, &summary);
        let expected = oracle(&uri, None, &order_sql(&columns, &order)).await;
        let keys: Vec<&str> = order.iter().map(|k| k.column.as_str()).collect();
        assert_same_tie_groups(table, &got, &expected, &keys);
        assert!(got.num_rows() > 0, "{table}");
    }
    scratch.assert_clean("fixtures");
}

/// An empty input (a predicate pruning every file by its statistics: one known-empty exchange
/// task; or filtering every row at the leaves) publishes a verified empty result.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_input_publishes_a_verified_empty_result() {
    use delta_kernel::expressions::{Expression, Scalar};
    let scratch = Scratch::new();
    let small = fixture("table-with-dv-small");
    let (_dir, typed) = typed_table(2, 400, None);
    for (uri, column, columns) in [
        (small.as_str(), "value", vec!["value"]),
        (typed.as_str(), "id", ALL.to_vec()),
    ] {
        let mut req = request("empty", &columns);
        req.predicate = Some(delta_kernel::Predicate::gt(
            Expression::column([column]),
            Expression::Literal(if column == "id" {
                Scalar::Long(1_000_000)
            } else {
                Scalar::Integer(1_000_000)
            }),
        ));
        let out = output();
        let spec = OrderBySpec::new(format!("{AUTHORIZED}empty-{column}/"), vec![asc(column)], 4);
        let (sealed, summary) = run_order_by(
            input(uri, req),
            spec,
            scratch.options(),
            out.0.clone(),
            out.1.clone(),
        )
        .await
        .unwrap();
        let (got, parts, _) = read_sorted(out.0.as_ref(), &sealed, &out.1).await.unwrap();
        print(column, &summary);
        assert_eq!(got.num_rows(), 0);
        assert!(parts.is_empty());
        let expected = oracle(
            uri,
            None,
            &order_sql(&columns, &[asc(column)])
                .replace(" ORDER BY", &format!(" WHERE {column} > 1000000 ORDER BY")),
        )
        .await;
        assert_eq!(types(&got.schema()), types(&expected[0].schema()));
    }
    scratch.assert_clean("empty");
}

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

/// Time travel: a request pinned to version 0 of a two-version table sorts exactly that
/// snapshot (the oracle at version 0), which differs from the latest.
#[tokio::test(flavor = "multi_thread")]
async fn a_time_travel_pin_sorts_that_snapshot() {
    let (dir, uri) = typed_table(1, 600, None);
    let schema = kernel_scan(&uri, None)[0].schema();
    let replacement = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(5000..5100)),
            Arc::new(StringArray::from_iter_values(
                (0..100).map(|i| format!("v1-{i}")),
            )),
        ],
    )
    .unwrap();
    let _ = schema;
    append_version(dir.path(), 1, &replacement, &["part-00000.parquet"]);
    let scratch = Scratch::new();
    let order = vec![key("s", true, false), asc("id")];
    let columns = ["id", "s"];
    let mut req = request("time-travel", &columns);
    req.snapshot_version = Some(0);
    let out = output();
    let (sealed, _) = run_order_by(
        input(&uri, req),
        OrderBySpec::new(format!("{AUTHORIZED}time-travel/"), order.clone(), 2),
        scratch.options(),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap();
    let (got, _, _) = read_sorted(out.0.as_ref(), &sealed, &out.1).await.unwrap();
    let expected = oracle(&uri, Some(0), &order_sql(&columns, &order)).await;
    assert_same_sequence("version 0", &got, &expected);
    let latest = oracle(&uri, None, &order_sql(&columns, &order)).await;
    assert_ne!(
        typed_sequence(&latest[0].schema(), &latest),
        typed_sequence(&got.schema(), std::slice::from_ref(&got)),
        "version 0 differs from the latest"
    );
    scratch.assert_clean("time travel");
}

/// Top-k: `LIMIT k OFFSET o` keeps `o + k` rows per sort and per merge and applies the offset at
/// the final merge; an offset beyond the row count is an empty result; `OFFSET` alone skips;
/// `k = 0` and `o + k` over the cap are refused at planning (typed).
#[tokio::test(flavor = "multi_thread")]
async fn top_k_with_offset_matches_the_oracle() {
    let deleted: Vec<u64> = (0..1500).filter(|r| r % 5 == 0).collect();
    let (_dir, uri) = typed_table(3, 1500, Some(&deleted));
    let scratch = Scratch::new();
    let order = vec![key("d", true, false), key("s", false, true), asc("id")];
    for (offset, limit) in [
        (0, Some(1)),
        (11, Some(37)),
        (0, Some(500)),
        (100_000, Some(5)),
        (4000, None),
    ] {
        let out = output();
        let mut spec = OrderBySpec::new(
            format!("{AUTHORIZED}top-{offset}-{}/", limit.unwrap_or(0)),
            order.clone(),
            5,
        );
        spec.fan_in = 2;
        spec.offset = offset;
        spec.limit = limit;
        // Merges keeping offset + k (up to the 3,600 rows) are admitted as top-k: TopK heap
        // slots, owned keys and rows within the pool.
        spec.sort = Some(small_limits(1 << 20));
        let (got, _, summary) = order_by(&uri, ALL, spec, scratch.options(), &out)
            .await
            .unwrap();
        let mut sql = order_sql(ALL, &order);
        if let Some(k) = limit {
            sql.push_str(&format!(" LIMIT {k}"));
        }
        sql.push_str(&format!(" OFFSET {offset}"));
        let expected = oracle(&uri, None, &sql).await;
        let label = format!("offset {offset} limit {limit:?}");
        assert_same_sequence(&label, &got, &expected);
        if let Some(k) = limit {
            // Each run keeps at most offset + k rows: memory proportional to offset + k.
            let keep = offset + k;
            for task in summary.tasks_of("sort") {
                assert!(
                    task.metrics.output_rows <= keep,
                    "{label}: a run kept {} rows",
                    task.metrics.output_rows
                );
            }
        }
    }
    for (offset, limit, max) in [(0, Some(0), 1 << 20), (10, Some(100), 50)] {
        let out = output();
        let mut spec = OrderBySpec::new(format!("{AUTHORIZED}top-refused/"), order.clone(), 2);
        spec.offset = offset;
        spec.limit = limit;
        spec.max_top_k_rows = max;
        let error = run_order_by(
            input(&uri, request("top-refused", ALL)),
            spec,
            scratch.options(),
            out.0.clone(),
            out.1.clone(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, SortRunError::Plan(PlanError::InvalidTopK(_))),
            "{error}"
        );
    }
    scratch.assert_clean("top-k");
}

/// A failed run published nothing: its execution record (under the run's root) is cancelled.
async fn assert_not_published(
    out: &(Arc<dyn CommitStore>, OutputRootV3),
    root: &str,
    execution: &str,
) {
    use axon_scan_task::v3::{ExecutionRecordV3, ExecutionStateV3};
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

/// Exhausting the scratch quota (a spilling sort with a 4 KiB quota), the pool (a top-k whose
/// `offset + k` rows cannot fit: TopK does not spill) or a run part over a merge cursor's budget
/// is a typed `LimitExceeded`; nothing is published and every scratch directory is removed.
#[tokio::test(flavor = "multi_thread")]
async fn scratch_and_pool_exhaustion_fail_typed_and_publish_nothing() {
    let (_dir, uri) = typed_table(2, 4000, None);
    let scratch = Scratch::new();
    let order = vec![key("d", false, true), asc("id")];
    // Scratch quota.
    let root = format!("{AUTHORIZED}quota/");
    let out = output();
    let mut spec = OrderBySpec::new(root.clone(), order.clone(), 2);
    spec.sort = Some(SortLimitsV3 {
        max_scratch_bytes: 4 << 10,
        ..small_limits(128 << 10)
    });
    let error = run_order_by(
        input(&uri, request("quota", ALL)),
        spec,
        scratch.options(),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.task_kind(),
        Some(&LeafErrorKindV1::LimitExceeded),
        "{error}"
    );
    assert!(error.to_string().contains("scratch quota"), "{error}");
    assert_not_published(&out, &root, "quota").await;
    scratch.assert_clean("scratch quota");
    // Pool: a top-k of 6,000 rows under a 96 KiB pool.
    let root = format!("{AUTHORIZED}pool/");
    let out = output();
    let mut spec = OrderBySpec::new(root.clone(), order.clone(), 2);
    spec.limit = Some(6000);
    spec.sort = Some(small_limits(96 << 10));
    let error = run_order_by(
        input(&uri, request("pool", ALL)),
        spec,
        scratch.options(),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.task_kind(),
        Some(&LeafErrorKindV1::LimitExceeded),
        "{error}"
    );
    // Its retained rows cannot fit the pool: declined at admission, before DataFusion runs.
    assert!(
        error.to_string().contains("top-k") && error.to_string().contains("max_pool_bytes"),
        "{error}"
    );
    assert_not_published(&out, &root, "pool").await;
    scratch.assert_clean("pool");
}

/// A run part changed after its stage was sealed fails the merge closed (`Corrupt`); nothing is
/// published.
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_run_part_fails_closed_and_publishes_nothing() {
    let (_dir, uri) = typed_table(2, 800, None);
    let scratch = Scratch::new();
    let root = format!("{AUTHORIZED}corrupt/");
    let out = output();
    let mut options = scratch.options();
    options.faults.corrupt_run_part = true;
    let error = run_order_by(
        input(&uri, request("corrupt", ALL)),
        OrderBySpec::new(root.clone(), vec![asc("s"), asc("id")], 3),
        options,
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.task_kind(),
        Some(&LeafErrorKindV1::Corrupt),
        "{error}"
    );
    assert_not_published(&out, &root, "corrupt").await;
    scratch.assert_clean("corrupt");
}

/// The planned exchange task ids of an ORDER BY over `uri` (fault injection targets them).
async fn exchange_ids(uri: &str, columns: &[&str], spec: OrderBySpec) -> Vec<String> {
    use axon_scan_coordinator::{plan_order_by, ScanCoordinator};
    let store = store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let coordinator = ScanCoordinator::new(uri, engine, store);
    plan_order_by(&coordinator, request("order-by", columns), spec)
        .await
        .unwrap()
        .exchange
        .tasks
        .iter()
        .map(|t| t.task_id().to_string())
        .collect()
}

/// Exactly once: exchange duplicates and a lost answer; a sort task and a merge task killed
/// mid-run (an output part written, no receipt), a lost final answer, a duplicate merge
/// delivery. The result is identical; only the faulted tasks rerun, each at fence 2; the killed
/// attempts' parts stay in the store but no accepted receipt names them.
#[tokio::test(flavor = "multi_thread")]
async fn faults_rerun_only_the_failed_task_and_the_result_is_identical() {
    use axon_dist_harness::ExchangeFaults;
    let (_dir, uri) = typed_table(3, 1500, None);
    let scratch = Scratch::new();
    let order = vec![key("dec", true, true), asc("id")];
    let make = || {
        let mut spec = OrderBySpec::new(format!("{AUTHORIZED}faults/"), order.clone(), 4);
        spec.fan_in = 2;
        spec.sort = Some(small_limits(256 << 10));
        spec
    };
    let ids = exchange_ids(&uri, ALL, make()).await;
    let mut options = scratch.options();
    options.faults = SortFaults {
        exchange: ExchangeFaults {
            duplicate_invocation: [ids[0].clone()].into(),
            lose_first_answer: [ids[1].clone()].into(),
            duplicate_delivery: [ids[2].clone()].into(),
            ..ExchangeFaults::default()
        },
        kill: ["sort-00001".to_string(), "merge-1-00000".to_string()].into(),
        lose_first_answer: ["result-00000".to_string()].into(),
        duplicate_delivery: ["merge-1-00001".to_string()].into(),
        ..SortFaults::default()
    };
    let out = output();
    let (got, sealed, summary) = order_by(&uri, ALL, make(), options, &out).await.unwrap();
    print("faults", &summary);
    let expected = oracle(&uri, None, &order_sql(ALL, &order)).await;
    assert_same_sequence("faults", &got, &expected);
    assert_eq!(
        summary.exchange.attempts,
        summary.exchange.tasks + 1,
        "only the lost exchange answer reran"
    );
    for task in &summary.tasks {
        let faulted =
            ["sort-00001", "merge-1-00000", "result-00000"].contains(&task.task_id.as_str());
        assert_eq!(
            task.attempts,
            if faulted { 2 } else { 1 },
            "{}",
            task.task_id
        );
        assert_eq!(task.fence, task.attempts, "{}", task.task_id);
    }
    assert_eq!(summary.stage("merge-1").unwrap().redelivered, 1);
    // The killed sort attempt left a part under fence 1; the sealed winner is fence 2.
    let root = OutputRootV3::parse(&sealed.output_root).unwrap();
    let killed = axon_scan_task::v3::TaskIdentityV3 {
        execution_id: sealed.execution_id.clone(),
        plan_digest: sealed.plan_digest.clone(),
        stage_id: "sort".into(),
        task_id: "sort-00001".into(),
        fence: 1,
        invocation_id: "f1-i1".into(),
    };
    let prefix = root.attempt_prefix(&killed).unwrap();
    assert!(
        !out.0.list(&prefix).await.unwrap().is_empty(),
        "the killed attempt's part stays"
    );
    let seal_ref = &sealed.stages.iter().find(|(s, _)| s == "sort").unwrap().1;
    let seal = out.0.get(&seal_ref.key, 1 << 24).await.unwrap().unwrap();
    let seal =
        axon_scan_task::v3::StageSealV3::from_json(std::str::from_utf8(&seal.bytes).unwrap())
            .unwrap();
    let winner = seal
        .winners
        .iter()
        .find(|w| w.task_id == "sort-00001")
        .unwrap();
    assert_eq!(
        winner.fence, 2,
        "no accepted receipt names the killed attempt"
    );
    scratch.assert_clean("faults");
}

/// The window table: a nullable integer partition key with one hot key (a third of the rows),
/// a nullable string partition key, an order key with ties, and a unique id (the tie key).
fn window_table() -> (tempfile::TempDir, String) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("p", DataType::Int32, true),
        Field::new("g", DataType::Utf8, true),
        Field::new("o", DataType::Float64, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let batches: Vec<RecordBatch> = (0..3)
        .map(|f| {
            let ids: Vec<i64> = (0..3000).map(|r| (f * 3000 + r) as i64).collect();
            let p: Int32Array = ids
                .iter()
                .map(|&id| match id % 9 {
                    0..=2 => Some(7),
                    3 => None,
                    _ => Some((id % 23) as i32),
                })
                .collect();
            let g: StringArray = ids
                .iter()
                .map(|&id| (id % 17 != 0).then(|| format!("g{}", id % 5)))
                .collect();
            let o: Float64Array = ids
                .iter()
                .map(|&id| (id % 13 != 0).then(|| ((id * 31) % 40) as f64 / 4.0))
                .collect();
            let payload: StringArray = ids.iter().map(|&id| Some(format!("{:>40}", id))).collect();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(p),
                    Arc::new(g),
                    Arc::new(o),
                    Arc::new(payload),
                ],
            )
            .unwrap()
        })
        .collect();
    write_table(
        &batches,
        delta_schema(&[
            ("id", "long"),
            ("p", "integer"),
            ("g", "string"),
            ("o", "double"),
            ("payload", "string"),
        ]),
        1000,
        Some(&[1, 2, 3, 500, 999, 1000, 1001]),
    )
}

/// Every row as its typed encoding, sorted (the window's output order is unspecified).
fn typed_multiset(schema: &Schema, batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    let mut rows = typed_sequence(schema, batches);
    rows.sort();
    rows
}

/// ROW_NUMBER() OVER (PARTITION BY p ORDER BY o, id) with NULL partition keys, a hot partition
/// (a third of the rows, spilling under a small pool), empty partitions (P = 64 > the distinct
/// keys) and a string partition key, at P = 1, 8 and 64.
#[tokio::test(flavor = "multi_thread")]
async fn row_number_matches_the_oracle() {
    let (_dir, uri) = window_table();
    let scratch = Scratch::new();
    let columns = ["id", "p", "g", "o", "payload"];
    for (partition_by, order, partitions) in [
        ("p", vec![key("o", false, false)], 8u32),
        ("p", vec![key("o", true, true)], 1),
        ("g", vec![key("o", false, true)], 64),
        ("p", vec![], 64),
    ] {
        let out = output();
        let root = format!(
            "{AUTHORIZED}window-{partition_by}-{partitions}-{}/",
            order.len()
        );
        let mut spec = RowNumberSpec::new(
            root,
            partitions,
            &[partition_by],
            order.clone(),
            vec![asc("id")],
        );
        spec.output_name = "rn".into();
        spec.window = Some(small_limits(128 << 10));
        let (sealed, summary) = run_row_number(
            input(&uri, request("window", &columns)),
            spec,
            scratch.options(),
            out.0.clone(),
            out.1.clone(),
        )
        .await
        .unwrap();
        let (got, parts, _) = read_row_number(out.0.as_ref(), &sealed, &out.1)
            .await
            .unwrap();
        let window_order: Vec<SortKeyV3> = order.iter().cloned().chain([asc("id")]).collect();
        let sql =
            format!(
            "SELECT {}, ROW_NUMBER() OVER (PARTITION BY {partition_by} ORDER BY {}) AS rn FROM t",
            columns.join(", "),
            window_order.iter().map(sql_key).collect::<Vec<_>>().join(", ")
        );
        let expected = oracle(&uri, None, &sql).await;
        let label = format!("PARTITION BY {partition_by} P={partitions} {order:?}");
        assert_eq!(
            types(&got.schema()),
            types(&expected[0].schema()),
            "{label}: typed schema"
        );
        assert!(
            typed_multiset(&expected[0].schema(), std::slice::from_ref(&got))
                == typed_multiset(&expected[0].schema(), &expected),
            "{label}: typed rows differ"
        );
        // Every output row's key hashes to its part's partition.
        for part in &parts {
            assert_eq!(
                summary
                    .tasks
                    .iter()
                    .find(|t| t.task_id == part.task_id)
                    .unwrap()
                    .metrics
                    .partition,
                part.partition
            );
        }
        let spilled: u64 = summary.spilled_bytes();
        println!(
            "{label}: windows={} spilled_bytes={spilled} max_pool={}",
            summary.tasks.len(),
            summary.max_pool_bytes()
        );
        if partitions == 8 && partition_by == "p" {
            assert!(spilled > 0, "the hot partition spilled");
        }
    }
    scratch.assert_clean("window");
}

/// The planner refuses, before anything starts: ROW_NUMBER without tie keys, an unsupported
/// PARTITION BY key type, an unprojected sort key, an unroutable ORDER BY.
#[tokio::test(flavor = "multi_thread")]
async fn invalid_sort_and_window_requests_are_refused_at_planning() {
    let (_dir, uri) = window_table();
    let scratch = Scratch::new();
    let out = output();
    let refuse = |spec: RowNumberSpec| {
        let out = out.clone();
        let uri = uri.clone();
        let options = scratch.options();
        async move {
            run_row_number(
                input(&uri, request("refused", &["id", "p", "g", "o"])),
                spec,
                options,
                out.0.clone(),
                out.1.clone(),
            )
            .await
            .unwrap_err()
        }
    };
    let root = format!("{AUTHORIZED}refused/");
    let error = refuse(RowNumberSpec::new(&root, 4, &["p"], vec![asc("o")], vec![])).await;
    assert!(
        matches!(error, SortRunError::Plan(PlanError::MissingTieBreaker)),
        "{error}"
    );
    let error = refuse(RowNumberSpec::new(
        &root,
        4,
        &["o"],
        vec![],
        vec![asc("id")],
    ))
    .await;
    assert!(
        matches!(
            error,
            SortRunError::Plan(PlanError::UnsupportedPartitionKey { .. })
        ),
        "{error}"
    );
    let error = refuse(RowNumberSpec::new(
        &root,
        4,
        &["p"],
        vec![asc("payload")],
        vec![asc("id")],
    ))
    .await;
    assert!(
        matches!(
            error,
            SortRunError::Plan(PlanError::UnsupportedSortKey { .. })
        ),
        "{error}"
    );
    let mut spec = OrderBySpec::new(&root, vec![asc("o")], 2);
    spec.routing_column = Some("o".into());
    let error = run_order_by(
        input(&uri, request("refused", &["id", "o"])),
        spec,
        scratch.options(),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            SortRunError::Plan(PlanError::UnsupportedSortKey { .. })
        ),
        "{error}"
    );
    let key = OutputRootV3::parse(&root)
        .unwrap()
        .execution_record("refused")
        .unwrap()
        .object_key;
    assert!(
        out.0.get(&key, 1 << 20).await.unwrap().is_none(),
        "nothing started"
    );
}

/// Exactly once for windows: a lost window answer, a killed window, a duplicate invocation and
/// delivery; only those partitions rerun.
#[tokio::test(flavor = "multi_thread")]
async fn window_faults_rerun_only_their_partition() {
    let (_dir, uri) = window_table();
    let scratch = Scratch::new();
    let columns = ["id", "p", "o"];
    let mut options = scratch.options();
    options.faults = SortFaults {
        kill: ["window-00001".to_string()].into(),
        lose_first_answer: ["window-00003".to_string()].into(),
        duplicate_invocation: ["window-00002".to_string()].into(),
        duplicate_delivery: ["window-00005".to_string()].into(),
        ..SortFaults::default()
    };
    let out = output();
    let spec = RowNumberSpec::new(
        format!("{AUTHORIZED}window-faults/"),
        8,
        &["p"],
        vec![asc("o")],
        vec![asc("id")],
    );
    let (sealed, summary) = run_row_number(
        input(&uri, request("window-faults", &columns)),
        spec,
        options,
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap();
    let (got, _, _) = read_row_number(out.0.as_ref(), &sealed, &out.1)
        .await
        .unwrap();
    let expected = oracle(
        &uri,
        None,
        "SELECT id, p, o, ROW_NUMBER() OVER (PARTITION BY p ORDER BY o ASC NULLS LAST, id ASC) AS row_number FROM t",
    )
    .await;
    assert!(
        typed_multiset(&expected[0].schema(), std::slice::from_ref(&got))
            == typed_multiset(&expected[0].schema(), &expected),
        "typed rows differ"
    );
    for task in &summary.tasks {
        let rerun = ["window-00001", "window-00003"].contains(&task.task_id.as_str());
        assert_eq!(task.attempts, if rerun { 2 } else { 1 }, "{}", task.task_id);
    }
    let stage = summary.stage("window").unwrap();
    assert_eq!(stage.redelivered, 1);
    assert_eq!(stage.refused, 1, "the duplicate invocation lost");
    scratch.assert_clean("window faults");
}

/// Placement: the leaf executor (what a Worker runs) answers a `SortRun`, `MergeRuns` or
/// `RowNumber` with a typed `UnsupportedFeature`; the sort executor refuses a scan and a join's
/// operator, and the join and reduce executors refuse a sort.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_leaf_refuses_sort_operators_and_executors_refuse_each_other() {
    use axon_scan_coordinator::{plan_order_by, plan_row_number, ScanCoordinator};
    let (_dir, uri) = window_table();
    let store = store_from_url(&delta_kernel::try_parse_uri(&uri).unwrap()).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let coordinator = ScanCoordinator::new(&uri, engine, store);
    let root = format!("{AUTHORIZED}placement/");
    let mut spec = OrderBySpec::new(&root, vec![asc("o"), asc("id")], 4);
    spec.fan_in = 2;
    let sort = plan_order_by(&coordinator, request("placement", &["id", "o"]), spec)
        .await
        .unwrap();
    let window = plan_row_number(
        &coordinator,
        request("placement", &["id", "p", "o"]),
        RowNumberSpec::new(&root, 4, &["p"], vec![asc("o")], vec![asc("id")]),
    )
    .await
    .unwrap();
    let seal = |stage: &str| axon_scan_task::v3::ObjectRefV3 {
        key: OutputRootV3::parse(&root)
            .unwrap()
            .stage_seal("placement", stage)
            .unwrap()
            .object_key,
        bytes: 1,
        checksum: axon_scan_task::v3::ChecksumV3::sha256("0".repeat(64)),
    };
    let envelopes = [
        sort.sort_envelope(0, 1, "inv", u64::MAX / 2, &seal("scan"))
            .unwrap(),
        sort.merge_envelope(0, 0, 1, "inv", u64::MAX / 2, &seal("sort"))
            .unwrap(),
        window
            .window_envelope(0, 1, "inv", u64::MAX / 2, &seal("scan"))
            .unwrap(),
    ];
    let out = output();
    let clock = axon_scan_leaf::ManualClock::new(1);
    for envelope in &envelopes {
        let outcome = axon_scan_leaf::execute_scan_to_objects(
            envelope,
            &axon_scan_leaf::MemoryRangeReader::default(),
            out.0.as_ref(),
            &out.1,
            &clock,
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
        let joined = axon_join_task::execute_run_partition(
            envelope,
            out.0.as_ref(),
            &out.1,
            &clock,
            axon_join_task::JoinOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            joined.result.outcome.unwrap_err().kind,
            LeafErrorKindV1::UnsupportedFeature
        );
        let reduced = axon_reduce_task::execute_run_partition(
            envelope,
            out.0.as_ref(),
            &out.1,
            &clock,
            axon_reduce_task::ReduceOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            reduced.result.outcome.unwrap_err().kind,
            LeafErrorKindV1::UnsupportedFeature
        );
    }
    let scan = sort.exchange_envelope(0, 1, "inv", u64::MAX / 2).unwrap();
    let outcome = axon_sort_task::execute_run_partition(
        &scan,
        out.0.as_ref(),
        &out.1,
        &clock,
        axon_sort_task::SortOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome.result.outcome.unwrap_err().kind,
        LeafErrorKindV1::UnsupportedFeature
    );
}

/// Every stage over HTTP executors into one store: the exchange on two "leaf" executors and the
/// native one, every sort, merge and window on the native executor (with its scratch directory
/// removed after each task), with a lost merge answer and a duplicate window delivery.
#[tokio::test(flavor = "multi_thread")]
async fn order_by_and_row_number_run_over_http_executors_into_one_store() {
    use axon_dist_harness::Executor;
    use axon_leaf_client::LeafClient;
    use axon_native_executor::{app, Config, OutputConfig};
    use std::future::IntoFuture;
    const SECRET: &str = "sort-secret";
    let (_dir, uri) = window_table();
    let (store, authorized) = output();
    let path = uri.trim_end_matches('/');
    let prefix = format!("{}/", &path[..path.rfind('/').unwrap()]);
    let scratch = Scratch::new();
    let mut servers = Vec::new();
    for i in 0..3 {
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
        if i == 2 {
            config.scratch_root = Some(scratch.0.path().to_path_buf());
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
        servers.push(url);
    }
    let executor = Executor::Http {
        leaf_pool: Arc::new(LeafClient::new(servers[..2].to_vec(), SECRET.into(), 1).unwrap()),
        native_pool: Some(Arc::new(
            LeafClient::new(vec![servers[2].clone()], SECRET.into(), 2).unwrap(),
        )),
    };
    let native = format!("{}/v3/tasks", servers[2]);
    let out = (store, authorized);
    // ORDER BY: 4 runs, fan-in 2.
    let order = vec![key("o", true, false), asc("id")];
    let columns = ["id", "p", "o", "payload"];
    let mut spec = OrderBySpec::new(format!("{AUTHORIZED}http-sort/"), order.clone(), 4);
    spec.fan_in = 2;
    spec.sort = Some(small_limits(256 << 10));
    let options = SortRunOptions {
        executor: executor.clone(),
        native_every: Some(3),
        faults: SortFaults {
            lose_first_answer: ["merge-1-00001".to_string()].into(),
            ..SortFaults::default()
        },
        ..SortRunOptions::default()
    };
    let (got, _, summary) = order_by(&uri, &columns, spec, options, &out).await.unwrap();
    print("http order by", &summary);
    let expected = oracle(&uri, None, &order_sql(&columns, &order)).await;
    assert_same_sequence("http order by", &got, &expected);
    assert!(summary.exchange.placement.leaf > 0 && summary.exchange.placement.native > 0);
    assert!(summary
        .tasks
        .iter()
        .all(|t| t.endpoint.as_deref() == Some(native.as_str())));
    assert_eq!(
        summary
            .tasks
            .iter()
            .find(|t| t.task_id == "merge-1-00001")
            .unwrap()
            .attempts,
        2
    );
    // ROW_NUMBER over P = 8.
    let spec = RowNumberSpec::new(
        format!("{AUTHORIZED}http-window/"),
        8,
        &["p"],
        vec![asc("o")],
        vec![asc("id")],
    );
    let options = SortRunOptions {
        executor,
        faults: SortFaults {
            duplicate_delivery: ["window-00004".to_string()].into(),
            ..SortFaults::default()
        },
        ..SortRunOptions::default()
    };
    let (sealed, summary) = run_row_number(
        input(&uri, request("http-window", &columns)),
        spec,
        options,
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap();
    let (got, _, _) = read_row_number(out.0.as_ref(), &sealed, &out.1)
        .await
        .unwrap();
    let expected = oracle(
        &uri,
        None,
        "SELECT id, p, o, payload, ROW_NUMBER() OVER (PARTITION BY p ORDER BY o ASC NULLS LAST, id ASC) AS row_number FROM t",
    )
    .await;
    assert!(
        typed_multiset(&expected[0].schema(), std::slice::from_ref(&got))
            == typed_multiset(&expected[0].schema(), &expected),
        "http window: typed rows differ"
    );
    assert!(summary
        .tasks
        .iter()
        .all(|t| t.endpoint.as_deref() == Some(native.as_str())));
    assert_eq!(summary.stage("window").unwrap().redelivered, 1);
    scratch.assert_clean("native executor scratch");
}

/// A narrow table whose one row group (1.3M rows of `id bigint, k int, v double`, ~26 MB)
/// exceeds a 4 MiB leaf buffer ([`native_request`]): its scan task is placed natively.
fn native_request(query_id: &str, projection: &[&str]) -> ScanRequest {
    let mut request = request(query_id, projection);
    request.limits.max_buffered_bytes = 4 << 20;
    request
}

fn narrow_native_table() -> (tempfile::TempDir, String) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("k", DataType::Int32, true),
        Field::new("v", DataType::Float64, true),
    ]));
    let n = 1_300_000i64;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(0..n)),
            Arc::new(Int32Array::from_iter_values((0..n).map(|i| (i % 7) as i32))),
            Arc::new(Float64Array::from_iter_values(
                (0..n).map(|i| ((i * 7919) % 100_003) as f64),
            )),
        ],
    )
    .unwrap();
    write_table(
        &[batch],
        delta_schema(&[("id", "long"), ("k", "integer"), ("v", "double")]),
        n as usize,
        None,
    )
}

/// O3: exchange parts fit what their consumer can hold at the planners' **default** settings:
/// every exchange sink's hard part ceiling (twice its target) times the parts a consumer holds
/// of one input (the part verified at three times its size, three more alive) fits half the
/// consumer's buffer, for both sides of a join together and for a sort's or window's one input.
/// On 4b786d7 a native exchange task kept its 32 MiB target (a 64 MiB ceiling).
#[tokio::test(flavor = "multi_thread")]
async fn exchange_parts_fit_their_consumers_at_default_settings() {
    use axon_scan_coordinator::{
        default_sort_limits, plan_join, plan_order_by, plan_row_number, JoinSpec, Placement,
        ScanCoordinator,
    };
    let (_dir, uri) = narrow_native_table();
    let store = store_from_url(&delta_kernel::try_parse_uri(&uri).unwrap()).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let coordinator = ScanCoordinator::new(&uri, engine, store);
    let ceiling = |sink: &axon_scan_task::v3::SinkSpecV3| {
        (2 * sink.part_target_bytes).min(sink.limits.max_bytes)
    };
    const HOLD: u64 = 3 + 3;
    // The join: both sides at once within half the join's buffer.
    let mut spec = JoinSpec::new(format!("{AUTHORIZED}parts-join/"), 4, &["id"], &["id"]);
    spec.output_names = Some(vec!["lid".into(), "k".into(), "rid".into(), "v".into()]);
    let join = plan_join(
        (&coordinator, native_request("parts", &["id", "k"])),
        (&coordinator, native_request("parts", &["id", "v"])),
        spec,
    )
    .await
    .unwrap();
    let join_buffer = JoinSpec::default_join_limits().max_buffered_bytes;
    for side in [
        axon_scan_task::v3::JoinSideV3::Left,
        axon_scan_task::v3::JoinSideV3::Right,
    ] {
        let stage = join.stage(side);
        assert!(stage.tasks.iter().any(|t| t.placement == Placement::Native));
        for task in &stage.tasks {
            assert!(
                2 * HOLD * ceiling(&task.sink) <= join_buffer / 2,
                "join exchange part ceiling {} does not fit the join's {join_buffer}-byte \
                 buffer with both sides",
                ceiling(&task.sink)
            );
        }
    }
    // ORDER BY and ROW_NUMBER: one input within half the task's buffer.
    let sort_buffer = default_sort_limits().max_buffered_bytes;
    let sort = plan_order_by(
        &coordinator,
        native_request("parts", &["id", "v"]),
        OrderBySpec::new(
            format!("{AUTHORIZED}parts-sort/"),
            vec![asc("v"), asc("id")],
            2,
        ),
    )
    .await
    .unwrap();
    let window = plan_row_number(
        &coordinator,
        native_request("parts", &["id", "k", "v"]),
        RowNumberSpec::new(
            format!("{AUTHORIZED}parts-window/"),
            4,
            &["k"],
            vec![asc("v")],
            vec![asc("id")],
        ),
    )
    .await
    .unwrap();
    for stage in [&sort.exchange, &window.exchange] {
        assert!(stage.tasks.iter().all(|t| t.placement == Placement::Native));
        for task in &stage.tasks {
            assert!(
                HOLD * ceiling(&task.sink) <= sort_buffer / 2,
                "exchange part ceiling {} does not fit the consumer's {sort_buffer}-byte buffer",
                ceiling(&task.sink)
            );
        }
    }
}

/// O3: at default settings, a native exchange of narrow rows (~26 MB in one scan task) is read
/// by the sort and window tasks without a verification refusal, and matches the oracle. On
/// 4b786d7 the exchange wrote one ~27 MB part, which a sort task (32 MiB buffer) refused.
#[tokio::test(flavor = "multi_thread")]
async fn default_settings_read_a_native_exchange_of_narrow_rows() {
    let (_dir, uri) = narrow_native_table();
    let scratch = Scratch::new();
    let out = output();
    let order = vec![asc("v"), asc("id")];
    let (sealed, summary) = run_order_by(
        input(&uri, native_request("narrow-sort", &["id", "v"])),
        OrderBySpec::new(format!("{AUTHORIZED}narrow-sort/"), order.clone(), 2),
        scratch.options(),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap();
    let (got, _, _) = read_sorted(out.0.as_ref(), &sealed, &out.1).await.unwrap();
    print("narrow default sort", &summary);
    assert_eq!(summary.exchange.placement.native, summary.exchange.tasks);
    assert!(
        summary.exchange.parts > 1,
        "the exchange wrote parts its consumer can hold"
    );
    let expected = oracle(&uri, None, &order_sql(&["id", "v"], &order)).await;
    assert_same_sequence("narrow default sort", &got, &expected);
    let (sealed, summary) = run_row_number(
        input(&uri, native_request("narrow-window", &["id", "k", "v"])),
        RowNumberSpec::new(
            format!("{AUTHORIZED}narrow-window/"),
            4,
            &["k"],
            vec![asc("v")],
            vec![asc("id")],
        ),
        scratch.options(),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap();
    assert_eq!(summary.exchange.placement.native, summary.exchange.tasks);
    let (got, _, _) = read_row_number(out.0.as_ref(), &sealed, &out.1)
        .await
        .unwrap();
    assert_eq!(got.num_rows(), 1_300_000);
    let expected = oracle(
        &uri,
        None,
        "SELECT id, k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v ASC NULLS LAST, id ASC NULLS LAST) AS row_number FROM t",
    )
    .await;
    assert!(
        typed_multiset(&expected[0].schema(), std::slice::from_ref(&got))
            == typed_multiset(&expected[0].schema(), &expected),
        "narrow default window: typed rows differ"
    );
    scratch.assert_clean("narrow defaults");
}

/// NB1: the ORDER BY exchange routes on the first projected integer or string column wherever it
/// is: a `(price double, id bigint)` projection routes on `id` and sorts by `price`. A
/// projection with no such column (floats only) is a typed planning refusal (a keyless exchange
/// is not supported yet).
#[tokio::test(flavor = "multi_thread")]
async fn order_by_routes_on_the_first_eligible_projected_column() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("price", DataType::Float64, true),
        Field::new("id", DataType::Int64, true),
    ]));
    let batches: Vec<RecordBatch> = (0..2i64)
        .map(|f| {
            let ids: Vec<i64> = (f * 500..(f + 1) * 500).collect();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Float64Array::from(
                        ids.iter()
                            .map(|i| (i % 17 != 0).then(|| ((i * 31) % 113) as f64 / 4.0))
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from(ids)),
                ],
            )
            .unwrap()
        })
        .collect();
    let (_dir, uri) = write_table(
        &batches,
        delta_schema(&[("price", "double"), ("id", "long")]),
        250,
        None,
    );
    let scratch = Scratch::new();
    let out = output();
    let order = vec![key("price", true, false), asc("id")];
    let (got, _, summary) = order_by(
        &uri,
        &["price", "id"],
        OrderBySpec::new(format!("{AUTHORIZED}eligible/"), order.clone(), 3),
        scratch.options(),
        &out,
    )
    .await
    .unwrap();
    let expected = oracle(&uri, None, &order_sql(&["price", "id"], &order)).await;
    assert_same_sequence("first eligible column", &got, &expected);
    assert!(summary.exchange.tasks > 1);
    // Floats only: refused before anything starts.
    let error = run_order_by(
        input(&uri, request("floats-only", &["price"])),
        OrderBySpec::new(format!("{AUTHORIZED}floats-only/"), vec![asc("price")], 2),
        scratch.options(),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            SortRunError::Plan(PlanError::UnsupportedSortKey { .. })
        ),
        "{error}"
    );
    scratch.assert_clean("eligible");
}

/// `(g, payload)` rows of a batch (`g` int, `payload` string).
fn group_rows(batch: &RecordBatch) -> Vec<(Option<i32>, String)> {
    use arrow_array::cast::AsArray as _;
    let g = batch
        .column_by_name("g")
        .unwrap()
        .as_primitive::<arrow_array::types::Int32Type>();
    let payload = batch.column_by_name("payload").unwrap().as_string::<i32>();
    (0..batch.num_rows())
        .map(|i| {
            (
                (!arrow_array::Array::is_null(g, i)).then(|| g.value(i)),
                payload.value(i).to_string(),
            )
        })
        .collect()
}

/// TEST GAP 2: a top-k cut through tie groups that span runs, with no unique tie key. Groups of
/// `g` (300, 900, 200, 1,200, 400 rows) are spread over four files (four runs); `ORDER BY g`
/// with an OFFSET inside a group and a LIMIT ending inside the same or the next group. The
/// boundary groups' row counts equal the oracle's, every returned boundary row belongs to its
/// original group, and every whole group matches as a multiset.
#[tokio::test(flavor = "multi_thread")]
async fn top_k_cuts_tie_groups_that_span_runs() {
    use std::collections::BTreeMap;
    let sizes = [300usize, 900, 200, 1200, 400];
    let mut rows: Vec<(i32, String)> = Vec::new();
    for (g, &n) in sizes.iter().enumerate() {
        for i in 0..n {
            rows.push((g as i32, format!("g{g}-r{i}")));
        }
    }
    // Interleave the groups over four files, so every group spans every run.
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int32, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let batches: Vec<RecordBatch> = (0..4)
        .map(|f| {
            let mine: Vec<&(i32, String)> = rows.iter().skip(f).step_by(4).collect();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(
                        mine.iter().map(|r| r.0).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(
                        mine.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap()
        })
        .collect();
    let (_dir, uri) = write_table(
        &batches,
        delta_schema(&[("g", "integer"), ("payload", "string")]),
        300,
        None,
    );
    let original: BTreeMap<Option<i32>, Vec<String>> = kernel_scan(&uri, None)
        .iter()
        .flat_map(group_rows)
        .fold(BTreeMap::new(), |mut m, (g, p)| {
            m.entry(g).or_insert_with(Vec::new).push(p);
            m
        });
    let scratch = Scratch::new();
    // Group 1 spans [300, 1200), group 3 [1400, 2600).
    for (offset, limit) in [(700u64, 300u64), (1000, 600)] {
        let out = output();
        let mut spec = OrderBySpec::new(
            format!("{AUTHORIZED}tie-cut-{offset}-{limit}/"),
            vec![asc("g")],
            4,
        );
        spec.fan_in = 2;
        spec.offset = offset;
        spec.limit = Some(limit);
        spec.sort = Some(small_limits(256 << 10));
        let (got, _, summary) = order_by(&uri, &["g", "payload"], spec, scratch.options(), &out)
            .await
            .unwrap();
        assert_eq!(summary.runs, 4);
        let expected = oracle(
            &uri,
            None,
            &format!(
                "SELECT g, payload FROM t ORDER BY g ASC NULLS LAST LIMIT {limit} OFFSET {offset}"
            ),
        )
        .await;
        let ours = group_rows(&got);
        let theirs: Vec<_> = expected.iter().flat_map(group_rows).collect();
        assert_eq!(ours.len(), theirs.len(), "offset {offset} limit {limit}");
        // The keys are in order, and each key's count is the oracle's (the cut positions).
        assert!(ours.windows(2).all(|w| w[0].0 <= w[1].0));
        let counts = |rows: &[(Option<i32>, String)]| {
            rows.iter().fold(BTreeMap::new(), |mut m, (g, _)| {
                *m.entry(*g).or_insert(0usize) += 1;
                m
            })
        };
        assert_eq!(counts(&ours), counts(&theirs), "boundary-key counts");
        let first = ours.first().unwrap().0;
        let last = ours.last().unwrap().0;
        // Every returned row consumes one occurrence of its own in the original group (a
        // multiset): a duplicated payload cannot stand in for a missing one.
        let mut remaining: BTreeMap<(Option<i32>, &String), usize> = BTreeMap::new();
        for (g, payloads) in &original {
            for payload in payloads {
                *remaining.entry((*g, payload)).or_insert(0) += 1;
            }
        }
        for (g, payload) in &ours {
            let left = remaining
                .get_mut(&(*g, payload))
                .unwrap_or_else(|| panic!("{payload} is not in its original group {g:?}"));
            assert!(
                *left > 0,
                "{payload} returned more often than group {g:?} holds it"
            );
            *left -= 1;
        }
        // Whole groups (not cut) are identical multisets.
        for g in counts(&ours).keys().filter(|g| **g != first && **g != last) {
            let mut a: Vec<_> = ours.iter().filter(|r| r.0 == *g).map(|r| &r.1).collect();
            let mut b: Vec<_> = theirs.iter().filter(|r| r.0 == *g).map(|r| &r.1).collect();
            a.sort();
            b.sort();
            assert_eq!(a, b, "group {g:?}");
        }
        // Each cut group really was cut.
        assert!(counts(&ours)[&first] < original[&first].len());
        assert!(counts(&ours)[&last] < original[&last].len());
    }
    scratch.assert_clean("tie cut");
}

/// TEST GAP 3: ROW_NUMBER over composite PARTITION BY keys `(g string, p int)` with partial
/// NULLs (either key, both, neither), at P = 8: identical to the oracle, and every output row,
/// hashed independently with `partition_of` over its coerced keys, is in its part's partition.
#[tokio::test(flavor = "multi_thread")]
async fn row_number_over_composite_partition_keys_with_partial_nulls() {
    use arrow_array::cast::AsArray as _;
    use axon_scan_task::{partition_of, ScalarV1};
    let (_dir, uri) = window_table();
    let scratch = Scratch::new();
    let out = output();
    let columns = ["id", "p", "g", "o"];
    let mut spec = RowNumberSpec::new(
        format!("{AUTHORIZED}composite/"),
        8,
        &["g", "p"],
        vec![key("o", true, true)],
        vec![asc("id")],
    );
    spec.output_name = "rn".into();
    let (sealed, _) = run_row_number(
        input(&uri, request("composite", &columns)),
        spec,
        scratch.options(),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .unwrap();
    let (got, parts, _) = read_row_number(out.0.as_ref(), &sealed, &out.1)
        .await
        .unwrap();
    let expected = oracle(
        &uri,
        None,
        "SELECT id, p, g, o, ROW_NUMBER() OVER (PARTITION BY g, p ORDER BY o DESC NULLS FIRST, \
         id ASC NULLS LAST) AS rn FROM t",
    )
    .await;
    assert!(
        typed_multiset(&expected[0].schema(), std::slice::from_ref(&got))
            == typed_multiset(&expected[0].schema(), &expected),
        "composite keys: typed rows differ"
    );
    let mut nulls = [0usize; 4];
    for part in &parts {
        for batch in &part.batches {
            let p = batch
                .column_by_name("p")
                .unwrap()
                .as_primitive::<arrow_array::types::Int32Type>();
            let g = batch.column_by_name("g").unwrap().as_string::<i32>();
            for i in 0..batch.num_rows() {
                let gk = if arrow_array::Array::is_null(g, i) {
                    ScalarV1::Null
                } else {
                    ScalarV1::Utf8(g.value(i).to_string())
                };
                let pk = if arrow_array::Array::is_null(p, i) {
                    ScalarV1::Null
                } else {
                    ScalarV1::Int64(i64::from(p.value(i)))
                };
                nulls[usize::from(gk == ScalarV1::Null) * 2 + usize::from(pk == ScalarV1::Null)] +=
                    1;
                assert_eq!(
                    partition_of(&[gk, pk], 8),
                    part.partition,
                    "a row in the wrong partition"
                );
            }
        }
    }
    assert!(
        nulls.iter().all(|n| *n > 0),
        "every NULL combination occurs: {nulls:?}"
    );
    scratch.assert_clean("composite");
}

/// P4, Q4: at the default fan-in (16) and limits, the planner sizes run parts so a merge cursor
/// can hold everything it holds at once (the part verified at three times its size, the parts
/// behind DataFusion's current batch and the channel slot, those two batch copies, and the
/// order check's retained key of the last row: eight part ceilings) within its share of the
/// cursors' half of the buffer. On 3cbb0ac runs were sized for four (a 256 KiB ceiling:
/// 16 x 7 x 256 KiB = 28 MiB over the 16 MiB half); bfb9312 sized for seven.
#[tokio::test(flavor = "multi_thread")]
async fn run_parts_fit_merge_cursors_at_the_default_fan_in() {
    use axon_scan_coordinator::{
        default_sort_limits, plan_order_by, ScanCoordinator, DEFAULT_MERGE_FAN_IN,
    };
    let (_dir, uri) = typed_table(2, 400, None);
    let store = store_from_url(&delta_kernel::try_parse_uri(&uri).unwrap()).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let coordinator = ScanCoordinator::new(&uri, engine, store);
    let spec = OrderBySpec::new(format!("{AUTHORIZED}cursor-holds/"), vec![asc("id")], 8);
    assert_eq!(spec.fan_in, DEFAULT_MERGE_FAN_IN);
    let plan = plan_order_by(&coordinator, request("cursor-holds", ALL), spec)
        .await
        .unwrap();
    let half = default_sort_limits().max_buffered_bytes / 2;
    let fan_in = u64::from(DEFAULT_MERGE_FAN_IN);
    for sink in plan
        .sorts
        .iter()
        .map(|s| &s.sink)
        .chain(
            plan.passes
                .iter()
                .flat_map(|p| p.tasks.iter().map(|t| &t.sink)),
        )
        .filter(|s| s.output == axon_scan_task::v3::OutputKindV3::SortedRunExchange)
    {
        let ceiling = (2 * sink.part_target_bytes).min(sink.limits.max_bytes);
        assert!(
            fan_in * 8 * ceiling <= half,
            "run part ceiling {ceiling}: {fan_in} cursors holding eight each exceed {half}"
        );
    }
}
