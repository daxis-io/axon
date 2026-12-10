//! Remote partitioned reducers (contract version 3, two stages over object storage) against
//! DataFusion 56 over the Delta Kernel's own `Scan::execute`: high-cardinality GROUP BY at
//! P = 8 and 64, exact COUNT(DISTINCT) (global and grouped, NULLs, deletion vectors, split
//! files), high-precision decimal SUM/AVG, hot-group skew (exact, or a typed cap failure that
//! publishes nothing), a reducer killed mid-run and rerun alone from the sealed inputs, empty
//! input, a Worker refusing a reducer, and both stages over HTTP executors.
use std::future::IntoFuture;
use std::sync::Arc;

use arrow_array::{Array, Decimal128Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{
    read_reduce, run_reduce, Executor, ReduceFaults, ReduceOptions, ReduceRunError, ReduceSummary,
    ReducedPart, SealedReduce,
};
use axon_leaf_client::LeafClient;
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{ReduceSpec, ScanRequest};
use axon_scan_task::v3::{
    ExecutionRecordV3, ExecutionStateV3, FinalAggregateLimitsV3, ObjectRefV3, OutputRootV3,
};
use axon_scan_task::{
    partition_of, AggFuncV2, AggSpecV2, LeafErrorKindV1, PartialAggSpecV2, ScalarV1, TaskLimitsV2,
};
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
const SECRET: &str = "reduce-secret";

fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        arrow_cast::display::array_value_to_string(column.as_ref(), row).unwrap()
                    })
                    .collect(),
            );
        }
    }
    rows.sort();
    rows
}

fn types(batch: &RecordBatch) -> Vec<(DataType, bool)> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| (f.data_type().clone(), f.is_nullable()))
        .collect()
}

/// Loads the kernel's own scan (deletion vectors applied) into DataFusion and runs `sql` on `t`.
async fn oracle(uri: &str, sql: &str) -> Vec<RecordBatch> {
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
    let schema = batches
        .first()
        .map(|b| b.schema())
        .unwrap_or_else(|| Arc::new(Schema::empty()));
    context
        .register_table(
            "t",
            Arc::new(MemTable::try_new(schema, vec![batches]).unwrap()),
        )
        .unwrap();
    context.sql(sql).await.unwrap().collect().await.unwrap()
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
        json!({"metaData":{"id":"v3-reduce-oracle","format":{"provider":"parquet","options":{}},"schemaString":delta_schema.to_string(),"partitionColumns":[],"configuration":{"delta.enableDeletionVectors":"true"}}}),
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

fn long_table(columns: &[&str]) -> Value {
    json!({"type":"struct","fields": columns.iter().map(|c| json!({"name":c,"type":"long","nullable":true,"metadata":{}})).collect::<Vec<_>>()})
}

fn spec(group_by: &[&str], aggs: &[(AggFuncV2, Option<&str>, &str)]) -> PartialAggSpecV2 {
    PartialAggSpecV2 {
        group_by: group_by.iter().map(|s| s.to_string()).collect(),
        aggs: aggs
            .iter()
            .map(|(func, column, alias)| AggSpecV2 {
                func: *func,
                column: column.map(str::to_string),
                alias: alias.to_string(),
            })
            .collect(),
    }
}

fn request(
    query_id: &str,
    projection: &[&str],
    aggregate: PartialAggSpecV2,
    max_groups: u64,
    max_distinct_values: u64,
    target_task_bytes: u64,
) -> ScanRequest {
    ScanRequest {
        query_id: query_id.into(),
        snapshot_version: None,
        projection: projection.iter().map(|s| s.to_string()).collect(),
        predicate: None,
        aggregate: Some(aggregate),
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups,
            max_output_bytes: 256 << 20,
            deadline_ms: 120_000,
            max_distinct_values,
        },
        output_partitions: None,
        target_task_bytes,
    }
}

fn output() -> (Arc<dyn CommitStore>, OutputRootV3) {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    (store, OutputRootV3::parse(AUTHORIZED).unwrap())
}

fn table_store(uri: &str) -> Arc<dyn ObjectStore> {
    store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap()
}

fn fixture(table: &str) -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data")
        .join(table)
        .canonicalize()
        .unwrap();
    format!("file://{}/", dir.display())
}

struct Reduced {
    sealed: SealedReduce,
    summary: ReduceSummary,
    batch: RecordBatch,
    parts: Vec<ReducedPart>,
}

async fn reduce(
    uri: &str,
    request: ScanRequest,
    spec: ReduceSpec,
    options: ReduceOptions,
    out: &(Arc<dyn CommitStore>, OutputRootV3),
) -> Result<Reduced, ReduceRunError> {
    let (sealed, summary) = run_reduce(
        uri,
        request,
        spec,
        options,
        table_store(uri),
        out.0.clone(),
        out.1.clone(),
    )
    .await?;
    let (batch, parts, totals) = read_reduce(out.0.as_ref(), &sealed, &out.1)
        .await
        .expect("verified readback");
    let f = &summary.final_stage;
    assert_eq!(
        (totals.tasks, totals.parts, totals.rows, totals.bytes),
        (f.tasks, f.parts, f.rows, f.bytes),
        "readback totals are the final seal's"
    );
    // Exactly one accepted receipt per planned task of each stage.
    assert_eq!(summary.partial.accepted, summary.partial.tasks);
    assert_eq!(f.accepted, f.tasks);
    assert_eq!(f.tasks, u64::from(sealed.num_partitions));
    // Results carry receipt references, never rows or states.
    for stage in [&summary.partial, f] {
        assert!(stage.max_result_bytes < 2048, "{stage:?}");
    }
    // Every output part is its reducer's partition, and each reducer wrote only its own.
    for part in &parts {
        let reducer = &summary.reducers[part.partition as usize];
        assert_eq!(part.task_id, reducer.task_id);
    }
    Ok(Reduced {
        sealed,
        summary,
        batch,
        parts,
    })
}

/// Every output row's Int64 group key hashes to the part's partition.
fn assert_rows_in_partition(parts: &[ReducedPart], key: usize, num_partitions: u32) {
    for part in parts {
        for batch in &part.batches {
            let keys = batch
                .column(key)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..keys.len() {
                let scalar = if keys.is_null(row) {
                    ScalarV1::Null
                } else {
                    ScalarV1::Int64(keys.value(row))
                };
                assert_eq!(partition_of(&[scalar], num_partitions), part.partition);
            }
        }
    }
}

fn print_reducers(label: &str, summary: &ReduceSummary, groups: usize) {
    let p = summary.reducers.len();
    eprintln!(
        "{label}: stage1 tasks={} attempts={} parts={} groups={} bytes={} wall_ms={} | stage2 \
         reducers={p} attempts={} parts={} rows={} bytes={} wall_ms={} | ideal groups/reducer={:.0}",
        summary.partial.tasks,
        summary.partial.attempts,
        summary.partial.parts,
        summary.partial.rows,
        summary.partial.bytes,
        summary.partial.wall.as_millis(),
        summary.final_stage.attempts,
        summary.final_stage.parts,
        summary.final_stage.rows,
        summary.final_stage.bytes,
        summary.final_stage.wall.as_millis(),
        groups as f64 / p.max(1) as f64
    );
    for r in summary.reducers.iter().take(8) {
        let m = &r.metrics;
        eprintln!(
            "  partition={} fence={} attempts={} input_tasks={} input_parts={} input_bytes={} \
             input_groups={} peak_groups={} peak_distinct_values={} peak_state_bytes={} \
             output_rows={} output_parts={} peak_buffered_bytes={}",
            r.partition,
            r.fence,
            r.attempts,
            m.input_tasks,
            m.input_parts,
            m.input_bytes,
            m.input_groups,
            m.peak_groups,
            m.peak_distinct_values,
            m.peak_state_bytes,
            m.output_rows,
            m.output_parts,
            m.peak_buffered_bytes
        );
    }
}

const FILES: usize = 4;
const ROWS_PER_FILE: usize = 32_768;
const KEYS: i64 = 110_000;

/// 4 files x 32768 rows: `k = id % 110000` (null every 997th row), `v = id % 13` (null every
/// 7th). The first file's DV deletes rows that straddle row groups.
fn high_cardinality_table() -> (tempfile::TempDir, String) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batches: Vec<RecordBatch> = (0..FILES)
        .map(|f| {
            let ids = (0..ROWS_PER_FILE).map(|r| (f * ROWS_PER_FILE + r) as i64);
            let k: Int64Array = ids
                .clone()
                .map(|id| (id % 997 != 5).then_some(id % KEYS))
                .collect();
            let v: Int64Array = ids.map(|id| (id % 7 != 3).then_some(id % 13)).collect();
            RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(v)]).unwrap()
        })
        .collect();
    write_table(
        &batches,
        long_table(&["k", "v"]),
        4096,
        Some(&[0, 4095, 4096, 8191, 20_000, 32_767]),
    )
}

fn high_cardinality_aggregate() -> PartialAggSpecV2 {
    spec(
        &["k"],
        &[
            (AggFuncV2::CountStar, None, "n"),
            (AggFuncV2::CountDistinct, Some("v"), "d"),
            (AggFuncV2::Sum, Some("v"), "s"),
        ],
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn high_cardinality_group_by_reduces_remotely_per_partition() {
    let (_dir, uri) = high_cardinality_table();
    let sql = "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY k";
    let expected = oracle(&uri, sql).await;
    let expected_rows = rows(&expected);
    let groups = expected_rows.len();
    assert!(groups >= 100_000, "{groups} groups");
    for p in [8u32, 64] {
        let req = request(
            &format!("hc-{p}"),
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        );
        // Task ids derive from the plan identity, which includes the partitioning.
        let mut probe = req.clone();
        probe.output_partitions = Some(p);
        let ids: Vec<String> = axon_scan_coordinator::plan_scan(&uri, probe)
            .await
            .unwrap()
            .tasks
            .iter()
            .map(|t| t.task.task_id().to_string())
            .collect();
        let out = output();
        let options = ReduceOptions {
            max_concurrency: 6,
            reducer_concurrency: 4,
            faults: ReduceFaults {
                duplicate_invocation: [ids[1].clone(), ids[9].clone()].into(),
                duplicate_delivery: [ids[0].clone()].into(),
                lose_first_answer: [ids[2].clone()].into(),
                duplicate_reducer_invocation: [1].into(),
                duplicate_reducer_delivery: [2].into(),
                ..ReduceFaults::default()
            },
            ..ReduceOptions::default()
        };
        let got = reduce(
            &uri,
            req,
            ReduceSpec::new(format!("{AUTHORIZED}hc-{p}/"), p),
            options,
            &out,
        )
        .await
        .unwrap();
        print_reducers(&format!("P={p}"), &got.summary, groups);
        assert_eq!(types(&got.batch), types(&expected[0]));
        assert_eq!(
            rows(std::slice::from_ref(&got.batch)),
            expected_rows,
            "P={p}"
        );
        let s = &got.summary;
        assert!(s.partial.tasks >= 32, "one row group per task");
        // Stage 1: one extra fence for the lost answer; duplicates refused or acknowledged.
        assert_eq!(s.partial.attempts, s.partial.tasks + 1);
        assert_eq!((s.partial.refused, s.partial.dropped), (2, 1));
        assert_eq!(s.partial.redelivered, 1);
        // Stage 2: one reducer per partition, each exactly once.
        assert_eq!(s.reducers.len(), p as usize);
        assert_eq!(s.final_stage.attempts, u64::from(p));
        assert_eq!((s.final_stage.refused, s.final_stage.redelivered), (1, 1));
        assert_eq!(s.final_stage.rows, groups as u64);
        let peaks: Vec<u64> = s.reducers.iter().map(|r| r.metrics.peak_groups).collect();
        assert_eq!(peaks.iter().sum::<u64>(), groups as u64);
        let ideal = groups as f64 / f64::from(p);
        let (max, min) = (
            *peaks.iter().max().unwrap() as f64,
            *peaks.iter().min().unwrap() as f64,
        );
        assert!(max <= ideal * 1.10, "P={p}: max {max} vs ideal {ideal}");
        assert!(min >= ideal * 0.90, "P={p}: min {min} vs ideal {ideal}");
        for r in &s.reducers {
            // Every reducer read every task's slice of its partition, and only that.
            assert_eq!(r.metrics.output_rows, r.metrics.peak_groups);
            assert_eq!(r.metrics.input_tasks, s.partial.tasks);
            assert_eq!(r.fence, 1);
        }
        let input_groups: u64 = s.reducers.iter().map(|r| r.metrics.input_groups).sum();
        assert_eq!(
            input_groups, s.partial.rows,
            "every sealed state merged exactly once"
        );
        assert_rows_in_partition(&got.parts, 0, p);
    }

    // A per-reducer cap of 16,384 groups cannot hold the query in one reducer, but does at P=8.
    for (p, ok) in [(1u32, false), (8, true)] {
        let out = output();
        let mut spec = ReduceSpec::new(format!("{AUTHORIZED}cap-{p}/"), p);
        spec.reducer = Some(FinalAggregateLimitsV3 {
            max_groups: 16_384,
            max_distinct_values: 1 << 22,
            max_part_bytes: 64 << 20,
            max_buffered_bytes: 256 << 20,
        });
        let req = request(
            &format!("cap-{p}"),
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        );
        match (
            ok,
            reduce(&uri, req, spec, ReduceOptions::default(), &out).await,
        ) {
            (true, Ok(got)) => {
                assert!(got
                    .summary
                    .reducers
                    .iter()
                    .all(|r| r.metrics.peak_groups <= 16_384));
                assert_eq!(rows(&[got.batch]), expected_rows);
            }
            (false, Err(e)) => {
                assert_eq!(e.task_kind(), Some(&LeafErrorKindV1::LimitExceeded), "{e}");
                assert_not_published(&out, &format!("{AUTHORIZED}cap-{p}/"), &format!("cap-{p}"))
                    .await;
            }
            (ok, other) => panic!("P={p} expected ok={ok}, got {:?}", other.map(|r| r.summary)),
        }
    }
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

#[tokio::test(flavor = "multi_thread")]
async fn count_distinct_matches_datafusion_on_delta_fixtures() {
    let mode_name = "table-with-columnmapping-mode-name";
    let mut cases: Vec<(&str, &str, Option<&str>)> = vec![
        ("table-with-dv-small", "value", None),
        ("multi-rg-dv", "value", None),
        ("multi-rg-dv", "id", Some("value")),
        ("basic_partitioned", "number", Some("letter")),
        ("dv-with-columnmapping", "col1", Some("part")),
        (
            "table-with-columnmapping-mode-id",
            "decimal",
            Some("ByteType"),
        ),
    ];
    for column in [
        "StringType",
        "BinaryType",
        "DateType",
        "TimestampType",
        "decimal",
        "DoubleType",
    ] {
        cases.push((mode_name, column, None));
        cases.push((mode_name, column, Some("BooleanType")));
    }
    for (table, column, group) in cases {
        let uri = fixture(table);
        let (select, group_by, suffix) = match group {
            Some(g) => (format!("\"{g}\", "), vec![g], format!(" GROUP BY \"{g}\"")),
            None => (String::new(), vec![], String::new()),
        };
        let sql = format!(
            "SELECT {select}COUNT(DISTINCT \"{column}\") AS d, COUNT(\"{column}\") AS c, \
             COUNT(*) AS n FROM t{suffix}"
        );
        let expected = oracle(&uri, &sql).await;
        let aggregate = spec(
            &group_by,
            &[
                (AggFuncV2::CountDistinct, Some(column), "d"),
                (AggFuncV2::Count, Some(column), "c"),
                (AggFuncV2::CountStar, None, "n"),
            ],
        );
        let projection: Vec<&str> = match group {
            Some(g) if g != column => vec![column, g],
            _ => vec![column],
        };
        for p in [1u32, 8] {
            // One row group per task, so the DV file of `multi-rg-dv` is split.
            let req = request(
                &format!("cd-{p}"),
                &projection,
                aggregate.clone(),
                1000,
                10_000,
                1,
            );
            if table == "multi-rg-dv" {
                let plan = axon_scan_coordinator::plan_scan(&uri, req.clone())
                    .await
                    .unwrap();
                assert!(plan.stats.split_files > 0, "the DV file is split");
            }
            let out = output();
            let got = reduce(
                &uri,
                req,
                ReduceSpec::new(format!("{AUTHORIZED}cd/"), p),
                ReduceOptions::default(),
                &out,
            )
            .await
            .unwrap_or_else(|e| panic!("{table}: {sql}: {e}"));
            assert_eq!(types(&got.batch), types(&expected[0]), "{table}: {sql}");
            assert_eq!(rows(&[got.batch]), rows(&expected), "{table}: {sql} P={p}");
            // A global aggregate has one group: one reducer, single partitioning.
            if group.is_none() {
                assert_eq!(got.sealed.num_partitions, 1);
            } else {
                assert_eq!(got.sealed.num_partitions, p);
            }
        }
    }
}

/// `x decimal(36,2)` near its maximum (a 2000-row sum has 40 digits), `y decimal(26,2)`,
/// `z decimal(10,2)`, grouped by `g` (0..10, null every 11th row); `y` and `z` have NULLs.
fn decimal_table() -> (tempfile::TempDir, String) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("x", DataType::Decimal128(36, 2), true),
        Field::new("y", DataType::Decimal128(26, 2), true),
        Field::new("z", DataType::Decimal128(10, 2), true),
    ]));
    let batches: Vec<RecordBatch> = (0..2)
        .map(|f| {
            let ids: Vec<i64> = (0..1000).map(|r| f * 1000 + r).collect();
            let g: Int64Array = ids
                .iter()
                .map(|i| (i % 11 != 4).then_some(i % 10))
                .collect();
            let x = Decimal128Array::from(
                ids.iter()
                    .map(|i| Some(10i128.pow(36) - 1 - i128::from(*i) * 7_919))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(36, 2)
            .unwrap();
            let y = Decimal128Array::from(
                ids.iter()
                    .map(|i| (i % 5 != 0).then(|| 10i128.pow(25) - i128::from(*i) * 104_729))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(26, 2)
            .unwrap();
            let z = Decimal128Array::from(
                ids.iter()
                    .map(|i| (i % 3 != 0).then(|| i128::from(*i) * 12_345 - 6_000_000))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(10, 2)
            .unwrap();
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(g), Arc::new(x), Arc::new(y), Arc::new(z)],
            )
            .unwrap()
        })
        .collect();
    let delta_schema = json!({"type":"struct","fields":[
        {"name":"g","type":"long","nullable":true,"metadata":{}},
        {"name":"x","type":"decimal(36,2)","nullable":true,"metadata":{}},
        {"name":"y","type":"decimal(26,2)","nullable":true,"metadata":{}},
        {"name":"z","type":"decimal(10,2)","nullable":true,"metadata":{}}]});
    write_table(&batches, delta_schema, 250, Some(&[3, 250, 999]))
}

#[tokio::test(flavor = "multi_thread")]
async fn high_precision_decimal_sum_and_avg_match_datafusion() {
    let (_dir, uri) = decimal_table();
    let projection = ["g", "x", "y", "z"];
    for grouped in [false, true] {
        let (select, group_by, suffix) = if grouped {
            ("g, ", vec!["g"], " GROUP BY g")
        } else {
            ("", vec![], "")
        };
        let aggregate = spec(
            &group_by,
            &[
                (AggFuncV2::Avg, Some("x"), "ax"),
                (AggFuncV2::Sum, Some("x"), "sx"),
                (AggFuncV2::Avg, Some("y"), "ay"),
                (AggFuncV2::Sum, Some("y"), "sy"),
                (AggFuncV2::Avg, Some("z"), "az"),
                (AggFuncV2::Sum, Some("z"), "sz"),
            ],
        );
        let out = output();
        let result = reduce(
            &uri,
            request(
                &format!("dec-{grouped}"),
                &projection,
                aggregate,
                1000,
                1,
                1,
            ),
            ReduceSpec::new(format!("{AUTHORIZED}dec/"), 4),
            ReduceOptions::default(),
            &out,
        )
        .await;
        // SUM(x) of 2000 values near 10^34 needs 38 digits: DataFusion's Decimal128(38, 2) sum
        // overflows, and so does the contract's checked sum (never a wrapped value).
        match result {
            Err(e) => assert_eq!(
                e.task_kind(),
                Some(&LeafErrorKindV1::ArithmeticOverflow),
                "{e}"
            ),
            Ok(got) => panic!(
                "expected the SUM(x) overflow, got {} rows",
                got.batch.num_rows()
            ),
        }
        // Without SUM(x): the Decimal256(76, 2) AVG state of x (p = 36 >= 26) and y (p = 26)
        // crosses the exchange exactly.
        let sql = format!(
            "SELECT {select}AVG(x) AS ax, AVG(y) AS ay, SUM(y) AS sy, AVG(z) AS az, SUM(z) AS sz \
             FROM t{suffix}"
        );
        let expected_ok = oracle(&uri, &sql).await;
        let aggregate = spec(
            &group_by,
            &[
                (AggFuncV2::Avg, Some("x"), "ax"),
                (AggFuncV2::Avg, Some("y"), "ay"),
                (AggFuncV2::Sum, Some("y"), "sy"),
                (AggFuncV2::Avg, Some("z"), "az"),
                (AggFuncV2::Sum, Some("z"), "sz"),
            ],
        );
        for p in [1u32, 4] {
            for size in [1, u64::MAX] {
                let out = output();
                let got = reduce(
                    &uri,
                    request(
                        &format!("dec-{grouped}-{p}-{size}"),
                        &projection,
                        aggregate.clone(),
                        1000,
                        1,
                        size,
                    ),
                    ReduceSpec::new(format!("{AUTHORIZED}dec/"), p),
                    ReduceOptions::default(),
                    &out,
                )
                .await
                .unwrap();
                assert_eq!(types(&got.batch), types(&expected_ok[0]), "{sql}");
                assert_eq!(
                    rows(&[got.batch]),
                    rows(&expected_ok),
                    "{sql} P={p} size={size}"
                );
            }
        }
    }
}

/// Hot-group skew: key 0 holds `HOT` distinct `v` values spread over every row group; every
/// other key (1..2000) holds at most two. Hash partitioning cannot split one key, so key 0's
/// partition carries far more state than the others.
const HOT: i64 = 30_000;

fn hot_table() -> (tempfile::TempDir, String) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batches: Vec<RecordBatch> = (0..4)
        .map(|f| {
            let ids: Vec<i64> = (0..20_000).map(|r| f * 20_000 + r).collect();
            let k: Int64Array = ids
                .iter()
                .map(|id| Some(if id % 2 == 0 { 0 } else { 1 + id % 2000 }))
                .collect();
            let v: Int64Array = ids
                .iter()
                .map(|id| {
                    (id % 101 != 7).then_some(if id % 2 == 0 { (id / 2) % HOT } else { id % 2 })
                })
                .collect();
            RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(v)]).unwrap()
        })
        .collect();
    write_table(
        &batches,
        long_table(&["k", "v"]),
        4096,
        Some(&[1, 2, 4097, 19_999]),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn hot_group_skew_is_exact_or_a_typed_cap_failure() {
    let (_dir, uri) = hot_table();
    let sql = "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d FROM t GROUP BY k";
    let expected = oracle(&uri, sql).await;
    let aggregate = spec(
        &["k"],
        &[
            (AggFuncV2::CountStar, None, "n"),
            (AggFuncV2::CountDistinct, Some("v"), "d"),
        ],
    );
    let hot = partition_of(&[ScalarV1::Int64(0)], 8);
    let out = output();
    let got = reduce(
        &uri,
        request(
            "hot-ok",
            &["k", "v"],
            aggregate.clone(),
            1 << 20,
            1 << 20,
            1,
        ),
        ReduceSpec::new(format!("{AUTHORIZED}hot/"), 8),
        ReduceOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_reducers("hot-group P=8", &got.summary, expected[0].num_rows());
    assert_eq!(rows(std::slice::from_ref(&got.batch)), rows(&expected));
    let distinct: Vec<u64> = got
        .summary
        .reducers
        .iter()
        .map(|r| r.metrics.peak_distinct_values)
        .collect();
    let hot_distinct = distinct[hot as usize];
    let cold_max = distinct
        .iter()
        .enumerate()
        .filter(|(p, _)| *p != hot as usize)
        .map(|(_, d)| *d)
        .max()
        .unwrap();
    assert!(hot_distinct >= HOT as u64 * 9 / 10, "{distinct:?}");
    assert!(
        hot_distinct > 20 * cold_max,
        "the hot partition dominates: {distinct:?}"
    );
    let states: Vec<u64> = got
        .summary
        .reducers
        .iter()
        .map(|r| r.metrics.peak_state_bytes)
        .collect();
    eprintln!("hot partition {hot}: peak_distinct_values={distinct:?} peak_state_bytes={states:?}");

    // A reducer cap above every cold partition but below the hot one fails that reducer with a
    // typed LimitExceeded, before its merge allocates past the cap, and publishes nothing.
    let out = output();
    let mut spec = ReduceSpec::new(format!("{AUTHORIZED}hot-cap/"), 8);
    spec.reducer = Some(FinalAggregateLimitsV3 {
        max_groups: 1 << 20,
        max_distinct_values: HOT as u64 / 2,
        max_part_bytes: 64 << 20,
        max_buffered_bytes: 256 << 20,
    });
    let err = reduce(
        &uri,
        request("hot-cap", &["k", "v"], aggregate, 1 << 20, 1 << 20, 1),
        spec,
        ReduceOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("the hot reducer exceeds its distinct cap");
    match &err {
        ReduceRunError::Task {
            stage,
            task_id,
            kind,
            message,
        } => {
            assert_eq!(stage, "final");
            assert_eq!(task_id, &format!("reduce-{hot:05}"));
            assert_eq!(kind, &LeafErrorKindV1::LimitExceeded);
            assert!(message.contains("distinct"), "{message}");
        }
        other => panic!("expected a typed reducer failure, got {other}"),
    }
    assert_not_published(&out, &format!("{AUTHORIZED}hot-cap/"), "hot-cap").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_reducer_reruns_alone_from_the_sealed_inputs() {
    let (_dir, uri) = high_cardinality_table();
    let expected = oracle(
        &uri,
        "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY k",
    )
    .await;
    let out = output();
    let mut spec = ReduceSpec::new(format!("{AUTHORIZED}rerun/"), 8);
    // Small output parts, so the killed attempt leaves a part behind.
    spec.part_target_bytes = Some(64 << 10);
    spec.reducer_part_target_bytes = Some(64 << 10);
    let options = ReduceOptions {
        faults: ReduceFaults {
            kill_reducer: [3].into(),
            lose_first_reducer_answer: [5].into(),
            ..ReduceFaults::default()
        },
        ..ReduceOptions::default()
    };
    let got = reduce(
        &uri,
        request(
            "rerun",
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        ),
        spec,
        options,
        &out,
    )
    .await
    .unwrap();
    print_reducers("rerun P=8", &got.summary, expected[0].num_rows());
    assert_eq!(rows(&[got.batch]), rows(&expected));
    let s = &got.summary;
    // Stage 1 never reran: one fence per task.
    assert_eq!(s.partial.attempts, s.partial.tasks);
    assert_eq!(s.partial.retries, 0);
    // Only partitions 3 (killed mid-run) and 5 (answer lost) reran, each at fence 2.
    for r in &s.reducers {
        let rerun = r.partition == 3 || r.partition == 5;
        assert_eq!(
            r.attempts,
            if rerun { 2 } else { 1 },
            "partition {}",
            r.partition
        );
        assert_eq!(
            r.fence,
            if rerun { 2 } else { 1 },
            "partition {}",
            r.partition
        );
        assert_eq!(r.metrics.input_tasks, s.partial.tasks);
    }
    assert_eq!((s.final_stage.failed, s.final_stage.dropped), (1, 1));
    assert_eq!(s.final_stage.attempts, 10);
    // The killed attempt's part is in the store under fence 1 but no receipt names it: the
    // published seal's winner for partition 3 is fence 2.
    let prefix = OutputRootV3::parse(&got.sealed.output_root)
        .unwrap()
        .object_prefix();
    let killed = out
        .0
        .list(&format!(
            "{prefix}{}/final/reduce-00003/",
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
    let winners: Vec<_> = got.parts.iter().filter(|p| p.partition == 3).collect();
    assert!(!winners.is_empty());
    // The abandoned attempt's part keys and the winning manifest's are disjoint: the published
    // result never names an object of the killed attempt.
    let abandoned: std::collections::BTreeSet<&str> =
        fence1.iter().map(|o| o.key.as_str()).collect();
    assert!(winners.iter().all(|p| !abandoned.contains(p.key.as_str())));
    assert!(winners
        .iter()
        .all(|p| p.key.contains("/00000000000000000002/")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_over_the_reducer_read_budget_is_a_typed_cap() {
    let (_dir, uri) = high_cardinality_table();
    let out = output();
    let mut spec = ReduceSpec::new(format!("{AUTHORIZED}part-cap/"), 1);
    spec.reducer = Some(FinalAggregateLimitsV3 {
        max_groups: 1 << 20,
        max_distinct_values: 1 << 22,
        max_part_bytes: 1024,
        max_buffered_bytes: 256 << 20,
    });
    let err = reduce(
        &uri,
        request(
            "part-cap",
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        ),
        spec,
        ReduceOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("every input part is over 1 KiB");
    assert_eq!(
        err.task_kind(),
        Some(&LeafErrorKindV1::LimitExceeded),
        "{err}"
    );
    assert!(err.to_string().contains("max_part_bytes"), "{err}");
    assert_not_published(&out, &format!("{AUTHORIZED}part-cap/"), "part-cap").await;
}

/// `k` long, `l` array<long>: rows `(1, NULL)`, `(1, [])`, `(2, [1])`.
fn list_table() -> (tempfile::TempDir, String) {
    use arrow_array::builder::{Int64Builder, ListBuilder};
    let element = Arc::new(Field::new("element", DataType::Int64, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("l", DataType::List(element.clone()), true),
    ]));
    let mut builder = ListBuilder::new(Int64Builder::new()).with_field(element);
    builder.append_null();
    builder.append(true);
    builder.values().append_value(1);
    builder.append(true);
    let l = builder.finish();
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(vec![1i64, 1, 2])), Arc::new(l)],
    )
    .unwrap();
    let delta_schema = json!({"type":"struct","fields":[
        {"name":"k","type":"long","nullable":true,"metadata":{}},
        {"name":"l","type":{"type":"array","elementType":"long","containsNull":true},"nullable":true,"metadata":{}}]});
    write_table(&[batch], delta_schema, 1024, None)
}

#[tokio::test(flavor = "multi_thread")]
async fn count_of_a_list_column_crosses_the_exchange() {
    let (_dir, uri) = list_table();
    for (grouped, sql) in [
        (false, "SELECT COUNT(l) AS c, COUNT(*) AS n FROM t"),
        (
            true,
            "SELECT k, COUNT(l) AS c, COUNT(*) AS n FROM t GROUP BY k",
        ),
    ] {
        let expected = oracle(&uri, sql).await;
        if !grouped {
            // COUNT(l) over [NULL, [], [1]] counts the two non-null lists.
            assert_eq!(
                rows(&expected),
                vec![vec!["2".to_string(), "3".to_string()]]
            );
        }
        let aggregate = spec(
            if grouped { &["k"] } else { &[] },
            &[
                (AggFuncV2::Count, Some("l"), "c"),
                (AggFuncV2::CountStar, None, "n"),
            ],
        );
        let out = output();
        let got = reduce(
            &uri,
            request(
                &format!("list-{grouped}"),
                &["k", "l"],
                aggregate,
                1000,
                1000,
                1,
            ),
            ReduceSpec::new(format!("{AUTHORIZED}list/"), 2),
            ReduceOptions::default(),
            &out,
        )
        .await
        .unwrap();
        assert_eq!(types(&got.batch), types(&expected[0]), "{sql}");
        assert_eq!(rows(&[got.batch]), rows(&expected), "{sql}");
    }
}

/// AVG over integers keeps the contract's exact semantics: a checked Int64 sum divided by the
/// count. DataFusion 56 accumulates integer AVG in Float64, so when values exceed 2^53 the two
/// differ, and Axon's mean is the exact one. This is a documented, deliberate difference.
#[tokio::test(flavor = "multi_thread")]
async fn integer_avg_is_the_exact_sum_divided_by_the_count() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(vec![
            9_007_199_254_740_993i64,
            -9_007_199_254_740_992,
        ]))],
    )
    .unwrap();
    let (_dir, uri) = write_table(&[batch], long_table(&["v"]), 1024, None);
    let expected = oracle(&uri, "SELECT AVG(v) AS a FROM t").await;
    assert_eq!(
        rows(&expected),
        vec![vec!["0.0".to_string()]],
        "DataFusion's f64 sum"
    );
    let out = output();
    let got = reduce(
        &uri,
        request(
            "avg-int",
            &["v"],
            spec(&[], &[(AggFuncV2::Avg, Some("v"), "a")]),
            1000,
            1000,
            1,
        ),
        ReduceSpec::new(format!("{AUTHORIZED}avg-int/"), 1),
        ReduceOptions::default(),
        &out,
    )
    .await
    .unwrap();
    assert_eq!(types(&got.batch), types(&expected[0]));
    assert_eq!(
        rows(&[got.batch]),
        vec![vec!["0.5".to_string()]],
        "Axon's exact mean"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_input_publishes_a_verified_result() {
    use delta_kernel::expressions::{Expression, Scalar};
    let uri = fixture("table-with-dv-small");
    for grouped in [false, true] {
        let aggregate = if grouped {
            spec(&["value"], &[(AggFuncV2::CountStar, None, "n")])
        } else {
            spec(
                &[],
                &[
                    (AggFuncV2::CountStar, None, "n"),
                    (AggFuncV2::CountDistinct, Some("value"), "d"),
                ],
            )
        };
        let mut req = request(
            &format!("empty-{grouped}"),
            &["value"],
            aggregate,
            1000,
            1000,
            1,
        );
        req.predicate = Some(delta_kernel::Predicate::gt(
            Expression::column(["value"]),
            Expression::Literal(Scalar::Integer(1_000_000)),
        ));
        let out = output();
        let got = reduce(
            &uri,
            req,
            ReduceSpec::new(format!("{AUTHORIZED}empty/"), 4),
            ReduceOptions::default(),
            &out,
        )
        .await
        .unwrap();
        assert_eq!(got.summary.partial.tasks, 1, "one known-empty task");
        assert_eq!(got.summary.partial.parts, 0);
        if grouped {
            assert_eq!(got.batch.num_rows(), 0);
            assert_eq!(got.summary.reducers.len(), 4);
        } else {
            // COUNT(*) = 0 and COUNT(DISTINCT) = 0 from the single reducer.
            assert_eq!(
                rows(&[got.batch]),
                vec![vec!["0".to_string(), "0".to_string()]]
            );
        }
    }
}

#[tokio::test]
async fn a_worker_leaf_refuses_a_reducer_task() {
    let (_dir, uri) = high_cardinality_table();
    let engine = Arc::new(DefaultEngineBuilder::new(table_store(&uri)).build());
    let plan = axon_scan_coordinator::ScanCoordinator::new(&uri, engine, table_store(&uri))
        .plan_reduce(
            request(
                "refuse",
                &["k", "v"],
                high_cardinality_aggregate(),
                1 << 20,
                1 << 22,
                1,
            ),
            ReduceSpec::new(format!("{AUTHORIZED}refuse/"), 4),
        )
        .await
        .unwrap();
    let seal = ObjectRefV3 {
        key: OutputRootV3::parse(&plan.output_root)
            .unwrap()
            .stage_seal(&plan.execution_id, &plan.partial_stage_id)
            .unwrap()
            .object_key,
        bytes: 1,
        checksum: axon_scan_task::v3::ChecksumV3::sha256("0".repeat(64)),
    };
    let envelope = plan
        .final_envelope(0, 1, "inv", u64::MAX / 2, &seal)
        .unwrap();
    let out = output();
    // The leaf executor (what a Worker runs) answers a RunPartition with a typed error.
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
    // A reducer refuses a scan.
    let scan = plan.partial_envelope(0, 1, "inv", u64::MAX / 2).unwrap();
    let outcome = axon_reduce_task::execute_run_partition(
        &scan,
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
    let (_dir, uri) = high_cardinality_table();
    let (store, authorized) = output();
    let prefix = {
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
    let options = ReduceOptions {
        executor: Executor::Http {
            leaf_pool,
            native_pool: Some(native_pool),
        },
        native_every: Some(4),
        faults: ReduceFaults {
            lose_first_reducer_answer: [2].into(),
            duplicate_reducer_delivery: [0].into(),
            ..ReduceFaults::default()
        },
        ..ReduceOptions::default()
    };
    let out = (store, authorized);
    let got = reduce(
        &uri,
        request(
            "http",
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        ),
        ReduceSpec::new(format!("{AUTHORIZED}http/"), 8),
        options,
        &out,
    )
    .await
    .unwrap();
    let expected = oracle(
        &uri,
        "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY k",
    )
    .await;
    assert_eq!(rows(&[got.batch]), rows(&expected));
    let s = &got.summary;
    assert!(s.partial.placement.leaf > 0 && s.partial.placement.native > 0);
    // Every reducer ran on the native pool.
    let native = format!("{}/v3/tasks", servers[2]);
    assert!(s
        .reducers
        .iter()
        .all(|r| r.endpoint.as_deref() == Some(native.as_str())));
    assert_eq!(s.reducers[2].attempts, 2);
    assert_eq!(s.final_stage.redelivered, 1);
    for url in &servers {
        assert!(
            s.endpoints
                .get(&format!("{url}/v3/tasks"))
                .copied()
                .unwrap_or(0)
                > 0,
            "{url} answered stage 1"
        );
    }
    // Over HTTP a reducer kill is refused up front (an in-process fault).
    let err = run_reduce(
        &uri,
        request(
            "http-kill",
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        ),
        ReduceSpec::new(format!("{AUTHORIZED}http-kill/"), 8),
        ReduceOptions {
            faults: ReduceFaults {
                kill_reducer: [1].into(),
                ..ReduceFaults::default()
            },
            executor: Executor::Http {
                leaf_pool: Arc::new(
                    LeafClient::new(servers[..1].to_vec(), SECRET.into(), 1).unwrap(),
                ),
                native_pool: None,
            },
            ..ReduceOptions::default()
        },
        table_store(&uri),
        out.0.clone(),
        out.1.clone(),
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(err, ReduceRunError::HttpKill), "{err}");
}

/// A loopback HTTP/1.1 proxy to `upstream` (`host:port`) that forwards every request (with
/// `connection: close`) and returns its response, except the first request whose body contains
/// `marker`: that one runs upstream to completion and its answer is then dropped, as a
/// connection lost after the executor finished.
async fn answer_losing_proxy(upstream: String, marker: &'static str) -> String {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn read_request(stream: &mut tokio::net::TcpStream) -> Option<Vec<u8>> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 8192];
        let head_end = loop {
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
        let length: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length:"))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0);
        while buf.len() < head_end + length {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        // Ask upstream to close after its answer, so the response ends at EOF.
        let line_end = buf.windows(2).position(|w| w == b"\r\n")? + 2;
        buf.splice(line_end..line_end, b"connection: close\r\n".iter().copied());
        Some(buf)
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let dropped = Arc::new(AtomicBool::new(false));
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let (upstream, dropped) = (upstream.clone(), dropped.clone());
            tokio::spawn(async move {
                let Some(request) = read_request(&mut client).await else {
                    return;
                };
                let Ok(mut up) = tokio::net::TcpStream::connect(&upstream).await else {
                    return;
                };
                if up.write_all(&request).await.is_err() {
                    return;
                }
                let mut response = Vec::new();
                let _ = up.read_to_end(&mut response).await;
                let marked = request
                    .windows(marker.len())
                    .any(|w| w == marker.as_bytes());
                if marked && !dropped.swap(true, Ordering::SeqCst) {
                    return; // The executor finished; its answer never reaches the client.
                }
                let _ = client.write_all(&response).await;
                let _ = client.shutdown().await;
            });
        }
    });
    url
}

/// A transport-level resend is the same attempt: the client resends at the **same fence** with a
/// fresh invocation id, so both copies write under their own prefixes, exactly one receipt
/// (the answered copy's) is accepted, and the output is the oracle's. A higher fence is only for
/// a reducer deemed lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_same_fence_transport_resend_accepts_exactly_one_receipt() {
    use axon_native_executor::{app, Config, OutputConfig};
    let (_dir, uri) = high_cardinality_table();
    let (store, authorized) = output();
    let prefix = {
        let path = uri.trim_end_matches('/');
        format!("{}/", &path[..path.rfind('/').unwrap()])
    };
    let mut servers = Vec::new();
    for _ in 0..2 {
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
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
        servers.push(addr);
    }
    let native = answer_losing_proxy(servers[1].clone(), "\"task_id\":\"reduce-00001\"").await;
    let options = ReduceOptions {
        executor: Executor::Http {
            leaf_pool: Arc::new(
                LeafClient::new(vec![format!("http://{}", servers[0])], SECRET.into(), 2).unwrap(),
            ),
            native_pool: Some(Arc::new(
                LeafClient::new(vec![native.clone()], SECRET.into(), 2).unwrap(),
            )),
        },
        ..ReduceOptions::default()
    };
    let out = (store, authorized);
    let got = reduce(
        &uri,
        request(
            "resend",
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        ),
        ReduceSpec::new(format!("{AUTHORIZED}resend/"), 4),
        options,
        &out,
    )
    .await
    .unwrap();
    let expected = oracle(
        &uri,
        "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY k",
    )
    .await;
    assert_eq!(rows(&[got.batch]), rows(&expected));
    let s = &got.summary;
    let reducer = &s.reducers[1];
    assert_eq!((reducer.attempts, reducer.fence), (1, 1), "the same fence");
    assert_eq!(s.final_stage.attempts, 4);
    assert!(s.final_stage.http_resends >= 1, "{:?}", s.final_stage);
    // The published seal names the answered copy; the dropped copy's receipt exists, unnamed.
    let stored = out
        .0
        .get(&got.sealed.seal.key, got.sealed.seal.bytes)
        .await
        .unwrap()
        .unwrap();
    let seal =
        axon_scan_task::v3::StageSealV3::from_json(std::str::from_utf8(&stored.bytes).unwrap())
            .unwrap();
    let winner = seal
        .winners
        .iter()
        .find(|w| w.task_id == "reduce-00001")
        .unwrap();
    // The resend is the same attempt (fence 1) under a fresh invocation id.
    assert_eq!(winner.fence, 1);
    assert_ne!(winner.invocation_id, "f1-i1");
    assert_eq!(
        seal.winners.len(),
        4,
        "exactly one accepted receipt per reducer"
    );
    let root = OutputRootV3::parse(&got.sealed.output_root).unwrap();
    let mut first = winner.clone();
    first.invocation_id = "f1-i1".into();
    let identity = axon_scan_task::v3::TaskIdentityV3 {
        execution_id: got.sealed.execution_id.clone(),
        plan_digest: got.sealed.plan_digest.clone(),
        stage_id: got.sealed.final_stage_id.clone(),
        task_id: first.task_id.clone(),
        fence: 1,
        invocation_id: first.invocation_id,
    };
    let dropped_receipt = root.receipt(&identity).unwrap().object_key;
    assert!(
        out.0
            .get(&dropped_receipt, 1 << 16)
            .await
            .unwrap()
            .is_some(),
        "the dropped copy completed its own receipt"
    );
}

/// Wraps the output store: the publication CAS (`Published` written to the execution record)
/// loses its acknowledgement (after landing, or without landing), and every later read of the
/// execution record fails, so the publication cannot be reconciled. Records any cancel attempt.
struct LostPublish {
    inner: Arc<dyn CommitStore>,
    lands: bool,
    /// Whether reads of the execution record fail once the publication was attempted.
    fail_reads: bool,
    reads_fail: std::sync::atomic::AtomicBool,
    cancel_attempted: std::sync::atomic::AtomicBool,
}

impl CommitStore for LostPublish {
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
        use std::sync::atomic::Ordering;
        if key.ends_with("_execution.json") && self.reads_fail.load(Ordering::SeqCst) {
            return Box::pin(async move {
                Err(axon_object_commit::StoreError::Ambiguous {
                    op: "get",
                    key: key.to_string(),
                    message: "injected: the record cannot be read".into(),
                })
            });
        }
        self.inner.get(key, max)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        use std::sync::atomic::Ordering;
        let text = String::from_utf8_lossy(&bytes).to_string();
        if key.ends_with("_execution.json") && text.contains("\"Cancelled\"") {
            self.cancel_attempted.store(true, Ordering::SeqCst);
        }
        if key.ends_with("_execution.json") && text.contains("\"Published\"") {
            return Box::pin(async move {
                if self.lands {
                    let _ = self.inner.put_if_match(key, bytes, etag).await;
                }
                self.reads_fail.store(self.fail_reads, Ordering::SeqCst);
                Err(axon_object_commit::StoreError::Ambiguous {
                    op: "put_if_match",
                    key: key.to_string(),
                    message: "injected: acknowledgement lost".into(),
                })
            });
        }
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
        "lost-publish".into()
    }
}

async fn execution_record(
    store: &dyn CommitStore,
    root: &str,
    execution: &str,
) -> ExecutionRecordV3 {
    let key = OutputRootV3::parse(root)
        .unwrap()
        .execution_record(execution)
        .unwrap()
        .object_key;
    let stored = store.get(&key, 1 << 20).await.unwrap().expect("the record");
    ExecutionRecordV3::from_json(std::str::from_utf8(&stored.bytes).unwrap()).unwrap()
}

/// Settled publication (the export's mechanism, #162): a publication whose acknowledgement is
/// lost is reconciled against the execution record, and settled by cancelling unless terminal (a
/// cancellation refused because this seal is published is success). Only when storage prevents
/// establishing either outcome is the run `OutcomeUnknown`, with the sealed reference to settle
/// it later; no cancellation decision ever lands then, and none is reported as a confirmed
/// failure.
#[tokio::test(flavor = "multi_thread")]
async fn a_publication_with_a_lost_acknowledgement_is_settled_or_unknown() {
    let (_dir, uri) = high_cardinality_table();
    let expected = oracle(
        &uri,
        "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY k",
    )
    .await;
    for (lands, fail_reads) in [(true, true), (false, true), (true, false), (false, false)] {
        let (inner, authorized) = output();
        let lossy = Arc::new(LostPublish {
            inner: inner.clone(),
            lands,
            fail_reads,
            reads_fail: false.into(),
            cancel_attempted: false.into(),
        });
        let query = format!("lost-publish-{lands}-{fail_reads}");
        let root = format!("{AUTHORIZED}{query}/");
        let result = run_reduce(
            &uri,
            request(
                &query,
                &["k", "v"],
                high_cardinality_aggregate(),
                1 << 20,
                1 << 22,
                1,
            ),
            ReduceSpec::new(root.clone(), 4),
            ReduceOptions::default(),
            table_store(&uri),
            lossy.clone(),
            authorized.clone(),
        )
        .await;
        let record = execution_record(inner.as_ref(), &root, &query).await;
        let cancel_attempted = lossy
            .cancel_attempted
            .load(std::sync::atomic::Ordering::SeqCst);
        match (lands, fail_reads, result) {
            // Unreadable record: neither outcome can be established.
            (_, true, Err(ReduceRunError::OutcomeUnknown { sealed, reason })) => {
                eprintln!("lands={lands}: {reason}");
                assert!(!cancel_attempted, "no cancellation decision was written");
                if lands {
                    assert!(matches!(record.state, ExecutionStateV3::Published { .. }));
                    // The caller settles it later through the execution record.
                    let (batch, _, _) = read_reduce(inner.as_ref(), &sealed, &authorized)
                        .await
                        .unwrap();
                    assert_eq!(rows(&[batch]), rows(&expected));
                } else {
                    assert_eq!(record.state, ExecutionStateV3::Running);
                }
            }
            // The publication landed: reconciled as success.
            (true, false, Ok((sealed, _))) => {
                assert!(!cancel_attempted);
                let (batch, _, _) = read_reduce(inner.as_ref(), &sealed, &authorized)
                    .await
                    .unwrap();
                assert_eq!(rows(&[batch]), rows(&expected));
            }
            // It did not land: the settling cancellation wins, a confirmed failure.
            (false, false, Err(ReduceRunError::Commit(m))) => {
                assert!(cancel_attempted, "{m}");
                assert!(matches!(record.state, ExecutionStateV3::Cancelled { .. }));
            }
            (lands, fail_reads, other) => panic!(
                "lands={lands} fail_reads={fail_reads}: unexpected {:?}",
                other.map(|r| r.1.wall)
            ),
        }
    }
}

/// Only the run that created the `Running` record owns the execution: its record carries the
/// run's own digest (the plan's bound to a random owner token, #162), so another run, even of the
/// identical plan and deadline, finds a conflict and never registers, fences or cancels.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_creator_of_the_execution_fences_or_cancels() {
    let (_dir, uri) = high_cardinality_table();
    // Another run's Running record of the same plan already exists.
    let (store, authorized) = output();
    let root = format!("{AUTHORIZED}owner/");
    let req = request(
        "owner",
        &["k", "v"],
        high_cardinality_aggregate(),
        1 << 20,
        1 << 22,
        1,
    );
    let engine = Arc::new(DefaultEngineBuilder::new(table_store(&uri)).build());
    let plan = axon_scan_coordinator::ScanCoordinator::new(&uri, engine, table_store(&uri))
        .plan_reduce(req.clone(), ReduceSpec::new(root.clone(), 4))
        .await
        .unwrap();
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = axon_scan_leaf::export::ExchangePartInspector;
    let other = axon_object_commit::Coordinator::new(
        store.as_ref(),
        OutputRootV3::parse(&root).unwrap(),
        &clock,
        &inspector,
        axon_object_commit::CoordinatorOptions::new("the-other-run"),
    );
    other
        .start_execution(&plan.execution_id, &plan.plan_digest, u64::MAX / 2)
        .await
        .unwrap();
    let err = run_reduce(
        &uri,
        req.clone(),
        ReduceSpec::new(root.clone(), 4),
        ReduceOptions::default(),
        table_store(&uri),
        store.clone(),
        authorized.clone(),
    )
    .await
    .expect_err("another run's execution");
    assert!(matches!(err, ReduceRunError::Conflict(_)), "{err}");
    let record = execution_record(store.as_ref(), &root, "owner").await;
    assert_eq!(record.state, ExecutionStateV3::Running, "never cancelled");
    assert!(
        record.stages.is_empty(),
        "nothing registered by the other run"
    );
    // A saturating deadline is refused up front (1 ms through seven days, checked).
    let err = run_reduce(
        &uri,
        req.clone(),
        ReduceSpec::new(root.clone(), 4),
        ReduceOptions {
            deadline_ms: u64::MAX,
            ..ReduceOptions::default()
        },
        table_store(&uri),
        store.clone(),
        authorized.clone(),
    )
    .await
    .err()
    .unwrap();
    assert!(err.to_string().contains("deadline_ms"), "{err}");

    // Two identical callers at once: exactly one owns and publishes; the other touches nothing.
    let (store, authorized) = output();
    let root = format!("{AUTHORIZED}race/");
    let req = request(
        "race",
        &["k", "v"],
        high_cardinality_aggregate(),
        1 << 20,
        1 << 22,
        1,
    );
    let run = || {
        run_reduce(
            &uri,
            req.clone(),
            ReduceSpec::new(root.clone(), 4),
            ReduceOptions::default(),
            table_store(&uri),
            store.clone(),
            authorized.clone(),
        )
    };
    let (a, b) = tokio::join!(run(), run());
    let (ok, other) = match (a, b) {
        (Ok(ok), Err(e)) | (Err(e), Ok(ok)) => (ok, e),
        (a, b) => panic!(
            "expected one owner, got {:?} and {:?}",
            a.map(|r| r.1.wall),
            b.map(|r| r.1.wall)
        ),
    };
    assert!(matches!(other, ReduceRunError::Conflict(_)), "{other}");
    let record = execution_record(store.as_ref(), &root, "race").await;
    assert!(matches!(record.state, ExecutionStateV3::Published { .. }));
    let (batch, _, _) = read_reduce(store.as_ref(), &ok.0, &authorized)
        .await
        .unwrap();
    let expected = oracle(
        &uri,
        "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY k",
    )
    .await;
    assert_eq!(rows(&[batch]), rows(&expected));
}

/// `k` long, `s` a struct of 100 nullable long children (its canonical type text is about 4.7
/// KB): rows `(1, NULL)` and `(1, {...})`.
fn wide_struct_table() -> (tempfile::TempDir, String) {
    use arrow_array::builder::{Int64Builder, StructBuilder};
    let children: Vec<Field> = (0..100)
        .map(|i| Field::new(format!("c{i:03}"), DataType::Int64, true))
        .collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Struct(children.clone().into()), true),
    ]));
    let mut builder = StructBuilder::from_fields(children, 2);
    for valid in [false, true] {
        for i in 0..100 {
            let child = builder.field_builder::<Int64Builder>(i).unwrap();
            if valid {
                child.append_value(i as i64);
            } else {
                child.append_null();
            }
        }
        builder.append(valid);
    }
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 1])),
            Arc::new(builder.finish()),
        ],
    )
    .unwrap();
    let fields: Vec<Value> = (0..100)
        .map(|i| json!({"name": format!("c{i:03}"), "type": "long", "nullable": true, "metadata": {}}))
        .collect();
    let delta_schema = json!({"type":"struct","fields":[
        {"name":"k","type":"long","nullable":true,"metadata":{}},
        {"name":"s","type":{"type":"struct","fields":fields},"nullable":true,"metadata":{}}]});
    write_table(&[batch], delta_schema, 1024, None)
}

/// COUNT of a column of any version 2 type crosses the exchange however wide its type: a
/// count-only column is fingerprinted by the SHA-256 of its canonical type text.
#[tokio::test(flavor = "multi_thread")]
async fn count_of_a_wide_struct_column_crosses_the_exchange() {
    let (_dir, uri) = wide_struct_table();
    for (grouped, sql) in [
        (false, "SELECT COUNT(s) AS c FROM t"),
        (true, "SELECT k, COUNT(s) AS c FROM t GROUP BY k"),
    ] {
        let expected = oracle(&uri, sql).await;
        let one = if grouped { vec!["1", "1"] } else { vec!["1"] };
        assert_eq!(
            rows(&expected),
            vec![one.iter().map(|s| s.to_string()).collect::<Vec<_>>()],
            "one NULL row and one non-NULL row count 1"
        );
        let aggregate = spec(
            if grouped { &["k"] } else { &[] },
            &[(AggFuncV2::Count, Some("s"), "c")],
        );
        let out = output();
        let got = reduce(
            &uri,
            request(
                &format!("wide-{grouped}"),
                &["k", "s"],
                aggregate,
                1000,
                1000,
                1,
            ),
            ReduceSpec::new(format!("{AUTHORIZED}wide/"), 2),
            ReduceOptions::default(),
            &out,
        )
        .await
        .unwrap();
        assert_eq!(types(&got.batch), types(&expected[0]), "{sql}");
        assert_eq!(rows(&[got.batch]), rows(&expected), "{sql}");
    }
}

/// Cancels the execution (as another authority would) just before the publication CAS reaches
/// the store, so that CAS fails its precondition; records any cancellation the run writes.
struct CancelledFirst {
    inner: Arc<dyn CommitStore>,
    run_cancelled: std::sync::atomic::AtomicBool,
}

impl CommitStore for CancelledFirst {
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
        use std::sync::atomic::Ordering;
        let text = String::from_utf8_lossy(&bytes).to_string();
        if key.ends_with("_execution.json") && text.contains("\"Cancelled\"") {
            self.run_cancelled.store(true, Ordering::SeqCst);
        }
        if key.ends_with("_execution.json") && text.contains("\"Published\"") {
            return Box::pin(async move {
                let stored = self.inner.get(key, 1 << 20).await?.expect("the record");
                let mut record =
                    ExecutionRecordV3::from_json(std::str::from_utf8(&stored.bytes).unwrap())
                        .unwrap();
                record.state = ExecutionStateV3::Cancelled {
                    reason: "cancelled by another authority".into(),
                    at_ms: 1,
                    fenced: true,
                };
                let cancelled = axon_object_commit::doc::encode(key, &record).unwrap();
                self.inner
                    .put_if_match(key, cancelled, &stored.etag)
                    .await?;
                self.inner.put_if_match(key, bytes, etag).await
            });
        }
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
        "cancelled-first".into()
    }
}

/// A publication that finds the execution already terminal (cancelled) on its first read is a
/// definitive failure (`Commit`), not `OutcomeUnknown`, and the run writes no cancellation of
/// its own (#162 round 4 settlement, inherited through its adapter).
#[tokio::test(flavor = "multi_thread")]
async fn a_publication_finding_the_execution_terminal_fails_definitively() {
    let (_dir, uri) = high_cardinality_table();
    let (inner, authorized) = output();
    let store = Arc::new(CancelledFirst {
        inner: inner.clone(),
        run_cancelled: false.into(),
    });
    let root = format!("{AUTHORIZED}terminal/");
    let err = run_reduce(
        &uri,
        request(
            "terminal",
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        ),
        ReduceSpec::new(root.clone(), 4),
        ReduceOptions::default(),
        table_store(&uri),
        store.clone(),
        authorized,
    )
    .await
    .expect_err("the execution was cancelled before publication");
    assert!(matches!(err, ReduceRunError::Commit(_)), "{err}");
    assert!(
        !store
            .run_cancelled
            .load(std::sync::atomic::Ordering::SeqCst),
        "no cancellation attempt after a terminal first read"
    );
    let record = execution_record(inner.as_ref(), &root, "terminal").await;
    assert!(matches!(record.state, ExecutionStateV3::Cancelled { .. }));
}

/// Another coordinator cancels the execution while the creator reads the final stage's sealed
/// totals (after the final seal is created, before publication); right after the creator's
/// publish reads the record (`Cancelled`), storage becomes unavailable.
struct CancelAfterFinalTotals {
    inner: Arc<dyn CommitStore>,
    root: OutputRootV3,
    sealed: std::sync::atomic::AtomicBool,
    /// 0: before the final totals read; 1: cancelled; 2: the record was read once since, and
    /// storage is unavailable.
    phase: std::sync::atomic::AtomicU8,
}

impl CancelAfterFinalTotals {
    fn unavailable(&self, op: &'static str, key: &str) -> Option<axon_object_commit::StoreError> {
        (self.phase.load(std::sync::atomic::Ordering::SeqCst) == 2).then(|| {
            axon_object_commit::StoreError::Failed {
                op,
                key: key.to_string(),
                message: "injected: storage unavailable".into(),
            }
        })
    }
}

impl CommitStore for CancelAfterFinalTotals {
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
            if key.ends_with("/final/_seal.json") {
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
            if key.ends_with("/final/_seal.json")
                && self.sealed.load(SeqCst)
                && self.phase.load(SeqCst) == 0
            {
                // The creator's final totals read: a racing cancellation wins meanwhile.
                let clock = axon_object_commit::clock::SystemClock;
                let inspector = axon_scan_leaf::export::ExchangePartInspector;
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
        "cancel-after-final-totals".into()
    }
}

/// The protocol's publish answers `ExecutionTerminal(Cancelled)` (a racing cancellation won
/// after the totals were verified): that answer settles the outcome as a definitive failure,
/// without re-reading, though storage fails right after it (a re-read or a cancellation would
/// have hit that failure and reported an unknown outcome). As #162's export does.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_answer_from_publish_settles_it_without_rereading() {
    let (_dir, uri) = high_cardinality_table();
    let (base, authorized) = output();
    let root = format!("{AUTHORIZED}late/");
    let store = Arc::new(CancelAfterFinalTotals {
        inner: base.clone(),
        root: OutputRootV3::parse(&root).unwrap(),
        sealed: std::sync::atomic::AtomicBool::new(false),
        phase: std::sync::atomic::AtomicU8::new(0),
    });
    let err = run_reduce(
        &uri,
        request(
            "late",
            &["k", "v"],
            high_cardinality_aggregate(),
            1 << 20,
            1 << 22,
            1,
        ),
        ReduceSpec::new(root.clone(), 4),
        ReduceOptions::default(),
        table_store(&uri),
        store.clone(),
        authorized,
    )
    .await
    .expect_err("a racing cancellation won before publication");
    assert!(matches!(err, ReduceRunError::Commit(_)), "{err}");
    assert_eq!(store.phase.load(std::sync::atomic::Ordering::SeqCst), 2);
    let record = execution_record(base.as_ref(), &root, "late").await;
    assert!(matches!(record.state, ExecutionStateV3::Cancelled { .. }));
}
