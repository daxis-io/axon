//! Contract version 2 against DataFusion 56: hash-partitioned high-cardinality GROUP BY with
//! bounded per-reducer state, exact COUNT(DISTINCT) (global and grouped, NULLs, deletion
//! vectors, split files) and high-precision decimal SUM/AVG.
use std::sync::Arc;

use arrow_array::{Decimal128Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{run_query, FaultInjection, HarnessError, HarnessOptions, Metrics};
use axon_scan_coordinator::ScanRequest;
use axon_scan_reducer::ReduceError;
use axon_scan_task::{AggFuncV2, AggSpecV2, LeafErrorKindV1, PartialAggSpecV2, TaskLimitsV2};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{
    actions::deletion_vector_writer::{KernelDeletionVector, StreamingDeletionVectorWriter},
    engine::arrow_data::ArrowEngineData,
    Snapshot,
};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::{json, Value};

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
    context
        .register_table(
            "t",
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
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
        json!({"metaData":{"id":"v2-oracle","format":{"provider":"parquet","options":{}},"schemaString":delta_schema.to_string(),"partitionColumns":[],"configuration":{"delta.enableDeletionVectors":"true"}}}),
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

#[allow(clippy::too_many_arguments)]
fn request(
    query_id: String,
    projection: &[&str],
    aggregate: PartialAggSpecV2,
    output_partitions: Option<u32>,
    max_groups: u64,
    max_distinct_values: u64,
    target_task_bytes: u64,
) -> ScanRequest {
    ScanRequest {
        query_id,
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
        output_partitions,
        target_task_bytes,
    }
}

/// Every task fails its first read, is delivered twice, and once more after release.
async fn faulty_options(uri: &str, request: &ScanRequest) -> HarnessOptions {
    let plan = axon_scan_coordinator::plan_scan(uri, request.clone())
        .await
        .unwrap();
    let ids: std::collections::BTreeSet<String> = plan
        .tasks
        .iter()
        .map(|t| t.task.task_id().to_string())
        .collect();
    HarnessOptions {
        max_concurrency: 4,
        reducer_concurrency: 3,
        fault_injection: FaultInjection {
            fail_first: ids.clone(),
            duplicate: ids.clone(),
            duplicate_late: ids,
        },
        ..HarnessOptions::default()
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
    let delta_schema = json!({"type":"struct","fields":[
        {"name":"k","type":"long","nullable":true,"metadata":{}},
        {"name":"v","type":"long","nullable":true,"metadata":{}}]});
    write_table(
        &batches,
        delta_schema,
        4096,
        Some(&[0, 4095, 4096, 8191, 20_000, 32_767]),
    )
}

fn print_partitions(label: &str, metrics: &Metrics, groups: usize) {
    let peaks: Vec<u64> = metrics.partitions.iter().map(|p| p.peak_groups).collect();
    eprintln!(
        "{label}: tasks={} total_groups={groups} partitions={} max_partition_groups={} \
         min_partition_groups={} max_partition_distinct_values={} ideal={:.0}",
        metrics.tasks,
        peaks.len(),
        peaks.iter().max().copied().unwrap_or(0),
        peaks.iter().min().copied().unwrap_or(0),
        metrics.max_partition_distinct_values(),
        groups as f64 / peaks.len().max(1) as f64,
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn high_cardinality_group_by_is_bounded_per_partition() {
    let (_dir, uri) = high_cardinality_table();
    let sql = "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY k";
    let expected = oracle(&uri, sql).await;
    let expected_rows = rows(&expected);
    let groups = expected_rows.len();
    assert!(groups >= 100_000, "{groups} groups");
    let aggregate = spec(
        &["k"],
        &[
            (AggFuncV2::CountStar, None, "n"),
            (AggFuncV2::CountDistinct, Some("v"), "d"),
            (AggFuncV2::Sum, Some("v"), "s"),
        ],
    );
    for p in [1u32, 8, 64] {
        let req = request(
            format!("hc-{p}"),
            &["k", "v"],
            aggregate.clone(),
            Some(p),
            1 << 20,
            1 << 22,
            1,
        );
        let options = faulty_options(&uri, &req).await;
        let (actual, metrics) = run_query(&uri, req, options).await.unwrap();
        print_partitions(&format!("P={p}"), &metrics, groups);
        eprintln!("  exchange: {:?}", metrics.exchange);
        assert!(metrics.exchange.peak_queued_slices <= 64);
        assert_eq!(
            metrics.exchange.slices,
            metrics
                .partitions
                .iter()
                .map(|m| m.input_slices)
                .sum::<u64>()
        );
        assert_eq!(metrics.contract_version, 2);
        assert_eq!(metrics.retries, metrics.tasks);
        assert!(metrics.tasks >= 32, "one row group per task");
        assert_eq!(types(&actual), types(&expected[0]));
        assert_eq!(rows(&[actual]), expected_rows, "P={p}");
        assert_eq!(metrics.partitions.len(), p as usize);
        let peaks: Vec<u64> = metrics.partitions.iter().map(|m| m.peak_groups).collect();
        assert_eq!(peaks.iter().sum::<u64>(), groups as u64);
        let ideal = groups as f64 / f64::from(p);
        let max = *peaks.iter().max().unwrap() as f64;
        let min = *peaks.iter().min().unwrap() as f64;
        assert!(max <= ideal * 1.10, "P={p}: max {max} vs ideal {ideal}");
        assert!(min >= ideal * 0.90, "P={p}: min {min} vs ideal {ideal}");
        let distinct: u64 = metrics
            .partitions
            .iter()
            .map(|m| m.peak_distinct_values)
            .sum();
        // Every non-null group holds its distinct v values, partitioned like the groups.
        assert!(distinct >= groups as u64 - 1);
        assert!(
            metrics.max_partition_distinct_values() as f64
                <= distinct as f64 / f64::from(p) * 1.10 + 1.0
        );
    }

    // The same per-reducer cap (16384 groups, above any one task's 4096) cannot hold the query in
    // one reducer but does when the groups are partitioned.
    for (p, ok) in [
        (None, false),
        (Some(1), false),
        (Some(8), true),
        (Some(64), true),
    ] {
        let req = request(
            format!("cap-{p:?}"),
            &["k", "v"],
            aggregate.clone(),
            p,
            16_384,
            1 << 22,
            1,
        );
        let result = run_query(&uri, req, HarnessOptions::default()).await;
        match (ok, result) {
            (true, Ok((actual, metrics))) => {
                print_partitions(&format!("cap 16384, P={}", p.unwrap()), &metrics, groups);
                assert!(metrics.max_reducer_groups() <= 16_384);
                assert_eq!(rows(&[actual]), expected_rows);
            }
            (false, Err(HarnessError::Reduce(ReduceError::GroupLimit))) => {}
            (ok, other) => panic!("P={p:?} expected ok={ok}, got {:?}", other.map(|r| r.1)),
        }
    }

    // Version 1 (no COUNT(DISTINCT), no partitioning): one reducer holds every group.
    let v1 = spec(
        &["k"],
        &[
            (AggFuncV2::CountStar, None, "n"),
            (AggFuncV2::Sum, Some("v"), "s"),
        ],
    );
    let expected = oracle(
        &uri,
        "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY k",
    )
    .await;
    let req = request("hc-v1".into(), &["k", "v"], v1, None, 1 << 20, 1, 1);
    let (actual, metrics) = run_query(&uri, req, HarnessOptions::default())
        .await
        .unwrap();
    assert_eq!(metrics.contract_version, 1);
    assert_eq!(metrics.max_reducer_groups(), groups as u64);
    eprintln!(
        "V1 (single reducer): tasks={} reducer_groups={}",
        metrics.tasks, metrics.reducer_groups
    );
    assert_eq!(rows(&[actual]), rows(&expected));
}

#[tokio::test(flavor = "multi_thread")]
async fn count_distinct_matches_datafusion_on_delta_fixtures() {
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../scan-coordinator/tests/data");
    let mode_name = "table-with-columnmapping-mode-name";
    let mut cases: Vec<(&str, &str, Option<&str>)> = vec![
        ("table-with-dv-small", "value", None),
        ("table-without-dv-small", "value", None),
        ("multi-rg-dv", "value", None),
        ("multi-rg-dv", "id", Some("value")),
        ("basic_partitioned", "number", Some("letter")),
        ("basic_partitioned", "letter", None),
        ("dv-with-columnmapping", "col1", Some("part")),
        (
            "table-with-columnmapping-mode-id",
            "decimal",
            Some("ByteType"),
        ),
        ("v2-checkpoints-parquet-with-sidecars", "id", None),
    ];
    for column in [
        "StringType",
        "BinaryType",
        "BooleanType",
        "DateType",
        "TimestampType",
        "decimal",
        "ByteType",
        "DoubleType",
        "FloatType",
    ] {
        cases.push((mode_name, column, None));
        cases.push((mode_name, column, Some("BooleanType")));
    }
    for (table, column, group) in cases {
        let dir = root.join(table).canonicalize().unwrap();
        let uri = format!("file://{}/", dir.display());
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
        for partitions in [None, Some(1), Some(8), Some(64)] {
            for size in [1, u64::MAX] {
                let req = request(
                    format!("cd-{table}-{column}-{group:?}-{partitions:?}-{size}"),
                    &projection,
                    aggregate.clone(),
                    partitions,
                    1000,
                    10_000,
                    size,
                );
                if size == 1 && table == "multi-rg-dv" {
                    let plan = axon_scan_coordinator::plan_scan(&uri, req.clone())
                        .await
                        .unwrap();
                    assert!(plan.stats.split_files > 0, "the DV file is split");
                }
                let options = faulty_options(&uri, &req).await;
                let (actual, metrics) = run_query(&uri, req, options)
                    .await
                    .unwrap_or_else(|e| panic!("{sql}: {e}"));
                assert_eq!(metrics.contract_version, 2);
                assert_eq!(types(&actual), types(&expected[0]), "{table}: {sql}");
                assert_eq!(
                    rows(&[actual]),
                    rows(&expected),
                    "{table}: {sql} P={partitions:?} size={size}"
                );
            }
        }
    }
}

/// `x decimal(36,2)` near its maximum (a 2000-row sum has 40 digits), `y decimal(25,2)`,
/// `z decimal(10,2)`, grouped by `g` (0..10, null every 11th row); `y` and `z` have NULLs.
fn decimal_table() -> (tempfile::TempDir, String) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("x", DataType::Decimal128(36, 2), true),
        Field::new("y", DataType::Decimal128(25, 2), true),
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
                    .map(|i| (i % 5 != 0).then(|| 10i128.pow(24) - i128::from(*i) * 104_729))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(25, 2)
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
        {"name":"y","type":"decimal(25,2)","nullable":true,"metadata":{}},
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
        let sql = format!(
            "SELECT {select}AVG(x) AS ax, AVG(y) AS ay, SUM(y) AS sy, AVG(z) AS az, \
             SUM(z) AS sz FROM t{suffix}"
        );
        let expected = oracle(&uri, &sql).await;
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
        // Version 2 keeps DataFusion's Decimal256(76, 2) average state for x and matches it.
        for partitions in [Some(1), Some(4)] {
            for size in [1, u64::MAX] {
                let req = request(
                    format!("dec-{grouped}-{partitions:?}-{size}"),
                    &projection,
                    aggregate.clone(),
                    partitions,
                    1000,
                    1,
                    size,
                );
                let options = faulty_options(&uri, &req).await;
                let (actual, _) = run_query(&uri, req, options).await.unwrap();
                assert_eq!(types(&actual), types(&expected[0]), "{sql}");
                assert_eq!(rows(&[actual]), rows(&expected), "{sql} P={partitions:?}");
            }
        }
        // Version 1's Decimal128(38, 2) average state cannot hold the 40-digit sum.
        let req = request(
            format!("dec-v1-{grouped}"),
            &projection,
            aggregate,
            None,
            1000,
            1,
            u64::MAX,
        );
        match run_query(&uri, req, HarnessOptions::default()).await {
            Err(HarnessError::Reduce(ReduceError::Leaf(e))) => {
                assert_eq!(e.kind, LeafErrorKindV1::ArithmeticOverflow)
            }
            other => panic!(
                "expected the version 1 overflow, got {:?}",
                other.map(|r| r.0)
            ),
        }
    }
}

#[test]
fn datafusion_56_decimal_state_types_are_the_contract_v2_types() {
    use datafusion::functions_aggregate::{average::avg_udaf, sum::sum_udaf};
    use datafusion::logical_expr::function::StateFieldsArgs;
    let state = |udaf: &datafusion::logical_expr::AggregateUDF, input: DataType| {
        let input = vec![Arc::new(Field::new("x", input, true))];
        let return_field = udaf.return_field(&input).unwrap();
        let fields = udaf
            .state_fields(StateFieldsArgs {
                name: "f",
                input_fields: &input,
                return_field: return_field.clone(),
                ordering_fields: &[],
                is_distinct: false,
            })
            .unwrap();
        (
            fields
                .iter()
                .map(|f| f.data_type().clone())
                .collect::<Vec<_>>(),
            return_field.data_type().clone(),
        )
    };
    let (avg, sum) = (avg_udaf(), sum_udaf());
    for p in 1u8..=38 {
        for s in [0i8, 2, p as i8] {
            // Contract v2 (scan-leaf `avg_sum_kind_v2`, scan-reducer `avg_decimal_state`).
            let avg_state = if p + 13 <= 38 {
                DataType::Decimal128(38, s)
            } else {
                DataType::Decimal256(76, s)
            };
            let (fields, _) = state(&avg, DataType::Decimal128(p, s));
            assert_eq!(
                fields,
                vec![DataType::UInt64, avg_state],
                "avg decimal({p},{s})"
            );
            let sum_state = DataType::Decimal128((p + 10).min(38), s);
            let (fields, result) = state(&sum, DataType::Decimal128(p, s));
            assert_eq!(fields, vec![sum_state.clone()], "sum decimal({p},{s})");
            assert_eq!(result, sum_state);
        }
    }
}

/// `files` files of ten 32-row row groups; every row group holds keys 0..32 with the same `v`
/// values, so every task (one row group each) returns the same 32 groups and distinct values.
fn repeated_groups_table(files: usize) -> (tempfile::TempDir, String) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batches: Vec<RecordBatch> = (0..files)
        .map(|_| {
            let k: Int64Array = (0..320).map(|r| Some(r % 32)).collect();
            let v: Int64Array = (0..320)
                .map(|r| (r % 32 != 7).then_some((r % 32) % 5 + (r / 32) % 2))
                .collect();
            RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(v)]).unwrap()
        })
        .collect();
    let delta_schema = json!({"type":"struct","fields":[
        {"name":"k","type":"long","nullable":true,"metadata":{}},
        {"name":"v","type":"long","nullable":true,"metadata":{}}]});
    write_table(&batches, delta_schema, 32, None)
}

#[tokio::test(flavor = "multi_thread")]
async fn exchange_and_reducer_state_stay_bounded_as_tasks_grow() {
    const QUEUED_SLICES: usize = 4;
    const QUEUED_BYTES: u64 = 8 << 10;
    let aggregate = spec(
        &["k"],
        &[
            (AggFuncV2::CountStar, None, "n"),
            (AggFuncV2::CountDistinct, Some("v"), "d"),
            (AggFuncV2::Sum, Some("v"), "s"),
        ],
    );
    let mut runs = Vec::new();
    for files in [5usize, 50] {
        let (_dir, uri) = repeated_groups_table(files);
        let expected = oracle(
            &uri,
            "SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY k",
        )
        .await;
        // Caps fit one task's 32 groups and their distinct values, never the sum over tasks.
        let req = request(
            format!("bounded-{files}"),
            &["k", "v"],
            aggregate.clone(),
            Some(8),
            32,
            64,
            1,
        );
        let mut options = faulty_options(&uri, &req).await;
        options.fault_injection.fail_first.clear();
        options.reducer_concurrency = 2;
        options.max_queued_slices = QUEUED_SLICES;
        options.max_queued_bytes = QUEUED_BYTES;
        let (actual, metrics) = run_query(&uri, req, options).await.unwrap();
        assert_eq!(metrics.tasks, 10 * files as u64);
        assert_eq!(rows(&[actual]), rows(&expected), "{files} files");
        let exchange = metrics.exchange;
        eprintln!(
            "tasks={} exchange: slices={} bytes={} peak_queued_slices={} peak_queued_bytes={} \
             partition peak_state_bytes={:?}",
            metrics.tasks,
            exchange.slices,
            exchange.bytes,
            exchange.peak_queued_slices,
            exchange.peak_queued_bytes,
            metrics
                .partitions
                .iter()
                .map(|p| p.peak_state_bytes)
                .collect::<Vec<_>>()
        );
        // Every accepted slice crossed the exchange once (duplicate deliveries add none) ...
        let merged: u64 = metrics.partitions.iter().map(|p| p.input_slices).sum();
        assert_eq!(exchange.slices, merged);
        assert!(exchange.slices >= metrics.tasks);
        // ... while the queue never held more than its bounds ...
        assert!(exchange.peak_queued_slices <= QUEUED_SLICES as u64);
        assert!(exchange.peak_queued_bytes <= QUEUED_BYTES);
        runs.push(metrics);
    }
    // ... and merged state per partition is the same for 50 tasks and for 500.
    let (small, large) = (&runs[0], &runs[1]);
    for (a, b) in small.partitions.iter().zip(&large.partitions) {
        assert_eq!(a.peak_groups, b.peak_groups);
        assert_eq!(a.peak_distinct_values, b.peak_distinct_values);
        assert_eq!(a.peak_state_bytes, b.peak_state_bytes);
        assert_eq!(b.input_slices, 10 * a.input_slices);
    }
    assert_eq!(large.max_reducer_groups(), small.max_reducer_groups());
}
