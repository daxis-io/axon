use arrow_array::RecordBatch;
use axon_dist_harness::{run_query, FaultInjection, HarnessOptions};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{AggFuncV1, AggSpecV1, PartialAggSpecV1, TaskLimitsV1};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{engine::arrow_data::ArrowEngineData, Snapshot};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use std::sync::Arc;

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

#[tokio::test]
async fn aggregates_match_kernel_scan_and_datafusion() {
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../scan-coordinator/tests/data");
    for (table, column, group_column) in [
        ("table-with-dv-small", "value", "value"),
        ("table-without-dv-small", "value", "value"),
        ("table-with-columnmapping-mode-name", "ByteType", "ByteType"),
        ("table-with-columnmapping-mode-name", "decimal", "decimal"),
        (
            "table-with-columnmapping-mode-name",
            "FloatType",
            "FloatType",
        ),
        (
            "table-with-columnmapping-mode-name",
            "DoubleType",
            "DoubleType",
        ),
        ("table-with-columnmapping-mode-id", "ByteType", "ByteType"),
        ("table-with-columnmapping-mode-id", "decimal", "decimal"),
        ("basic_partitioned", "number", "letter"),
        ("dv-with-columnmapping", "col1", "part"),
        ("multi-rg-dv", "id", "id"),
        ("v2-checkpoints-parquet-with-sidecars", "id", "id"),
    ] {
        let dir = root.join(table).canonicalize().unwrap();
        let uri = format!("file://{}/", dir.display());
        let url = delta_kernel::try_parse_uri(&uri).unwrap();
        let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
        let snapshot = Snapshot::builder_for(&uri).build(engine.as_ref()).unwrap();
        let projection = if column == group_column {
            vec![column]
        } else {
            vec![column, group_column]
        };
        let scan = snapshot
            .clone()
            .scan_builder()
            .with_schema(snapshot.schema().project(&projection).unwrap())
            .build()
            .unwrap();
        let batches: Vec<RecordBatch> = scan
            .execute(engine)
            .unwrap()
            .map(|d| RecordBatch::from(*ArrowEngineData::try_from_engine_data(d.unwrap()).unwrap()))
            .collect();
        let context = SessionContext::new();
        let schema = batches.first().unwrap().schema();
        context
            .register_table(
                "t",
                Arc::new(MemTable::try_new(schema, vec![batches]).unwrap()),
            )
            .unwrap();
        for grouped in [false, true] {
            let qcol = format!("\"{column}\"");
            let group = if grouped {
                vec![group_column.into()]
            } else {
                vec![]
            };
            let qgroup = format!("\"{group_column}\"");
            let prefix = if grouped {
                format!("{qgroup}, ")
            } else {
                String::new()
            };
            let suffix = if grouped {
                format!(" GROUP BY {qgroup}")
            } else {
                String::new()
            };
            let sql = format!("SELECT {prefix}COUNT(*) AS n, COUNT({qcol}) AS c, SUM({qcol}) AS s, MIN({qcol}) AS lo, MAX({qcol}) AS hi, AVG({qcol}) AS mean FROM t{suffix}");
            let oracle = context.sql(&sql).await.unwrap().collect().await.unwrap();
            for size in [1, 1024, u64::MAX] {
                let aggs = [
                    (AggFuncV1::CountStar, None, "n"),
                    (AggFuncV1::Count, Some(column), "c"),
                    (AggFuncV1::Sum, Some(column), "s"),
                    (AggFuncV1::Min, Some(column), "lo"),
                    (AggFuncV1::Max, Some(column), "hi"),
                    (AggFuncV1::Avg, Some(column), "mean"),
                ]
                .into_iter()
                .map(|(func, col, alias)| AggSpecV1 {
                    func,
                    column: col.map(str::to_string),
                    alias: alias.into(),
                })
                .collect();
                let request = ScanRequest {
                    query_id: format!("{table}-{grouped}-{size}"),
                    snapshot_version: None,
                    projection: projection.iter().map(|name| (*name).to_string()).collect(),
                    predicate: None,
                    aggregate: Some(PartialAggSpecV1 {
                        group_by: group.clone(),
                        aggs,
                    }),
                    limits: TaskLimitsV1 {
                        max_buffered_bytes: 64 << 20,
                        max_groups: 1000,
                        max_output_bytes: 64 << 20,
                        deadline_ms: 60_000,
                    },
                    target_task_bytes: size,
                };
                let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
                    .await
                    .unwrap();
                let ids = plan
                    .tasks
                    .iter()
                    .map(|task| task.task.task_id.clone())
                    .collect();
                let options = HarnessOptions {
                    max_concurrency: 2,
                    fault_injection: FaultInjection {
                        fail_first: ids,
                        duplicate: plan
                            .tasks
                            .iter()
                            .map(|task| task.task.task_id.clone())
                            .collect(),
                    },
                };
                let (actual, metrics) = run_query(&uri, request, options)
                    .await
                    .unwrap_or_else(|e| panic!("{table}: {e}"));
                assert_eq!(metrics.retries, metrics.tasks);
                assert_eq!(
                    actual
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.data_type())
                        .collect::<Vec<_>>(),
                    oracle[0]
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.data_type())
                        .collect::<Vec<_>>(),
                    "{table}"
                );
                assert_eq!(rows(&[actual]), rows(&oracle), "{table}: {sql}");
            }
        }
    }
}

#[tokio::test]
async fn residual_filters_match_datafusion_sql_null_logic() {
    use delta_kernel::{
        expressions::{ArrayData, BinaryPredicateOp, Expression, Scalar},
        schema::{ArrayType, DataType},
        Predicate,
    };
    for (table, column) in [
        ("table-with-dv-small", "value"),
        ("table-without-dv-small", "value"),
        ("table-with-columnmapping-mode-name", "ByteType"),
        ("table-with-columnmapping-mode-id", "ByteType"),
        ("basic_partitioned", "number"),
        ("multi-rg-dv", "id"),
        ("dv-with-columnmapping", "col1"),
        ("v2-checkpoints-parquet-with-sidecars", "id"),
    ] {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../scan-coordinator/tests/data")
            .join(table)
            .canonicalize()
            .unwrap();
        let uri = format!("file://{}/", dir.display());
        let url = delta_kernel::try_parse_uri(&uri).unwrap();
        let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
        let snapshot = Snapshot::builder_for(&uri).build(engine.as_ref()).unwrap();
        let scan = snapshot.scan_builder().build().unwrap();
        let batches: Vec<RecordBatch> = scan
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
        let col = || Expression::column([column]);
        let data_type = match (table, column) {
            (_, "ByteType") => DataType::BYTE,
            ("table-with-dv-small", _) | ("dv-with-columnmapping", _) => DataType::INTEGER,
            _ => DataType::LONG,
        };
        let scalar = |v: i64| match data_type {
            DataType::BYTE => Scalar::Byte(v as i8),
            DataType::INTEGER => Scalar::Integer(v as i32),
            _ => Scalar::Long(v),
        };
        let lit = |v| Expression::Literal(scalar(v));
        let in_null = || {
            Predicate::binary(
                BinaryPredicateOp::In,
                col(),
                Expression::Literal(Scalar::Array(
                    ArrayData::try_new(
                        ArrayType::new(data_type.clone(), true),
                        [scalar(1), Scalar::Null(data_type.clone())],
                    )
                    .unwrap(),
                )),
            )
        };
        let filters = vec![
            ("value = 3", Predicate::eq(col(), lit(3i64))),
            ("value < 3", Predicate::lt(col(), lit(3i64))),
            ("value > 3", Predicate::gt(col(), lit(3i64))),
            ("value IS NULL", Predicate::is_null(col())),
            (
                "value > 2 AND value < 7",
                Predicate::and(
                    Predicate::gt(col(), lit(2i64)),
                    Predicate::lt(col(), lit(7i64)),
                ),
            ),
            (
                "value < 2 OR value > 7",
                Predicate::or(
                    Predicate::lt(col(), lit(2i64)),
                    Predicate::gt(col(), lit(7i64)),
                ),
            ),
            (
                "NOT (value = 3)",
                Predicate::not(Predicate::eq(col(), lit(3i64))),
            ),
            ("value IN (1, NULL)", in_null()),
            ("value NOT IN (1, NULL)", Predicate::not(in_null())),
        ];
        for (sql_filter, predicate) in filters {
            let sql_filter_actual = sql_filter.replace("value", &format!("\"{column}\""));
            let oracle = context
                .sql(&format!(
                    "SELECT COUNT(*) AS n FROM t WHERE {sql_filter_actual}"
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            for size in [1, 1024, u64::MAX] {
                let request = ScanRequest {
                    query_id: format!("filter-{sql_filter}-{size}"),
                    snapshot_version: None,
                    projection: vec![column.into()],
                    predicate: Some(predicate.clone()),
                    aggregate: Some(PartialAggSpecV1 {
                        group_by: vec![],
                        aggs: vec![AggSpecV1 {
                            func: AggFuncV1::CountStar,
                            column: None,
                            alias: "n".into(),
                        }],
                    }),
                    limits: TaskLimitsV1 {
                        max_buffered_bytes: 64 << 20,
                        max_groups: 1000,
                        max_output_bytes: 64 << 20,
                        deadline_ms: 60_000,
                    },
                    target_task_bytes: size,
                };
                let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
                    .await
                    .unwrap();
                let ids = plan
                    .tasks
                    .iter()
                    .map(|task| task.task.task_id.clone())
                    .collect();
                let options = HarnessOptions {
                    max_concurrency: 2,
                    fault_injection: FaultInjection {
                        fail_first: ids,
                        duplicate: plan
                            .tasks
                            .iter()
                            .map(|task| task.task.task_id.clone())
                            .collect(),
                    },
                };
                let (actual, _) = run_query(&uri, request, options)
                    .await
                    .unwrap_or_else(|e| panic!("{sql_filter}: {e}"));
                assert_eq!(rows(&[actual]), rows(&oracle), "{sql_filter}");
            }
        }
    }
}
