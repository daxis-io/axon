use arrow_array::RecordBatch;
use axon_dist_harness::{run_query, FaultInjection, HarnessOptions};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{AggFuncV1, AggSpecV1, PartialAggSpecV1, TaskLimitsV2};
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
                    aggregate: Some(
                        PartialAggSpecV1 {
                            group_by: group.clone(),
                            aggs,
                        }
                        .into(),
                    ),
                    limits: TaskLimitsV2 {
                        max_buffered_bytes: 64 << 20,
                        max_groups: 1000,
                        max_output_bytes: 64 << 20,
                        deadline_ms: 60_000,
                        max_distinct_values: 1 << 20,
                    },
                    output_partitions: None,
                    target_task_bytes: size,
                };
                let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
                    .await
                    .unwrap();
                if size == 1 && table == "multi-rg-dv" {
                    assert!(plan.stats.split_files > 0);
                }
                if size == 1
                    && grouped
                    && matches!(table, "basic_partitioned" | "dv-with-columnmapping")
                {
                    assert!(plan.tasks.len() > 1);
                }
                let ids: std::collections::BTreeSet<_> = plan
                    .tasks
                    .iter()
                    .map(|task| task.task.task_id().to_string())
                    .collect();
                let options = HarnessOptions {
                    max_concurrency: 2,
                    fault_injection: FaultInjection {
                        fail_first: ids.clone(),
                        duplicate_late: ids,
                        duplicate: plan
                            .tasks
                            .iter()
                            .map(|task| task.task.task_id().to_string())
                            .collect(),
                    },
                    ..HarnessOptions::default()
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
                        .map(|f| (f.data_type(), f.is_nullable()))
                        .collect::<Vec<_>>(),
                    oracle[0]
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| (f.data_type(), f.is_nullable()))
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
                    aggregate: Some(
                        PartialAggSpecV1 {
                            group_by: vec![],
                            aggs: vec![AggSpecV1 {
                                func: AggFuncV1::CountStar,
                                column: None,
                                alias: "n".into(),
                            }],
                        }
                        .into(),
                    ),
                    limits: TaskLimitsV2 {
                        max_buffered_bytes: 64 << 20,
                        max_groups: 1000,
                        max_output_bytes: 64 << 20,
                        deadline_ms: 60_000,
                        max_distinct_values: 1 << 20,
                    },
                    output_partitions: None,
                    target_task_bytes: size,
                };
                let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
                    .await
                    .unwrap();
                let ids: std::collections::BTreeSet<_> = plan
                    .tasks
                    .iter()
                    .map(|task| task.task.task_id().to_string())
                    .collect();
                let options = HarnessOptions {
                    max_concurrency: 2,
                    fault_injection: FaultInjection {
                        fail_first: ids.clone(),
                        duplicate_late: ids,
                        duplicate: plan
                            .tasks
                            .iter()
                            .map(|task| task.task.task_id().to_string())
                            .collect(),
                    },
                    ..HarnessOptions::default()
                };
                let (actual, _) = run_query(&uri, request, options)
                    .await
                    .unwrap_or_else(|e| panic!("{sql_filter}: {e}"));
                assert_eq!(rows(&[actual]), rows(&oracle), "{sql_filter}");
            }
        }
    }
}

#[tokio::test]
async fn row_mode_matches_kernel_datafusion_for_nested_column_mapping() {
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../scan-coordinator/tests/data");
    for (table, columns) in [
        ("table-with-dv-small", vec!["value"]),
        ("table-without-dv-small", vec!["value"]),
        ("basic_partitioned", vec!["letter", "number"]),
        ("multi-rg-dv", vec!["id", "value"]),
        ("dv-with-columnmapping", vec!["part", "col1"]),
        ("v2-checkpoints-parquet-with-sidecars", vec!["id"]),
        (
            "table-with-columnmapping-mode-name",
            vec!["nested_struct", "array_of_structs", "map_of_rows"],
        ),
        (
            "table-with-columnmapping-mode-id",
            vec!["nested_struct", "array_of_structs", "map_of_rows"],
        ),
    ] {
        let dir = root.join(table).canonicalize().unwrap();
        let uri = format!("file://{}/", dir.display());
        let url = delta_kernel::try_parse_uri(&uri).unwrap();
        let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
        let snapshot = Snapshot::builder_for(&uri).build(engine.as_ref()).unwrap();
        let scan = snapshot
            .clone()
            .scan_builder()
            .with_schema(snapshot.schema().project(&columns).unwrap())
            .build()
            .unwrap();
        let batches: Vec<RecordBatch> = scan
            .execute(engine)
            .unwrap()
            .map(|d| RecordBatch::from(*ArrowEngineData::try_from_engine_data(d.unwrap()).unwrap()))
            .collect();
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
        )
        .unwrap();
        let sql = format!(
            "SELECT {} FROM t",
            columns
                .iter()
                .map(|name| format!("\"{name}\""))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let expected = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        for size in [1, 1024, u64::MAX] {
            let request = ScanRequest {
                query_id: format!("rows-{table}-{size}"),
                snapshot_version: None,
                projection: columns.iter().map(|s| (*s).into()).collect(),
                predicate: None,
                aggregate: None,
                limits: TaskLimitsV2 {
                    max_buffered_bytes: 64 << 20,
                    max_groups: 1000,
                    max_output_bytes: 64 << 20,
                    deadline_ms: 60_000,
                    max_distinct_values: 1 << 20,
                },
                output_partitions: None,
                target_task_bytes: size,
            };
            let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
                .await
                .unwrap();
            let ids: std::collections::BTreeSet<_> = plan
                .tasks
                .iter()
                .map(|t| t.task.task_id().to_string())
                .collect();
            let options = HarnessOptions {
                fault_injection: FaultInjection {
                    fail_first: ids.clone(),
                    duplicate_late: ids.clone(),
                    duplicate: ids,
                },
                ..Default::default()
            };
            let (actual, _) = run_query(&uri, request, options)
                .await
                .unwrap_or_else(|e| panic!("{table}: {e}"));
            assert_eq!(rows(&[actual]), rows(&expected), "{table}");
        }
    }
}

#[tokio::test]
async fn min_max_non_numeric_types_match_datafusion() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data/table-with-columnmapping-mode-name")
        .canonicalize()
        .unwrap();
    let uri = format!("file://{}/", root.display());
    // The aggregated column is never a group key, so each group holds several distinct values:
    // a global aggregate (whose one group spans both data files, so leaves' partial states are
    // merged) and, except for the Boolean column itself, `GROUP BY BooleanType` (even and odd
    // rows, plus a null row).
    const GROUP: &str = "BooleanType";
    for column in [
        "StringType",
        "BinaryType",
        "BooleanType",
        "DateType",
        "TimestampType",
    ] {
        let projection: Vec<&str> = if column == GROUP {
            vec![column]
        } else {
            vec![column, GROUP]
        };
        let url = delta_kernel::try_parse_uri(&uri).unwrap();
        let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
        let snapshot = Snapshot::builder_for(&uri).build(engine.as_ref()).unwrap();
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
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
        )
        .unwrap();
        let groupings: &[&[&str]] = if column == GROUP {
            &[&[]]
        } else {
            &[&[], &[GROUP]]
        };
        for &group_by in groupings {
            let (select, suffix) = match group_by {
                [] => (String::new(), String::new()),
                _ => (format!("\"{GROUP}\", "), format!(" GROUP BY \"{GROUP}\"")),
            };
            let expected = ctx
                .sql(&format!(
                    "SELECT {select}MIN(\"{column}\") AS lo, MAX(\"{column}\") AS hi FROM t{suffix}"
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            // Non-trivial: some group's MIN and MAX differ (every row has the same date).
            let expected_rows = rows(&expected);
            assert!(
                column == "DateType"
                    || expected_rows
                        .iter()
                        .any(|r| r[r.len() - 2] != r[r.len() - 1]),
                "{column} {group_by:?}: {expected_rows:?}"
            );
            for size in [1, u64::MAX] {
                let request = ScanRequest {
                    query_id: format!("types-{column}-{}-{size}", group_by.len()),
                    snapshot_version: None,
                    projection: projection.iter().map(|c| (*c).to_string()).collect(),
                    predicate: None,
                    aggregate: Some(
                        PartialAggSpecV1 {
                            group_by: group_by.iter().map(|c| (*c).to_string()).collect(),
                            aggs: [AggFuncV1::Min, AggFuncV1::Max]
                                .into_iter()
                                .zip(["lo", "hi"])
                                .map(|(func, alias)| AggSpecV1 {
                                    func,
                                    column: Some(column.into()),
                                    alias: alias.into(),
                                })
                                .collect(),
                        }
                        .into(),
                    ),
                    limits: TaskLimitsV2 {
                        max_buffered_bytes: 64 << 20,
                        max_groups: 1000,
                        max_output_bytes: 64 << 20,
                        deadline_ms: 60_000,
                        max_distinct_values: 1 << 20,
                    },
                    output_partitions: None,
                    target_task_bytes: size,
                };
                let (actual, _) = run_query(&uri, request, HarnessOptions::default())
                    .await
                    .unwrap_or_else(|e| panic!("{column}: {e}"));
                assert_eq!(
                    rows(&[actual]),
                    expected_rows,
                    "{column} {group_by:?} {size}"
                );
            }
        }
    }
}

#[tokio::test]
async fn empty_plan_produces_one_global_aggregate_row() {
    use arrow_array::{Array, Int64Array};
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data/table-without-dv-small")
        .canonicalize()
        .unwrap();
    let uri = format!("file://{}/", dir.display());
    let request = ScanRequest {
        query_id: "empty-global".into(),
        snapshot_version: None,
        projection: vec!["value".into()],
        predicate: Some(delta_kernel::Predicate::FALSE),
        aggregate: Some(
            PartialAggSpecV1 {
                group_by: vec![],
                aggs: vec![
                    AggSpecV1 {
                        func: AggFuncV1::CountStar,
                        column: None,
                        alias: "n".into(),
                    },
                    AggSpecV1 {
                        func: AggFuncV1::Sum,
                        column: Some("value".into()),
                        alias: "s".into(),
                    },
                ],
            }
            .into(),
        ),
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1000,
            max_output_bytes: 64 << 20,
            deadline_ms: 60_000,
            max_distinct_values: 1 << 20,
        },
        output_partitions: None,
        target_task_bytes: 1,
    };
    assert!(axon_scan_coordinator::plan_scan(&uri, request.clone())
        .await
        .unwrap()
        .tasks
        .is_empty());
    let (actual, metrics) = run_query(&uri, request, HarnessOptions::default())
        .await
        .unwrap();
    assert_eq!(metrics.tasks, 0);
    assert_eq!(actual.num_rows(), 1);
    assert_eq!(
        actual
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        0
    );
    assert!(actual.column(1).is_null(0));
}

#[tokio::test]
async fn high_precision_decimal_average_matches_datafusion() {
    use arrow_array::Decimal128Array;
    use arrow_schema::{DataType, Field, Schema};
    use axon_scan_task::{AggStateV1, GroupStateV1, ScalarV1};
    let schema = Arc::new(Schema::new(vec![Field::new(
        "x",
        DataType::Decimal128(36, 2),
        true,
    )]));
    let array = Decimal128Array::from(vec![Some(200), Some(300)])
        .with_precision_and_scale(36, 2)
        .unwrap();
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap()),
    )
    .unwrap();
    let expected = ctx
        .sql("SELECT SUM(x) AS s, AVG(x) AS a FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let spec = PartialAggSpecV1 {
        group_by: vec![],
        aggs: [AggFuncV1::Sum, AggFuncV1::Avg]
            .into_iter()
            .zip(["s", "a"])
            .map(|(func, alias)| AggSpecV1 {
                func,
                column: Some("x".into()),
                alias: alias.into(),
            })
            .collect(),
    };
    let scalar = ScalarV1::Decimal128 {
        value: "500".into(),
        precision: 38,
        scale: 2,
    };
    let actual = axon_scan_reducer::finalize_aggregates(
        schema,
        &spec,
        vec![GroupStateV1 {
            keys: vec![],
            states: vec![
                AggStateV1::Sum(Some(scalar.clone())),
                AggStateV1::Avg {
                    sum: Some(scalar),
                    count: 2,
                },
            ],
        }],
    )
    .unwrap();
    assert_eq!(
        actual
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type())
            .collect::<Vec<_>>(),
        expected[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type())
            .collect::<Vec<_>>()
    );
    assert_eq!(rows(&[actual]), rows(&expected));
}

#[tokio::test]
async fn high_precision_decimal_scan_matches_kernel_and_datafusion() {
    use arrow_array::Decimal128Array;
    use arrow_schema::{DataType, Field, Schema};
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    let schema = Arc::new(Schema::new(vec![Field::new(
        "x",
        DataType::Decimal128(36, 2),
        true,
    )]));
    let values = Decimal128Array::from(vec![Some(200), Some(300)])
        .with_precision_and_scale(36, 2)
        .unwrap();
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
    let file = dir.path().join("part.parquet");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1))
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        schema,
        Some(properties),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let delta_schema = json!({"type":"struct", "fields":[{"name":"x", "type":"decimal(36,2)", "nullable":true, "metadata":{}}]}).to_string();
    let actions = [
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        json!({"metaData":{"id":"decimal-test","format":{"provider":"parquet","options":{}},"schemaString":delta_schema,"partitionColumns":[],"configuration":{}}}),
        json!({"add":{"path":"part.parquet","partitionValues":{},"size":std::fs::metadata(file).unwrap().len(),"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":2}).to_string()}}),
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
    let url = delta_kernel::try_parse_uri(&uri).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
    let snapshot = Snapshot::builder_for(&uri).build(engine.as_ref()).unwrap();
    let scan = snapshot.scan_builder().build().unwrap();
    let batches: Vec<RecordBatch> = scan
        .execute(engine)
        .unwrap()
        .map(|d| RecordBatch::from(*ArrowEngineData::try_from_engine_data(d.unwrap()).unwrap()))
        .collect();
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
    )
    .unwrap();
    let expected = ctx
        .sql("SELECT SUM(x) AS s, AVG(x) AS a FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let aggs = [AggFuncV1::Sum, AggFuncV1::Avg]
        .into_iter()
        .zip(["s", "a"])
        .map(|(func, alias)| AggSpecV1 {
            func,
            column: Some("x".into()),
            alias: alias.into(),
        })
        .collect();
    let request = ScanRequest {
        query_id: "decimal36".into(),
        snapshot_version: None,
        projection: vec!["x".into()],
        predicate: None,
        aggregate: Some(
            PartialAggSpecV1 {
                group_by: vec![],
                aggs,
            }
            .into(),
        ),
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1000,
            max_output_bytes: 64 << 20,
            deadline_ms: 60_000,
            max_distinct_values: 1 << 20,
        },
        output_partitions: None,
        target_task_bytes: 1,
    };
    let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
        .await
        .unwrap();
    assert_eq!(plan.tasks.len(), 2);
    let ids: std::collections::BTreeSet<_> = plan
        .tasks
        .iter()
        .map(|t| t.task.task_id().to_string())
        .collect();
    let options = HarnessOptions {
        fault_injection: FaultInjection {
            fail_first: ids.clone(),
            duplicate: ids.clone(),
            duplicate_late: ids,
        },
        ..Default::default()
    };
    let (actual, _) = run_query(&uri, request, options).await.unwrap();
    assert_eq!(
        actual
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type())
            .collect::<Vec<_>>(),
        expected[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type())
            .collect::<Vec<_>>()
    );
    assert_eq!(rows(&[actual]), rows(&expected));
}
