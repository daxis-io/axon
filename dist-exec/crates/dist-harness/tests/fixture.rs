use arrow_array::Int64Array;
use axon_dist_harness::{run_query, HarnessOptions};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{AggFuncV1, AggSpecV1, PartialAggSpecV1, TaskLimitsV2};

#[tokio::test]
async fn counts_rows_after_deletion_vector() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-leaf/tests/data/table-with-dv-small")
        .canonicalize()
        .unwrap();
    let uri = format!("file://{}/", dir.display());
    let request = ScanRequest {
        query_id: "dv-count".into(),
        snapshot_version: None,
        projection: vec!["value".into()],
        predicate: None,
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
        target_task_bytes: 1,
    };
    let (batch, metrics) = run_query(&uri, request, HarnessOptions::default())
        .await
        .unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        8
    );
    assert_eq!(metrics.rows_after_dv, 8);
}

#[tokio::test]
async fn duplicate_delivery_and_injected_retry_do_not_double_count() {
    use axon_dist_harness::FaultInjection;
    use axon_scan_coordinator::plan_scan;
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-leaf/tests/data/table-with-dv-small")
        .canonicalize()
        .unwrap();
    let uri = format!("file://{}/", dir.display());
    let request = ScanRequest {
        query_id: "fault".into(),
        snapshot_version: None,
        projection: vec!["value".into()],
        predicate: None,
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
        target_task_bytes: 1,
    };
    let plan = plan_scan(&uri, request.clone()).await.unwrap();
    let ids: std::collections::BTreeSet<_> = plan
        .tasks
        .iter()
        .map(|t| t.task.task_id().to_string())
        .collect();
    let options = HarnessOptions {
        max_concurrency: 2,
        fault_injection: FaultInjection {
            fail_first: ids.clone(),
            duplicate_late: ids,
            duplicate: plan
                .tasks
                .iter()
                .map(|t| t.task.task_id().to_string())
                .collect(),
        },
        ..HarnessOptions::default()
    };
    let (batch, metrics) = run_query(&uri, request, options).await.unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        8
    );
    assert_eq!(metrics.retries, metrics.tasks);
}

#[tokio::test]
async fn total_row_output_is_bounded_across_tasks() {
    use axon_scan_leaf::{execute_task, ObjectStoreRangeReader, SystemClock};
    use axon_scan_task::LeafPayloadV1;
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data/multi-rg-dv")
        .canonicalize()
        .unwrap();
    let uri = format!("file://{}/", dir.display());
    let mut request = ScanRequest {
        query_id: "row-cap".into(),
        snapshot_version: None,
        projection: vec!["id".into()],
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
        target_task_bytes: 1,
    };
    let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
        .await
        .unwrap();
    assert!(plan.tasks.len() > 1);
    let mut sizes = Vec::new();
    for task in &plan.tasks {
        let result = execute_task(
            task.task.as_v1().unwrap(),
            &ObjectStoreRangeReader::local(),
            &SystemClock::default(),
        )
        .await
        .unwrap();
        let LeafPayloadV1::ArrowIpc { base64 } = result.outcome.unwrap() else {
            panic!("expected rows")
        };
        sizes.push(base64.len());
    }
    let limit = *sizes.iter().max().unwrap() + 64;
    assert!(sizes.iter().sum::<usize>() * 3 / 4 > limit);
    request.limits.max_output_bytes = limit as u64;
    assert!(matches!(
        run_query(&uri, request, HarnessOptions::default()).await,
        Err(axon_dist_harness::HarnessError::Reduce(
            axon_scan_reducer::ReduceError::OutputLimit
        ))
    ));
}

#[tokio::test]
async fn group_limit_applies_to_union_of_leaf_groups() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data/basic_partitioned")
        .canonicalize()
        .unwrap();
    let uri = format!("file://{}/", dir.display());
    let request = ScanRequest {
        query_id: "group-cap".into(),
        snapshot_version: None,
        projection: vec!["letter".into(), "number".into()],
        predicate: None,
        aggregate: Some(
            PartialAggSpecV1 {
                group_by: vec!["letter".into()],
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
            max_groups: 1,
            max_output_bytes: 64 << 20,
            deadline_ms: 60_000,
            max_distinct_values: 1 << 20,
        },
        output_partitions: None,
        target_task_bytes: 1,
    };
    assert!(matches!(
        run_query(&uri, request, HarnessOptions::default()).await,
        Err(axon_dist_harness::HarnessError::Reduce(
            axon_scan_reducer::ReduceError::GroupLimit
        ))
    ));
}

#[tokio::test]
async fn native_placement_uses_larger_buffer_and_matches_kernel_rows() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data/multi-rg-dv")
        .canonicalize()
        .unwrap();
    let uri = format!("file://{}/", dir.display());
    let url = delta_kernel::try_parse_uri(&uri).unwrap();
    let engine = std::sync::Arc::new(
        delta_kernel_default_engine::DefaultEngineBuilder::new(
            delta_kernel_default_engine::storage::store_from_url(&url).unwrap(),
        )
        .build(),
    );
    let snapshot = delta_kernel::Snapshot::builder_for(&uri)
        .build(engine.as_ref())
        .unwrap();
    let scan = snapshot.scan_builder().build().unwrap();
    let rows: Vec<arrow_array::RecordBatch> = scan
        .execute(engine)
        .unwrap()
        .map(|batch| {
            arrow_array::RecordBatch::from(
                *delta_kernel::engine::arrow_data::ArrowEngineData::try_from_engine_data(
                    batch.unwrap(),
                )
                .unwrap(),
            )
        })
        .collect();
    let context = datafusion::prelude::SessionContext::new();
    context
        .register_table(
            "t",
            std::sync::Arc::new(
                datafusion::datasource::MemTable::try_new(rows[0].schema(), vec![rows]).unwrap(),
            ),
        )
        .unwrap();
    let oracle = context
        .sql("SELECT COUNT(*) AS n FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let expected = oracle[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    let request = ScanRequest {
        query_id: "native".into(),
        snapshot_version: None,
        projection: vec!["value".into()],
        predicate: None,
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
            max_buffered_bytes: 20000,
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
    assert!(plan.stats.native_tasks > 0);
    let (batch, _) = run_query(
        &uri,
        request,
        HarnessOptions {
            native_max_buffered_bytes: 64 << 20,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected
    );
}

#[tokio::test]
async fn exhausted_real_io_failure_is_returned() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-leaf/tests/data/table-with-dv-small")
        .canonicalize()
        .unwrap();
    let uri = format!("file://{}/", dir.display());
    let request = ScanRequest {
        query_id: "retry-exhausted".into(),
        snapshot_version: None,
        projection: vec!["value".into()],
        predicate: None,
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
        target_task_bytes: 1,
    };
    let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
        .await
        .unwrap();
    let options = HarnessOptions {
        max_retries: 0,
        fault_injection: axon_dist_harness::FaultInjection {
            fail_first: plan
                .tasks
                .iter()
                .map(|t| t.task.task_id().to_string())
                .collect(),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(
        matches!(run_query(&uri, request, options).await, Err(axon_dist_harness::HarnessError::Reduce(axon_scan_reducer::ReduceError::Leaf(error))) if error.kind == axon_scan_task::LeafErrorKindV1::Io)
    );
}
