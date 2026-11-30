use arrow_array::Int64Array;
use axon_dist_harness::{run_query, HarnessOptions};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{AggFuncV1, AggSpecV1, PartialAggSpecV1, TaskLimitsV1};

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
        target_task_bytes: 1,
    };
    let plan = plan_scan(&uri, request.clone()).await.unwrap();
    let ids = plan.tasks.iter().map(|t| t.task.task_id.clone()).collect();
    let options = HarnessOptions {
        max_concurrency: 2,
        fault_injection: FaultInjection {
            fail_first: ids,
            duplicate: plan.tasks.iter().map(|t| t.task.task_id.clone()).collect(),
        },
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
        limits: TaskLimitsV1 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1000,
            max_output_bytes: 64 << 20,
            deadline_ms: 60_000,
        },
        target_task_bytes: 1,
    };
    let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
        .await
        .unwrap();
    assert!(plan.tasks.len() > 1);
    let mut sizes = Vec::new();
    for task in &plan.tasks {
        let result = execute_task(
            &task.task,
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
        aggregate: Some(PartialAggSpecV1 {
            group_by: vec!["letter".into()],
            aggs: vec![AggSpecV1 {
                func: AggFuncV1::CountStar,
                column: None,
                alias: "n".into(),
            }],
        }),
        limits: TaskLimitsV1 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1,
            max_output_bytes: 64 << 20,
            deadline_ms: 60_000,
        },
        target_task_bytes: 1,
    };
    assert!(matches!(
        run_query(&uri, request, HarnessOptions::default()).await,
        Err(axon_dist_harness::HarnessError::Reduce(
            axon_scan_reducer::ReduceError::GroupLimit
        ))
    ));
}
