//! Contract version selection: version 2 tasks exactly when a request partitions its output or
//! counts distinct values; version 1 tasks (and ids) otherwise.
mod common;

use axon_scan_coordinator::{plan_scan, PlanError, ScanPlan, ScanRequest};
use axon_scan_task::*;
use common::*;

const MULTI_RG: &str = "multi-rg-dv";

async fn plan(request: ScanRequest) -> ScanPlan {
    plan_scan(&table_path(MULTI_RG), request).await.unwrap()
}

fn aggregate(distinct: bool) -> PartialAggSpecV2 {
    let mut aggs = vec![AggSpecV2 {
        func: AggFuncV2::CountStar,
        column: None,
        alias: "n".into(),
    }];
    if distinct {
        aggs.push(AggSpecV2 {
            func: AggFuncV2::CountDistinct,
            column: Some("id".into()),
            alias: "d".into(),
        });
    }
    PartialAggSpecV2 {
        group_by: vec!["id".into()],
        aggs,
    }
}

fn request_with(distinct: bool, partitions: Option<u32>) -> ScanRequest {
    let mut req = request(&["id"]);
    req.aggregate = Some(aggregate(distinct));
    req.output_partitions = partitions;
    req.target_task_bytes = 1;
    req
}

fn ids(plan: &ScanPlan) -> Vec<String> {
    plan.tasks
        .iter()
        .map(|t| t.task.task_id().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn version_follows_the_features_used() {
    let v1 = plan(request_with(false, None)).await;
    assert_eq!(v1.contract_version, 1);
    assert!(v1.tasks.iter().all(|t| matches!(t.task, ScanTask::V1(_))));
    assert_contract_round_trip(&v1);

    let partitioned = plan(request_with(false, Some(64))).await;
    assert_eq!(partitioned.contract_version, 2);
    assert!(partitioned.tasks.len() > 1);
    for t in &partitioned.tasks {
        let task = t.task.as_v2().expect("version 2");
        assert_eq!(
            task.output_partitioning,
            Some(OutputPartitioningV2 {
                num_partitions: 64,
                hash: KeyHashV2::AxonKeyHashV1
            })
        );
        assert_eq!(task.aggregate, Some(aggregate(false)));
        assert_eq!(task.limits, limits());
        task.validate().unwrap();
        let json = serde_json::to_string(&t.task).unwrap();
        assert_eq!(ScanTask::from_json(&json).unwrap(), t.task);
        assert!(ScanTaskV1::from_json(&json).is_err());
    }
    // The same files and row groups, in the same order, as the version 1 plan.
    let files = |p: &ScanPlan| -> Vec<Vec<FileTaskV1>> {
        p.tasks.iter().map(|t| t.task.files().to_vec()).collect()
    };
    assert_eq!(files(&v1), files(&partitioned));

    let distinct = plan(request_with(true, None)).await;
    assert_eq!(distinct.contract_version, 2);
    for t in &distinct.tasks {
        let task = t.task.as_v2().unwrap();
        assert_eq!(task.output_partitioning, None);
        assert!(task.aggregate.as_ref().unwrap().requires_v2());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn task_ids_are_scoped_by_version_and_v1_ids_ignore_the_distinct_limit() {
    let base = plan(request_with(false, None)).await;
    let mut more_distinct = request_with(false, None);
    more_distinct.limits.max_distinct_values += 1;
    // A version 1 task carries no distinct limit, so its id cannot depend on it.
    assert_eq!(ids(&base), ids(&plan(more_distinct).await));

    let p8 = plan(request_with(false, Some(8))).await;
    let p16 = plan(request_with(false, Some(16))).await;
    let mut p8_limit = request_with(false, Some(8));
    p8_limit.limits.max_distinct_values += 1;
    let p8_limit = plan(p8_limit).await;
    let all: std::collections::HashSet<String> = [&base, &p8, &p16, &p8_limit]
        .iter()
        .flat_map(|p| ids(p))
        .collect();
    assert_eq!(
        all.len(),
        4 * base.tasks.len(),
        "every variant has its own ids"
    );
    assert_eq!(ids(&p8), ids(&plan(request_with(false, Some(8))).await));
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_version_2_requests_are_rejected_before_planning() {
    let invalid = |r: Result<ScanPlan, PlanError>| {
        assert!(matches!(r, Err(PlanError::InvalidRequest(_))), "{r:?}");
    };
    let table = table_path(MULTI_RG);
    for n in [0, 4097] {
        invalid(plan_scan(&table, request_with(false, Some(n))).await);
    }
    let mut r = request_with(false, Some(8));
    r.aggregate = None;
    invalid(plan_scan(&table, r).await);
    let mut r = request_with(true, None);
    r.limits.max_distinct_values = 0;
    invalid(plan_scan(&table, r).await);
    let mut r = request_with(true, None);
    r.aggregate.as_mut().unwrap().aggs[1].column = None;
    invalid(plan_scan(&table, r).await);
    // Bounds are inclusive.
    for n in [1, 4096] {
        assert_eq!(plan(request_with(false, Some(n))).await.contract_version, 2);
    }
}
