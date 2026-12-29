//! The adaptive width belongs to the pinned physical plan, from quote to sealed result.
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use axon_front_door::plan::{plan, PlanFailure, Planned};
use axon_front_door::{Catalog, ManifestRefV1, PlanDefaults};
use axon_scan_coordinator::ScanCoordinator;
use delta_kernel_default_engine::DefaultEngineBuilder;
use serde_json::json;
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selected_width_binds_both_stages_and_the_plan_digest() {
    let dir = tempfile::tempdir().unwrap();
    write_table(dir.path());
    let uri = file_url(dir.path());
    let store: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new());
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let coordinator = ScanCoordinator::new(&uri, engine, store.clone());
    let catalog = Catalog::parse(&format!("fact={uri}")).unwrap();
    let defaults = PlanDefaults::default();
    let mut digests = Vec::new();
    for (width, expected, allowance) in [
        (json!({"auto":4}), 1, defaults.adaptive_reducer_bytes),
        (json!(1), 1, defaults.adaptive_reducer_bytes),
        (json!(4), 4, defaults.adaptive_reducer_bytes),
        (json!({"auto":4}), 4, 0),
        (json!({"auto":0}), 0, defaults.adaptive_reducer_bytes),
        (json!({"auto":4097}), 0, defaults.adaptive_reducer_bytes),
        (json!(0), 0, defaults.adaptive_reducer_bytes),
    ] {
        let mut query = aggregate_query("same-id", 60_000)["query"].clone();
        query["spec"]["partitions"] = width;
        let result = plan(
            &serde_json::from_value(query).unwrap(),
            "same-id",
            &catalog,
            &store,
            "s3://exports/out/same-id/",
            &PlanDefaults {
                adaptive_reducer_bytes: allowance,
                ..defaults.clone()
            },
            60_000,
        )
        .await;
        if expected == 0 {
            assert!(matches!(result, Err(PlanFailure::Invalid(_))));
            continue;
        }
        let (Planned::Aggregate { request, spec, .. }, shape) = result.unwrap() else {
            panic!("expected an aggregate")
        };
        assert_eq!(request.snapshot_version, Some(0));
        assert_eq!(shape.snapshot_versions, [0]);
        assert_eq!(shape.run_tasks, u64::from(expected));
        assert_eq!(request.output_partitions, Some(expected));
        assert_eq!(spec.partitions, expected);
        let physical = coordinator.plan_reduce(request, spec).await.unwrap();
        assert_eq!(physical.num_partitions, expected);
        assert_eq!(physical.reducers.len(), expected as usize);
        assert!(!physical.partial.is_empty());
        for task in physical.partial {
            assert_eq!(
                task.scan.output_partitioning.unwrap().num_partitions,
                expected
            );
            assert_eq!(task.sink.partitioning, physical.partitioning);
        }
        for task in physical.reducers {
            assert_eq!(task.sink.partitioning, physical.partitioning);
        }
        digests.push(physical.plan_digest);
    }
    // Same effective plan as explicit P=1. A disabled policy falls back to explicit P=4.
    assert_eq!(digests[0], digests[1]);
    assert_ne!(digests[0], digests[2]);
    assert_eq!(digests[2], digests[3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quote_admission_and_published_result_agree_over_http() {
    let mut stack = Stack::new(4).await;
    let executor = stack.executor_url.clone();
    let (url, _door) = stack.front_door(&executor, LEAF_SECRET, 2, 2, None).await;
    let mut expected: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for id in 0..(FILES * ROWS_PER_FILE) as i64 {
        let e = expected.entry(id * 7_919 % KEYS).or_default();
        e.0 += 1;
        e.1 += id;
    }
    for (id, partitions, width) in [
        ("auto", json!({"auto":4}), 1),
        ("explicit", json!(4), 4),
        ("distinct", json!({"auto":3}), 3),
    ] {
        let mut request = aggregate_query(id, 60_000);
        let spec = &mut request["query"]["spec"];
        spec["partitions"] = partitions;
        spec["input"]["snapshot_version"] = json!(0);
        if id == "distinct" {
            spec["aggregates"][1]["func"] = json!("count_distinct");
        }
        let quote: serde_json::Value = reqwest::Client::new()
            .post(format!("{url}/v1/estimates"))
            .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
            .json(&request)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(quote["within_limits"], true, "{quote}");
        assert_eq!(quote["estimate"]["native_run_tasks"], width, "{quote}");
        assert_eq!(stack.execution_state(id).await, None);
        let (status, _, answer) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        assert_eq!(status, 200, "{answer}");
        assert_eq!(answer["estimate"]["native_run_tasks"], width);
        assert_eq!(answer["estimate"]["tasks"], quote["estimate"]["tasks"]);
        let ManifestRefV1::Reduce(sealed) =
            serde_json::from_value(answer["manifest"].clone()).unwrap()
        else {
            panic!("expected a reducer manifest")
        };
        assert_eq!(sealed.num_partitions, width);
        let (batch, _, totals) =
            axon_dist_harness::read_reduce(stack.output.as_ref(), &sealed, &stack.authorized)
                .await
                .unwrap();
        assert_eq!(totals.rows, KEYS as u64);
        assert_eq!(batch.num_rows(), expected.len());
        let col = |i: usize| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
        };
        let mut seen = std::collections::BTreeSet::new();
        for r in 0..batch.num_rows() {
            let key = col(0).value(r);
            assert!(seen.insert(key));
            let (count, sum) = expected[&key];
            assert_eq!(col(1).value(r), count);
            assert_eq!(col(2).value(r), if id == "distinct" { count } else { sum });
        }
    }
}
