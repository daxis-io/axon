//! The front door over HTTP against real native executors (loopback only): authentication at
//! every hop, publication and replay, saturation, deadlines, the STOP switch, spend guards.
mod support;

use std::collections::BTreeMap;
use std::time::Duration;

use axon_front_door::ManifestRefV1;
use axon_object_commit::{clear_stop, set_stop, StopRecordV1};
use support::*;

fn manifest(answer: &serde_json::Value) -> ManifestRefV1 {
    serde_json::from_value(answer["manifest"].clone()).expect("a manifest reference")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_hop_needs_its_own_secret() {
    let mut stack = Stack::new(4).await;
    let executor = stack.executor_url.clone();
    let (url, door) = stack.front_door(&executor, LEAF_SECRET, 2, 2, None).await;
    // Client → coordinator: the coordinator secret on every route but /healthz.
    for secret in [None, Some(""), Some("wrong"), Some(LEAF_SECRET)] {
        let (status, _, body) = post_query(&url, secret, &aggregate_query("auth", 60_000)).await;
        assert_eq!(
            (status, body["error"].as_str()),
            (401, Some("unauthorized"))
        );
        for path in ["/v1/queries/auth", "/v1/metrics"] {
            assert_eq!(get_json(&url, path, secret).await.0, 401, "{path}");
        }
    }
    assert_eq!(
        reqwest::get(format!("{url}/healthz"))
            .await
            .unwrap()
            .status(),
        200
    );
    // Coordinator → executor: the leaf secret. A front door holding the wrong one gets 401s,
    // never retries them, and publishes nothing.
    let (wrong, _) = stack
        .front_door(&executor, "not-the-leaf-secret", 2, 2, None)
        .await;
    let (status, _, body) = post_query(
        &wrong,
        Some(COORDINATOR_SECRET),
        &aggregate_query("wrong-leaf", 60_000),
    )
    .await;
    assert_eq!(status, 500, "{body}");
    assert!(body["message"].as_str().unwrap().contains("401"), "{body}");
    assert_eq!(
        stack.execution_state("wrong-leaf").await.as_deref(),
        Some("Cancelled")
    );
    // Executor: no secret or a wrong one is 401 on every route.
    for secret in ["", "wrong", COORDINATOR_SECRET] {
        for path in ["/scan", "/v3/tasks"] {
            let status = reqwest::Client::new()
                .post(format!("{executor}{path}"))
                .header("x-leaf-shared-secret", secret)
                .body("{}")
                .send()
                .await
                .unwrap()
                .status();
            assert_eq!(status, 401, "{path}");
        }
    }
    // The secrets never appear in any answer.
    let (_, metrics) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
    let text = metrics.to_string();
    assert!(!text.contains(COORDINATOR_SECRET) && !text.contains(LEAF_SECRET));
    assert!(metrics["refused_unauthorized"].as_u64().unwrap() >= 12);
    drop(door);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_publishes_and_answers_with_the_manifest_reference_only() {
    let mut stack = Stack::new(4).await;
    let executor = stack.executor_url.clone();
    let (url, _door) = stack.front_door(&executor, LEAF_SECRET, 2, 2, None).await;
    // An estimate plans without admitting or running anything.
    let estimate: serde_json::Value = reqwest::Client::new()
        .post(format!("{url}/v1/estimates"))
        .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
        .json(&aggregate_query("agg-1", 60_000))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(estimate["within_limits"], true, "{estimate}");
    assert!(estimate["estimate"]["worst_case_usd"].as_f64().unwrap() > 0.0);
    assert_eq!(stack.execution_state("agg-1").await, None);
    let (status, _, answer) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("agg-1", 60_000),
    )
    .await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["state"], "published");
    assert!(answer.to_string().len() < 16 << 10, "bounded: no rows");
    assert!(answer["estimate"]["tasks"].as_u64().unwrap() > 0);
    assert!(answer["coordinator_ops"]["put"].as_u64().unwrap() > 0);
    let ManifestRefV1::Reduce(sealed) = manifest(&answer) else {
        panic!("{answer}")
    };
    assert_eq!(
        stack.execution_state("agg-1").await.as_deref(),
        Some("Published")
    );
    let (batch, _, totals) =
        axon_dist_harness::read_reduce(stack.output.as_ref(), &sealed, &stack.authorized)
            .await
            .unwrap();
    assert_eq!(totals.rows, KEYS as u64);
    // The oracle: every key's count and sum of ids.
    let mut expected: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for id in 0..(FILES * ROWS_PER_FILE) as i64 {
        let e = expected.entry(id * 7_919 % KEYS).or_default();
        e.0 += 1;
        e.1 += id;
    }
    let col = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap()
            .clone()
    };
    let (keys, n, s) = (col(0), col(1), col(2));
    let mut got = BTreeMap::new();
    for r in 0..batch.num_rows() {
        got.insert(keys.value(r), (n.value(r), s.value(r)));
    }
    assert_eq!(got, expected);
    // Replaying the finished id answers its recorded outcome without running again.
    let (status, _, replay) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("agg-1", 60_000),
    )
    .await;
    assert_eq!((status, &replay), (200, &answer));
    let (_, status_doc) = get_json(&url, "/v1/queries/agg-1", Some(COORDINATOR_SECRET)).await;
    assert_eq!(status_doc["state"], "finished");
    // An export through the same door: hash partitioned, every row read back.
    let (status, _, answer) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &export_query("export-1", 60_000),
    )
    .await;
    assert_eq!(status, 200, "{answer}");
    let ManifestRefV1::Export(sealed) = manifest(&answer) else {
        panic!("{answer}")
    };
    let mut rows = 0u64;
    axon_dist_harness::read_export(stack.output.as_ref(), &sealed, &stack.authorized, |part| {
        rows += part.entry.rows;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(rows, (FILES * ROWS_PER_FILE / 2) as u64);
    assert_eq!(answer["metrics"]["result_rows"], rows);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saturation_queues_a_bounded_number_then_answers_busy_with_retry_after() {
    let mut stack = Stack::new(8).await;
    let slow = stack.slow_proxy(Duration::from_millis(600)).await;
    // One execution at a time, one waiting.
    let (url, door) = stack.front_door(&slow, LEAF_SECRET, 1, 1, None).await;
    let first = {
        let url = url.clone();
        tokio::spawn(async move {
            post_query(
                &url,
                Some(COORDINATOR_SECRET),
                &aggregate_query("sat-1", 60_000),
            )
            .await
        })
    };
    let wait_for = |field: &'static str, value: u64| {
        let url = url.clone();
        async move {
            for _ in 0..400 {
                let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
                if m[field].as_u64() == Some(value) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("{field} never reached {value}");
        }
    };
    wait_for("running", 1).await;
    let second = {
        let url = url.clone();
        tokio::spawn(async move {
            post_query(
                &url,
                Some(COORDINATOR_SECRET),
                &aggregate_query("sat-2", 60_000),
            )
            .await
        })
    };
    wait_for("queued", 1).await;
    let (status, retry, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("sat-3", 60_000),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (503, Some("busy")),
        "{body}"
    );
    assert_eq!(retry.as_deref(), Some("3"));
    assert_eq!(first.await.unwrap().0, 200);
    assert_eq!(second.await.unwrap().0, 200);
    let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
    assert_eq!(m["admitted_after_queueing"], 1);
    assert_eq!(m["refused_busy"], 1);
    assert_eq!(m["published"], 2);
    // The refused id was never started: it can be sent again.
    assert_eq!(stack.execution_state("sat-3").await, None);
    drop(door);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_deadline_closes_the_execution_through_the_commit_adapter() {
    let mut stack = Stack::new(4).await;
    let slow = stack.slow_proxy(Duration::from_millis(4_000)).await;
    let (url, _door) = stack.front_door(&slow, LEAF_SECRET, 2, 2, None).await;
    // A deadline inside the protocol's clock-skew allowance never starts.
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("too-late", 900),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (504, Some("deadline_exceeded")),
        "{body}"
    );
    assert_eq!(stack.execution_state("too-late").await, None);
    // A running execution is interrupted when nothing can commit any more, then closed as
    // DeadlineExceeded once its deadline has passed (the executors' answers never arrive).
    let started = std::time::Instant::now();
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("late", 2_500),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (504, Some("deadline_exceeded")),
        "{body}"
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(2_400) && elapsed < Duration::from_millis(3_900),
        "{elapsed:?}"
    );
    let deadline = body["detail"]["deadline_at_ms"].as_u64().unwrap();
    assert!(deadline > 0);
    // Closed as DeadlineExceeded by the protocol, nothing published.
    assert_eq!(
        stack.execution_state("late").await.as_deref(),
        Some("DeadlineExceeded")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_refuses_new_queries_cancels_running_ones_and_executors_drain() {
    let mut stack = Stack::new(4).await;
    let slow = stack.slow_proxy(Duration::from_millis(800)).await;
    let (url, _door) = stack.front_door(&slow, LEAF_SECRET, 2, 2, None).await;
    let running = {
        let url = url.clone();
        tokio::spawn(async move {
            post_query(
                &url,
                Some(COORDINATOR_SECRET),
                &aggregate_query("stopped-1", 60_000),
            )
            .await
        })
    };
    // Wait until it is running, then set STOP.
    for _ in 0..400 {
        if stack.execution_state("stopped-1").await.as_deref() == Some("Running") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    set_stop(
        stack.output.as_ref(),
        &stack.authorized,
        &StopRecordV1::new("ops-oncall", "dry-run rehearsal", 1),
    )
    .await
    .unwrap();
    let (status, retry, body) = running.await.unwrap();
    assert_eq!(
        (status, body["error"].as_str()),
        (503, Some("stopped")),
        "{body}"
    );
    assert!(retry.is_none() || retry.as_deref() == Some("5"));
    assert_eq!(
        stack.execution_state("stopped-1").await.as_deref(),
        Some("Cancelled")
    );
    // New queries are refused at the door, with who stopped it.
    let (status, retry, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("stopped-2", 60_000),
    )
    .await;
    assert_eq!((status, body["error"].as_str()), (503, Some("stopped")));
    assert_eq!(body["detail"]["stopped_by"], "ops-oncall");
    assert_eq!(retry.as_deref(), Some("5"));
    assert_eq!(stack.execution_state("stopped-2").await, None);
    // The executor refuses new tasks and drains what it had in flight.
    let status = reqwest::Client::new()
        .post(format!("{}/v3/tasks", stack.executor_url))
        .header("x-leaf-shared-secret", LEAF_SECRET)
        .body("{}")
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(status, 503);
    let mut drained = false;
    for _ in 0..500 {
        if stack.executor_config.in_flight() == 0 {
            drained = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(drained, "the executor drains");
    // Resume: queries run again.
    clear_stop(stack.output.as_ref(), &stack.authorized)
        .await
        .unwrap();
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("resumed", 60_000),
    )
    .await;
    assert_eq!(status, 200, "{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spend_guards_refuse_before_admission() {
    let mut stack = Stack::new(4).await;
    let executor = stack.executor_url.clone();
    let (url, door) = stack
        .front_door(&executor, LEAF_SECRET, 2, 2, Some(guard_with_global(1)))
        .await;
    // Per execution: a request may only lower the caps; its own scan cap refuses this plan.
    let mut query = aggregate_query("tight", 60_000);
    query["budget"] = serde_json::json!({"max_scan_bytes": 1});
    let (status, _, body) = post_query(&url, Some(COORDINATOR_SECRET), &query).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("budget_exceeded")),
        "{body}"
    );
    assert_eq!(body["detail"]["refusal"]["dimension"], "scan_bytes");
    assert!(body["detail"]["estimate"]["scan_bytes"].as_u64().unwrap() > 1);
    // A deadline over the wall cap is refused before planning.
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("long", 10_000_000),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("budget_exceeded"))
    );
    assert_eq!(body["detail"]["refusal"]["dimension"], "wall_seconds");
    // A tiny USD cap.
    let mut query = aggregate_query("cheap", 60_000);
    query["budget"] = serde_json::json!({"max_usd": 1e-12});
    let (status, _, body) = post_query(&url, Some(COORDINATOR_SECRET), &query).await;
    assert_eq!(status, 422);
    assert_eq!(body["detail"]["refusal"]["dimension"], "usd");
    // Global: one execution per window. The first runs, the second is refused.
    let (status, _, _) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("g-1", 60_000),
    )
    .await;
    assert_eq!(status, 200);
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &aggregate_query("g-2", 60_000),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (429, Some("global_budget_exhausted"))
    );
    assert_eq!(body["detail"]["refusal"]["dimension"], "global_executions");
    // Nothing refused was ever started.
    for id in ["tight", "long", "cheap", "g-2"] {
        assert_eq!(stack.execution_state(id).await, None, "{id}");
    }
    let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
    assert_eq!(m["started"], 1);
    assert_eq!(m["refused_budget"], 3);
    assert_eq!(m["refused_global_budget"], 1);
    // An unknown table is refused too (the catalog is an allowlist).
    let mut query = aggregate_query("other-table", 60_000);
    query["query"]["spec"]["input"]["table"] = "s3://someone/else/".into();
    let (status, _, body) = post_query(&url, Some(COORDINATOR_SECRET), &query).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (404, Some("unknown_table"))
    );
    drop(door);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_cancel_closes_the_execution() {
    let mut stack = Stack::new(4).await;
    let slow = stack.slow_proxy(Duration::from_millis(800)).await;
    let (url, _door) = stack.front_door(&slow, LEAF_SECRET, 2, 2, None).await;
    let running = {
        let url = url.clone();
        tokio::spawn(async move {
            post_query(
                &url,
                Some(COORDINATOR_SECRET),
                &aggregate_query("cancel-me", 60_000),
            )
            .await
        })
    };
    for _ in 0..400 {
        if stack.execution_state("cancel-me").await.as_deref() == Some("Running") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let status = reqwest::Client::new()
        .post(format!("{url}/v1/queries/cancel-me/cancel"))
        .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(status, 202);
    let (status, _, body) = running.await.unwrap();
    assert_eq!(
        (status, body["error"].as_str()),
        (409, Some("cancelled")),
        "{body}"
    );
    assert_eq!(
        stack.execution_state("cancel-me").await.as_deref(),
        Some("Cancelled")
    );
}

#[test]
fn date32_comparisons_preserve_the_kernel_literal_type() {
    use axon_front_door::{api::ComparisonV1, plan::predicate};
    use delta_kernel::expressions::{Expression, Scalar};
    let comparison = serde_json::from_value::<ComparisonV1>(serde_json::json!({
        "column":"day", "op":"ge", "value":{"date32":20454}
    }))
    .unwrap();
    let expected = delta_kernel::Predicate::ge(
        Expression::column(["day"]),
        Expression::Literal(Scalar::Date(20454)),
    );
    assert_eq!(predicate(&[comparison]).unwrap(), Some(expected));
}
