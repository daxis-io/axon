//! The front door over HTTP against real native executors (loopback only): authentication at
//! every hop, publication and replay, saturation, deadlines, the STOP switch, spend guards.
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axon_front_door::budget::{Ledger, LedgerStateV1, LEDGER_RECORD};
use axon_front_door::ManifestRefV1;
use axon_object_commit::{clear_stop, set_stop, Fault, FaultRule, FaultyStore, Op, StopRecordV1};
use support::*;

fn manifest(answer: &serde_json::Value) -> ManifestRefV1 {
    serde_json::from_value(answer["manifest"].clone()).expect("a manifest reference")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixture_assertion_matches_the_running_catalog_before_planning() {
    use axon_front_door::plan::Catalog;

    let mut stack = Stack::new(4).await;
    let executor = stack.executor_url.clone();
    let root = "r2://fixtures/10g/";
    write_table(&stack.tables.join("10g/fact"));
    write_table(&stack.tables.join("10g/dim"));
    let tables = stack.tables.clone();
    let (url, _) = stack
        .front_door_with(&executor, LEAF_SECRET, 2, 2, None, |config| {
            config.catalog = Catalog::parse(&format!("fact={root}fact/,dim={root}dim/")).unwrap();
            config.run.table_store =
                Arc::new(object_store::local::LocalFileSystem::new_with_prefix(tables).unwrap());
        })
        .await;
    let request = |fixture: &str, version: Option<u64>| {
        let mut request = aggregate_query("fixture-assertion", 60_000);
        request["expected_fixture_root"] = fixture.into();
        if let Some(version) = version {
            request["query"]["spec"]["input"]["snapshot_version"] = version.into();
        }
        request
    };
    let client = reqwest::Client::new();
    let post = |path: &str, request: serde_json::Value| {
        client
            .post(format!("{url}{path}"))
            .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
            .json(&request)
            .send()
    };
    for path in ["/v1/estimates", "/v1/queries"] {
        for request in [request("r2://fixtures/tiny/", Some(0)), request(root, None)] {
            let response = post(path, request).await.unwrap();
            assert_eq!(response.status(), 409);
            let answer: serde_json::Value = response.json().await.unwrap();
            assert_eq!(answer["error"], "fixture_binding_mismatch");
        }
    }
    assert_eq!(stack.execution_state("fixture-assertion").await, None);
    let response = post("/v1/estimates", request(root, Some(0))).await.unwrap();
    assert_eq!(response.status(), 200);
    let estimate: serde_json::Value = response.json().await.unwrap();
    assert_eq!(estimate["fixture_root"], root);
    assert_eq!(
        estimate["estimate"]["snapshot_versions"],
        serde_json::json!([0])
    );
    assert_eq!(
        post("/v1/estimates", request(root, Some(1)))
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(stack.execution_state("fixture-assertion").await, None);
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
    // Changing the operation, budget or snapshot cannot recover the earlier manifest.
    let original = aggregate_query("agg-1", 60_000);
    let mut pinned = original.clone();
    pinned["query"]["spec"]["input"]["snapshot_version"] = 1.into();
    let mut budget = original.clone();
    budget["budget"] = serde_json::json!({"max_tasks": 1});
    for changed in [export_query("agg-1", 60_000), pinned, budget] {
        let (status, _, conflict) = post_query(&url, Some(COORDINATOR_SECRET), &changed).await;
        assert_eq!(status, 409);
        assert_eq!(conflict["error"], "execution_conflict");
        assert!(conflict.get("manifest").is_none());
    }
    let lookup = reqwest::Client::new()
        .get(format!("{url}/v1/queries/agg-1"))
        .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
        .send()
        .await
        .unwrap();
    let expected =
        axon_object_commit::checksum::sha256_hex(&serde_json::to_vec(&original).unwrap());
    assert_eq!(lookup.headers()["x-axon-query-sha256"], expected.as_str());
    let status_doc = lookup.json::<serde_json::Value>().await.unwrap();
    assert_eq!(status_doc["state"], "finished");
    assert_eq!(status_doc["answer"], answer);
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
    for (request, expected) in [
        (aggregate_query("sat-1", 60_000), "execution_in_progress"),
        (export_query("sat-1", 60_000), "execution_conflict"),
    ] {
        let (status, _, reply) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        assert_eq!(status, 409);
        assert_eq!(reply["error"], expected);
    }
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
    assert_eq!(m["started"], 2);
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
    let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
    assert_eq!(m["started"], 0);
    assert_eq!(m["ledger"]["executions"], 0);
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
async fn small_parquet_reservations_cover_packed_and_split_tasks_across_coordinators() {
    async fn quote(url: &str, query: &serde_json::Value) -> serde_json::Value {
        reqwest::Client::new()
            .post(format!("{url}/v1/estimates"))
            .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
            .json(query)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    let mut stack = Stack::new(4).await;
    let executor = stack.executor_url.clone();
    let file_bytes: u64 = (0..FILES)
        .map(|i| {
            std::fs::metadata(stack.tables.join(format!("fact/part-{i:05}.parquet")))
                .unwrap()
                .len()
        })
        .sum();
    let mut guard = guard_with_global(10);
    guard.global.max_scan_bytes = file_bytes;
    let mut urls = vec![];
    for enabled in [false, true, true] {
        let (url, _) = stack
            .front_door_with(&executor, LEAF_SECRET, 2, 2, Some(guard.clone()), |cfg| {
                cfg.defaults.target_task_bytes = 32 << 20;
                cfg.defaults.small_parquet_reads = enabled;
            })
            .await;
        urls.push(url);
    }
    let [baseline, first, peer] = urls.as_slice() else {
        unreachable!()
    };
    let mut query = aggregate_query("packed", 60_000);
    let base = quote(baseline, &query).await;
    assert_eq!(base["estimate"]["leaf_tasks"], 1);
    let projected = base["estimate"]["scan_bytes"].as_u64().unwrap();
    assert!(projected > 0 && projected < file_bytes);

    // Each file has two row groups. Splitting into one task per group
    // doubles whole-file reads but does not duplicate projected column bytes.
    let mut split = query.clone();
    split["query"]["spec"]["input"]["target_task_bytes"] = 1.into();
    assert_eq!(
        quote(baseline, &split).await["estimate"]["scan_bytes"],
        projected
    );
    let split_quote = quote(first, &split).await;
    assert_eq!(split_quote["estimate"]["leaf_tasks"], 2 * FILES);
    assert_eq!(split_quote["estimate"]["scan_bytes"], 2 * file_bytes);

    let mut tight = aggregate_query("tight", 60_000);
    tight["budget"] = serde_json::json!({"max_scan_bytes": (projected + file_bytes) / 2});
    assert_eq!(quote(baseline, &tight).await["within_limits"], true);
    assert_eq!(quote(first, &tight).await["within_limits"], false);
    let (status, _, body) = post_query(first, Some(COORDINATOR_SECRET), &tight).await;
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["detail"]["refusal"]["dimension"], "scan_bytes");
    assert_eq!(body["detail"]["estimate"]["scan_bytes"], file_bytes);
    assert_eq!(stack.execution_state("tight").await, None);

    let (status, _, body) = post_query(first, Some(COORDINATOR_SECRET), &query).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["estimate"]["scan_bytes"], file_bytes);
    query["execution_id"] = "second".into();
    let (status, _, body) = post_query(peer, Some(COORDINATOR_SECRET), &query).await;
    assert_eq!(status, 429, "{body}");
    assert_eq!(body["detail"]["refusal"]["dimension"], "global_scan_bytes");
    let (_, metrics) = get_json(peer, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
    assert_eq!(metrics["ledger"]["executions"], 1);
    assert_eq!(metrics["ledger"]["scan_bytes"], file_bytes);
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

/// A front door whose view of the output is a [`HookStore`] firing on the first write `trigger`
/// matches, with its STOP watcher effectively off (so only the publication path can see STOP).
async fn hooked(
    stack: &mut Stack,
    trigger: impl Fn(&str, &str, &[u8]) -> Act + Send + Sync + 'static,
) -> (
    String,
    std::sync::Arc<axon_front_door::FrontDoor>,
    std::sync::Arc<HookStore>,
) {
    let hook = std::sync::Arc::new(HookStore {
        inner: stack.output.clone(),
        authorized: stack.authorized.clone(),
        trigger: Box::new(trigger),
        before_io: None,
        fired: Default::default(),
        unreadable_records: Default::default(),
    });
    let output = hook.clone() as std::sync::Arc<dyn axon_object_commit::CommitStore>;
    let pool = stack.executor_url.clone();
    let (url, door) = stack
        .front_door_with(&pool, LEAF_SECRET, 2, 2, None, |config| {
            config.run.output = output;
            config.stop_poll = Duration::from_secs(3600);
        })
        .await;
    (url, door, hook)
}

/// STOP at the publication gate cancels the execution. The result and owner marker depend
/// on whether the cancellation finished fencing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_set_after_sealing_is_read_at_the_publication_gate() {
    use axon_scan_task::v3::ExecutionRecordV3;

    for fenced in [false, true] {
        let mut stack = Stack::new(4).await;
        if !fenced {
            // Stage registration and the cancellation decision must land.
            stack.output = Arc::new(
                FaultyStore::new(stack.output.clone()).with_rule(
                    FaultRule::new(Op::PutIfMatch, "_execution.json", Fault::FailBefore)
                        .skip(2)
                        .times(u32::MAX),
                ),
            );
        }
        let (url, _door, hook) = hooked(&mut stack, |op, key, _| {
            if op == "put_if_absent" && key.ends_with("_seal.json") {
                Act::Stop
            } else {
                Act::Pass
            }
        })
        .await;
        let (status, _, body) = post_query(
            &url,
            Some(COORDINATOR_SECRET),
            &export_query("gated", 60_000),
        )
        .await;
        assert!(hook.fired.load(std::sync::atomic::Ordering::SeqCst));
        let expected = if fenced {
            (503, "stopped")
        } else {
            (500, "outcome_unknown")
        };
        assert_eq!(
            (status, body["error"].as_str()),
            (expected.0, Some(expected.1)),
            "{body}"
        );
        let root = axon_front_door::run::execution_root(&stack.authorized, "gated").unwrap();
        let key = root.execution_record("gated").unwrap().object_key;
        let stored = stack.output.get(&key, 1 << 20).await.unwrap().unwrap();
        let record: ExecutionRecordV3 = serde_json::from_slice(&stored.bytes).unwrap();
        assert_eq!(record.state.is_closed(), fenced, "{record:?}");
        assert_eq!(record.state.is_closing(), !fenced, "{record:?}");
        assert_eq!(marker(&stack, "gated").await.is_some(), !fenced);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_during_marker_acquisition_refuses_admission() {
    let mut stack = Stack::new(4).await;
    let (url, _, hook) = hooked(&mut stack, |op, key, _| {
        if op == "put_if_absent" && key.contains("/_ops/running/") {
            Act::Stop
        } else {
            Act::Pass
        }
    })
    .await;
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &export_query("marked", 60_000),
    )
    .await;
    assert!(hook.fired.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!((status, body["error"].as_str()), (503, Some("stopped")));
    assert!(stack.execution_state("marked").await.is_none());
    assert!(marker(&stack, "marked").await.is_none());
    let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
    assert_eq!(m["started"], 0);
    assert_eq!(m["ledger"]["executions"], 0);
}

/// No admission has happened while the marker create is pending. If STOP is swept and resumed
/// first, the actual post-marker STOP read admits the query in the resumed interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_marker_is_admitted_only_after_stop_has_resumed() {
    let mut stack = Stack::new(4).await;
    let (url, _, hook) = hooked(&mut stack, |op, key, _| {
        if op == "put_if_absent" && key.contains("/_ops/running/") {
            Act::StopFenceAndResume { tombstones: 0 }
        } else {
            Act::Pass
        }
    })
    .await;
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &export_query("late-marker", 60_000),
    )
    .await;
    assert!(hook.fired.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        stack.execution_state("late-marker").await.as_deref(),
        Some("Published")
    );
}

/// The same lifecycle after admission cannot restart the run. The STOP tombstone wins the
/// create at the execution-record key, even though the delayed start resumes after STOP clears.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_admitted_marker_stays_fenced_after_stop_has_resumed() {
    let mut stack = Stack::new(4).await;
    let (url, _, hook) = hooked(&mut stack, |op, key, _| {
        if op == "put_if_absent" && key.ends_with("_execution.json") {
            Act::StopFenceAndResume { tombstones: 1 }
        } else {
            Act::Pass
        }
    })
    .await;
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &export_query("admitted-marker", 60_000),
    )
    .await;
    assert!(hook.fired.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        (status, body["error"].as_str()),
        (409, Some("execution_conflict")),
        "{body}"
    );
    assert_eq!(
        stack.execution_state("admitted-marker").await.as_deref(),
        Some("Cancelled")
    );
}

/// The STOP command's fence: a STOP acknowledged after the publication gate passed (the record
/// is set and every marked execution cancelled by CAS) is never followed by a publication.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acknowledged_stop_fences_a_publication_already_past_its_gate() {
    let mut stack = Stack::new(4).await;
    let (url, _door, hook) = hooked(&mut stack, |op, key, bytes| {
        if publishing(op, key, bytes) {
            Act::StopAndFence
        } else {
            Act::Pass
        }
    })
    .await;
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &export_query("fenced", 60_000),
    )
    .await;
    assert!(hook.fired.load(std::sync::atomic::Ordering::SeqCst));
    assert_ne!(status, 200, "{body}");
    assert_eq!(body["error"].as_str(), Some("stopped"), "{body}");
    assert_eq!(
        stack.execution_state("fenced").await.as_deref(),
        Some("Cancelled")
    );
}

/// A STOP never overwrites the driver's settlement: a publication whose outcome is unknown
/// stays `outcome_unknown`, never reported `stopped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_never_overwrites_an_unknown_outcome() {
    let mut stack = Stack::new(4).await;
    let (url, _door, hook) = hooked(&mut stack, |op, key, bytes| {
        if publishing(op, key, bytes) {
            Act::StopThenLoseTheAck
        } else {
            Act::Pass
        }
    })
    .await;
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &export_query("unknown", 60_000),
    )
    .await;
    assert!(hook.fired.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        (status, body["error"].as_str()),
        (500, Some("outcome_unknown")),
        "{body}"
    );
}

/// The deadline is the instant fixed at admission, carried unchanged into the driver: a slow
/// replan inside the driver (its table reads stall) can never move it, so nothing is published
/// after `deadline_at_ms`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_replan_never_extends_the_deadline() {
    use std::sync::atomic::Ordering::SeqCst;
    let mut stack = Stack::new(4).await;
    let slow = std::sync::Arc::new(SlowStore::new(std::sync::Arc::new(
        object_store::local::LocalFileSystem::new(),
    )));
    let table_store = slow.clone() as std::sync::Arc<dyn object_store::ObjectStore>;
    let pool = stack.executor_url.clone();
    let (url, _door) = stack
        .front_door_with(&pool, LEAF_SECRET, 2, 2, None, |config| {
            config.run.table_store = table_store;
        })
        .await;
    // How many table reads one planning makes (the front door's, before admission).
    let query = export_query("replan", 4_000);
    let response = reqwest::Client::new()
        .post(format!("{url}/v1/estimates"))
        .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
        .json(&query)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let per_plan = slow.calls.load(SeqCst);
    assert!(per_plan > 0);
    // The query's own planning runs at full speed; the driver's replanning (the next read)
    // stalls for the whole deadline.
    slow.after.store(slow.calls.load(SeqCst) + per_plan, SeqCst);
    slow.first_ms.store(4_000, SeqCst);
    let started = std::time::Instant::now();
    let (status, _, body) = post_query(&url, Some(COORDINATOR_SECRET), &query).await;
    assert_ne!(status, 200, "published after its deadline: {body}");
    assert_eq!(body["error"].as_str(), Some("deadline_exceeded"), "{body}");
    assert!(started.elapsed() >= Duration::from_millis(3_900));
    assert_ne!(
        stack.execution_state("replan").await.as_deref(),
        Some("Published")
    );
}

/// Outstanding requests are bounded before any actor is spawned: beyond running + queued, the
/// answer is `503 busy` with `Retry-After` at once (not after a queue wait).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outstanding_requests_are_bounded_before_any_actor_is_spawned() {
    use std::sync::atomic::Ordering::SeqCst;
    let mut stack = Stack::new(4).await;
    let slow = std::sync::Arc::new(SlowStore::new(std::sync::Arc::new(
        object_store::local::LocalFileSystem::new(),
    )));
    slow.each_ms.store(300, SeqCst);
    let table_store = slow.clone() as std::sync::Arc<dyn object_store::ObjectStore>;
    let pool = stack.executor_url.clone();
    let (url, _door) = stack
        .front_door_with(&pool, LEAF_SECRET, 1, 1, None, |config| {
            config.run.table_store = table_store;
            config.max_planning = 1;
        })
        .await;
    let requests: Vec<_> = (0..4)
        .map(|i| {
            let url = url.clone();
            tokio::spawn(async move {
                let started = std::time::Instant::now();
                let answer = post_query(
                    &url,
                    Some(COORDINATOR_SECRET),
                    &aggregate_query(&format!("bounded-{i}"), 60_000),
                )
                .await;
                (answer, started.elapsed())
            })
        })
        .collect();
    let mut busy_at_once = 0;
    for request in requests {
        let ((status, retry, body), elapsed) = request.await.unwrap();
        if status == 503 && body["error"] == "busy" && elapsed < Duration::from_millis(250) {
            assert!(retry.is_some(), "{body}");
            busy_at_once += 1;
        }
    }
    assert_eq!(busy_at_once, 2, "two of four refused at arrival");
}

/// Nothing (not even the method's 405) is answered without the coordinator credential.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_credential_is_checked_before_the_method() {
    let mut stack = Stack::new(1).await;
    let pool = stack.executor_url.clone();
    let (url, _door) = stack.front_door(&pool, LEAF_SECRET, 1, 1, None).await;
    for path in ["/v1/queries", "/v1/estimates"] {
        let (status, body) = get_json(&url, path, None).await;
        assert_eq!(
            (status, body["error"].as_str()),
            (401, Some("unauthorized")),
            "{path}"
        );
        let (status, body) = get_json(&url, path, Some(COORDINATOR_SECRET)).await;
        assert_eq!(
            (status, body["error"].as_str()),
            (405, Some("method_not_allowed")),
            "{path}"
        );
    }
}

async fn marker(stack: &Stack, execution_id: &str) -> Option<axon_object_commit::RunningMarkerV1> {
    let key = axon_object_commit::running_marker_key(&stack.authorized, execution_id);
    let listed = stack.output.list(&format!("{key}~")).await.unwrap();
    let stored = stack
        .output
        .get(&listed.first()?.key, 4096)
        .await
        .unwrap()?;
    Some(serde_json::from_slice(&stored.bytes).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_reservation_cannot_start_after_the_durable_window_rolls() {
    let mut stack = Stack::new(1).await;
    let seen = Arc::new(tokio::sync::Notify::new());
    let (release, waiting) = tokio::sync::watch::channel(false);
    let (pool, executor) = serve(axum::Router::new().fallback({
        let seen = seen.clone();
        move || {
            let seen = seen.clone();
            let mut waiting = waiting.clone();
            async move {
                seen.notify_one();
                waiting.wait_for(|released| *released).await.unwrap();
                axum::http::StatusCode::UNAUTHORIZED
            }
        }
    }))
    .await;
    let guard = guard_with_global(2);
    let ledger = Ledger::new(
        guard.global.clone(),
        stack.output.clone(),
        &stack.authorized,
    );
    let (url, _) = stack
        .front_door(&pool, LEAF_SECRET, 1, 1, Some(guard.clone()))
        .await;

    let query = |id: &'static str| {
        let url = url.clone();
        tokio::spawn(async move {
            post_query(&url, Some(COORDINATOR_SECRET), &export_query(id, 60_000)).await
        })
    };
    let holder = query("holder");
    tokio::time::timeout(Duration::from_secs(10), seen.notified())
        .await
        .expect("the first query reached the mock driver endpoint");
    let queued = query("rollover");
    let metrics = || get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET));
    let before: LedgerStateV1 = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (_, m) = metrics().await;
            if m["queued"] == 1 {
                assert_eq!(m["started"], 1);
                assert_eq!(m["ledger"]["executions"], 2);
                break serde_json::from_value(m["ledger"].clone()).unwrap();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the second query entered the queue with its reservation");

    // A second writer rolls the shared record at the fixed boundary using explicit time.
    let boundary = before.window_start_ms + guard.global.window_ms;
    let estimate = axon_front_door::budget::EstimateV1 {
        scan_bytes: 17,
        worst_case_usd: 0.5,
        ..Default::default()
    };
    ledger
        .reserve("next-window", &estimate, boundary)
        .await
        .unwrap();
    let next = ledger.state(boundary).await.unwrap();
    release.send(true).unwrap();
    let (status, retry, body) = queued.await.unwrap();
    assert_eq!(
        (status, body["error"].as_str()),
        (503, Some("ledger_unavailable"))
    );
    assert_eq!(retry.as_deref(), Some("3"));
    assert_ne!(holder.await.unwrap().0, 200);
    assert!(stack.execution_state("rollover").await.is_none());
    assert!(marker(&stack, "rollover").await.is_none());
    let (_, after) = metrics().await;
    assert_eq!(after["started"], 1);
    assert_eq!(after["running"], 0);
    assert_eq!(after["queued"], 0);
    assert_eq!(after["admitted_after_queueing"], 1);
    assert_eq!(ledger.state(boundary).await.unwrap(), next);
    executor.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ambiguous_start_never_invokes_the_driver_and_releases_its_admission() {
    for (fault, open) in [(Fault::FailBefore, 1), (Fault::FailAfter, 0)] {
        let mut stack = Stack::new(1).await;
        let store = Arc::new(
            FaultyStore::new(stack.output.clone()).with_rule(FaultRule::new(
                Op::PutIfMatch,
                LEDGER_RECORD,
                fault,
            )),
        );
        let pool = stack.executor_url.clone();
        let (url, _) = stack
            .front_door_with(&pool, LEAF_SECRET, 1, 0, None, |config| {
                config.run.output = store.clone();
            })
            .await;
        let request = export_query("ambiguous", 60_000);
        let (status, retry, body) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        assert_eq!(
            (status, body["error"].as_str()),
            (503, Some("ledger_unavailable"))
        );
        assert_eq!(retry.as_deref(), Some("3"));
        assert_eq!(store.faults_fired(), 1);
        assert!(stack.execution_state("ambiguous").await.is_none());
        assert!(marker(&stack, "ambiguous").await.is_none());
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["started"], 0);
        assert_eq!(m["running"], 0);
        assert_eq!(m["queued"], 0);
        assert_eq!(m["ledger"]["executions"], 1);
        assert_eq!(m["ledger"]["open"].as_object().unwrap().len(), open);

        // With one outstanding slot and the same id, this also needs the ticket and owner.
        let (status, _, body) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        assert_eq!(status, 200, "{body}");
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["started"], 1);
        assert_eq!(m["ledger"]["executions"], 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_start_read_or_write_releases_capacity_before_marker_cleanup() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use tokio::sync::{watch, Notify};
    use tokio::time::timeout;

    for stall_on in [Op::Get, Op::PutIfMatch] {
        let mut stack = Stack::new(1).await;
        let entered = Arc::new(Notify::new());
        let cleaning = Arc::new(Notify::new());
        // Dropping the senders also releases both gates if an assertion fails.
        let (_keep_stalled, stalled) = watch::channel(false);
        let (release_cleanup, cleanup_gate) = watch::channel(false);
        let store = Arc::new(HookStore {
            inner: stack.output.clone(),
            authorized: stack.authorized.clone(),
            trigger: Box::new(|_, _, _| Act::Pass),
            before_io: Some(Box::new({
                let (entered, cleaning) = (entered.clone(), cleaning.clone());
                let matching = AtomicUsize::new(0);
                move |op, key| {
                    // Reserve reads the ledger once, then start reads or updates it.
                    let stall = op == stall_on
                        && key.ends_with(LEDGER_RECORD)
                        && matching.fetch_add(1, SeqCst) == usize::from(stall_on == Op::Get);
                    let cleanup = op == Op::Delete && key.contains("/_ops/running/stalled~");
                    let (entered, cleaning) = (entered.clone(), cleaning.clone());
                    let (mut stalled, mut cleanup_gate) = (stalled.clone(), cleanup_gate.clone());
                    Box::pin(async move {
                        if stall {
                            entered.notify_one();
                            let _ = stalled.wait_for(|released| *released).await;
                        }
                        if cleanup {
                            cleaning.notify_one();
                            let _ = cleanup_gate.wait_for(|released| *released).await;
                        }
                    })
                }
            })),
            fired: Default::default(),
            unreadable_records: Default::default(),
        });
        let pool = stack.executor_url.clone();
        let (url, _) = stack
            .front_door_with(&pool, LEAF_SECRET, 1, 0, None, |config| {
                config.run.output = store;
            })
            .await;
        let request_timeout = Duration::from_secs(10);
        let first = tokio::spawn({
            let url = url.clone();
            async move {
                let deadline = axon_dist_harness::control::commit_skew_ms() + 250 + 1_500;
                post_query(
                    &url,
                    Some(COORDINATOR_SECRET),
                    &export_query("stalled", deadline),
                )
                .await
            }
        });
        timeout(request_timeout, entered.notified()).await.unwrap();
        timeout(request_timeout, cleaning.notified()).await.unwrap();
        assert!(marker(&stack, "stalled").await.is_some());
        assert!(stack.execution_state("stalled").await.is_none());
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["started"], 0);
        assert_eq!(m["running"], 0);
        assert_eq!(m["queued"], 0);
        assert_eq!(m["ledger"]["executions"], 1);
        assert_eq!(m["ledger"]["open"].as_object().unwrap().len(), 1);
        assert!(!first.is_finished(), "owner cleanup is still blocked");

        let (status, _, body) = timeout(
            request_timeout,
            post_query(
                &url,
                Some(COORDINATOR_SECRET),
                &export_query("next", 60_000),
            ),
        )
        .await
        .unwrap();
        assert_eq!(status, 200, "both in-memory permits were released: {body}");
        release_cleanup.send(true).unwrap();
        let (status, retry, body) = timeout(request_timeout, first).await.unwrap().unwrap();
        if stall_on == Op::Get {
            assert_eq!(
                (status, body["error"].as_str()),
                (504, Some("deadline_exceeded"))
            );
        } else {
            assert_eq!(
                (status, body["error"].as_str()),
                (503, Some("ledger_unavailable"))
            );
            assert_eq!(retry.as_deref(), Some("3"));
            assert!(body["message"]
                .as_str()
                .unwrap()
                .contains("may have committed"));
        }
        assert!(marker(&stack, "stalled").await.is_none());
        assert!(stack.execution_state("stalled").await.is_none());
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["started"], 1, "only the second query started");
        let kept = usize::from(stall_on == Op::PutIfMatch);
        assert_eq!(m["ledger"]["executions"], kept + 1);
        assert_eq!(m["ledger"]["open"].as_object().unwrap().len(), kept);
    }
}

/// The running marker stays until the durable record is settled: after an unknown outcome
/// it is kept, so a STOP still lists the execution and drives it to closure. A published run
/// removes its own marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_outcome_keeps_the_running_marker_until_stop_closes_it() {
    let mut stack = Stack::new(4).await;
    let (url, _door, _hook) = hooked(&mut stack, |op, key, bytes| {
        if publishing(op, key, bytes) {
            Act::StopThenLoseTheAck
        } else {
            Act::Pass
        }
    })
    .await;
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &export_query("unsettled", 60_000),
    )
    .await;
    assert_eq!(
        body["error"].as_str(),
        Some("outcome_unknown"),
        "{status} {body}"
    );
    assert!(
        marker(&stack, "unsettled").await.is_some(),
        "kept while unsettled"
    );
    // The STOP's fence lists it and closes it.
    let report = axon_object_commit::fence_running(
        stack.output.as_ref(),
        &stack.authorized,
        &axon_object_commit::clock::SystemClock,
        "stopped: rehearsal",
    )
    .await
    .unwrap();
    assert_eq!(
        report.cancelled,
        vec!["unsettled".to_string()],
        "{report:?}"
    );
    assert_eq!(
        stack.execution_state("unsettled").await.as_deref(),
        Some("Cancelled")
    );
    // A published run removes its own marker.
    let mut plain = Stack::new(4).await;
    let pool = plain.executor_url.clone();
    let (url, _door) = plain.front_door(&pool, LEAF_SECRET, 2, 2, None).await;
    let (status, _, body) = post_query(
        &url,
        Some(COORDINATOR_SECRET),
        &export_query("settled", 60_000),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(marker(&plain, "settled").await.is_none());
}

/// A second coordinator sending the same execution id while the first runs gets a conflict
/// from the marker, and can never remove the first run's marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marker_held_by_another_run_is_a_conflict_and_never_removed() {
    let mut stack = Stack::new(4).await;
    let slow = stack.slow_proxy(Duration::from_millis(1_500)).await;
    let (first, _a) = stack.front_door(&slow, LEAF_SECRET, 2, 2, None).await;
    let (second, _b) = stack.front_door(&slow, LEAF_SECRET, 2, 2, None).await;
    let running = {
        let first = first.clone();
        tokio::spawn(async move {
            post_query(
                &first,
                Some(COORDINATOR_SECRET),
                &export_query("shared", 60_000),
            )
            .await
        })
    };
    let mut owner = None;
    for _ in 0..200 {
        if let Some(m) = marker(&stack, "shared").await {
            owner = Some(m.owner);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let owner = owner.expect("the first run's marker");
    let (status, _, body) = post_query(
        &second,
        Some(COORDINATOR_SECRET),
        &export_query("shared", 60_000),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (409, Some("execution_conflict")),
        "{body}"
    );
    assert_eq!(
        marker(&stack, "shared").await.map(|m| m.owner),
        Some(owner),
        "the winner's marker is untouched"
    );
    let (status, _, body) = running.await.unwrap();
    assert_eq!(status, 200, "{body}");
    assert!(
        marker(&stack, "shared").await.is_none(),
        "removed by its owner"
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
