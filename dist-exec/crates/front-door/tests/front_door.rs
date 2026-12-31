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
    for changed in [
        export_query("agg-1", 60_000),
        aggregate_query("agg-1", 50_000),
        pinned,
        budget,
    ] {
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
    assert_eq!(body["detail"]["retryable"], true);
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
    assert_ne!(body["detail"]["retryable"], true);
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
    assert_eq!(body["detail"]["retryable"], true);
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
    let mut stack = Stack::new(4).await;
    let slow = Arc::new(SlowStore::new(Arc::new(
        object_store::local::LocalFileSystem::new(),
    )));
    let hold = slow.hold_next_read();
    let pool = stack.executor_url.clone();
    let (url, _door) = stack
        .front_door_with(&pool, LEAF_SECRET, 1, 1, None, |config| {
            config.run.table_store = slow.clone();
            config.max_planning = 1;
        })
        .await;
    let mut requests = tokio::task::JoinSet::new();
    for i in 0..4 {
        let url = url.clone();
        requests.spawn(async move {
            post_query(
                &url,
                Some(COORDINATOR_SECRET),
                &aggregate_query(&format!("bounded-{i}"), 60_000),
            )
            .await
        });
    }
    // Prove both refusals happen before a planner can finish. Wall time for
    // starting four HTTP clients varies with host load.
    tokio::time::timeout(Duration::from_secs(10), async {
        for _ in 0..2 {
            let (status, retry, body) = requests.join_next().await.unwrap().unwrap();
            assert_eq!((status, retry.as_deref()), (503, Some("3")), "{body}");
            assert_eq!(body["error"], "busy");
        }
        while !slow.held.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["outstanding"], 2);
        assert_eq!(m["planning"], 1);
        assert_eq!(m["refused_busy"], 2);
        assert_eq!(m["started"], 0);
    })
    .await
    .expect("excess requests waited for capacity");
    drop(hold);
    for _ in 0..2 {
        let (status, _, body) = requests.join_next().await.unwrap().unwrap();
        assert_eq!(status, 200, "{body}");
    }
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
    assert_eq!(body["detail"]["retryable"], true);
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
async fn pre_start_refusals_reuse_the_id_only_without_a_charge() {
    let read = || FaultRule::new(Op::Get, LEDGER_RECORD, Fault::FailBefore);
    let marker = || FaultRule::new(Op::Get, "_ops/running/retry", Fault::FailBefore);
    // Each case: the faults, the code, whether it is final and the charge its refusal leaves.
    for (faults, code, is_final, charges) in [
        (vec![read()], "ledger_unavailable", false, 0),
        // The legacy marker read fails before any claim is sent.
        (vec![marker()], "control_unavailable", false, 0),
        // The slot claim may be in flight, and the release then finds no slot.
        (
            vec![
                FaultRule::new(Op::PutIfAbsent, "_ops/owners/retry", Fault::FailBefore),
                FaultRule::new(Op::Get, "_ops/owners/retry", Fault::FailBefore),
            ],
            "control_unavailable",
            true,
            0,
        ),
        // The slot was claimed before the owner-specific marker write failed.
        (
            vec![FaultRule::new(
                Op::PutIfAbsent,
                "_ops/running/retry~",
                Fault::FailBefore,
            )],
            "control_unavailable",
            false,
            0,
        ),
        // Reservation applied, acknowledgement lost, then the reconciliation read fails.
        (
            vec![
                FaultRule::new(Op::PutIfAbsent, LEDGER_RECORD, Fault::FailAfter),
                read().skip(1),
            ],
            "ledger_charge_uncertain",
            true,
            1,
        ),
        // The marker read fails, and the refund cannot read the reservation.
        (
            vec![marker(), read().skip(1)],
            "ledger_charge_uncertain",
            true,
            1,
        ),
    ] {
        let mut stack = Stack::new(1).await;
        let store = Arc::new(faults.into_iter().fold(
            FaultyStore::new(stack.output.clone()),
            FaultyStore::with_rule,
        ));
        let pool = stack.executor_url.clone();
        let (url, _) = stack
            .front_door_with(&pool, LEAF_SECRET, 1, 0, None, |config| {
                config.run.output = store.clone();
            })
            .await;
        let request = export_query("retry", 60_000);
        let (status, retry, body) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        assert_eq!(
            (status, body["error"].as_str()),
            (503, Some(code)),
            "{body}"
        );
        assert_eq!(retry.as_deref(), (!is_final).then_some("3"));
        assert_eq!(body["detail"]["retryable"] == true, !is_final);
        let (status, _, replay) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        if is_final {
            assert_eq!(status, 503);
            assert_eq!(replay, body);
        } else {
            assert_eq!(status, 200, "{replay}");
        }
        let (_, metrics) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(metrics["started"], usize::from(!is_final));
        // A retried ID ran and left its own charge.
        assert_eq!(
            metrics["ledger"]["executions"],
            if is_final { charges } else { 1 }
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_start_ack_stays_final_and_an_unapplied_start_is_written_again() {
    for fault in [Fault::FailBefore, Fault::FailAfter] {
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
        let applied = fault == Fault::FailAfter;
        assert_eq!(retry, None);
        if applied {
            assert_eq!(status, 503);
            assert_eq!(body["error"], "ledger_charge_uncertain");
            assert!(stack.execution_state("ambiguous").await.is_none());
        } else {
            assert_eq!(status, 200, "{body}");
        }
        assert_eq!(store.faults_fired(), 1);
        assert!(marker(&stack, "ambiguous").await.is_none());
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["started"], usize::from(!applied));
        assert_eq!(m["running"], 0);
        assert_eq!(m["queued"], 0);
        assert_eq!(m["ledger"]["executions"], 1);
        assert!(m["ledger"]["open"].as_object().unwrap().is_empty());

        let (status, _, replay) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        if applied {
            assert_eq!(status, 503);
            assert_eq!(replay, body);
        } else {
            assert_eq!(status, 200, "{replay}");
        }
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["started"], usize::from(!applied));
        assert_eq!(m["ledger"]["executions"], 1);
        let other = export_query("another", 60_000);
        let (status, _, body) = post_query(&url, Some(COORDINATOR_SECRET), &other).await;
        assert_eq!(
            status, 200,
            "the only admission slot should be free: {body}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_start_and_marker_cleanup_are_answered_by_the_deadline() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use tokio::sync::{watch, Notify};
    use tokio::time::timeout;

    for stall_on in [Op::Get, Op::PutIfMatch] {
        let mut stack = Stack::new(1).await;
        let entered = Arc::new(Notify::new());
        let cleaning = Arc::new(Notify::new());
        // Dropping the senders also releases both gates if an assertion fails.
        let (_keep_stalled, stalled) = watch::channel(false);
        let (_keep_cleaning, cleanup_gate) = watch::channel(false);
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
        let deadline = axon_dist_harness::control::commit_skew_ms() + 250 + 1_500;
        let request = export_query("stalled", deadline);
        let sent = std::time::Instant::now();
        let first = tokio::spawn({
            let (url, request) = (url.clone(), request.clone());
            async move { post_query(&url, Some(COORDINATOR_SECRET), &request).await }
        });
        timeout(request_timeout, entered.notified()).await.unwrap();
        timeout(request_timeout, cleaning.notified()).await.unwrap();
        // The cleanup gate stays closed. The refund and the reply do not wait for it.
        let (status, retry, body) = timeout(request_timeout, first).await.unwrap().unwrap();
        let elapsed = sent.elapsed();
        assert!(
            elapsed < Duration::from_millis(deadline + 750),
            "{elapsed:?} for a deadline of {deadline} ms"
        );
        let code = if stall_on == Op::Get {
            "control_unavailable"
        } else {
            "ledger_charge_uncertain"
        };
        assert_eq!((status, body["error"].as_str()), (503, Some(code)));
        assert_eq!(retry, None);
        assert_ne!(body["detail"]["retryable"], true);
        assert!(marker(&stack, "stalled").await.is_some());
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["started"], 0);
        assert_eq!(m["running"], 0);
        assert_eq!(m["queued"], 0);
        assert_eq!(m["ledger"]["executions"], 0);

        // The same ID stays final. The admission slot is free for another.
        let (status, _, replay) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        assert_eq!((status, replay), (503, body));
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
        assert!(stack.execution_state("stalled").await.is_none());
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["started"], 1, "only the second query started");
        assert_eq!(m["ledger"]["executions"], 1);
        assert!(m["ledger"]["open"].as_object().unwrap().is_empty());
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn planning_respects_the_commit_cutoff() {
    use std::sync::{atomic::Ordering::SeqCst, Arc};
    let mut stack = Stack::new(4).await;
    let slow = Arc::new(SlowStore::new(Arc::new(
        object_store::local::LocalFileSystem::new(),
    )));
    let pool = stack.executor_url.clone();
    let (url, _door) = stack
        .front_door_with(&pool, LEAF_SECRET, 2, 2, None, |config| {
            config.run.table_store = slow.clone();
        })
        .await;
    let cutoff = axon_dist_harness::control::commit_skew_ms() + 250;
    for deadline in [1_000, cutoff] {
        let (status, _, body) = post_query(
            &url,
            Some(COORDINATOR_SECRET),
            &export_query("no-time", deadline),
        )
        .await;
        assert_eq!(
            (status, body["error"].as_str()),
            (504, Some("deadline_exceeded")),
            "{body}"
        );
        assert_eq!(slow.calls.load(SeqCst), 0);
    }

    // A stalled read must not hold the planning slot or client response.
    // Delay just the initial read as blocking Kernel work can outlive the wait.
    slow.after.store(0, SeqCst);
    slow.first_ms.store(5_000, SeqCst);
    let (status, _, body) = tokio::time::timeout(
        Duration::from_secs(4),
        post_query(
            &url,
            Some(COORDINATOR_SECRET),
            &export_query("no-time", cutoff + 1_000),
        ),
    )
    .await
    .expect("stalled planning exceeded the start deadline");
    assert_eq!(
        (status, body["error"].as_str()),
        (504, Some("deadline_exceeded")),
        "{body}"
    );
    assert!(slow.calls.load(SeqCst) > 0);
    assert_eq!(stack.execution_state("no-time").await, None);
    let (_, metrics) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
    assert_eq!(metrics["started"], 0);
    assert_eq!(metrics["ledger"]["executions"], 0);
}

mod admission {
    use super::*;
    use serde_json::{json, Value};
    use std::sync::atomic::Ordering::SeqCst;
    use tokio::time::{sleep, timeout};

    const WAIT: Duration = Duration::from_secs(6);

    type Query = tokio::task::JoinHandle<(u16, Option<String>, Value)>;

    fn submit(url: &str, id: &'static str) -> Query {
        let url = url.to_owned();
        tokio::spawn(async move {
            post_query(&url, Some(COORDINATOR_SECRET), &export_query(id, 60_000)).await
        })
    }

    async fn send_cancel(url: &str, id: &str) {
        let response = reqwest::Client::new()
            .post(format!("{url}/v1/queries/{id}/cancel"))
            .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 202);
    }

    async fn cancel(url: &str, id: &str, query: Query) {
        send_cancel(url, id).await;
        let (status, _, body) = timeout(WAIT, query)
            .await
            .expect("cancellation stalled")
            .unwrap();
        assert_eq!(
            (status, body["error"].as_str()),
            (409, Some("cancelled")),
            "{body}"
        );
    }

    async fn wait_metric(url: &str, name: &str, expected: u64) -> Value {
        timeout(WAIT, async {
            loop {
                let (_, m) = get_json(url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
                if m[name] == expected {
                    return m;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected {name} to reach {expected}"))
    }

    fn store() -> Arc<SlowStore> {
        Arc::new(SlowStore::new(Arc::new(
            object_store::local::LocalFileSystem::new(),
        )))
    }

    async fn stalled(store: &SlowStore) {
        timeout(WAIT, async {
            while !store.held.load(SeqCst) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the first metadata read did not start");
    }

    async fn estimate(url: &str, query: &Value) -> reqwest::Response {
        reqwest::Client::new()
            .post(format!("{url}/v1/estimates"))
            .header("x-axon-coordinator-secret", COORDINATOR_SECRET)
            .json(query)
            .send()
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancellation_releases_planners_and_waiters_before_reservation() {
        let mut stack = Stack::new(4).await;
        let store = store();
        let mut held = store.hold_next_read();
        let pool = stack.executor_url.clone();
        let (url, _door) = stack
            .front_door_with(&pool, LEAF_SECRET, 1, 1, None, |config| {
                config.run.table_store = store.clone();
                config.max_planning = 1;
            })
            .await;
        let first = submit(&url, "blocked");
        stalled(&store).await;
        let before = store.calls.load(SeqCst);
        let second = submit(&url, "waiting");
        wait_metric(&url, "outstanding", 2).await;
        cancel(&url, "waiting", second).await;
        assert_eq!(store.calls.load(SeqCst), before);
        cancel(&url, "blocked", first).await;
        let m = wait_metric(&url, "outstanding", 0).await;
        assert_eq!(m["planning"], 0);
        assert_eq!(m["started"], 0);
        assert_eq!(m["ledger"]["executions"], 0);
        assert_eq!(m["cancelled"], 2);
        timeout(WAIT, held.closed())
            .await
            .expect("orphaned metadata read");
        let (status, _, body) = submit(&url, "blocked").await.unwrap();
        assert_eq!(status, 200, "{body}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelling_a_waiter_refunds_only_its_open_reservation() {
        let mut stack = Stack::new(4).await;
        let pool = stack.slow_proxy(Duration::from_secs(15)).await;
        let (url, _door) = stack.front_door(&pool, LEAF_SECRET, 1, 1, None).await;
        let first = submit(&url, "running");
        timeout(WAIT, async {
            while stack.execution_state("running").await.as_deref() != Some("Running") {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let second = submit(&url, "queued");
        let m = wait_metric(&url, "queued", 1).await;
        assert_eq!(m["ledger"]["executions"], 2);
        assert_eq!(m["ledger"]["open"].as_object().unwrap().len(), 1);
        cancel(&url, "queued", second).await;
        let m = wait_metric(&url, "queued", 0).await;
        assert_eq!(m["ledger"]["executions"], 1);
        assert_eq!(m["ledger"]["open"], json!({}));
        assert_eq!(m["started"], 1);
        assert_eq!(m["running"], 1);
        assert!(stack.execution_state("queued").await.is_none());
        assert!(marker(&stack, "queued").await.is_none());

        let disconnected = submit(&url, "disconnected");
        wait_metric(&url, "queued", 1).await;
        disconnected.abort();
        let _ = disconnected.await;
        // Wait for the actor to record the cancellation, after its refund.
        let m = wait_metric(&url, "cancelled", 2).await;
        assert_eq!(m["queued"], 0);
        assert_eq!(m["ledger"]["executions"], 1);
        assert_eq!(m["ledger"]["open"], json!({}));
        assert!(stack.execution_state("disconnected").await.is_none());
        cancel(&url, "running", first).await;
        assert_eq!(
            stack.execution_state("running").await.as_deref(),
            Some("Cancelled")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancellation_during_marker_creation_waits_for_the_write_then_unmarks_and_refunds() {
        use tokio::sync::{watch, Notify};

        let mut stack = Stack::new(2).await;
        let entered = Arc::new(Notify::new());
        let (hold, closed) = watch::channel(());
        let store = Arc::new(HookStore {
            inner: stack.output.clone(),
            authorized: stack.authorized.clone(),
            trigger: Box::new(|_, _, _| Act::Pass),
            before_io: Some(Box::new({
                let entered = entered.clone();
                move |op, key| {
                    let writing = op == Op::PutIfAbsent && key.contains("/_ops/running/writing~");
                    let entered = entered.clone();
                    let mut closed = closed.clone();
                    Box::pin(async move {
                        if writing {
                            entered.notify_one();
                            let _ = closed.changed().await;
                        }
                    })
                }
            })),
            fired: Default::default(),
            unreadable_records: Default::default(),
        });
        let pool = stack.executor_url.clone();
        let (url, _door) = stack
            .front_door_with(&pool, LEAF_SECRET, 1, 0, None, |config| {
                config.run.output = store;
            })
            .await;
        let query = submit(&url, "writing");
        timeout(WAIT, entered.notified()).await.unwrap();
        send_cancel(&url, "writing").await;
        let (_, m) = get_json(&url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert_eq!(m["ledger"]["executions"], 1);
        assert_eq!(m["outstanding"], 1);
        assert!(!query.is_finished());
        drop(hold);
        let (status, _, body) = timeout(WAIT, query).await.unwrap().unwrap();
        assert_eq!(
            (status, body["error"].as_str()),
            (409, Some("cancelled")),
            "{body}"
        );
        assert!(marker(&stack, "writing").await.is_none());
        assert!(stack.execution_state("writing").await.is_none());
        let m = wait_metric(&url, "outstanding", 0).await;
        assert_eq!(m["started"], 0);
        assert_eq!(m["ledger"]["executions"], 0);
        assert_eq!(m["ledger"]["open"], json!({}));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn table_limits_cover_aliases_joins_and_estimates_without_blocking_other_tables() {
        let mut stack = Stack::new(4).await;
        let store = store();
        let mut held = store.hold_next_read();
        let pool = stack.executor_url.clone();
        let other = stack.tables.join("other");
        write_table(&other);
        let uri = &stack.table_uri;
        let alias = uri.replacen("file:///", "file://localhost/", 1);
        let catalog = axon_front_door::Catalog::parse(&format!(
            "fact={uri},alias={alias},other={}",
            file_url(&other)
        ))
        .unwrap()
        .with_max_outstanding_per_table(1)
        .unwrap();
        let (url, _door) = stack
            .front_door_with(&pool, LEAF_SECRET, 2, 2, None, |config| {
                config.run.table_store = store.clone();
                config.max_planning = 2;
                config.catalog = catalog;
            })
            .await;
        let first = submit(&url, "blocked");
        stalled(&store).await;
        let before = store.calls.load(SeqCst);
        let mut request = export_query("retry", 60_000);
        request["query"]["spec"]["input"]["table"] = "alias".into();
        let mut join = request.clone();
        join["query"] = json!({"kind": "join", "spec": {
            "left": {"table": "other", "projection": ["id"]},
            "right": {"table": "alias", "projection": ["id"]},
            "left_keys": ["id"], "right_keys": ["id"], "partitions": 1,
            "output_names": ["a_id", "b_id"]
        }});
        for q in [&request, &join] {
            let (status, retry, body) = post_query(&url, Some(COORDINATOR_SECRET), q).await;
            assert_eq!((status, retry.as_deref()), (503, Some("3")), "{body}");
            assert_eq!(body["error"], "busy");
        }
        assert_eq!(estimate(&url, &request).await.status(), 503);
        assert_eq!(store.calls.load(SeqCst), before);
        // Refusing the second join input must also release the first.
        request["query"]["spec"]["input"]["table"] = "other".into();
        let (status, _, body) = post_query(&url, Some(COORDINATOR_SECRET), &request).await;
        assert_eq!(status, 200, "{body}");
        let m = wait_metric(&url, "outstanding", 1).await;
        assert_eq!(m["refused_table_busy"], 3);
        assert_eq!(m["max_outstanding_per_table"], 1);
        first.abort();
        let _ = first.await;
        wait_metric(&url, "outstanding", 0).await;
        timeout(WAIT, held.closed())
            .await
            .expect("orphaned metadata read");
        // An alias in the same statement costs no additional permit.
        assert_eq!(estimate(&url, &join).await.status(), 200);
        join["query"]["spec"]["left"]["table"] = "fact".into();
        assert_eq!(estimate(&url, &join).await.status(), 200);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn estimates_leave_query_capacity_and_release_their_slot_on_deadline() {
        let mut stack = Stack::new(4).await;
        let store = store();
        let mut held = store.hold_next_read();
        let pool = stack.executor_url.clone();
        let (url, _door) = stack
            .front_door_with(&pool, LEAF_SECRET, 2, 2, None, |config| {
                config.run.table_store = store.clone();
                config.max_planning = 2;
            })
            .await;
        let first = {
            let url = url.clone();
            tokio::spawn(async move { estimate(&url, &export_query("held", 3_000)).await })
        };
        stalled(&store).await;
        let retry = export_query("estimate", 60_000);
        assert_eq!(estimate(&url, &retry).await.status(), 503);
        let (status, _, body) = submit(&url, "query").await.unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(timeout(WAIT, first).await.unwrap().unwrap().status(), 504);
        let m = wait_metric(&url, "planning", 0).await;
        assert_eq!(m["ledger"]["executions"], 1);
        timeout(WAIT, held.closed())
            .await
            .expect("orphaned metadata read");
        assert_eq!(estimate(&url, &retry).await.status(), 200);
    }
}

mod tenant_admission {
    use super::*;
    use serde_json::{json, Value};
    use tokio::sync::Semaphore;
    use tokio::time::timeout;

    const ALPHA: &str = "test-only-a-123456789012345678901234";
    const BETA: &str = "test-only-b-123456789012345678901234";
    const HEADER: &str = "x-axon-coordinator-secret";
    const WAIT: Duration = Duration::from_secs(30);

    fn policy(alpha_memory: u64, alpha_slots: usize) -> String {
        json!([
            {"id":"alpha", "secret":ALPHA, "max_outstanding":2, "max_cpu_slots":alpha_slots, "max_memory_bytes":alpha_memory},
            {"id":"beta", "secret":BETA, "max_outstanding":1, "max_cpu_slots":1, "max_memory_bytes":1u64<<30}
        ]).to_string()
    }

    async fn metrics(url: &str) -> Value {
        let (_, m) = get_json(url, "/v1/metrics", Some(COORDINATOR_SECRET)).await;
        assert!(!m.to_string().contains(ALPHA));
        m
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn authenticated_shares_protect_held_tasks_other_tenants_and_execution_receipts() {
        let mut stack = Stack::new(4).await;
        // 64 MiB native floor in this fixture. Memory, rather than CPU, bounds
        // alpha to two simultaneous scan dispatches even with a three-slot cap.
        stack.tenant_policy = Some(policy(128 << 20, 3));
        let gate = Arc::new(TaskGate {
            id: "alpha_held",
            sent: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        let pool = stack.task_proxy(Duration::ZERO, Some(gate.clone())).await;
        let (url, _door) = stack.front_door(&pool, LEAF_SECRET, 3, 2, None).await;
        let first = export_query("alpha_held", 60_000);
        for secret in [None, Some(COORDINATOR_SECRET), Some(LEAF_SECRET)] {
            assert_eq!(post_query(&url, secret, &first).await.0, 401);
        }
        let held = {
            let url = url.clone();
            let query = first.clone();
            tokio::spawn(async move { post_query(&url, Some(ALPHA), &query).await })
        };
        timeout(WAIT, gate.sent.acquire_many(2))
            .await
            .expect("expected two admitted tasks")
            .unwrap()
            .forget();
        let m = metrics(&url).await;
        assert_eq!(m["tenants"][0]["cpu_slots"], 2);
        assert_eq!(m["tenants"][0]["reserved_bytes"], 128 << 20);
        let (status, retry, body) =
            post_query(&url, Some(ALPHA), &export_query("alpha_busy", 60_000)).await;
        assert_eq!((status, retry.as_deref()), (429, Some("3")), "{body}");
        assert_eq!(body["error"], "tenant_busy");
        assert_eq!(metrics(&url).await["ledger"]["executions"], 1);
        assert_eq!(get_json(&url, "/v1/metrics", Some(BETA)).await.0, 401);
        assert_eq!(
            get_json(&url, "/v1/queries/alpha_held", Some(BETA)).await.0,
            403
        );
        let client = reqwest::Client::new();
        // Only the owner can reconcile an interrupted send. Use the exact
        // bytes even when a changed body parses to the same JSON document.
        let raw = serde_json::to_vec(&first).unwrap();
        let digest = axon_object_commit::checksum::sha256_hex(&raw);
        for (secret, status) in [(ALPHA, 200), (BETA, 403)] {
            let lookup = client
                .get(format!("{url}/v1/queries/alpha_held"))
                .header(HEADER, secret)
                .send()
                .await
                .unwrap();
            assert_eq!(lookup.status(), status);
            assert_eq!(
                lookup
                    .headers()
                    .get("x-axon-query-sha256")
                    .map(|v| v.to_str().unwrap()),
                (secret == ALPHA).then_some(digest.as_str())
            );
        }
        let changed = client
            .post(format!("{url}/v1/queries"))
            .header(HEADER, ALPHA)
            .body(serde_json::to_vec_pretty(&first).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(changed.status(), 409);
        assert_eq!(
            changed.json::<Value>().await.unwrap()["error"],
            "execution_conflict"
        );
        for path in [
            "/v1/queries/alpha_held/cancel",
            "/v1/estimates",
            "/v1/queries",
        ] {
            let refused = client
                .post(format!("{url}{path}"))
                .header(HEADER, BETA)
                .header("x-axon-tenant", "alpha")
                .json(&first)
                .send()
                .await
                .unwrap();
            assert_eq!(refused.status(), 403, "{path}");
        }
        // Beta can run a real two-stage aggregate while alpha is still held.
        let (status, _, body) =
            post_query(&url, Some(BETA), &aggregate_query("beta_agg", 60_000)).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            gate.sent.available_permits(),
            0,
            "more than two scans forwarded"
        );
        assert_eq!(metrics(&url).await["tenants"][1]["peak_cpu_slots"], 1);
        gate.release.add_permits(64);
        let (status, _, body) = timeout(WAIT, held).await.unwrap().unwrap();
        assert_eq!(status, 200, "{body}");
        let after = metrics(&url).await;
        for t in after["tenants"].as_array().unwrap() {
            for k in ["outstanding", "cpu_slots", "reserved_bytes"] {
                assert_eq!(t[k], 0, "{after}");
            }
        }
        assert_eq!(post_query(&url, Some(BETA), &first).await.0, 403);
        assert_eq!(post_query(&url, Some(ALPHA), &first).await.0, 200);
        let (status, _, body) =
            post_query(&url, Some(ALPHA), &export_query("alpha_busy", 60_000)).await;
        assert_eq!(status, 200, "{body}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_coordinators_share_dispatch_capacity_and_reuse_it_after_release() {
        let mut stack = Stack::new(4).await;
        stack.tenant_policy = Some(policy(64 << 20, 1));
        let gate = Arc::new(TaskGate {
            id: "alpha_fleet",
            sent: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        let pool = stack.task_proxy(Duration::ZERO, Some(gate.clone())).await;
        let (first, _a) = stack.front_door(&pool, LEAF_SECRET, 3, 2, None).await;
        let (second, _b) = stack.front_door(&pool, LEAF_SECRET, 3, 2, None).await;
        let running = tokio::spawn(async move {
            post_query(&first, Some(ALPHA), &export_query("alpha_fleet", 60_000)).await
        });
        timeout(WAIT, gate.sent.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let retry = export_query("alpha_second", 60_000);
        let (status, _, body) = post_query(&second, Some(ALPHA), &retry).await;
        assert_eq!(status, 429, "{body}");
        assert_eq!(body["error"], "tenant_busy");
        assert_eq!(metrics(&second).await["tenants"][0]["reserved_bytes"], 0);
        let (status, _, body) = post_query(
            &second,
            Some(BETA),
            &aggregate_query("beta_independent", 60_000),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        gate.release.add_permits(64);
        assert_eq!(timeout(WAIT, running).await.unwrap().unwrap().0, 200);
        let (status, _, body) = post_query(&second, Some(ALPHA), &retry).await;
        assert_eq!(status, 200, "{body}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tenant_cancellation_during_a_native_read() {
        probe_native_cancellation(false, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancel_on_another_coordinator_interrupts_the_owners_native_read() {
        probe_native_cancellation(false, true).await;
    }

    // Fault injection. A buffered intermediary can keep executing the downstream
    // request after the coordinator disconnects. Report overlap for diagnosis,
    // without requiring future workers to continue doing cancelled work.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tenant_cancellation_with_buffered_worker_request() {
        probe_native_cancellation(true, false).await;
    }

    // Two distinct coordinator and worker instances. The proxy keeps the
    // first handler alive after cancellation, so a local semaphore at the
    // second worker cannot account for the occupied slot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn buffered_attempt_stays_charged_when_retry_moves_to_another_worker() {
        use axon_object_commit::{CommitStore, MemoryCommitStore};
        use std::sync::atomic::Ordering::SeqCst;

        let ledger: Arc<dyn CommitStore> = Arc::new(MemoryCommitStore::new(Arc::new(
            axon_object_commit::clock::SystemClock,
        )));
        let workers = json!([
            {"id":"alpha","max_cpu_slots":1,"max_memory_bytes":64 << 20},
            {"id":"beta","max_cpu_slots":1,"max_memory_bytes":256 << 20}
        ])
        .to_string();
        let slow = || {
            Arc::new(SlowStore::new(Arc::new(
                object_store::local::LocalFileSystem::new(),
            )))
        };
        let first = slow();
        let held = first.hold_next_read();
        let reader = axon_scan_leaf::ObjectStoreRangeReader::new(first.clone(), "file:///");
        let mut stack = Stack::with_native(4, reader, Some((&workers, ledger.clone())), |app| {
            app.layer(axum::middleware::from_fn(
                |req: axum::extract::Request, next: axum::middleware::Next| async move {
                    tokio::spawn(next.run(req)).await.unwrap()
                },
            ))
        })
        .await;
        stack.tenant_policy = Some(policy(64 << 20, 1));
        let second = slow();
        let mut peer = axon_native_executor::Config::new(
            LEAF_SECRET.into(),
            axon_scan_leaf::ObjectStoreRangeReader::new(second.clone(), "file:///"),
            file_url(&stack.tables),
        );
        peer.set_concurrency(4);
        peer.output = Some(axon_native_executor::OutputConfig {
            root: stack.authorized.clone(),
            store: stack.output.clone(),
        });
        peer.set_worker_tenants(&workers, ledger.clone()).unwrap();
        let peer = Arc::new(peer);
        let (second_url, peer_server) = serve(axon_native_executor::app(peer.clone())).await;
        let pool = stack.executor_url.clone();
        let (owner, _a) = stack.front_door(&pool, LEAF_SECRET, 3, 2, None).await;
        let (other, _b) = stack.front_door(&second_url, LEAF_SECRET, 3, 2, None).await;
        let original = tokio::spawn(async move {
            post_query(&owner, Some(ALPHA), &export_query("alpha_blocked", 60_000)).await
        });
        timeout(WAIT, async {
            while !first.held.load(SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("no first read");
        let cancel = reqwest::Client::new()
            .post(format!("{other}/v1/queries/alpha_blocked/cancel"))
            .header(HEADER, ALPHA)
            .send()
            .await
            .unwrap();
        assert_eq!(cancel.status(), 202);
        let (status, _, body) = timeout(WAIT, original).await.unwrap().unwrap();
        assert_eq!(status, 409, "{body}");
        assert_eq!(body["error"], "cancelled");
        assert_eq!(
            stack.execution_state("alpha_blocked").await.as_deref(),
            Some("Cancelled")
        );
        assert!(!held.is_closed());
        let (status, _, body) = post_query(
            &other,
            Some(BETA),
            &aggregate_query("beta_while_held", 60_000),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        let calls = second.calls.load(SeqCst);
        let retry = tokio::spawn(async move {
            post_query(&other, Some(ALPHA), &export_query("alpha_retry", 60_000)).await
        });
        timeout(WAIT, async {
            while peer.counters().refused_busy.load(SeqCst) == 0 {
                assert!(!retry.is_finished(), "retry bypassed the occupied slot");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("second worker failed to reject the retry");
        assert_eq!(
            second.calls.load(SeqCst),
            calls,
            "retry performed I/O while old read was held"
        );
        assert!(!held.is_closed());
        let active = || async {
            let raw = ledger
                .get("worker-attempts/v1/alpha.json", 128 << 10)
                .await
                .unwrap()
                .unwrap();
            serde_json::from_slice::<Value>(&raw.bytes).unwrap()["active"].clone()
        };
        let charges = active().await;
        assert_eq!(charges.as_array().unwrap().len(), 1);
        assert_eq!(charges[0]["execution"], "alpha_blocked");
        drop(held);
        let (status, _, body) = timeout(WAIT, retry).await.unwrap().unwrap();
        assert_eq!(status, 200, "{body}");
        assert!(second.calls.load(SeqCst) > calls);
        assert_eq!(active().await, json!([]));
        assert_eq!(
            stack.execution_state("alpha_blocked").await.as_deref(),
            Some("Cancelled")
        );
        eprintln!("BUFFERED_FLEET refused_busy={} peer_reads_before_release=0 beta_status=200 retry_status={status} remaining_charges=0",peer.counters().refused_busy.load(SeqCst));
        peer_server.abort();
    }

    async fn probe_native_cancellation(buffered: bool, remote: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        use std::time::Instant;

        let store = Arc::new(SlowStore::new(Arc::new(
            object_store::local::LocalFileSystem::new(),
        )));
        let mut read = store.hold_next_read();
        let reader = axon_scan_leaf::ObjectStoreRangeReader::new(store.clone(), "file:///");
        let mut stack = Stack::with_native(4, reader, None, |app| {
            if buffered {
                app.layer(axum::middleware::from_fn(
                    |req: axum::extract::Request, next: axum::middleware::Next| async move {
                        tokio::spawn(next.run(req)).await.unwrap()
                    },
                ))
            } else {
                app
            }
        })
        .await;
        stack.tenant_policy = Some(policy(64 << 20, 1));
        let pool = stack.executor_url.clone();
        let (url, _door) = stack.front_door(&pool, LEAF_SECRET, 3, 2, None).await;
        let control_url = if remote {
            stack.front_door(&pool, LEAF_SECRET, 3, 2, None).await.0
        } else {
            url.clone()
        };
        let native = &stack.executor_config;
        let submit = |query| {
            let url = url.clone();
            tokio::spawn(async move { post_query(&url, Some(ALPHA), &query).await })
        };
        let wait_for_read = || async {
            timeout(WAIT, async {
                while !store.held.load(SeqCst) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("expected a native worker read");
        };
        let start = Instant::now();
        let held = submit(export_query("alpha_held", 60_000));
        wait_for_read().await;
        let dispatch_us = start.elapsed().as_micros();
        let m = metrics(&url).await;
        assert_eq!(m["tenants"][0]["cpu_slots"], 1);
        assert_eq!(m["tenants"][0]["reserved_bytes"], 64 << 20);
        assert_eq!(native.in_flight(), 1);
        let retry = export_query("alpha_retry", 60_000);
        let (status, _, body) = post_query(&url, Some(ALPHA), &retry).await;
        assert_eq!(status, 429, "{body}");
        assert_eq!(body["error"], "tenant_busy");
        let client = reqwest::Client::new();
        if remote {
            let path = "/v1/queries/alpha_held";
            assert_eq!(get_json(&control_url, path, Some(BETA)).await.0, 403);
            let (status, body) = get_json(&control_url, path, Some(ALPHA)).await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["state"], "admitted");
        }
        let cancel = |token: &str| {
            client
                .post(format!("{control_url}/v1/queries/alpha_held/cancel"))
                .header(HEADER, token)
                .send()
        };
        assert_eq!(cancel(BETA).await.unwrap().status(), 403);
        let beta = Instant::now();
        let (status, _, body) = timeout(
            WAIT,
            post_query(&url, Some(BETA), &aggregate_query("beta_agg", 60_000)),
        )
        .await
        .unwrap();
        let beta_us = beta.elapsed().as_micros();
        assert_eq!(status, 200, "{body}");
        assert!(!read.is_closed());
        assert_eq!(native.in_flight(), 1);
        let cancelling = Instant::now();
        assert_eq!(cancel(ALPHA).await.unwrap().status(), 202);
        let accepted_us = cancelling.elapsed().as_micros();
        let (status, _, body) = timeout(WAIT, held).await.expect("cancel stalled").unwrap();
        let cancelled_us = cancelling.elapsed().as_micros();
        let in_flight = native.in_flight();
        assert_eq!(status, 409, "{body}");
        assert_eq!(body["error"], "cancelled");
        let m = metrics(&url).await;
        for t in m["tenants"].as_array().unwrap() {
            for k in ["outstanding", "cpu_slots", "reserved_bytes"] {
                assert_eq!(t[k], 0, "{m}");
            }
        }
        let released_us = cancelling.elapsed().as_micros();
        let remaining = native.in_flight();
        assert_eq!(
            stack.execution_state("alpha_held").await.as_deref(),
            Some("Cancelled")
        );
        let wait_for_idle = || async {
            timeout(WAIT, async {
                while native.in_flight() > 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("worker still busy");
        };
        if !buffered {
            // Neither the read nor the native admission permit should need a
            // manual release in the direct loopback case.
            timeout(WAIT, read.closed())
                .await
                .expect("worker left reading");
            wait_for_idle().await;
        }
        store.held.store(false, SeqCst);
        let retry_read = store.hold_next_read();
        let next = submit(retry);
        wait_for_read().await;
        let overlap = native.in_flight();
        let first_read_live = !read.is_closed();
        let m = metrics(&url).await;
        assert_eq!(m["tenants"][0]["cpu_slots"], 1);
        assert_eq!(m["tenants"][0]["reserved_bytes"], 64 << 20);
        if !buffered {
            assert_eq!(overlap, 1);
        }
        if remote {
            assert_eq!(cancel(ALPHA).await.unwrap().status(), 404);
        }
        let retry_us = cancelling.elapsed().as_micros();
        drop(read);
        drop(retry_read);
        let (status, _, body) = timeout(WAIT, next).await.unwrap().unwrap();
        assert_eq!(status, 200, "{body}");
        wait_for_idle().await;
        assert_eq!(
            stack.execution_state("alpha_held").await.as_deref(),
            Some("Cancelled")
        );
        let m = metrics(&url).await;
        assert_eq!(m["tenants"][0]["reserved_bytes"], 0);
        assert_eq!(m["tenants"][0]["cpu_slots"], 0);
        eprintln!(
            "TENANT_PROBE {}",
            json!({
                "buffered": buffered,
                "remote": remote,
                "first_read_us": dispatch_us,
                "beta_aggregate_us": beta_us,
                "cancel_accepted_us": accepted_us,
                "cancel_terminal_us": cancelled_us,
                "worker_slots_at_terminal": in_flight,
                "reservation_clear_observed_us": released_us,
                "worker_slots_at_clear": remaining,
                "retry_observed_us": retry_us,
                "worker_slots_on_retry": overlap,
                "first_read_live_on_retry": first_read_live,
            })
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn oversized_single_task_fails_before_spend_or_dispatch() {
        let mut stack = Stack::new(4).await;
        stack.tenant_policy = Some(policy(64 << 20, 1));
        let pool = stack.executor_url.clone();
        let (url, _door) = stack.front_door(&pool, LEAF_SECRET, 3, 1, None).await;
        let (status, _, body) =
            post_query(&url, Some(ALPHA), &aggregate_query("alpha_group", 60_000)).await;
        assert_eq!(status, 422, "{body}");
        assert_eq!(body["error"], "tenant_memory_limit");
        let estimate: Value = reqwest::Client::new()
            .post(format!("{url}/v1/estimates"))
            .header(HEADER, ALPHA)
            .json(&aggregate_query("alpha_group", 60_000))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(estimate["within_limits"], false, "{estimate}");
        assert_eq!(estimate["refusal"]["dimension"], "tenant_memory_bytes");
        let m = metrics(&url).await;
        assert_eq!(m["started"], 0);
        assert_eq!(m["ledger"]["executions"], 0);
        assert_eq!(m["tenants"][0]["outstanding"], 0);
        assert_eq!(m["tenants"][0]["reserved_bytes"], 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn join_estimates_and_dispatch_reserve_only_the_heaviest_possible_stage() {
        let mut stack = Stack::new(4).await;
        // Alpha can pay for exactly one hash join but not its fused probe.
        // Beta has enough for either route. Both tenants get one dispatch slot.
        stack.tenant_policy = Some(policy(768 << 20, 1));
        let pool = stack.executor_url.clone();
        let (url, _door) = stack.front_door(&pool, LEAF_SECRET, 3, 1, None).await;
        let join = |tenant: &str, route: &str| {
            json!({
                "execution_id": format!("{tenant}_{route}"),
                "deadline_ms": 120_000,
                "query": {"kind": "join", "spec": {
                    "left": {"table": "fact", "projection": ["id"]},
                    "right": {"table": "fact", "projection": ["id"]},
                    "left_keys": ["id"], "right_keys": ["id"],
                    "output_names": ["left_id", "right_id"],
                    "partitions": 1, "route": route
                }}
            })
        };
        let client = reqwest::Client::new();
        for route in ["hash", "broadcast", "auto"] {
            let query = join("alpha", route);
            let estimate: Value = client
                .post(format!("{url}/v1/estimates"))
                .header(HEADER, ALPHA)
                .json(&query)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(estimate["within_limits"], route == "hash", "{estimate}");
            let (status, _, body) = post_query(&url, Some(ALPHA), &query).await;
            if route == "hash" {
                assert_eq!(status, 200, "{body}");
            } else {
                assert_eq!(estimate["refusal"]["dimension"], "tenant_memory_bytes");
                assert_eq!(estimate["refusal"]["estimated"], (784 << 20) as f64);
                assert_eq!(status, 422, "{body}");
                assert_eq!(body["error"], "tenant_memory_limit");
            }
        }
        let (status, _, body) = post_query(&url, Some(BETA), &join("beta", "broadcast")).await;
        assert_eq!(status, 200, "{body}");
        let m = metrics(&url).await;
        assert_eq!(m["ledger"]["executions"], 2);
        assert_eq!(m["tenants"][0]["peak_reserved_bytes"], 768 << 20);
        assert_eq!(m["tenants"][1]["peak_reserved_bytes"], 784 << 20);
        assert_eq!(m["tenants"][0]["reserved_bytes"], 0);
        assert_eq!(m["tenants"][1]["reserved_bytes"], 0);
    }
}
