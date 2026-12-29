//! `POST /v3/tasks`: contract version 3 exports on the native executor. The output root is
//! configured separately from the tables, every sink root must lie inside it, answers carry only
//! the receipt reference, and `/scan` is unchanged.
use std::future::IntoFuture;
use std::sync::Arc;

use axon_native_executor::{
    app, output_prefix_setting, validate_output_prefix, Config, OutputConfig,
};
use axon_object_commit::{CommitStore, MemoryCommitStore};
use axon_scan_leaf::export::export_fingerprint;
use axon_scan_task::v3::*;
use axon_scan_task::{LeafErrorKindV1, ScanTaskV2, TaskLimitsV2, CONTRACT_VERSION_V2};

const SECRET: &str = "v3-secret";

fn scan() -> ScanTaskV2 {
    let mut task: axon_scan_task::ScanTaskV1 =
        serde_json::from_str(include_str!("data/table-with-dv-small.json")).unwrap();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-leaf/tests/data/table-with-dv-small")
        .canonicalize()
        .unwrap();
    let root = format!("file://{}/", path.display());
    task.files[0].path = task.files[0]
        .path
        .replace("s3://tables/table-with-dv-small/", &root);
    task.table.root_uri = root;
    ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "exec".into(),
        task_id: "task".into(),
        attempt: 1,
        table: task.table,
        physical_schema: task.physical_schema,
        logical_schema: task.logical_schema,
        physical_predicate: task.physical_predicate,
        files: task.files,
        projection: task.projection,
        residual_filter: task.residual_filter,
        aggregate: None,
        output_partitioning: None,
        limits: TaskLimitsV2::from_v1(&task.limits, 1),
    }
}

fn envelope(output_root: &str, invocation: &str) -> TaskEnvelopeV3 {
    let scan = scan();
    let mut sink = SinkSpecV3 {
        output: OutputKindV3::ParquetExport,
        output_root: output_root.into(),
        partitioning: PartitioningSpecV3::single(),
        schema_fingerprint: String::new(),
        part_target_bytes: 1 << 20,
        limits: SinkLimitsV3 {
            max_parts: 16,
            max_open_partitions: 4,
            max_bytes: 1 << 30,
        },
    };
    sink.schema_fingerprint = export_fingerprint(&scan, &sink).unwrap();
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: "exec".into(),
            plan_digest: "c".repeat(64),
            stage_id: "export".into(),
            task_id: "task".into(),
            fence: 1,
            invocation_id: invocation.into(),
        },
        deadline_at_ms: u64::MAX / 2,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink,
        },
    }
}

async fn serve(config: Config) -> (String, tokio::task::JoinHandle<Result<(), std::io::Error>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    (url, server)
}

fn config(output: Option<Arc<MemoryCommitStore>>) -> Config {
    let table = scan().table.root_uri;
    let parent = {
        let t = table.trim_end_matches('/');
        format!("{}/", &t[..t.rfind('/').unwrap()])
    };
    let mut config = Config::new(
        SECRET.into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        parent,
    );
    config.output = output.map(|store| OutputConfig {
        root: OutputRootV3::parse("s3://exports/out/").unwrap(),
        store: store as Arc<dyn CommitStore>,
    });
    config
}

async fn post(url: &str, path: &str, body: String) -> (u16, Option<String>, serde_json::Value) {
    let response = reqwest::Client::new()
        .post(format!("{url}{path}"))
        .header("x-leaf-shared-secret", SECRET)
        .body(body)
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let metrics = response
        .headers()
        .get("x-axon-export-metrics")
        .map(|v| v.to_str().unwrap().to_string());
    (status, metrics, response.json().await.unwrap())
}

#[tokio::test]
async fn exports_answer_with_the_receipt_reference_only() {
    let store = Arc::new(MemoryCommitStore::new(Arc::new(
        axon_object_commit::ManualClock::new(1),
    )));
    let (url, server) = serve(config(Some(store.clone()))).await;
    let task = envelope("s3://exports/out/q/", "inv-1");
    let (status, metrics, body) =
        post(&url, "/v3/tasks", serde_json::to_string(&task).unwrap()).await;
    assert_eq!(status, 200, "{body}");
    let result = TaskResultV3::from_json(&body.to_string()).unwrap();
    result.validate_for(&task).unwrap();
    let Ok(TaskOutputV3::ObjectsWritten { receipt }) = &result.outcome else {
        panic!("{result:?}")
    };
    assert!(receipt.totals.parts > 0);
    assert!(store.peek(&receipt.receipt.key).is_some());
    assert!(body.to_string().len() < 1024, "no rows in the answer");
    let metrics: serde_json::Value = serde_json::from_str(&metrics.unwrap()).unwrap();
    assert_eq!(metrics["rows"], receipt.totals.rows);
    assert!(metrics["peak_sink_bytes"].as_u64().unwrap() > 0);

    // The client validates the answer against what it sent.
    let client = axon_leaf_client::LeafClient::new(vec![url.clone()], SECRET.into(), 1).unwrap();
    let (response, _) = client
        .execute_v3(&envelope("s3://exports/out/q/", "inv-2"))
        .await
        .unwrap();
    assert_eq!(response.result.identity.invocation_id, "inv-2");
    assert!(response.result.outcome.is_ok());
    assert!(response.export_metrics.is_some());

    // A sink outside the authorized output root is a typed failure that writes nothing.
    let keys = store.keys().len();
    let (status, _, body) = post(
        &url,
        "/v3/tasks",
        serde_json::to_string(&envelope("s3://exports/other/", "inv-3")).unwrap(),
    )
    .await;
    assert_eq!(status, 200);
    let result = TaskResultV3::from_json(&body.to_string()).unwrap();
    assert_eq!(
        result.outcome.unwrap_err().kind,
        LeafErrorKindV1::InvalidTask
    );
    assert_eq!(store.keys().len(), keys);
    server.abort();
}

#[tokio::test]
async fn routes_versions_and_configuration_fail_closed() {
    let (url, server) = serve(config(None)).await;
    // Without OUTPUT_URI_PREFIX the route is not available.
    let (status, _, body) = post(
        &url,
        "/v3/tasks",
        serde_json::to_string(&envelope("s3://exports/out/q/", "inv-1")).unwrap(),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (503, Some("output_not_configured"))
    );
    server.abort();

    let store = Arc::new(MemoryCommitStore::new(Arc::new(
        axon_object_commit::ManualClock::new(1),
    )));
    let (url, server) = serve(config(Some(store))).await;
    let v3 = serde_json::to_string(&envelope("s3://exports/out/q/", "inv-1")).unwrap();
    // Version 3 is never served on /scan, exactly as before it existed.
    let (status, _, body) = post(&url, "/scan", v3.clone()).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (400, Some("unsupported_contract_version"))
    );
    // Versions 1 and 2 are not served on /v3/tasks.
    let v1 = include_str!("data/table-with-dv-small.json").to_string();
    let (status, _, body) = post(&url, "/v3/tasks", v1).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (400, Some("unsupported_contract_version"))
    );
    let (status, _, body) = post(&url, "/v3/tasks", "{".into()).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (400, Some("invalid_task_json"))
    );
    let mut bad = envelope("s3://exports/out/q/", "inv-1");
    bad.identity.invocation_id = "_reserved".into();
    let (status, _, body) = post(&url, "/v3/tasks", serde_json::to_string(&bad).unwrap()).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (400, Some("invalid_task_identity")),
        "an identity that cannot be echoed is refused"
    );
    let response = reqwest::Client::new()
        .post(format!("{url}/v3/tasks"))
        .body(v3)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);
    server.abort();

    // The output prefix must not overlap the table prefix.
    assert!(validate_output_prefix("s3://exports/out/", "s3://tables/t/", false).is_some());
    assert!(validate_output_prefix("s3://tables/t/out/", "s3://tables/t/", false).is_none());
    assert!(validate_output_prefix("s3://tables/", "s3://tables/t/", true).is_none());
    assert!(validate_output_prefix("s3://exports/", "s3://tables/t/", false).is_none());
    assert!(validate_output_prefix("s3://exports/", "s3://tables/t/", true).is_some());
    // `r2://` and `s3://` name the same bucket.
    assert!(validate_output_prefix("r2://tables/t/out/", "s3://tables/t/", false).is_none());
    assert!(validate_output_prefix("r2://tables/u/", "s3://tables/t/", false).is_some());
}

#[tokio::test]
async fn ambiguous_resends_use_fresh_bounded_invocation_ids() {
    let store = Arc::new(MemoryCommitStore::new(Arc::new(
        axon_object_commit::ManualClock::new(1),
    )));
    let (url, server) = serve(config(Some(store.clone()))).await;
    // The first endpoint refuses connections: the resend goes to the live one with a fresh id,
    // valid even though the original id has the maximum length.
    let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed = format!("http://{}", unused.local_addr().unwrap());
    drop(unused);
    let client =
        axon_leaf_client::LeafClient::new(vec![closed, url.clone()], SECRET.into(), 1).unwrap();
    let long = "i".repeat(128);
    let task = envelope("s3://exports/out/q/", &long);
    task.identity.validate().unwrap();
    let (response, dispatches) = client.execute_v3(&task).await.unwrap();
    assert_eq!(dispatches.len(), 2, "one transport failure, one resend");
    let id = &response.result.identity.invocation_id;
    assert_ne!(id, &long);
    assert!(id.starts_with('r') && id.len() == 33, "{id}");
    response.result.identity.validate().unwrap();
    assert!(response.result.outcome.is_ok());
    // Fresh ids never repeat.
    let ids: std::collections::BTreeSet<String> = (0..64)
        .map(|_| axon_leaf_client::fresh_invocation_id().unwrap())
        .collect();
    assert_eq!(ids.len(), 64);

    // Concurrent invocations of one fence write disjoint keys and both complete.
    let direct = axon_leaf_client::LeafClient::new(vec![url], SECRET.into(), 2).unwrap();
    let (first, second) = (
        envelope("s3://exports/out/c/", "inv-a"),
        envelope("s3://exports/out/c/", "inv-b"),
    );
    let (a, b) = tokio::join!(direct.execute_v3(&first), direct.execute_v3(&second));
    let key = |r: &axon_leaf_client::V3Response| match &r.result.outcome {
        Ok(TaskOutputV3::ObjectsWritten { receipt }) => receipt.receipt.key.clone(),
        other => panic!("{other:?}"),
    };
    let (a, b) = (a.unwrap().0, b.unwrap().0);
    assert_ne!(key(&a), key(&b));
    server.abort();
}

#[tokio::test]
async fn an_unusable_output_fails_every_task_route_closed() {
    // A configured but unusable output holds a STOP record that cannot be read: every task
    // route fails closed (503 stop_unknown) after authentication, before admission or the body
    // (review round 1, B8; it used to disable only /v3/tasks and keep /scan serving).
    let mut config = config(None);
    config.output_error = Some("OUTPUT_URI_PREFIX overlaps TABLE_URI_PREFIX".into());
    let (url, server) = serve(config).await;
    let v3 = serde_json::to_string(&envelope("s3://exports/out/q/", "inv-1")).unwrap();
    let (status, _, body) = post(&url, "/v3/tasks", v3).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (503, Some("stop_unknown"))
    );
    let mut scan_task: axon_scan_task::ScanTaskV1 =
        serde_json::from_str(include_str!("data/table-with-dv-small.json")).unwrap();
    let v2 = scan();
    scan_task.table = v2.table;
    scan_task.files = v2.files;
    let (status, _, body) = post(&url, "/scan", serde_json::to_string(&scan_task).unwrap()).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (503, Some("stop_unknown"))
    );
    for task in [
        include_str!("data/table-with-dv-small.json").to_string(),
        "{}".to_string(),
    ] {
        let (status, _, body) = post(&url, "/v3/tasks", task).await;
        assert_eq!(
            (status, body["error"].as_str()),
            (503, Some("stop_unknown"))
        );
    }
    // An unreadable credential is a failed authentication, as on the Worker.
    let response = reqwest::Client::new()
        .post(format!("{url}/v3/tasks"))
        .header(
            "x-leaf-shared-secret",
            reqwest::header::HeaderValue::from_bytes(b"\xff").unwrap(),
        )
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);
    server.abort();
}

/// `OUTPUT_URI_PREFIX` cases shared with the Worker (`scan-leaf-worker/src/pure.rs`
/// `output_settings_match_the_native_executor`): unset or empty is not configured; anything
/// unusable is an invalid output configuration.
const OUTPUT_PARITY: &[(Option<&str>, Option<&str>)] = &[
    (None, Some("output_not_configured")),
    (Some(""), Some("output_not_configured")),
    (Some("s3://exports/e2e/"), None),
    (Some("r2://exports/e2e/"), None),
    (Some("s3://exports"), Some("invalid_output_config")),
    (Some("s3://tables/t/out/"), Some("invalid_output_config")),
    (Some("r2://tables/t/out/"), Some("invalid_output_config")),
    (Some("r2://tables/"), Some("invalid_output_config")),
    (Some("gs://exports/"), Some("invalid_output_config")),
];

#[test]
fn output_settings_match_the_worker() {
    for (output, expected) in OUTPUT_PARITY {
        let code = match output_prefix_setting(*output, "s3://tables/t/", true) {
            Ok(None) => Some("output_not_configured"),
            Ok(Some(_)) => None,
            Err(code) => Some(code),
        };
        assert_eq!(code, *expected, "{output:?}");
    }
}

#[test]
fn local_roots_compare_filesystem_identity() {
    let dir = tempfile_dir();
    let table = dir.join("table");
    std::fs::create_dir_all(&table).unwrap();
    let alias = dir.join("alias");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&table, &alias).unwrap();
    let url = |p: &std::path::Path| format!("file://{}/", p.display());
    let table_url = url(&table);
    // The same directory through a symlink, below it, or (on case-insensitive volumes) another
    // spelling of its case.
    #[cfg(unix)]
    assert!(validate_output_prefix(&format!("{}out/", url(&alias)), &table_url, false).is_none());
    assert!(validate_output_prefix(&format!("{table_url}out/"), &table_url, false).is_none());
    let upper = dir.join("TABLE");
    assert!(validate_output_prefix(&format!("{}out/", url(&upper)), &table_url, false).is_none());
    // A sibling is fine, existing or not yet.
    assert!(validate_output_prefix(&url(&dir.join("exports")), &table_url, false).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

fn tempfile_dir() -> std::path::PathBuf {
    let dir = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("axon-native-v3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn worker_tenants_require_authenticated_v3_and_limit_operator_bytes() {
    let store = Arc::new(MemoryCommitStore::new(Arc::new(
        axon_object_commit::ManualClock::new(1),
    )));
    let mut config = config(Some(store.clone()));
    config.set_concurrency(2);
    config
        .set_worker_tenants(
            r#"[{"id":"small","max_cpu_slots":1,"max_memory_bytes":1024},
            {"id":"other","max_cpu_slots":1,"max_memory_bytes":67108864}]"#,
            Arc::new(MemoryCommitStore::new(Arc::new(
                axon_object_commit::ManualClock::new(1),
            ))),
        )
        .unwrap();
    let (url, server) = serve(config).await;
    let client = reqwest::Client::new();
    let request = |id: &str| {
        let mut task = envelope("s3://exports/out/q/", "inv-1");
        task.identity.execution_id = id.into();
        if let TaskKindV3::ScanToObjects { scan, .. } = &mut task.task {
            scan.query_id = id.into();
        }
        client
            .post(format!("{url}/v3/tasks"))
            .header("x-axon-tenant", "other")
            .json(&task)
    };
    let header = "x-leaf-shared-secret";
    for invalid in [
        request("other_q"),
        request("other_q").header(header, "invalid"),
        request("other_q")
            .header(header, SECRET)
            .header(header, "ambiguous"),
    ] {
        assert_eq!(invalid.send().await.unwrap().status(), 401);
    }
    for unknown in ["exec", "smallish_query", "unknown_q", "small_"] {
        assert_eq!(
            request(unknown)
                .header(header, SECRET)
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
    }
    assert_eq!(post(&url, "/scan", "{}".into()).await.0, 403);
    let result = |id: &'static str| {
        let req = request(id).header(header, SECRET);
        async move {
            let response = req.send().await.unwrap();
            assert_eq!(response.status(), 200);
            TaskResultV3::from_json(&response.text().await.unwrap()).unwrap()
        }
    };
    // The bogus tenant header cannot widen the 1 KiB operator share.
    let failed = result("small_q").await;
    assert_eq!(
        failed.outcome.unwrap_err().kind,
        LeafErrorKindV1::LimitExceeded
    );
    assert!(store.keys().is_empty());
    assert!(result("other_q").await.outcome.is_ok());
    let snapshot: serde_json::Value = client
        .get(format!("{url}/v1/metrics"))
        .header(header, SECRET)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snapshot["worker_tenants"][0]["slot_bytes"], 1024);
    assert_eq!(snapshot["worker_attempt_ops"]["get"], 4);
    assert_eq!(snapshot["worker_attempt_ops"]["put"], 4);
    for tenant in snapshot["worker_tenants"].as_array().unwrap() {
        assert_eq!(tenant["reserved_bytes"], 0);
        assert_eq!(tenant["cpu_slots"], 0);
    }
    server.abort();
}
