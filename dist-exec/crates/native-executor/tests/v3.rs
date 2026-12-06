//! `POST /v3/tasks`: contract version 3 exports on the native executor. The output root is
//! configured separately from the tables, every sink root must lie inside it, answers carry only
//! the receipt reference, and `/scan` is unchanged.
use std::future::IntoFuture;
use std::sync::Arc;

use axon_native_executor::{app, validate_output_prefix, Config, OutputConfig};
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
}
