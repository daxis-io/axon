//! Operational guards over HTTP: the STOP record (checked after credentials, before admission,
//! failing closed), bounded admission (a bounded queue, then `503 busy` with `Retry-After`) and
//! the authenticated `GET /v1/metrics` counters.
use std::future::IntoFuture;
use std::sync::Arc;
use std::time::Duration;

use axon_native_executor::{app, Config, OutputConfig};
use axon_object_commit::{
    set_stop, stop_record_key, CommitStore, ManualClock, MemoryCommitStore, StopRecordV1,
};
use axon_scan_task::v3::OutputRootV3;
use tokio::io::AsyncWriteExt;

const SECRET: &str = "guard-secret";
const ROOT: &str = "s3://exports/out/";

fn table_parent() -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-leaf/tests/data")
        .canonicalize()
        .unwrap();
    format!("file://{}/", path.display())
}

fn config(store: Option<Arc<MemoryCommitStore>>) -> Config {
    let mut config = Config::new(
        SECRET.into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        table_parent(),
    );
    config.output = store.map(|store| OutputConfig {
        root: OutputRootV3::parse(ROOT).unwrap(),
        store: store as Arc<dyn CommitStore>,
    });
    // Every request reads the STOP record afresh.
    config.stop_check = Duration::ZERO;
    config
}

async fn serve(config: Config) -> (String, tokio::task::JoinHandle<Result<(), std::io::Error>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    (url, server)
}

async fn post(url: &str, path: &str, secret: &str, body: &str) -> (u16, Option<String>, String) {
    let response = reqwest::Client::new()
        .post(format!("{url}{path}"))
        .header("x-leaf-shared-secret", secret)
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let retry = response
        .headers()
        .get("retry-after")
        .map(|v| v.to_str().unwrap().to_string());
    (status, retry, response.text().await.unwrap())
}

fn code(body: &str) -> String {
    serde_json::from_str::<serde_json::Value>(body).unwrap()["error"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn metrics(url: &str, secret: Option<&str>) -> (u16, serde_json::Value) {
    let mut request = reqwest::Client::new().get(format!("{url}/v1/metrics"));
    if let Some(secret) = secret {
        request = request.header("x-leaf-shared-secret", secret);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    (
        status,
        response.json().await.unwrap_or(serde_json::Value::Null),
    )
}

#[tokio::test]
async fn the_stop_record_refuses_new_tasks_after_authentication_and_clears() {
    let store = Arc::new(MemoryCommitStore::new(Arc::new(ManualClock::new(1))));
    let (url, server) = serve(config(Some(store.clone()))).await;
    let root = OutputRootV3::parse(ROOT).unwrap();
    set_stop(
        store.as_ref(),
        &root,
        &StopRecordV1::new("ops-oncall", "rehearsal", 1),
    )
    .await
    .unwrap();
    for path in ["/v3/tasks", "/scan"] {
        // Credentials come first: an unauthenticated caller learns nothing about the stop.
        for secret in ["", "wrong"] {
            let (status, _, body) = post(&url, path, secret, "{}").await;
            assert_eq!((status, code(&body).as_str()), (401, "unauthorized"));
        }
        let (status, retry, body) = post(&url, path, SECRET, "{}").await;
        assert_eq!((status, code(&body).as_str()), (503, "stopped"), "{path}");
        assert_eq!(retry.as_deref(), Some("5"));
    }
    let (status, snapshot) = metrics(&url, Some(SECRET)).await;
    assert_eq!(status, 200);
    assert_eq!(snapshot["stopped"], true);
    assert_eq!(snapshot["refused_stopped"], 2);
    assert_eq!(snapshot["refused_unauthorized"], 4);
    // The STOP reads are output GETs too (billable), counted like any other.
    assert!(
        snapshot["output"]["get"].as_u64().unwrap() >= 2,
        "{snapshot}"
    );
    // A present but invalid record fails closed (counts as a stop).
    let key = stop_record_key(&root);
    store.delete(&key).await.unwrap();
    store
        .put_if_absent(&key, bytes::Bytes::from_static(b"not json"))
        .await
        .unwrap();
    let (status, _, body) = post(&url, "/v3/tasks", SECRET, "{}").await;
    assert_eq!((status, code(&body).as_str()), (503, "stopped"));
    // Cleared: admission resumes (the empty body is then an invalid task, not a refusal).
    axon_object_commit::clear_stop(store.as_ref(), &root)
        .await
        .unwrap();
    let (status, _, body) = post(&url, "/v3/tasks", SECRET, "{}").await;
    assert_eq!((status, code(&body).as_str()), (400, "invalid_task_json"));
    let (_, snapshot) = metrics(&url, Some(SECRET)).await;
    assert_eq!(snapshot["stopped"], false);
    server.abort();
}

#[tokio::test]
async fn admission_queues_a_bounded_number_then_answers_busy_with_retry_after() {
    let mut config = config(None);
    config.set_concurrency(1);
    config.max_queued = 1;
    config.queue_wait = Duration::from_secs(10);
    config.retry_after_secs = 2;
    let (url, server) = serve(config).await;
    let addr = url.trim_start_matches("http://").to_string();
    // Hold the only slot: a request whose declared body never arrives.
    let mut holder = tokio::net::TcpStream::connect(&addr).await.unwrap();
    holder
        .write_all(
            format!(
                "POST /scan HTTP/1.1\r\nhost: x\r\nx-leaf-shared-secret: {SECRET}\r\n\
                 content-length: 100\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    // Wait until the holder is admitted.
    for _ in 0..200 {
        let (_, snapshot) = metrics(&url, Some(SECRET)).await;
        if snapshot["in_flight"] == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let queued = {
        let url = url.clone();
        tokio::spawn(async move { post(&url, "/scan", SECRET, "{}").await })
    };
    for _ in 0..200 {
        let (_, snapshot) = metrics(&url, Some(SECRET)).await;
        if snapshot["queued_now"] == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // The queue is full: refused at once with Retry-After.
    let (status, retry, body) = post(&url, "/scan", SECRET, "{}").await;
    assert_eq!((status, code(&body).as_str()), (503, "busy"));
    assert_eq!(retry.as_deref(), Some("2"));
    // Releasing the slot admits the queued request (its empty task is then invalid).
    drop(holder);
    let (status, _, body) = queued.await.unwrap();
    assert_eq!((status, code(&body).as_str()), (400, "invalid_task_json"));
    let (_, snapshot) = metrics(&url, Some(SECRET)).await;
    assert_eq!(snapshot["admitted_after_queueing"], 1);
    assert_eq!(snapshot["refused_busy"], 1);
    assert_eq!(snapshot["in_flight"], 0);
    // No configured output: there is no STOP record to read.
    assert_eq!(snapshot["stopped"], serde_json::Value::Null);
    server.abort();
}

#[tokio::test]
async fn a_queued_request_that_waits_too_long_is_busy() {
    let mut config = config(None);
    config.set_concurrency(1);
    config.max_queued = 4;
    config.queue_wait = Duration::from_millis(100);
    let (url, server) = serve(config).await;
    let addr = url.trim_start_matches("http://").to_string();
    let mut holder = tokio::net::TcpStream::connect(&addr).await.unwrap();
    holder
        .write_all(
            format!(
                "POST /scan HTTP/1.1\r\nhost: x\r\nx-leaf-shared-secret: {SECRET}\r\n\
                 content-length: 100\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    for _ in 0..200 {
        let (_, snapshot) = metrics(&url, Some(SECRET)).await;
        if snapshot["in_flight"] == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let started = std::time::Instant::now();
    let (status, retry, body) = post(&url, "/scan", SECRET, "{}").await;
    assert_eq!((status, code(&body).as_str()), (503, "busy"));
    assert_eq!(retry.as_deref(), Some("1"));
    assert!(started.elapsed() >= Duration::from_millis(100));
    drop(holder);
    server.abort();
}

#[tokio::test]
async fn metrics_need_the_secret_and_count_object_operations() {
    let (url, server) = serve(config(None)).await;
    assert_eq!(metrics(&url, None).await.0, 401);
    assert_eq!(metrics(&url, Some("wrong")).await.0, 401);
    let (status, snapshot) = metrics(&url, Some(SECRET)).await;
    assert_eq!(status, 200);
    assert!(
        !snapshot.to_string().contains(SECRET),
        "never echoes secrets"
    );
    // A version 1 scan of a local fixture: its range reads are counted.
    let task =
        include_str!("data/table-with-dv-small.json").replace("s3://tables/", &table_parent());
    let (status, _, body) = post(&url, "/scan", SECRET, &task).await;
    assert_eq!(status, 200, "{body}");
    let (_, snapshot) = metrics(&url, Some(SECRET)).await;
    assert!(snapshot["table"]["get"].as_u64().unwrap() > 0, "{snapshot}");
    assert!(snapshot["table"]["bytes_read"].as_u64().unwrap() > 0);
    assert_eq!(snapshot["admitted"], 1);
    server.abort();
}

#[tokio::test]
async fn a_configured_but_unusable_output_fails_every_task_route_closed() {
    let mut broken = config(None);
    broken.output_error = Some("invalid OUTPUT_URI_PREFIX".into());
    let (url, server) = serve(broken).await;
    for path in ["/scan", "/v3/tasks"] {
        let (status, retry, body) = post(&url, path, SECRET, "{}").await;
        assert_eq!(
            (status, code(&body).as_str()),
            (503, "stop_unknown"),
            "{path}"
        );
        assert_eq!(retry.as_deref(), Some("5"));
    }
    server.abort();
    // An executor with no output configured at all is scan-only: /scan serves.
    let (url, server) = serve(config(None)).await;
    let (status, _, body) = post(&url, "/scan", SECRET, "{}").await;
    assert_eq!((status, code(&body).as_str()), (400, "invalid_task_json"));
    server.abort();
}

#[tokio::test]
async fn a_queued_request_rechecks_stop_once_it_holds_its_slot() {
    let store = Arc::new(MemoryCommitStore::new(Arc::new(ManualClock::new(1))));
    let mut config = config(Some(store.clone()));
    config.set_concurrency(1);
    config.max_queued = 1;
    config.queue_wait = Duration::from_secs(30);
    let (url, server) = serve(config).await;
    let addr = url.trim_start_matches("http://").to_string();
    // A request holding the only slot (its body never arrives).
    let mut holder = tokio::net::TcpStream::connect(&addr).await.unwrap();
    holder
        .write_all(
            format!(
                "POST /scan HTTP/1.1\r\nhost: x\r\nx-leaf-shared-secret: {SECRET}\r\n\
                 content-length: 100\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    for _ in 0..200 {
        let (_, snapshot) = metrics(&url, Some(SECRET)).await;
        if snapshot["in_flight"] == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // A second request passes the STOP gate (no STOP yet) and queues.
    let queued = {
        let url = url.clone();
        tokio::spawn(async move { post(&url, "/scan", SECRET, "{}").await })
    };
    for _ in 0..200 {
        let (_, snapshot) = metrics(&url, Some(SECRET)).await;
        if snapshot["queued_now"] == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // STOP is set while it waits; then the slot frees.
    set_stop(
        store.as_ref(),
        &OutputRootV3::parse(ROOT).unwrap(),
        &StopRecordV1::new("ops-oncall", "while queued", 2),
    )
    .await
    .unwrap();
    drop(holder);
    let (status, _, body) = queued.await.unwrap();
    assert_eq!((status, code(&body).as_str()), (503, "stopped"), "{body}");
    server.abort();
}
