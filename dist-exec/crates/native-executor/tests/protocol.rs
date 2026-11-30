use std::future::IntoFuture;

use axon_native_executor::{app, Config};
use std::sync::Arc;

#[tokio::test]
async fn health_and_auth() {
    let config = Config::new(
        "test-secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let http = reqwest::Client::new();
    assert_eq!(
        http.get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    for secret in ["", "wrong"] {
        let response = http
            .post(format!("http://{addr}/scan"))
            .header("x-leaf-shared-secret", secret)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 401);
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap()["error"],
            "unauthorized"
        );
    }
    server.abort();
}

#[tokio::test]
async fn client_reports_unauthorized() {
    let config = Config::new(
        "correct".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "wrong".into(), 1)
            .unwrap();
    let task: axon_scan_task::ScanTaskV1 =
        serde_json::from_str(include_str!("data/table-with-dv-small.json")).unwrap();
    assert!(matches!(
        client.execute(&task).await,
        Err(axon_leaf_client::ClientError::Http { status: 401, .. })
    ));
    server.abort();
}

fn fixture() -> axon_scan_task::ScanTaskV1 {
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
    task
}

#[tokio::test]
async fn fixture_matches_direct_execution_and_protocol_errors() {
    let reader = axon_scan_leaf::ObjectStoreRangeReader::local();
    let config = Config::new("secret".into(), reader.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    let task = fixture();
    let direct =
        axon_scan_leaf::execute_task(&task, &reader, &axon_scan_leaf::SystemClock::default())
            .await
            .unwrap();
    assert!(direct.outcome.is_ok());
    assert_eq!(client.execute(&task).await.unwrap(), direct);
    let http = reqwest::Client::new();
    for (body, status, code) in [
        ("{", 400, "invalid_task_json"),
        (
            "{\"contract_version\":2}",
            400,
            "unsupported_contract_version",
        ),
    ] {
        let response = http
            .post(format!("http://{addr}/scan"))
            .header("x-leaf-shared-secret", "secret")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap()["error"],
            code
        );
    }
    let response = http
        .post(format!("http://{addr}/scan"))
        .header("x-leaf-shared-secret", "secret")
        .body(vec![b'x'; (1 << 20) + 1])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 413);
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap()["error"],
        "body_too_large"
    );
    server.abort();
}

#[tokio::test]
async fn saturation_returns_busy_and_client_retries() {
    use tokio::io::AsyncWriteExt;
    let mut config = Config::new(
        "secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
    );
    config.set_concurrency(1);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let mut held = tokio::net::TcpStream::connect(addr).await.unwrap();
    held.write_all(b"POST /scan HTTP/1.1\r\nhost: localhost\r\nx-leaf-shared-secret: secret\r\ncontent-length: 100\r\n\r\n{").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/scan"))
        .header("x-leaf-shared-secret", "secret")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()["retry-after"], "1");
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap()["error"],
        "busy"
    );
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    let task = fixture();
    let release = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        drop(held);
    });
    assert!(client.execute(&task).await.unwrap().outcome.is_ok());
    release.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn expired_scan_deadline_returns_limit_exceeded() {
    let config = Config::new(
        "secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    let mut task = fixture();
    task.files = vec![task.files[0].clone(); 1000];
    task.limits.deadline_ms = 1;
    let result = client.execute(&task).await.unwrap();
    let error = result.outcome.unwrap_err();
    assert_eq!(error.kind, axon_scan_task::LeafErrorKindV1::LimitExceeded);
    assert!(error.message.contains("deadline"), "{}", error.message);
    server.abort();
}
