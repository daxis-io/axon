use std::future::IntoFuture;

use axon_native_executor::{app, Config};
use std::sync::Arc;

#[tokio::test]
async fn health_and_auth() {
    let config = Config::new(
        "test-secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        fixture().table.root_uri,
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
        fixture().table.root_uri,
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
    let config = Config::new("secret".into(), reader.clone(), fixture().table.root_uri);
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
            "{\"contract_version\":3}",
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
    server.abort();
}

#[tokio::test]
async fn saturation_returns_busy_and_client_retries() {
    use tokio::io::AsyncWriteExt;
    let mut config = Config::new(
        "secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        fixture().table.root_uri,
    );
    config.set_concurrency(1);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(tokio::sync::Notify::new());
    let notify = seen.clone();
    let router = app(Arc::new(config)).layer(axum::middleware::from_fn(
        move |request: axum::extract::Request, next: axum::middleware::Next| {
            let notify = notify.clone();
            async move {
                let response = next.run(request).await;
                if response.status() == 503 {
                    notify.notify_one();
                }
                response
            }
        },
    ));
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let mut held = tokio::net::TcpStream::connect(addr).await.unwrap();
    held.write_all(b"POST /scan HTTP/1.1\r\nhost: localhost\r\nx-leaf-shared-secret: secret\r\ncontent-length: 100\r\n\r\n{").await.unwrap();
    // A held, incomplete request occupies the only permit; probe until it is observed.
    let response = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let response = reqwest::Client::new()
                .post(format!("http://{addr}/scan"))
                .header("x-leaf-shared-secret", "secret")
                .send()
                .await
                .unwrap();
            if response.status() == 503 {
                break response;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("server never became saturated");
    seen.notified().await;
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
        seen.notified().await;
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
        fixture().table.root_uri,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let mut task = fixture();
    task.files = vec![task.files[0].clone(); 1000];
    task.limits.deadline_ms = 1;
    let result: axon_scan_task::LeafResultV1 = reqwest::Client::new()
        .post(format!("http://{addr}/scan"))
        .header("x-leaf-shared-secret", "secret")
        .json(&task)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let error = result.outcome.unwrap_err();
    assert_eq!(error.kind, axon_scan_task::LeafErrorKindV1::LimitExceeded);
    assert!(error.message.contains("deadline"), "{}", error.message);
    server.abort();
}

#[tokio::test]
async fn oversized_declared_body_is_rejected_without_waiting_for_body() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut config = Config::new(
        "secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        fixture().table.root_uri,
    );
    config.max_body_bytes = 1024;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(b"POST /scan HTTP/1.1\r\nhost: localhost\r\nx-leaf-shared-secret: secret\r\ncontent-length: 1025\r\n\r\n").await.unwrap();
    let mut response = [0; 1024];
    let n = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        stream.read(&mut response),
    )
    .await
    .expect("response must not wait for body")
    .unwrap();
    assert!(std::str::from_utf8(&response[..n])
        .unwrap()
        .starts_with("HTTP/1.1 413"));
    server.abort();
}

#[tokio::test]
async fn routing_identity_and_scoped_reads() {
    let mut config = Config::new(
        "secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        fixture().table.root_uri,
    );
    config.prefix.push_str("outside/");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let http = reqwest::Client::new();
    assert_eq!(
        http.get(format!("http://{addr}/unknown"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let response = http
        .get(format!("http://{addr}/scan"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 405);
    assert_eq!(response.headers()["allow"], "POST");
    let mut task = fixture();
    task.task_id.clear();
    let response = http
        .post(format!("http://{addr}/scan"))
        .header("x-leaf-shared-secret", "secret")
        .json(&task)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap()["error"],
        "invalid_task_identity"
    );
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    assert_eq!(
        client
            .execute(&fixture())
            .await
            .unwrap()
            .outcome
            .unwrap_err()
            .kind,
        axon_scan_task::LeafErrorKindV1::Io
    );
    server.abort();
}

#[tokio::test]
async fn missing_secret_fails_closed() {
    let config = Config::new(
        "".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        fixture().table.root_uri,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/scan"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap()["error"],
        "secret_not_configured"
    );
    server.abort();
}

#[test]
fn prefixes_reject_roots_and_unsafe_authorities_without_opt_in() {
    use axon_native_executor::validate_prefix;
    for prefix in ["file:///", "s3://bucket/", "r2://bucket/"] {
        assert!(validate_prefix(prefix, false).is_none());
        assert!(validate_prefix(prefix, true).is_some());
    }
    for prefix in [
        "s3://bucket:80/path/",
        "r2://user@bucket/path/",
        "s3://buck%65t/path/",
    ] {
        assert!(validate_prefix(prefix, true).is_none());
    }
    assert!(validate_prefix("r2://bucket/path/", false).is_some());
}

#[tokio::test]
async fn client_rejects_wrong_identity_and_oversized_response() {
    use axum::{routing::post, Router};
    let task = fixture();
    let mut result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    result.task_id = "other".into();
    let body = serde_json::to_vec(&result).unwrap();
    let router = Router::new().route(
        "/scan",
        post(move || {
            let body = body.clone();
            async move { body }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    assert!(matches!(
        client.execute(&task).await,
        Err(axon_leaf_client::ClientError::InvalidResult(_))
    ));
    server.abort();
    let router = Router::new().route("/scan", post(|| async { vec![b'x'; 2 * 1024 * 1024] }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    assert!(matches!(
        client.execute(&task).await,
        Err(axon_leaf_client::ClientError::ResponseTooLarge)
    ));
    server.abort();
}

#[tokio::test]
async fn v2_client_rejects_invalid_and_oversized_results() {
    use axon_leaf_client::{ClientError, LeafClient};
    use axon_scan_task::ScanTask;
    use axum::{routing::post, Router};

    let task = ScanTask::from_json(include_str!(
        "../../scan-task/tests/fixtures/v2-partitioned.json"
    ))
    .unwrap();
    let result: serde_json::Value = serde_json::from_str(include_str!(
        "../../scan-task/tests/fixtures/v2-partitioned-result.json"
    ))
    .unwrap();
    let mut wrong_version = result.clone();
    wrong_version["contract_version"] = 1.into();
    let mut wrong_attempt = result.clone();
    wrong_attempt["attempt"] = 1.into();
    let mut wrong_partition = result.clone();
    wrong_partition["outcome"]["Ok"]["PartitionedAggregates"]["partitions"][1]["partition"] =
        8.into();
    for (body, oversized) in [
        (serde_json::to_vec(&wrong_version).unwrap(), false),
        (serde_json::to_vec(&wrong_attempt).unwrap(), false),
        (serde_json::to_vec(&wrong_partition).unwrap(), false),
        (vec![b'x'; 2 * 1024 * 1024], true),
    ] {
        let router = Router::new().route(
            "/scan",
            post(move || {
                let body = body.clone();
                async move { body }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(axum::serve(listener, router).into_future());
        let client = LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1).unwrap();
        let error = client.execute_task(&task).await.unwrap_err();
        if oversized {
            assert!(matches!(error, ClientError::ResponseTooLarge));
        } else {
            assert!(matches!(error, ClientError::InvalidResult(_)));
        }
        server.abort();
    }
}

#[tokio::test]
async fn client_bounds_retry_after_and_does_not_retry_lease_expired() {
    use axum::{routing::post, Json, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let router = Router::new().route(
        "/scan",
        post(move || {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    [("retry-after", "99999")],
                    Json(serde_json::json!({"error":"busy"})),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    let mut task = fixture();
    task.limits.deadline_ms = 50;
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), client.execute(&task))
            .await
            .is_ok()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let router = Router::new().route(
        "/scan",
        post(move || {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({"error":"lease_expired"})),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    assert!(matches!(
        client.execute(&fixture()).await,
        Err(axon_leaf_client::ClientError::Http { status: 503, .. })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
async fn client_retries_connection_error_on_another_endpoint() {
    let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed = unused.local_addr().unwrap();
    drop(unused);
    let config = Config::new(
        "secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        fixture().table.root_uri,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let client = axon_leaf_client::LeafClient::new(
        vec![format!("http://{closed}"), format!("http://{addr}")],
        "secret".into(),
        1,
    )
    .unwrap();
    assert!(client.execute(&fixture()).await.unwrap().outcome.is_ok());
    server.abort();
}

#[tokio::test]
async fn client_skips_a_saturated_endpoint() {
    use axum::{routing::post, Json, Router};
    let task = fixture();
    let result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let notify = entered.clone();
    let hold = release.clone();
    let payload = result.clone();
    let slow = Router::new().route(
        "/scan",
        post(move || {
            let notify = notify.clone();
            let hold = hold.clone();
            let payload = payload.clone();
            async move {
                notify.notify_one();
                hold.notified().await;
                Json(payload)
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first = listener.local_addr().unwrap();
    let server1 = tokio::spawn(axum::serve(listener, slow).into_future());
    let fast = Router::new().route(
        "/scan",
        post(move || {
            let payload = result.clone();
            async move { Json(payload) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = listener.local_addr().unwrap();
    let server2 = tokio::spawn(axum::serve(listener, fast).into_future());
    let client = Arc::new(
        axon_leaf_client::LeafClient::new(
            vec![format!("http://{first}"), format!("http://{second}")],
            "secret".into(),
            1,
        )
        .unwrap(),
    );
    let c = client.clone();
    let t = task.clone();
    let blocked = tokio::spawn(async move { c.execute(&t).await });
    entered.notified().await;
    assert!(client.execute(&task).await.unwrap().outcome.is_ok());
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), client.execute(&task))
            .await
            .unwrap()
            .unwrap()
            .outcome
            .is_ok()
    );
    release.notify_one();
    assert!(blocked.await.unwrap().unwrap().outcome.is_ok());
    server1.abort();
    server2.abort();
}

#[tokio::test]
async fn non_utf8_secret_header_returns_invalid_json() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let config = Config::new(
        "secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        fixture().table.root_uri,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(b"POST /scan HTTP/1.1\r\nhost: localhost\r\nx-leaf-shared-secret: \xff\r\ncontent-length: 0\r\n\r\n").await.unwrap();
    let mut response = [0; 1024];
    let n = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        stream.read(&mut response),
    )
    .await
    .unwrap()
    .unwrap();
    let response = std::str::from_utf8(&response[..n]).unwrap();
    assert!(response.starts_with("HTTP/1.1 400"), "{response:?}");
    server.abort();
}

#[tokio::test]
async fn chunked_body_over_limit_returns_413() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut config = Config::new(
        "secret".into(),
        axon_scan_leaf::ObjectStoreRangeReader::local(),
        fixture().table.root_uri,
    );
    config.max_body_bytes = 5;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(b"POST /scan HTTP/1.1\r\nhost: localhost\r\nx-leaf-shared-secret: secret\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n").await.unwrap();
    let mut response = [0; 1024];
    let n = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        stream.read(&mut response),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(std::str::from_utf8(&response[..n])
        .unwrap()
        .starts_with("HTTP/1.1 413"));
    server.abort();
}

#[tokio::test]
async fn client_sends_remaining_budget_after_retry() {
    use axum::{routing::post, Json, Router};
    let task = fixture();
    let result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = seen.clone();
    let router = Router::new().route(
        "/scan",
        post(move |Json(task): Json<axon_scan_task::ScanTaskV1>| {
            let seen = captured.clone();
            let result = result.clone();
            async move {
                let first = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(task.limits.deadline_ms);
                    seen.len() == 1
                };
                if first {
                    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                    (
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        [("retry-after", "0")],
                        Json(serde_json::json!({"error":"busy"})),
                    )
                } else {
                    (
                        axum::http::StatusCode::OK,
                        [("retry-after", "0")],
                        Json(serde_json::to_value(result).unwrap()),
                    )
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    assert!(client.execute(&task).await.unwrap().outcome.is_ok());
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert!(seen[1] < seen[0], "{seen:?}");
    server.abort();
}

#[tokio::test]
async fn client_pool_wait_is_bounded_by_slack() {
    use axum::{routing::post, Json, Router};
    let task = fixture();
    let result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let notify = entered.clone();
    let hold = release.clone();
    let router = Router::new().route(
        "/scan",
        post(move || {
            let notify = notify.clone();
            let hold = hold.clone();
            let result = result.clone();
            async move {
                notify.notify_one();
                hold.notified().await;
                Json(result)
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let mut client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    client.timeout_slack = std::time::Duration::from_millis(50);
    let client = Arc::new(client);
    let c = client.clone();
    let t = task.clone();
    let first = tokio::spawn(async move { c.execute(&t).await });
    entered.notified().await;
    let mut waiting = task;
    waiting.limits.deadline_ms = 60_000;
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(1), client.execute(&waiting))
            .await
            .unwrap(),
        Err(axon_leaf_client::ClientError::Deadline)
    ));
    release.notify_one();
    assert!(first.await.unwrap().unwrap().outcome.is_ok());
    server.abort();
}

#[tokio::test]
async fn client_queued_tasks_keep_their_scan_budget() {
    use axum::{routing::post, Json, Router};
    use std::time::Duration;

    let task = fixture();
    let result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let router = Router::new().route(
        "/scan",
        post({
            let (entered, release) = (entered.clone(), release.clone());
            move |Json(request): Json<axon_scan_task::ScanTaskV1>| {
                let (entered, release, result) = (entered.clone(), release.clone(), result.clone());
                async move {
                    if request.attempt == 0 {
                        entered.notify_one();
                        release.notified().await;
                    } else {
                        assert_eq!(request.limits.deadline_ms, 50);
                    }
                    Json(axon_scan_task::LeafResultV1 {
                        attempt: request.attempt,
                        ..result
                    })
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let client = Arc::new(
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap(),
    );
    let occupied = {
        let (client, task) = (client.clone(), task.clone());
        tokio::spawn(async move { client.execute(&task).await.unwrap() })
    };
    entered.notified().await;
    let tasks = (1..=3).map(|attempt| {
        let mut task = task.clone();
        task.attempt = attempt;
        task.limits.deadline_ms = 50;
        let client = client.clone();
        async move { client.execute(&task).await }
    });
    let (queued, ()) = tokio::join!(futures::future::join_all(tasks), async {
        tokio::time::sleep(Duration::from_millis(120)).await;
        release.notify_one();
    });
    assert!(occupied.await.unwrap().outcome.is_ok());
    for result in queued {
        assert!(result.unwrap().outcome.is_ok());
    }
    server.abort();
}

/// An HTTP server whose `/scan` returns `result` (echoing the attempt); the first request waits
/// for `release` after notifying `entered`. Every request's `deadline_ms` is recorded as it
/// arrives. Returns its address, the recorded deadlines and its task.
async fn held_scan_server(
    result: axon_scan_task::LeafResultV1,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
) -> (
    std::net::SocketAddr,
    Arc<std::sync::Mutex<Vec<u64>>>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    use axum::{routing::post, Json, Router};
    use std::sync::atomic::{AtomicBool, Ordering};
    let held = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = seen.clone();
    let router = Router::new().route(
        "/scan",
        post(move |Json(request): Json<axon_scan_task::ScanTaskV1>| {
            record.lock().unwrap().push(request.limits.deadline_ms);
            let (entered, release, held) = (entered.clone(), release.clone(), held.clone());
            let result = result.clone();
            async move {
                if !held.swap(true, Ordering::SeqCst) {
                    entered.notify_one();
                    release.notified().await;
                }
                Json(axon_scan_task::LeafResultV1 {
                    attempt: request.attempt,
                    ..result
                })
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (
        addr,
        seen,
        tokio::spawn(axum::serve(listener, router).into_future()),
    )
}

#[tokio::test]
async fn client_resend_after_a_dead_endpoint_waits_on_the_scan_budget() {
    use std::time::Duration;
    let task = fixture();
    let result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = unused.local_addr().unwrap();
    drop(unused);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (slow, _, server) = held_scan_server(result, entered.clone(), release.clone()).await;
    // Round robin: the first call occupies the slow endpoint; the second starts at the dead
    // one, fails to connect, and must wait for the slow endpoint longer than the slack.
    let mut client = axon_leaf_client::LeafClient::new(
        vec![format!("http://{slow}"), format!("http://{dead}")],
        "secret".into(),
        1,
    )
    .unwrap();
    client.timeout_slack = Duration::from_millis(50);
    let client = Arc::new(client);
    let occupied = {
        let (client, task) = (client.clone(), task.clone());
        tokio::spawn(async move { client.execute(&task).await })
    };
    entered.notified().await;
    let mut waiting = task.clone();
    waiting.limits.deadline_ms = 10_000;
    let waiting = axon_scan_task::ScanTask::V1(waiting);
    let (second, ()) = tokio::join!(client.execute_with_attempts(&waiting), async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        release.notify_one();
    });
    let (result, attempts) = second.unwrap();
    assert!(result.error().is_none());
    let endpoints: Vec<&str> = attempts.iter().map(|a| a.endpoint.as_str()).collect();
    assert_eq!(
        endpoints,
        [
            format!("http://{dead}/scan").as_str(),
            format!("http://{slow}/scan").as_str()
        ]
    );
    assert!(occupied.await.unwrap().unwrap().outcome.is_ok());
    server.abort();
}

#[tokio::test]
async fn client_resends_when_a_connection_closes_without_a_response() {
    use tokio::io::AsyncReadExt;
    let task = fixture();
    let result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    // As when a server closes an idle keep-alive connection just as a request is written: the
    // request is read, and the connection closes with no response.
    let closing = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closer = closing.local_addr().unwrap();
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = requests.clone();
    let closer_task = tokio::spawn(async move {
        loop {
            let (mut stream, _) = closing.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            drop(stream);
        }
    });
    let release = Arc::new(tokio::sync::Notify::new());
    release.notify_one();
    let entered = Arc::new(tokio::sync::Notify::new());
    let (good, _, server) = held_scan_server(result, entered, release).await;
    let client = axon_leaf_client::LeafClient::new(
        vec![format!("http://{closer}"), format!("http://{good}")],
        "secret".into(),
        1,
    )
    .unwrap();
    let (result, attempts) = client
        .execute_with_attempts(&axon_scan_task::ScanTask::V1(task))
        .await
        .unwrap();
    assert!(result.error().is_none());
    // The same attempt was resent once, on the other endpoint.
    assert_eq!(result.attempt(), 0);
    let endpoints: Vec<&str> = attempts.iter().map(|a| a.endpoint.as_str()).collect();
    assert_eq!(
        endpoints,
        [
            format!("http://{closer}/scan").as_str(),
            format!("http://{good}/scan").as_str()
        ]
    );
    assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
    closer_task.abort();
    server.abort();
}

#[test]
fn context_root_dockerignore_mirrors_the_dockerfile_ignore() {
    let rules = |path: &str| -> Vec<String> {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        std::fs::read_to_string(dir.join(path))
            .unwrap_or_else(|e| panic!("{path}: {e}"))
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(str::to_owned)
            .collect()
    };
    let per_dockerfile = rules("Dockerfile.dockerignore");
    assert!(!per_dockerfile.is_empty());
    assert_eq!(rules("../../.dockerignore"), per_dockerfile);
}

/// A `/scan` server that records every request's `deadline_ms` and answers with `result`.
async fn deadline_recording_server(
    result: axon_scan_task::LeafResultV1,
) -> (
    std::net::SocketAddr,
    Arc<std::sync::Mutex<Vec<u64>>>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    use axum::{routing::post, Json, Router};
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = seen.clone();
    let router = Router::new().route(
        "/scan",
        post(move |Json(task): Json<axon_scan_task::ScanTaskV1>| {
            record.lock().unwrap().push(task.limits.deadline_ms);
            let result = result.clone();
            async move {
                Json(axon_scan_task::LeafResultV1 {
                    attempt: task.attempt,
                    ..result
                })
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (
        addr,
        seen,
        tokio::spawn(axum::serve(listener, router).into_future()),
    )
}

#[tokio::test]
async fn client_first_dispatch_sends_the_task_deadline_unchanged() {
    use std::time::Duration;
    let task = fixture();
    let result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    let (addr, seen, server) = deadline_recording_server(result).await;
    // An idle pool and no slack: taking a free slot costs none of the scan budget.
    let mut client =
        axon_leaf_client::LeafClient::new(vec![format!("http://{addr}")], "secret".into(), 1)
            .unwrap();
    client.timeout_slack = Duration::ZERO;
    let mut t = task.clone();
    t.limits.deadline_ms = 2_000;
    assert!(client.execute(&t).await.unwrap().outcome.is_ok());
    assert_eq!(*seen.lock().unwrap(), [2_000]);

    // A 1 ms deadline is sent whole, never refused before sending. (The call itself has 1 ms
    // in all, so it may time out before the answer arrives; it is repeated until the server
    // has seen a request.)
    t.limits.deadline_ms = 1;
    seen.lock().unwrap().clear();
    for _ in 0..50 {
        let _ = client.execute(&t).await;
        for _ in 0..20 {
            if !seen.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if !seen.lock().unwrap().is_empty() {
            break;
        }
    }
    let seen = seen.lock().unwrap().clone();
    assert!(!seen.is_empty(), "a 1 ms task was never sent");
    assert!(seen.iter().all(|ms| *ms == 1), "{seen:?}");
    server.abort();
}

#[tokio::test]
async fn client_reduces_the_deadline_only_on_a_transport_resend() {
    use std::time::{Duration, Instant};
    const DEADLINE_MS: u64 = 10_000;
    const HOLD: Duration = Duration::from_millis(600);
    let task = fixture();
    let result = axon_scan_leaf::execute_task(
        &task,
        &axon_scan_leaf::ObjectStoreRangeReader::local(),
        &axon_scan_leaf::SystemClock::default(),
    )
    .await
    .unwrap();
    let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = unused.local_addr().unwrap();
    drop(unused);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (slow, seen, server) = held_scan_server(result, entered.clone(), release.clone()).await;
    // Round robin over [slow, dead], one slot each. The first call occupies the slow endpoint's
    // slot until `HOLD` has passed; the second starts at the dead endpoint, fails to connect,
    // backs off 100 ms, and its resend waits for that slot far beyond the 50 ms slack.
    let mut client = axon_leaf_client::LeafClient::new(
        vec![format!("http://{slow}"), format!("http://{dead}")],
        "secret".into(),
        1,
    )
    .unwrap();
    client.timeout_slack = Duration::from_millis(50);
    let mut t = task.clone();
    t.limits.deadline_ms = DEADLINE_MS;
    let client = Arc::new(client);
    let occupying = {
        let (client, task) = (client.clone(), t.clone());
        tokio::spawn(async move { client.execute(&task).await })
    };
    entered.notified().await;
    let started = Instant::now();
    let waiting = axon_scan_task::ScanTask::V1(t.clone());
    let (resent, ()) = tokio::join!(client.execute_with_attempts(&waiting), async {
        tokio::time::sleep(HOLD).await;
        release.notify_one();
    });
    let elapsed_ms = started.elapsed().as_millis() as u64;
    let (_, attempts) = resent.unwrap();
    assert_eq!(attempts.len(), 2, "a transport failure, then the resend");
    assert!(occupying.await.unwrap().unwrap().outcome.is_ok());
    // Control: a call that starts at the (now idle) slow endpoint sends the deadline unchanged.
    let (_, direct) = client
        .execute_with_attempts(&axon_scan_task::ScanTask::V1(t))
        .await
        .unwrap();
    assert_eq!(direct.len(), 1);

    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        seen.len(),
        3,
        "occupying call, resend, direct call: {seen:?}"
    );
    assert_eq!((seen[0], seen[2]), (DEADLINE_MS, DEADLINE_MS), "{seen:?}");
    // The resend cannot be sent before the slot frees at `HOLD`, so the failed request, its
    // backoff and the queue wait together take at least 600 ms, of which only the 50 ms slack
    // is free: at most 9,450 ms are left. The failed request and the 100 ms backoff alone would
    // leave about 9,900 ms, so this bound holds only if the queue wait was deducted.
    let resend = seen[1];
    assert!(resend <= 9_600, "the queue wait was not deducted: {seen:?}");
    assert!(
        resend + 1 >= DEADLINE_MS.saturating_sub(elapsed_ms),
        "deducted more than the call's {elapsed_ms} ms: {seen:?}"
    );
    server.abort();
}
