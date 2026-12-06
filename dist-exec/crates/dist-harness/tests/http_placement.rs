use arrow_array::{Array, Int64Array, RecordBatch};
use axon_dist_harness::{run_query, Executor, HarnessError, HarnessOptions, Metrics};
use axon_leaf_client::LeafClient;
use axon_native_executor::{app, Config};
use axon_scan_coordinator::ScanRequest;
use axon_scan_leaf::ObjectStoreRangeReader;
use axon_scan_task::{AggFuncV2, AggSpecV2, PartialAggSpecV2, TaskLimitsV2};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, Notify},
    task::JoinHandle,
};

const SECRET: &str = "http-placement-test";

fn uri() -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data/multi-rg-dv")
        .canonicalize()
        .unwrap();
    format!("file://{}/", path.display())
}

struct Server {
    url: String,
    scans: Arc<AtomicUsize>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(router: axum::Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let scans = Arc::new(AtomicUsize::new(0));
        let router = router.layer(axum::middleware::from_fn({
            let scans = scans.clone();
            move |req: axum::extract::Request, next: axum::middleware::Next| {
                let scans = scans.clone();
                async move {
                    if req.uri().path() == "/scan" {
                        scans.fetch_add(1, Ordering::Relaxed);
                    }
                    next.run(req).await
                }
            }
        }));
        let (stop, shutdown) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = shutdown.await;
                })
                .await
                .unwrap();
        });
        Self {
            url,
            scans,
            stop,
            task,
        }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap();
    }

    fn scan_url(&self) -> String {
        format!("{}/scan", self.url)
    }
}

fn router(prefix: &str) -> axum::Router {
    capped_router(prefix, 1 << 30)
}

fn capped_router(prefix: &str, max_buffered_bytes: u64) -> axum::Router {
    let mut config = Config::new(
        SECRET.into(),
        ObjectStoreRangeReader::local(),
        prefix.into(),
    );
    config.set_concurrency(1);
    config.max_buffered_bytes = max_buffered_bytes;
    app(Arc::new(config))
}

fn pool(servers: &[&Server]) -> Arc<LeafClient> {
    Arc::new(
        LeafClient::new(
            servers.iter().map(|s| s.url.clone()).collect(),
            SECRET.into(),
            1,
        )
        .unwrap(),
    )
}

fn options(leaf: &[&Server], native: Option<&Server>) -> HarnessOptions {
    HarnessOptions {
        executor: Executor::Http {
            leaf_pool: pool(leaf),
            native_pool: native.map(|s| pool(&[s])),
        },
        ..Default::default()
    }
}

fn request() -> ScanRequest {
    ScanRequest {
        query_id: "http-placement".into(),
        snapshot_version: Some(1),
        projection: vec!["id".into(), "value".into()],
        predicate: None,
        aggregate: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1_000,
            max_output_bytes: 8 << 20,
            deadline_ms: 10_000,
            max_distinct_values: 1_000,
        },
        output_partitions: None,
        target_task_bytes: 1,
    }
}

fn aggregate(func: AggFuncV2, grouped: bool) -> PartialAggSpecV2 {
    PartialAggSpecV2 {
        group_by: if grouped {
            vec!["value".into()]
        } else {
            vec![]
        },
        aggs: vec![AggSpecV2 {
            func,
            column: Some("id".into()),
            alias: "n".into(),
        }],
    }
}

async fn compare(
    uri: &str,
    request: ScanRequest,
    options: HarnessOptions,
) -> (RecordBatch, Metrics) {
    let (expected, _) = run_query(uri, request.clone(), HarnessOptions::default())
        .await
        .unwrap();
    let (actual, metrics) = run_query(uri, request, options).await.unwrap();
    assert_eq!(actual.schema(), expected.schema());
    let sorted = |batch: &RecordBatch| {
        let mut rows: Vec<_> = (0..batch.num_rows())
            .map(|i| {
                batch
                    .columns()
                    .iter()
                    .map(|col| {
                        (!col.is_null(i)).then(|| {
                            arrow_cast::display::array_value_to_string(col.as_ref(), i).unwrap()
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        rows.sort();
        rows
    };
    assert_eq!(sorted(&actual), sorted(&expected));
    assert_eq!(metrics.rows_after_dv, 105);
    assert_eq!(metrics.tasks, 5);
    (actual, metrics)
}

#[tokio::test]
async fn both_contract_versions_match_in_process_on_split_dv() {
    let uri = uri();
    let first = Server::start(router(&uri)).await;
    let second = Server::start(router(&uri)).await;
    let native = Server::start(router(&uri)).await;
    for (aggregate, partitions, version) in [
        (None, None, 1),
        (Some(aggregate(AggFuncV2::Sum, false)), None, 1),
        (Some(aggregate(AggFuncV2::Sum, true)), Some(8), 2),
        (Some(aggregate(AggFuncV2::CountDistinct, false)), None, 2),
    ] {
        let mut request = request();
        request.aggregate = aggregate;
        request.output_partitions = partitions;
        let (actual, metrics) =
            compare(&uri, request, options(&[&first, &second], Some(&native))).await;
        assert_eq!(metrics.contract_version, version);
        assert_eq!(metrics.placement.leaf, 5);
        assert_eq!(metrics.placement.native, 0);
        assert!(!metrics.endpoints.contains_key(&native.scan_url()));
        for leaf in [&first, &second] {
            let stats = &metrics.endpoints[&leaf.scan_url()];
            assert!(stats.tasks_served > 0);
            assert!(stats.bytes_fetched > 0);
            assert!(!stats.wall.is_zero());
        }
        assert_eq!(
            metrics
                .endpoints
                .values()
                .map(|e| e.bytes_fetched)
                .sum::<u64>(),
            metrics.bytes_fetched
        );
        if partitions.is_some() {
            assert_eq!(metrics.partitions.len(), 8);
            assert!(metrics.exchange.slices > 0);
        } else if actual.num_rows() == 1 {
            let exact = actual
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(exact, if version == 1 { 5755 } else { 105 });
        } else {
            assert_eq!(actual.num_rows(), 105);
        }
    }
    first.stop().await;
    second.stop().await;
    native.stop().await;
}

#[tokio::test]
async fn native_placement_routes_only_to_native_and_requires_a_pool() {
    let uri = uri();
    // A misrouted wide row group must also fail at the leaf server's own cap.
    let first = Server::start(capped_router(&uri, 20_000)).await;
    let second = Server::start(capped_router(&uri, 20_000)).await;
    let native = Server::start(router(&uri)).await;
    let mut request = request();
    request.limits.max_buffered_bytes = 20_000;
    request.aggregate = Some(aggregate(AggFuncV2::CountDistinct, true));
    request.output_partitions = Some(8);
    let (_, metrics) = compare(
        &uri,
        request.clone(),
        options(&[&first, &second], Some(&native)),
    )
    .await;
    assert_eq!(metrics.placement.native, 1);
    assert_eq!(metrics.endpoints[&native.scan_url()].tasks_served, 1);
    assert_eq!(metrics.placement.leaf, 4);
    assert_eq!(
        metrics.endpoints[&first.scan_url()].tasks_served
            + metrics.endpoints[&second.scan_url()].tasks_served,
        4
    );
    assert_eq!(
        first.scans.swap(0, Ordering::Relaxed) + second.scans.swap(0, Ordering::Relaxed),
        4
    );
    assert!(matches!(
        run_query(&uri, request, options(&[&first, &second], None)).await,
        Err(HarnessError::MissingNativePool)
    ));
    assert_eq!(first.scans.load(Ordering::Relaxed), 0);
    assert_eq!(second.scans.load(Ordering::Relaxed), 0);
    first.stop().await;
    second.stop().await;
    native.stop().await;
}

#[tokio::test]
async fn endpoint_shutdown_mid_query_retries_on_the_surviving_leaf() {
    let uri = uri();
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let gate = {
        let (started, resume) = (started.clone(), resume.clone());
        let first_request = Arc::new(std::sync::atomic::AtomicBool::new(true));
        axum::middleware::from_fn(
            move |req: axum::extract::Request, next: axum::middleware::Next| {
                let (started, resume, first_request) =
                    (started.clone(), resume.clone(), first_request.clone());
                async move {
                    if first_request.swap(false, std::sync::atomic::Ordering::Relaxed) {
                        started.notify_one();
                        resume.notified().await;
                    }
                    next.run(req).await
                }
            },
        )
    };
    let first = Server::start(router(&uri)).await;
    let second = Server::start(router(&uri).layer(gate)).await;
    let first_url = first.scan_url();
    let mut options = options(&[&first, &second], None);
    options.max_concurrency = 1;
    let mut request = request();
    request.aggregate = Some(aggregate(AggFuncV2::Sum, false));
    let ((_, metrics), ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(compare(&uri, request, options), async {
            started.notified().await;
            first.stop().await;
            resume.notify_one();
        })
    })
    .await
    .unwrap();
    assert_eq!(metrics.endpoints[&first_url].tasks_served, 1);
    assert_eq!(metrics.endpoints[&second.scan_url()].tasks_served, 4);
    assert!(metrics.endpoints[&second.scan_url()].retries > 0);
    assert_eq!(
        metrics.retries,
        metrics.endpoints.values().map(|e| e.retries).sum::<u64>()
    );
    second.stop().await;
}

#[tokio::test]
async fn retryable_http_leaf_outcome_keeps_exactly_once_partition_reduction() {
    let uri = uri();
    let first = Server::start(router("file:///wrong-table/")).await;
    let second = Server::start(router(&uri)).await;
    let mut options = options(&[&first, &second], None);
    options.max_concurrency = 1;
    let mut request = request();
    request.aggregate = Some(aggregate(AggFuncV2::CountDistinct, false));
    request.output_partitions = Some(8);
    let plan = axon_scan_coordinator::plan_scan(&uri, request.clone())
        .await
        .unwrap();
    let ids: std::collections::BTreeSet<_> = plan
        .tasks
        .iter()
        .map(|t| t.task.task_id().to_owned())
        .collect();
    options.fault_injection.duplicate = ids.clone();
    options.fault_injection.duplicate_late = ids;
    let (_, metrics) = compare(&uri, request, options).await;
    assert_eq!(metrics.retries, metrics.tasks);
    assert_eq!(metrics.endpoints[&first.scan_url()].tasks_served, 0);
    assert_eq!(
        metrics.endpoints[&second.scan_url()].tasks_served,
        metrics.tasks
    );
    assert_eq!(metrics.endpoints[&second.scan_url()].retries, metrics.tasks);
    assert_eq!(metrics.exchange.slices, metrics.tasks);
    first.stop().await;
    second.stop().await;
}

#[tokio::test]
async fn interrupted_http_response_retries_the_same_attempt() {
    use axon_scan_task::ScanTask;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    let uri = uri();
    let surviving = Server::start(router(&uri).layer(axum::middleware::from_fn(
        |req: axum::extract::Request, next: axum::middleware::Next| async move {
            let (parts, body) = req.into_parts();
            let bytes = axum::body::to_bytes(body, 1 << 20).await.unwrap();
            let task = ScanTask::from_json(std::str::from_utf8(&bytes).unwrap()).unwrap();
            assert_eq!(task.attempt(), 0, "transport resend must keep the attempt");
            next.run(axum::http::Request::from_parts(
                parts,
                axum::body::Body::from(bytes),
            ))
            .await
        },
    )))
    .await;

    // Drop one accepted connection per case. In the second case the status and some of the
    // body arrive, but the Content-Length makes the missing bytes a transport error.
    for prefix in [
        b"".as_slice(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 128\r\n\r\n{",
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let failing = format!("http://{}", listener.local_addr().unwrap());
        let crash = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(listener);
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            let mut length = None;
            loop {
                line.clear();
                assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        length = Some(value.trim().parse().unwrap());
                    }
                }
            }
            let mut body = vec![0; length.unwrap()];
            stream.read_exact(&mut body).await.unwrap();
            let task = ScanTask::from_json(std::str::from_utf8(&body).unwrap()).unwrap();
            assert_eq!(task.attempt(), 0);
            stream.get_mut().write_all(prefix).await.unwrap();
            stream.get_mut().shutdown().await.unwrap();
        });

        let leaf_pool = Arc::new(
            LeafClient::new(
                vec![failing.clone(), surviving.url.clone()],
                SECRET.into(),
                1,
            )
            .unwrap(),
        );
        let options = HarnessOptions {
            executor: Executor::Http {
                leaf_pool,
                native_pool: None,
            },
            max_concurrency: 1,
            max_retries: 0,
            ..Default::default()
        };
        let mut request = request();
        request.aggregate = Some(aggregate(AggFuncV2::Sum, false));
        let (_, metrics) = compare(&uri, request, options).await;
        crash.await.unwrap();
        assert_eq!(
            metrics.endpoints[&format!("{failing}/scan")].tasks_served,
            0
        );
        assert_eq!(metrics.endpoints[&surviving.scan_url()].tasks_served, 5);
        assert!(metrics.endpoints[&surviving.scan_url()].retries > 0);
    }
    surviving.stop().await;
}

#[tokio::test]
async fn http_rejects_fail_first_fault_injection_before_dispatch() {
    let uri = uri();
    let leaf = Server::start(router(&uri)).await;
    let mut options = options(&[&leaf], None);
    options.fault_injection.fail_first.insert("task".into());
    assert!(matches!(
        run_query(&uri, request(), options).await,
        Err(HarnessError::HttpFailFirst)
    ));
    assert_eq!(leaf.scans.load(Ordering::Relaxed), 0);
    leaf.stop().await;
}

#[tokio::test]
async fn slow_tasks_queue_outside_the_client_timeout() {
    let uri = uri();
    let leaf = Server::start(router(&uri).layer(axum::middleware::from_fn(
        |req: axum::extract::Request, next: axum::middleware::Next| async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            next.run(req).await
        },
    )))
    .await;
    let mut client = LeafClient::new(vec![leaf.url.clone()], SECRET.into(), 1).unwrap();
    client.timeout_slack = Duration::from_millis(500);
    assert_eq!(client.capacity(), 1);
    let options = HarnessOptions {
        executor: Executor::Http {
            leaf_pool: Arc::new(client),
            native_pool: None,
        },
        max_concurrency: 8,
        ..Default::default()
    };
    let mut request = request();
    request.limits.deadline_ms = 60_000;
    request.aggregate = Some(aggregate(AggFuncV2::Sum, false));
    let (_, metrics) = compare(&uri, request, options).await;
    assert_eq!(metrics.retries, 0);
    assert_eq!(metrics.endpoints[&leaf.scan_url()].tasks_served, 5);
    leaf.stop().await;
}

#[tokio::test]
async fn native_pool_progresses_while_leaf_pool_is_full() {
    use std::sync::atomic::AtomicBool;

    let uri = uri();
    let leaf_started = Arc::new(Notify::new());
    let release_leaf = Arc::new(Notify::new());
    let leaf = Server::start(
        capped_router(&uri, 20_000).layer(axum::middleware::from_fn({
            let (leaf_started, release_leaf) = (leaf_started.clone(), release_leaf.clone());
            let first = Arc::new(AtomicBool::new(true));
            move |req: axum::extract::Request, next: axum::middleware::Next| {
                let (leaf_started, release_leaf, first) =
                    (leaf_started.clone(), release_leaf.clone(), first.clone());
                async move {
                    if first.swap(false, Ordering::Relaxed) {
                        leaf_started.notify_one();
                        release_leaf.notified().await;
                    }
                    next.run(req).await
                }
            }
        })),
    )
    .await;
    let native = Server::start(router(&uri).layer(axum::middleware::from_fn(
        move |req: axum::extract::Request, next: axum::middleware::Next| {
            let (leaf_started, release_leaf) = (leaf_started.clone(), release_leaf.clone());
            async move {
                leaf_started.notified().await;
                let response = next.run(req).await;
                release_leaf.notify_one();
                response
            }
        },
    )))
    .await;

    // The first leaf holds its sole slot until the native scan finishes.
    let mut request = request();
    request.limits.max_buffered_bytes = 20_000;
    request.aggregate = Some(aggregate(AggFuncV2::CountDistinct, true));
    request.output_partitions = Some(8);
    let (_, metrics) = tokio::time::timeout(
        Duration::from_secs(5),
        compare(&uri, request, options(&[&leaf], Some(&native))),
    )
    .await
    .expect("native scan should finish without waiting for the leaf slot");
    assert_eq!(metrics.endpoints[&leaf.scan_url()].tasks_served, 4);
    assert_eq!(metrics.endpoints[&native.scan_url()].tasks_served, 1);
    leaf.stop().await;
    native.stop().await;
}
