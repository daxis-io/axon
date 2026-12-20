use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use axon_dist_harness::{read_export, run_export, Executor, ExportOptions};
use axon_leaf_client::{LeafClient, SendBudget};
use axon_native_executor::{app, Config, OutputConfig};
use axon_object_commit::checksum::sha256_hex;
use axon_object_commit::clock::{Clock, SystemClock};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{
    CommitStore, ETag, MemoryCommitStore, PutIfAbsent, PutIfMatch, SplitStore,
};
use axon_scan_coordinator::{ExportSpec, ScanRequest};
use axon_scan_leaf::{export::decode_part, ObjectStoreRangeReader};
use axon_scan_task::v3::{
    OutputRootV3, PartitionSchemeV3, PartitioningSpecV3, PARTITIONING_VERSION_V3,
};
use axon_scan_task::TaskLimitsV2;
use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode};
use axum::response::Response;
use axum::Router;
use bytes::Bytes;
use delta_kernel::{engine::arrow_data::ArrowEngineData, Snapshot};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use object_store::{
    aws::AmazonS3Builder, path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
};

use super::Transport;

#[derive(Default)]
struct Requests {
    creates: usize,
    updates: usize,
    gets: usize,
    lists: usize,
    count: u64,
    put_bytes: u64,
}

struct S3 {
    authority: String,
    exchange: Arc<MemoryCommitStore>,
    control: Arc<MemoryCommitStore>,
    requests: Mutex<Requests>,
}

fn status(code: StatusCode) -> Response {
    Response::builder()
        .status(code)
        .body(Body::empty())
        .unwrap()
}

// This peer implements only the path-style operations exercised by the commit/readback protocol.
async fn s3_request(State(s3): State<Arc<S3>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let path = parts.uri.path().trim_start_matches('/');
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    let store = match bucket {
        "exchange" => &s3.exchange,
        "control" => &s3.control,
        _ => panic!("unexpected bucket: {bucket}"),
    };
    let headers = &parts.headers;
    assert_eq!(headers["host"], s3.authority.as_str());
    assert!(headers.contains_key("x-amz-content-sha256"));
    let signed: Vec<_> = headers["authorization"]
        .to_str()
        .unwrap()
        .split_once("SignedHeaders=")
        .unwrap()
        .1
        .split_once(',')
        .unwrap()
        .0
        .split(';')
        .collect();
    assert!(signed.contains(&"host"));
    s3.requests.lock().unwrap().count += 1;
    match parts.method {
        Method::PUT => {
            let bytes = to_bytes(body, 8 << 20).await.unwrap();
            assert!(!headers.contains_key("transfer-encoding"));
            assert_eq!(
                headers["content-length"]
                    .to_str()
                    .unwrap()
                    .parse::<usize>()
                    .unwrap(),
                bytes.len()
            );
            s3.requests.lock().unwrap().put_bytes += bytes.len() as u64;
            let etag = if let Some(previous) = headers.get("if-match") {
                assert!(signed.contains(&"if-match"));
                assert!(!headers.contains_key("if-none-match"));
                s3.requests.lock().unwrap().updates += 1;
                match store
                    .put_if_match(key, bytes, &ETag(previous.to_str().unwrap().to_owned()))
                    .await
                    .unwrap()
                {
                    PutIfMatch::Updated(etag) => etag,
                    PutIfMatch::PreconditionFailed => {
                        return status(StatusCode::PRECONDITION_FAILED)
                    }
                }
            } else {
                assert!(signed.contains(&"if-none-match"));
                assert_eq!(headers["if-none-match"], "*");
                s3.requests.lock().unwrap().creates += 1;
                match store.put_if_absent(key, bytes).await.unwrap() {
                    PutIfAbsent::Created => store.get(key, u64::MAX).await.unwrap().unwrap().etag,
                    PutIfAbsent::AlreadyExists(_) => {
                        return status(StatusCode::PRECONDITION_FAILED)
                    }
                }
            };
            Response::builder()
                .header("etag", etag.0)
                .body(Body::empty())
                .unwrap()
        }
        Method::GET if key.is_empty() => {
            let query: std::collections::BTreeMap<_, _> =
                url::form_urlencoded::parse(parts.uri.query().unwrap().as_bytes()).collect();
            assert_eq!(query["list-type"], "2");
            s3.requests.lock().unwrap().lists += 1;
            let prefix = &query["prefix"];
            let mut contents = String::new();
            for entry in store.list(prefix).await.unwrap() {
                let object = store.get(&entry.key, u64::MAX).await.unwrap().unwrap();
                contents.push_str(&format!("<Contents><Key>{}</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>", entry.key, object.etag.0, entry.size));
            }
            Response::new(Body::from(format!(
                "<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
            )))
        }
        Method::GET | Method::HEAD => {
            s3.requests.lock().unwrap().gets += 1;
            let Some(object) = store.get(key, u64::MAX).await.unwrap() else {
                return status(StatusCode::NOT_FOUND);
            };
            Response::builder()
                .header("etag", object.etag.0)
                .header("last-modified", "Thu, 01 Jan 2026 00:00:00 GMT")
                .header("content-length", object.bytes.len())
                .body(if parts.method == Method::HEAD {
                    Body::empty()
                } else {
                    Body::from(object.bytes)
                })
                .unwrap()
        }
        method => panic!("unexpected {method} {path}"),
    }
}

fn rows(batch: &RecordBatch) -> Vec<(String, i64, u64)> {
    let field = |name| batch.column_by_name(name).unwrap().as_any();
    let letters = field("letter").downcast_ref::<StringArray>().unwrap();
    let numbers = field("number").downcast_ref::<Int64Array>().unwrap();
    let floats = field("a_float").downcast_ref::<Float64Array>().unwrap();
    (0..batch.num_rows())
        .map(|i| {
            (
                letters.value(i).into(),
                numbers.value(i),
                floats.value(i).to_bits(),
            )
        })
        .collect()
}

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = peer.local_addr().unwrap().to_string();
    (
        addr,
        tokio::spawn(async move { axum::serve(peer, router).await.unwrap() }),
    )
}

#[tokio::test]
async fn budgeted_s3_and_leaf_export_match_the_typed_snapshot_and_seal_digest() {
    let clock = Arc::new(SystemClock);
    let exchange = Arc::new(MemoryCommitStore::new(clock.clone()));
    let control = Arc::new(MemoryCommitStore::new(clock));
    let fake = async {
        let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let authority = peer.local_addr().unwrap().to_string();
        let s3 = Arc::new(S3 {
            authority,
            exchange: exchange.clone(),
            control: control.clone(),
            requests: Mutex::default(),
        });
        let router = Router::new().fallback(s3_request).with_state(s3.clone());
        (
            s3,
            tokio::spawn(async move { axum::serve(peer, router).await.unwrap() }),
        )
    };
    let (peer, s3_server) = fake.await;
    let origin = format!("http://{}", peer.authority);
    let limit = (256, 8 << 20);
    let budget = Arc::new(SendBudget::new(limit.0, limit.1));
    let transport = Transport {
        budget: budget.clone(),
        origin: origin.clone(),
        client: reqwest::Client::builder()
            .no_proxy()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap(),
    };
    let bucket = |name| {
        AmazonS3Builder::new()
            .with_bucket_name(name)
            .with_region("auto")
            .with_access_key_id("offline-test")
            .with_secret_access_key("offline-test")
            .with_endpoint(&origin)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_http_connector(transport.clone())
            .build()
            .unwrap()
    };
    let control_s3 = Arc::new(bucket("control"));
    let key = Path::from("bench/_ops/streamed");
    let chunks = [
        Bytes::from_static(b"streamed-"),
        Bytes::from_static(b"payload"),
    ];
    let payload: PutPayload = chunks.into_iter().collect();
    control_s3
        .put_opts(&key, payload, PutOptions::from(PutMode::Create))
        .await
        .unwrap();
    assert_eq!(
        control_s3.get(&key).await.unwrap().bytes().await.unwrap(),
        "streamed-payload"
    );
    let output = Arc::new(SplitStore::new(
        ObjectStoreCommitStore::new(Arc::new(bucket("exchange"))),
        ObjectStoreCommitStore::new(control_s3),
    ));
    let root = OutputRootV3::parse("s3://exchange/bench/").unwrap();
    let id = "w2-s3";
    let run_root = crate::run::execution_root(&root, id).unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scan-coordinator/tests/data/basic_partitioned")
        .canonicalize()
        .unwrap();
    let uri = url::Url::from_directory_path(fixture).unwrap();
    let table_store = store_from_url(&uri).unwrap();

    let mut leaf = Config::new(
        "local-leaf-test".into(),
        ObjectStoreRangeReader::local(),
        uri.to_string(),
    );
    leaf.output = Some(OutputConfig {
        root: root.clone(),
        // Like the binding-backed Leaf, this stand-in writes straight to the backing store.
        store: Arc::new(SplitStore::new(exchange, control)),
    });
    let (leaf_addr, leaf_server) = serve(app(Arc::new(leaf))).await;
    let leaf_pool = LeafClient::private_export(
        format!("http://{leaf_addr}"),
        "local-leaf-test".into(),
        1,
        budget.clone(),
    )
    .unwrap();
    let request = ScanRequest {
        query_id: id.into(),
        snapshot_version: Some(0),
        projection: ["letter", "number", "a_float"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        predicate: None,
        aggregate: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1,
            max_output_bytes: 1,
            deadline_ms: 60_000,
            max_distinct_values: 1,
        },
        output_partitions: None,
        target_task_bytes: 1,
    };
    let partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Single,
    };
    axon_object_commit::mark_running(
        output.as_ref(),
        &root,
        &axon_object_commit::RunningMarkerV1 {
            version: 1,
            execution_id: id.into(),
            execution_root: run_root.url(),
            owner: "0123456789abcdef0123456789abcdef".into(),
            at_ms: 1,
        },
    )
    .await
    .unwrap();
    assert_eq!(output.list("bench/_ops/running/").await.unwrap().len(), 1);

    let deadline_at_ms = SystemClock.now_ms() + 30_000;
    let (sealed, summary) = run_export(
        uri.as_str(),
        request,
        ExportSpec::new(run_root.url(), partitioning),
        ExportOptions {
            executor: Executor::Http {
                leaf_pool: Arc::new(leaf_pool),
                native_pool: None,
            },
            deadline_at_ms: Some(deadline_at_ms),
            max_retries: 0,
            ..ExportOptions::default()
        },
        table_store.clone(),
        output.clone(),
        root.clone(),
    )
    .await
    .unwrap();
    let execution = run_root.execution_record(id).unwrap().object_key;
    let stored = output.get(&execution, 64 << 10).await.unwrap().unwrap();
    let record: axon_scan_task::v3::ExecutionRecordV3 =
        serde_json::from_slice(&stored.bytes).unwrap();
    assert_eq!(record.deadline_at_ms, deadline_at_ms);
    assert_eq!(summary.placement.native, 0);
    assert_eq!(summary.invocations, 3);
    let mut actual = Vec::new();
    let totals = read_export(output.as_ref(), &sealed, &root, |part| {
        assert_eq!(sha256_hex(&part.bytes), part.entry.checksum.value);
        let (_, batches) = decode_part(part.bytes, None).unwrap();
        for batch in batches {
            assert_eq!(
                batch
                    .schema()
                    .field_with_name("letter")
                    .unwrap()
                    .data_type(),
                &DataType::Utf8
            );
            assert_eq!(
                batch
                    .schema()
                    .field_with_name("number")
                    .unwrap()
                    .data_type(),
                &DataType::Int64
            );
            assert_eq!(
                batch
                    .schema()
                    .field_with_name("a_float")
                    .unwrap()
                    .data_type(),
                &DataType::Float64
            );
            actual.extend(rows(&batch));
        }
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(totals.rows, 3);
    let seal = output
        .get(&sealed.seal.key, sealed.seal.bytes)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sha256_hex(&seal.bytes), sealed.seal.checksum.value);
    let engine = Arc::new(DefaultEngineBuilder::new(table_store).build());
    let snapshot = Snapshot::builder_for(uri.as_str())
        .at_version(0)
        .build(engine.as_ref())
        .unwrap();
    let mut expected = Vec::new();
    for data in snapshot
        .scan_builder()
        .build()
        .unwrap()
        .execute(engine)
        .unwrap()
    {
        let batch =
            RecordBatch::from(*ArrowEngineData::try_from_engine_data(data.unwrap()).unwrap());
        expected.extend(rows(&batch));
    }
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    let digest = |records: &[(String, i64, u64)]| sha256_hex(&serde_json::to_vec(records).unwrap());
    assert_eq!(digest(&actual), digest(&expected));

    let seen = peer.requests.lock().unwrap();
    assert!(seen.creates > 1 && seen.updates > 0 && seen.gets > 0 && seen.lists > 0);
    let charged = limit.0 - budget.remaining().0;
    assert_eq!(
        charged,
        seen.count + summary.invocations,
        "only coordinator S3 and Leaf HTTP calls consume this allowance"
    );
    assert!(limit.1 - budget.remaining().1 >= seen.put_bytes + 1024 * charged);
    leaf_server.abort();
    s3_server.abort();
}
