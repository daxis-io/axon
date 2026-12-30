// Exercise the real S3 retry stack, including the commit adapter's HEAD after a create conflict.
use super::*;
use axon_object_commit::ManualClock;
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode},
    response::IntoResponse,
    Router,
};
use std::sync::Mutex;

#[derive(Default)]
struct S3 {
    bytes: Option<Bytes>,
    version: usize,
    puts: Vec<StatusCode>,
    heads: usize,
    gets: usize,
    lose_reply: bool,
    fault: Option<(StatusCode, StatusCode)>,
}

impl S3 {
    fn respond(
        &mut self,
        method: Method,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
        let tag = format!("\"{}\"", self.version);
        match method {
            Method::HEAD => {
                self.heads += 1;
                return StatusCode::FORBIDDEN.into_response();
            }
            Method::GET => {
                self.gets += 1;
                let Some(bytes) = self.bytes.clone() else {
                    return StatusCode::NOT_FOUND.into_response();
                };
                return (
                    [
                        ("etag", tag.as_str()),
                        ("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT"),
                    ],
                    bytes,
                )
                    .into_response();
            }
            Method::PUT => {}
            _ => panic!("unexpected {method}"),
        }
        let status = match self.fault {
            Some((first, _)) if self.puts.is_empty() => first,
            Some((_, second)) => second,
            None => StatusCode::OK,
        };
        self.puts.push(status);
        if matches!(status, StatusCode::OK | StatusCode::INTERNAL_SERVER_ERROR) {
            if self.bytes.is_some() {
                assert_eq!(headers["if-match"], tag);
            } else {
                assert_eq!(headers["if-none-match"], "*");
            }
            self.bytes = Some(body);
            self.version += 1;
        }
        (status, [("etag", format!("\"{}\"", self.version))]).into_response()
    }

    fn arm(&mut self, first: StatusCode, second: StatusCode) {
        self.puts.clear();
        self.fault = Some((first, second));
    }
}

async fn fixture(split: bool) -> (Ledger, Arc<Mutex<S3>>) {
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", peer.local_addr().unwrap());
    let state = Arc::new(Mutex::new(S3::default()));
    let router = Router::new().fallback({
        let state = state.clone();
        move |method: Method, headers: HeaderMap, body: Bytes| {
            let state = state.clone();
            async move {
                let reply = {
                    let mut state = state.lock().unwrap();
                    let lose = method == Method::PUT && std::mem::take(&mut state.lose_reply);
                    let reply = state.respond(method, headers, body);
                    (!lose).then_some(reply)
                };
                match reply {
                    Some(reply) => reply,
                    None => std::future::pending().await,
                }
            }
        }
    });
    tokio::spawn(async { axum::serve(peer, router).await.unwrap() });
    let (root, store, reach) = crate::deploy::output_only(&|key| {
        Some(
            match key {
                "OUTPUT_URI_PREFIX" => "s3://exports/bench/",
                "CONTROL_BUCKET" if split => "control",
                "CONTROL_AWS_ENDPOINT" if split => &endpoint,
                "OUTPUT_AWS_ENDPOINT" if split => "http://127.0.0.1:9",
                "OUTPUT_AWS_ENDPOINT" => &endpoint,
                "OUTPUT_AWS_ACCESS_KEY_ID" | "OUTPUT_AWS_SECRET_ACCESS_KEY" => "test",
                "OUTPUT_AWS_REGION" => "auto",
                "OUTPUT_AWS_ALLOW_HTTP" => "true",
                "AWS_TIMEOUT" => "1s",
                _ => return None,
            }
            .to_owned(),
        )
    })
    .unwrap();
    assert!(!reach.is_hosted());
    let caps = GlobalCapsV1 {
        window_ms: 1000,
        max_usd: 100.,
        max_scan_bytes: 1000,
        max_executions: 5,
    };
    (Ledger::new(caps, store, &root), state)
}

async fn applied_reserve(existing: bool, second: StatusCode) {
    let (ledger, state) = fixture(existing).await;
    let estimate = EstimateV1::default();
    if existing {
        ledger.reserve("other", &estimate, 10).await.unwrap();
    }
    state
        .lock()
        .unwrap()
        .arm(StatusCode::INTERNAL_SERVER_ERROR, second);
    let result = ledger.reserve("mine", &estimate, 11).await;
    let stored = ledger.state(12).await.unwrap();
    assert!(stored.open.contains_key("mine"));
    let log = state.lock().unwrap();
    assert!(
        result.is_ok(),
        "{result:?}, PUTs {:?}, HEADs {}",
        log.puts,
        log.heads
    );
    assert_eq!(log.puts, [StatusCode::INTERNAL_SERVER_ERROR]);
    assert_eq!(log.heads, 0);
}

#[tokio::test]
async fn update_500_then_403() {
    applied_reserve(true, StatusCode::FORBIDDEN).await;
}
#[tokio::test]
async fn update_500_then_401() {
    applied_reserve(true, StatusCode::UNAUTHORIZED).await;
}
#[tokio::test]
async fn create_500_then_403() {
    applied_reserve(false, StatusCode::FORBIDDEN).await;
}
#[tokio::test]
async fn create_500_then_412_then_head_403() {
    applied_reserve(false, StatusCode::PRECONDITION_FAILED).await;
}

#[tokio::test]
async fn start_500_then_403_and_refund_after_expiry() {
    let (ledger, state) = fixture(false).await;
    let mine = ledger
        .reserve("mine", &EstimateV1::default(), 10)
        .await
        .unwrap();
    state
        .lock()
        .unwrap()
        .arm(StatusCode::INTERNAL_SERVER_ERROR, StatusCode::FORBIDDEN);
    let result = ledger
        .consume_start(
            &mine,
            900,
            Instant::now() + Duration::from_secs(3),
            &ManualClock::new(11),
        )
        .await;
    let refund = ledger.refund(&mine, 1011).await.unwrap();
    let stored = ledger.state(12).await.unwrap();
    assert!(stored.open.is_empty());
    assert_eq!(stored.executions, 1);
    assert!(
        matches!(result, Err(StartError::Ambiguous(_))),
        "{result:?}, refund {refund:?}"
    );
    assert_eq!(refund, Refund::NotOpen);
    assert_eq!(
        state.lock().unwrap().puts,
        [StatusCode::INTERNAL_SERVER_ERROR]
    );
}

#[tokio::test]
async fn first_403_is_retryable() {
    let (ledger, state) = fixture(false).await;
    state
        .lock()
        .unwrap()
        .arm(StatusCode::FORBIDDEN, StatusCode::FORBIDDEN);
    let result = ledger.reserve("mine", &EstimateV1::default(), 10).await;
    assert!(
        matches!(result, Err(LedgerError::Unavailable(_))),
        "{result:?}"
    );
    let log = state.lock().unwrap();
    assert_eq!(log.puts, [StatusCode::FORBIDDEN]);
    assert!(log.bytes.is_none());
}

#[tokio::test]
async fn refund_uses_stored_window_even_after_local_expiry() {
    let (ledger, _) = fixture(false).await;
    let mine = ledger
        .reserve("mine", &EstimateV1::default(), 10)
        .await
        .unwrap();
    let result = ledger.refund(&mine, 1011).await.unwrap();
    let slower = ledger.state(12).await.unwrap();
    assert_eq!(slower.executions, 0, "{result:?}");
    assert_eq!(result, Refund::Released);
}

#[tokio::test]
async fn timed_out_create_is_read_back_without_a_transport_resend() {
    let (ledger, state) = fixture(false).await;
    state.lock().unwrap().lose_reply = true;
    ledger
        .reserve("mine", &EstimateV1::default(), 10)
        .await
        .unwrap();
    let log = state.lock().unwrap();
    assert_eq!(log.puts, [StatusCode::OK]);
    assert_eq!(log.gets, 2);
}

#[tokio::test]
async fn unapplied_transient_put_retries_only_after_readback() {
    let (ledger, state) = fixture(false).await;
    state
        .lock()
        .unwrap()
        .arm(StatusCode::SERVICE_UNAVAILABLE, StatusCode::OK);
    ledger
        .reserve("mine", &EstimateV1::default(), 10)
        .await
        .unwrap();
    let log = state.lock().unwrap();
    assert_eq!(log.puts, [StatusCode::SERVICE_UNAVAILABLE, StatusCode::OK]);
    assert_eq!(log.gets, 2);
}

#[tokio::test]
async fn direct_create_conflict_does_one_head_and_no_second_put() {
    let (ledger, state) = fixture(false).await;
    state
        .lock()
        .unwrap()
        .arm(StatusCode::PRECONDITION_FAILED, StatusCode::FORBIDDEN);
    let result = ledger.reserve("mine", &EstimateV1::default(), 10).await;
    assert!(matches!(result, Err(LedgerError::Unavailable(_))));
    let log = state.lock().unwrap();
    assert_eq!(log.puts, [StatusCode::PRECONDITION_FAILED]);
    assert_eq!(log.heads, 1);
}

#[tokio::test]
async fn unapplied_start_is_released_after_readback() {
    let (ledger, state) = fixture(true).await;
    let mine = ledger
        .reserve("mine", &EstimateV1::default(), 10)
        .await
        .unwrap();
    state
        .lock()
        .unwrap()
        .arm(StatusCode::SERVICE_UNAVAILABLE, StatusCode::OK);
    let result = ledger
        .consume_start(
            &mine,
            900,
            Instant::now() + Duration::from_secs(3),
            &ManualClock::new(11),
        )
        .await;
    assert!(
        matches!(result, Err(StartError::Ambiguous(_))),
        "{result:?}"
    );
    assert_eq!(ledger.refund(&mine, 12).await.unwrap(), Refund::Released);
    assert_eq!(ledger.state(13).await.unwrap().executions, 0);
    assert_eq!(
        state.lock().unwrap().puts,
        [StatusCode::SERVICE_UNAVAILABLE, StatusCode::OK]
    );
}

#[tokio::test]
async fn lost_refund_ack_does_not_authorize_a_retry() {
    let (ledger, state) = fixture(true).await;
    let mine = ledger
        .reserve("mine", &EstimateV1::default(), 10)
        .await
        .unwrap();
    state
        .lock()
        .unwrap()
        .arm(StatusCode::INTERNAL_SERVER_ERROR, StatusCode::FORBIDDEN);
    assert_eq!(ledger.refund(&mine, 12).await.unwrap(), Refund::NotOpen);
    assert_eq!(ledger.state(13).await.unwrap().executions, 0);
    assert_eq!(
        state.lock().unwrap().puts,
        [StatusCode::INTERNAL_SERVER_ERROR]
    );
}
