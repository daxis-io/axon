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

// ETags are derived from content, as S3 does for a simple PUT: the same bytes written again
// make an old ETag valid again.
#[derive(Default)]
struct S3 {
    bytes: Option<Bytes>,
    puts: Vec<StatusCode>,
    heads: usize,
    gets: usize,
    lose_reply: bool,
    fault: Option<(StatusCode, StatusCode)>,
    /// This many PUTs stay in flight: unapplied and unanswered until `land_held`.
    hold: usize,
    held: std::collections::VecDeque<(HeaderMap, Bytes)>,
    /// R2's documented limit: a second write to the key within a second is a 429.
    one_write_per_second: bool,
    last_write: Option<Instant>,
    /// Every PUT is an unapplied 503 until then.
    down_until: Option<Instant>,
}

impl S3 {
    fn tag(&self) -> String {
        use std::hash::{DefaultHasher, Hasher};
        let mut hash = DefaultHasher::new();
        hash.write(self.bytes.as_deref().unwrap_or_default());
        format!("\"{:016x}\"", hash.finish())
    }

    fn respond(
        &mut self,
        method: Method,
        headers: HeaderMap,
        body: Bytes,
    ) -> axum::response::Response {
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
                        ("etag", self.tag()),
                        ("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT".into()),
                    ],
                    bytes,
                )
                    .into_response();
            }
            Method::PUT => {}
            _ => panic!("unexpected {method}"),
        }
        let now = Instant::now();
        let recent = |at: Instant| now.duration_since(at) < Duration::from_secs(1);
        let status = match self.fault {
            _ if self.down_until.is_some_and(|until| now < until) => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            _ if self.one_write_per_second && self.last_write.is_some_and(recent) => {
                StatusCode::TOO_MANY_REQUESTS
            }
            Some((first, _)) if self.puts.is_empty() => first,
            Some((_, second)) => second,
            None => StatusCode::OK,
        };
        // An armed 500 is applied and its acknowledgement lost. Everything else is refused.
        let status = match status {
            StatusCode::OK | StatusCode::INTERNAL_SERVER_ERROR
                if !self.apply(&headers, body.clone()) =>
            {
                StatusCode::PRECONDITION_FAILED
            }
            status => status,
        };
        self.puts.push(status);
        (status, [("etag", self.tag())]).into_response()
    }

    fn apply(&mut self, headers: &HeaderMap, body: Bytes) -> bool {
        let matches = if self.bytes.is_some() {
            headers
                .get("if-match")
                .is_some_and(|tag| *tag == self.tag())
        } else {
            headers.get("if-none-match").is_some_and(|tag| tag == "*")
        };
        if matches {
            self.bytes = Some(body);
            self.last_write = Some(Instant::now());
        }
        matches
    }

    /// The oldest PUT still in flight reaches the store now. True if its condition held.
    fn land_held(&mut self) -> bool {
        let (headers, body) = self.held.pop_front().expect("a held PUT");
        self.apply(&headers, body)
    }

    fn arm(&mut self, first: StatusCode, second: StatusCode) {
        self.puts.clear();
        self.fault = Some((first, second));
    }
}

async fn serve() -> (String, Arc<Mutex<S3>>) {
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
                    let put = method == Method::PUT;
                    if put && state.hold > 0 {
                        state.hold -= 1;
                        state.held.push_back((headers, body));
                        None
                    } else {
                        let lose = put && std::mem::take(&mut state.lose_reply);
                        let reply = state.respond(method, headers, body);
                        (!lose).then_some(reply)
                    }
                };
                match reply {
                    Some(reply) => reply,
                    None => std::future::pending().await,
                }
            }
        }
    });
    tokio::spawn(async { axum::serve(peer, router).await.unwrap() });
    (endpoint, state)
}

async fn fixture(split: bool) -> (Ledger, Arc<Mutex<S3>>) {
    let (endpoint, state) = serve().await;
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
    let mut mine = ledger
        .reserve("mine", &EstimateV1::default(), 10)
        .await
        .unwrap();
    state
        .lock()
        .unwrap()
        .arm(StatusCode::INTERNAL_SERVER_ERROR, StatusCode::FORBIDDEN);
    let result = ledger
        .consume_start(
            &mut mine,
            900,
            Instant::now() + Duration::from_secs(3),
            &ManualClock::new(11),
        )
        .await;
    let refund = ledger.refund(&mine).await.unwrap();
    let stored = ledger.state(12).await.unwrap();
    assert!(stored.open.is_empty());
    assert_eq!(stored.executions, 1);
    assert!(
        matches!(result, Err(StartError::Ambiguous(_))),
        "{result:?}, refund {refund:?}"
    );
    assert_eq!(refund, Refund::Unresolved);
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
    let result = ledger.refund(&mine).await.unwrap();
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
    let mut mine = ledger
        .reserve("mine", &EstimateV1::default(), 10)
        .await
        .unwrap();
    state
        .lock()
        .unwrap()
        .arm(StatusCode::SERVICE_UNAVAILABLE, StatusCode::OK);
    let result = ledger
        .consume_start(
            &mut mine,
            900,
            Instant::now() + Duration::from_secs(3),
            &ManualClock::new(11),
        )
        .await;
    assert!(
        matches!(result, Err(StartError::Ambiguous(_))),
        "{result:?}"
    );
    // Released, but the uncertain start PUT forbids a retry.
    assert_eq!(ledger.refund(&mine).await.unwrap(), Refund::Unresolved);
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
    assert_eq!(ledger.refund(&mine).await.unwrap(), Refund::NotOpen);
    assert_eq!(ledger.state(13).await.unwrap().executions, 0);
    assert_eq!(
        state.lock().unwrap().puts,
        [StatusCode::INTERNAL_SERVER_ERROR]
    );
}

/// A window long enough for a retried write. The default fixture's lasts one second.
async fn long_fixture() -> (Ledger, Arc<Mutex<S3>>) {
    let (mut ledger, state) = fixture(false).await;
    ledger.caps.window_ms = 1_000_000;
    (ledger, state)
}

async fn reserve(ledger: &Ledger, id: &str) -> Reservation {
    ledger
        .reserve(id, &EstimateV1::default(), 10)
        .await
        .unwrap()
}

async fn start(ledger: &Ledger, mine: &mut Reservation, within_ms: u64) -> Result<(), StartError> {
    ledger
        .consume_start(
            mine,
            500_000,
            Instant::now() + Duration::from_millis(within_ms),
            &ManualClock::new(11),
        )
        .await
}

/// The server keeps a retryable refusal only for these two refund results.
async fn refund_allows_retry(ledger: &Ledger, mine: &Reservation) -> bool {
    matches!(
        ledger.refund(mine).await,
        Ok(Refund::Released | Refund::WindowExpired)
    )
}

#[tokio::test]
async fn a_late_reserve_put_can_restore_a_released_charge_so_no_retry_is_allowed() {
    let (ledger, state) = long_fixture().await;
    reserve(&ledger, "other").await;
    state.lock().unwrap().hold = 1;
    let mine = reserve(&ledger, "mine").await;
    let retry = refund_allows_retry(&ledger, &mine).await;
    assert_eq!(ledger.state(12).await.unwrap().executions, 1, "released");
    assert!(state.lock().unwrap().land_held(), "the old ETag is valid");
    let stored = ledger.state(13).await.unwrap();
    assert_eq!(stored.executions, 2, "the charge is back");
    assert!(stored.open.contains_key("mine"));
    assert!(!retry);
}

#[tokio::test]
async fn a_late_start_put_can_consume_a_restored_charge_so_no_retry_is_allowed() {
    let (ledger, state) = long_fixture().await;
    reserve(&ledger, "other").await;
    state.lock().unwrap().hold = 1;
    let mut mine = reserve(&ledger, "mine").await;
    state.lock().unwrap().hold = 1;
    let started = start(&ledger, &mut mine, 300).await;
    assert!(
        matches!(started, Err(StartError::Ambiguous(_))),
        "{started:?}"
    );
    let retry = refund_allows_retry(&ledger, &mine).await;
    assert_eq!(ledger.state(12).await.unwrap().executions, 1, "released");
    assert!(state.lock().unwrap().land_held(), "late reserve");
    assert!(state.lock().unwrap().land_held(), "late start");
    let stored = ledger.state(13).await.unwrap();
    assert_eq!(stored.executions, 2);
    assert!(!stored.open.contains_key("mine"), "charged for good");
    assert!(!retry);
}

#[tokio::test]
async fn an_uncertain_start_is_not_retryable_after_its_refund() {
    let (ledger, state) = long_fixture().await;
    let mut mine = reserve(&ledger, "mine").await;
    state.lock().unwrap().hold = 1;
    assert!(start(&ledger, &mut mine, 300).await.is_err());
    assert!(!refund_allows_retry(&ledger, &mine).await);
    assert_eq!(ledger.state(13).await.unwrap().executions, 0);
}

#[tokio::test]
async fn a_cap_refusal_after_an_uncertain_reserve_is_not_retryable() {
    let (ledger, state) = long_fixture().await;
    for id in ["a", "b", "c", "d"] {
        reserve(&ledger, id).await;
    }
    state.lock().unwrap().hold = 1;
    let estimate = EstimateV1::default();
    // Another coordinator takes the last execution while our PUT is in flight.
    let peer = async {
        while state.lock().unwrap().held.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mut state = state.lock().unwrap();
        let mut stored: LedgerStateV1 =
            serde_json::from_slice(state.bytes.as_ref().unwrap()).unwrap();
        stored.executions += 1;
        stored.open.insert("peer".into(), Default::default());
        state.bytes = Some(serde_json::to_vec(&stored).unwrap().into());
    };
    let (result, ()) = futures::join!(ledger.reserve("mine", &estimate, 10), peer);
    assert!(
        matches!(result, Err(LedgerError::Ambiguous(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn sequential_queries_run_at_one_write_per_second() {
    let (ledger, state) = long_fixture().await;
    state.lock().unwrap().one_write_per_second = true;
    for id in ["a", "b"] {
        let mut mine = reserve(&ledger, id).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let began = Instant::now();
        assert_eq!(start(&ledger, &mut mine, 10_000).await, Ok(()));
        // One refusal, one wait below 1.25 s, plus loopback time.
        assert!(began.elapsed() < Duration::from_millis(1_600));
    }
    let stored = ledger.state(13).await.unwrap();
    assert_eq!((stored.executions, stored.open.len()), (2, 0));
    let log = state.lock().unwrap();
    let ok = log.puts.iter().filter(|s| **s == StatusCode::OK).count();
    assert_eq!((ok, log.puts.len()), (4, 7), "{:?}", log.puts);
}

#[tokio::test]
async fn an_uncertain_start_is_written_again_only_while_still_open() {
    for (first, runs) in [
        (StatusCode::SERVICE_UNAVAILABLE, true),
        (StatusCode::INTERNAL_SERVER_ERROR, false),
    ] {
        let (ledger, state) = long_fixture().await;
        let mut mine = reserve(&ledger, "mine").await;
        state.lock().unwrap().arm(first, StatusCode::OK);
        let result = start(&ledger, &mut mine, 10_000).await;
        // The 500 was applied. Seeing that in a read never starts the driver.
        assert_eq!(result.is_ok(), runs, "{result:?}");
        assert_eq!(state.lock().unwrap().puts.len(), 1 + usize::from(runs));
        assert!(!refund_allows_retry(&ledger, &mine).await);
        let stored = ledger.state(13).await.unwrap();
        assert_eq!((stored.executions, stored.open.len()), (1, 0));
    }
}

#[tokio::test]
async fn a_throttled_start_stops_at_its_cutoff_and_stays_retryable() {
    let (ledger, state) = long_fixture().await;
    let mut mine = reserve(&ledger, "mine").await;
    state
        .lock()
        .unwrap()
        .arm(StatusCode::TOO_MANY_REQUESTS, StatusCode::OK);
    let began = Instant::now();
    let result = start(&ledger, &mut mine, 500).await;
    assert!(began.elapsed() < Duration::from_millis(500));
    assert!(
        matches!(result, Err(StartError::Unavailable(_))),
        "{result:?}"
    );
    assert!(refund_allows_retry(&ledger, &mine).await);
    assert_eq!(ledger.state(13).await.unwrap().executions, 0);
}

#[tokio::test]
async fn a_refund_outlasts_an_outage_without_spending_its_attempts_at_once() {
    let (ledger, state) = long_fixture().await;
    let mine = reserve(&ledger, "mine").await;
    {
        let mut state = state.lock().unwrap();
        state.puts.clear();
        state.down_until = Some(Instant::now() + Duration::from_millis(1_500));
    }
    assert!(refund_allows_retry(&ledger, &mine).await);
    assert_eq!(ledger.state(13).await.unwrap().executions, 0);
    let puts = state.lock().unwrap().puts.len();
    assert!((2..=4).contains(&puts), "{puts} PUTs");
}

#[tokio::test]
async fn a_late_refund_put_cannot_land_after_the_release() {
    let (ledger, state) = long_fixture().await;
    let mine = reserve(&ledger, "mine").await;
    state.lock().unwrap().hold = 1;
    assert!(refund_allows_retry(&ledger, &mine).await);
    reserve(&ledger, "retry").await;
    assert!(!state.lock().unwrap().land_held());
    assert_eq!(ledger.state(13).await.unwrap().executions, 1);
}

#[tokio::test]
async fn a_throttled_reserve_followed_by_a_refusal_stays_retryable() {
    let (ledger, state) = long_fixture().await;
    state
        .lock()
        .unwrap()
        .arm(StatusCode::TOO_MANY_REQUESTS, StatusCode::OK);
    let mine = reserve(&ledger, "mine").await;
    assert_eq!(
        state.lock().unwrap().puts,
        [StatusCode::TOO_MANY_REQUESTS, StatusCode::OK]
    );
    assert!(refund_allows_retry(&ledger, &mine).await);
    assert_eq!(ledger.state(13).await.unwrap().executions, 0);
}

#[tokio::test]
async fn a_throttled_reserve_gives_up_before_the_start_cutoff() {
    let (ledger, state) = long_fixture().await;
    state
        .lock()
        .unwrap()
        .arm(StatusCode::TOO_MANY_REQUESTS, StatusCode::OK);
    let began = Instant::now();
    let by = began + Duration::from_millis(500);
    let result = ledger
        .reserve_by("mine", &EstimateV1::default(), 10, by, by)
        .await;
    assert!(began.elapsed() < Duration::from_millis(500));
    assert!(
        matches!(result, Err(LedgerError::Unavailable(_))),
        "{result:?}"
    );
    assert_eq!(state.lock().unwrap().puts.len(), 1);
}

#[tokio::test]
async fn a_refund_past_the_deadline_makes_one_bounded_attempt() {
    let (ledger, state) = long_fixture().await;
    let mut mine = reserve(&ledger, "mine").await;
    mine.settle_by = Instant::now();
    let began = Instant::now();
    state.lock().unwrap().hold = 1;
    let result = ledger.refund(&mine).await;
    assert!(began.elapsed() < Duration::from_millis(1_200));
    assert!(
        matches!(result, Err(LedgerError::Ambiguous(_))),
        "{result:?}"
    );
    assert_eq!(ledger.refund(&mine).await.unwrap(), Refund::Released);
}

/// Private export has no dedicated ledger client. Its one store already sends each request once.
#[tokio::test]
async fn the_private_export_store_shape_also_retries_a_throttled_start() {
    let (endpoint, state) = serve().await;
    let store = || {
        let s3 = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("control")
            .with_region("auto")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_endpoint(&endpoint)
            .with_allow_http(true)
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .unwrap();
        Arc::new(axon_object_commit::native::ObjectStoreCommitStore::new(
            Arc::new(s3),
        )) as Arc<dyn CommitStore>
    };
    let caps = GlobalCapsV1 {
        window_ms: 1_000_000,
        max_usd: 100.,
        max_scan_bytes: 1000,
        max_executions: 5,
    };
    let ledger = Ledger::new(
        caps,
        Arc::new(axon_object_commit::SplitStore::new(store(), store())),
        &OutputRootV3::parse("s3://exports/bench/").unwrap(),
    );
    state.lock().unwrap().one_write_per_second = true;
    let mut mine = reserve(&ledger, "mine").await;
    assert_eq!(start(&ledger, &mut mine, 10_000).await, Ok(()));
    assert!(!mine.uncertain, "a 429 is a definite refusal");
    assert_eq!(
        state.lock().unwrap().puts,
        [
            StatusCode::OK,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::OK
        ]
    );
}

#[tokio::test]
async fn a_late_refund_sends_one_write_even_after_a_412() {
    // Past the deadline, then just before it.
    for left_ms in [0, 50] {
        let (ledger, state) = long_fixture().await;
        let mut mine = reserve(&ledger, "mine").await;
        state.lock().unwrap().arm(
            StatusCode::PRECONDITION_FAILED,
            StatusCode::PRECONDITION_FAILED,
        );
        let began = Instant::now();
        mine.settle_by = began + Duration::from_millis(left_ms);
        assert!(ledger.refund(&mine).await.is_err());
        assert!(began.elapsed() < Duration::from_millis(1_100));
        assert_eq!(state.lock().unwrap().puts.len(), 1, "{left_ms} ms left");
    }
}

#[tokio::test]
async fn stalled_cleanup_neither_skips_the_refund_nor_passes_the_deadline() {
    let (ledger, _) = long_fixture().await;
    let mut mine = reserve(&ledger, "mine").await;
    let began = Instant::now();
    mine.settle_by = began + Duration::from_millis(1_200);
    let work = ledger.refund_with(&mine, std::future::pending::<()>());
    let (refund, cleaned) = tokio::time::timeout(Duration::from_secs(3), work)
        .await
        .expect("cleanup is bounded by the deadline");
    assert!(began.elapsed() < Duration::from_millis(1_400));
    assert_eq!(refund, Ok(Refund::Released));
    assert_eq!(cleaned, None);
    assert_eq!(ledger.state(13).await.unwrap().executions, 0);
}

#[tokio::test]
async fn a_second_handle_on_an_open_reservation_never_allows_a_retry() {
    let (first, state) = long_fixture().await;
    let second = Ledger::new(
        first.caps.clone(),
        first.store.clone(),
        &OutputRootV3::parse("s3://exports/bench/").unwrap(),
    );
    reserve(&first, "other").await;
    state.lock().unwrap().hold = 1;
    assert!(reserve(&first, "mine").await.uncertain);
    // The second instance finds the entry open and cannot know about the PUT in flight.
    let mine = reserve(&second, "mine").await;
    let retry = refund_allows_retry(&second, &mine).await;
    assert_eq!(second.state(12).await.unwrap().executions, 1, "released");
    assert!(state.lock().unwrap().land_held(), "the old ETag is valid");
    assert_eq!(second.state(13).await.unwrap().executions, 2);
    assert!(!retry);
}

#[tokio::test(start_paused = true)]
async fn expired_cleanup_never_issues_another_mutation() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let store = axon_object_commit::MemoryCommitStore::new(Arc::new(ManualClock::new(1)));
    let caps = GlobalCapsV1 {
        window_ms: 1_000_000,
        max_usd: 100.,
        max_scan_bytes: 1000,
        max_executions: 5,
    };
    let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
    let ledger = Ledger::new(caps, Arc::new(store), &root);
    let (polls, releases) = (AtomicUsize::new(0), AtomicUsize::new(0));
    for (expired, polled) in [(true, 0), (false, 1)] {
        let mut mine = reserve(&ledger, "mine").await;
        let deadline = Instant::now() + Duration::from_secs(5);
        mine.settle_by = if expired { Instant::now() } else { deadline };
        polls.store(0, SeqCst);
        // The DELETE finishes after the deadline, then the slot release would follow.
        let cleanup = async {
            polls.fetch_add(1, SeqCst);
            if !expired {
                sleep_until(deadline + Duration::from_millis(5)).await;
            }
            releases.fetch_add(1, SeqCst);
        };
        let mut work = Box::pin(ledger.refund_with(&mine, cleanup));
        // By the next poll both the deadline and the DELETE are ready.
        let (_, cleaned) = match futures::poll!(work.as_mut()) {
            std::task::Poll::Ready(done) => done,
            std::task::Poll::Pending => {
                tokio::time::advance(Duration::from_secs(6)).await;
                work.await
            }
        };
        assert_eq!(releases.load(SeqCst), 0, "expired at the start: {expired}");
        assert_eq!(polls.load(SeqCst), polled);
        assert_eq!(cleaned, None);
    }
}
