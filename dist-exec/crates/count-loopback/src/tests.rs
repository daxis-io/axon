use super::*;
use axon_object_commit::count_store::{
    CallError, CountReply, CountRequest, CountStoreClient, CountStoreTransport, LoopbackEndpoint,
};
use std::{
    future::{Future, IntoFuture},
    pin::Pin,
};

struct Probe(ScopeBinding);

impl CountStoreTransport for Probe {
    fn binding(&self) -> &ScopeBinding {
        &self.0
    }

    fn call<'a>(
        &'a self,
        _: &'a CountRequest,
    ) -> Pin<Box<dyn Future<Output = Result<CountReply, CallError>> + Send + 'a>> {
        panic!("the binding probe must never perform a store operation")
    }
}

#[tokio::test]
async fn listener_refuses_a_non_loopback_socket() {
    let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
    assert_eq!(
        serve_binding(listener, CountRole::Executor)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[tokio::test]
async fn native_relay_rejects_invalid_oversized_or_redirected_replies() {
    for (status, reply) in [
        (
            StatusCode::OK,
            br#"{"status":"bound","role":"coordinator","root":"root/","execution_id":"test"}"#
                .to_vec(),
        ),
        (
            StatusCode::OK,
            br#"{"status":"bound","role":"executor","root":"../","execution_id":"test"}"#.to_vec(),
        ),
        (StatusCode::OK, vec![b'x'; REPLY_LIMIT + 1]),
        (StatusCode::TEMPORARY_REDIRECT, Vec::new()),
    ] {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let endpoint = Router::new().fallback(move |req: Request| async move {
            // A followed redirect would return a valid binding and fail the test.
            if req.uri().path() == "/redirect" {
                return r#"{"status":"bound","role":"executor","root":"root/","execution_id":"test"}"#.into_response();
            }
            assert_eq!(req.uri().path(), FORWARD_PATH);
            assert_eq!(to_bytes(req.into_body(), BINDING_REQUEST.len()).await.unwrap(), BINDING_REQUEST);
            (status, [(header::LOCATION, "/redirect")], reply).into_response()
        });
        let task = tokio::spawn(axum::serve(upstream, endpoint).into_future());
        let relay = BindingRelay {
            authority: "127.0.0.1:49152".into(),
            target: format!("http://{addr}{FORWARD_PATH}"),
            role: CountRole::Executor,
            client: direct_client().build().unwrap(),
            slot: Semaphore::new(1),
        };
        let req = axum::http::Request::post(FORWARD_PATH)
            .header(header::HOST, &relay.authority)
            .body(axum::body::Body::from(BINDING_REQUEST))
            .unwrap();
        let response = binding(State(Arc::new(relay)), req).await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        task.abort();
    }
}

#[tokio::test]
#[ignore = "driven by the pinned Workerd handshake test"]
async fn serve_with_local_binding_intercepts() {
    let intercept: SocketAddr = std::env::var("AXON_COUNT_TEST_INTERCEPT")
        .unwrap()
        .parse()
        .unwrap();
    assert!(intercept.ip().is_loopback());
    let client = direct_client().build().unwrap();
    for (role, opposite, root, execution) in [
        (
            CountRole::Coordinator,
            CountRole::Executor,
            "coordinator/",
            "query-c",
        ),
        (
            CountRole::Executor,
            CountRole::Coordinator,
            "executor/",
            "query-e",
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let egress = direct_client()
            .resolve(host(role), intercept)
            .build()
            .unwrap();
        tokio::spawn(axum::serve(listener, router(addr, role, egress)).into_future());
        let endpoint = LoopbackEndpoint::parse(&format!("http://{addr}{FORWARD_PATH}")).unwrap();
        let wire = timeout(DEADLINE, read_reply(client.post(endpoint.url())))
            .await
            .unwrap()
            .unwrap();
        let actual = ScopeBinding::from_wire(&wire).unwrap();
        let expected = ScopeBinding::new(role, root, execution).unwrap();
        assert!(CountStoreClient::new_expecting(Probe(actual.clone()), &expected).is_ok());
        for wrong in [
            ScopeBinding::new(opposite, root, execution).unwrap(),
            ScopeBinding::new(role, "other/", execution).unwrap(),
            ScopeBinding::new(role, root, "other-execution").unwrap(),
        ] {
            assert!(CountStoreClient::new_expecting(Probe(actual.clone()), &wrong).is_err());
        }
        println!("BINDING_TEST_LISTEN={} {addr}", host(role));
    }
    std::future::pending::<()>().await;
}

fn spawn_relay(
    listener: TcpListener,
    role: CountRole,
    target_host: &str,
    resolve_to: SocketAddr,
) -> SocketAddr {
    let addr = listener.local_addr().unwrap();
    let client = direct_client()
        .resolve(target_host, resolve_to)
        .build()
        .unwrap();
    let relay = BindingRelay {
        authority: addr.to_string(),
        target: format!("http://{target_host}{FORWARD_PATH}"),
        role,
        client,
        slot: Semaphore::new(1),
    };
    let app = Router::new().fallback(binding).with_state(Arc::new(relay));
    tokio::spawn(axum::serve(listener, app).into_future());
    addr
}

/// Paired mode: the relay is wired to the actual scoped Store Worker through the pinned Workerd
/// fixture (count-store-pair.test.mjs). Accepts and cross-role refusals of
/// `CountStoreClient::new_expecting` are asserted here; the wiring negatives are relays the
/// Node side drives and checks against the exact upstream status.
#[tokio::test]
#[ignore = "driven by the paired Store Workerd test"]
async fn serve_with_paired_store_intercepts() {
    const MISMATCH: &str =
        "count-store config refused: the transport is bound to a different role, root or execution";
    let intercept: SocketAddr = std::env::var("AXON_COUNT_TEST_INTERCEPT")
        .unwrap()
        .parse()
        .unwrap();
    let variants: std::collections::BTreeMap<String, SocketAddr> =
        std::env::var("AXON_COUNT_TEST_VARIANTS")
            .unwrap()
            .split(',')
            .map(|item| {
                let (name, addr) = item.split_once('=').unwrap();
                (name.to_string(), addr.parse().unwrap())
            })
            .collect();
    assert!(intercept.ip().is_loopback() && variants.values().all(|a| a.ip().is_loopback()));
    let client = direct_client().build().unwrap();
    let (mut accepted, mut refused, mut relays) = (0, 0, 0);
    for (role, opposite, root, execution) in [
        (
            CountRole::Coordinator,
            CountRole::Executor,
            "coordinator/",
            "query-c",
        ),
        (
            CountRole::Executor,
            CountRole::Coordinator,
            "executor/",
            "query-e",
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = spawn_relay(listener, role, host(role), intercept);
        relays += 1;
        let endpoint = LoopbackEndpoint::parse(&format!("http://{addr}{FORWARD_PATH}")).unwrap();
        let wire = timeout(DEADLINE, read_reply(client.post(endpoint.url())))
            .await
            .unwrap()
            .unwrap();
        let actual = ScopeBinding::from_wire(&wire).unwrap();
        let expected = ScopeBinding::new(role, root, execution).unwrap();
        assert!(CountStoreClient::new_expecting(Probe(actual.clone()), &expected).is_ok());
        accepted += 1;
        for wrong in [
            ScopeBinding::new(opposite, root, execution).unwrap(),
            ScopeBinding::new(role, "other/", execution).unwrap(),
            ScopeBinding::new(role, root, "other-execution").unwrap(),
        ] {
            let error = CountStoreClient::new_expecting(Probe(actual.clone()), &wrong)
                .err()
                .expect("a mismatched pin must be refused");
            assert_eq!(error.to_string(), MISMATCH);
            refused += 1;
        }
        println!("PAIR_LISTEN {} {addr}", host(role));
    }
    let executor = CountRole::Executor;
    let coordinator = CountRole::Coordinator;
    // (case, relay role, host the relay targets, socket it resolves to)
    let cases = [
        (
            "wrong-binding",
            executor,
            host(executor),
            variants["wrong-binding"],
        ),
        (
            "missing-binding",
            executor,
            host(executor),
            variants["missing-binding"],
        ),
        ("unpinned", executor, host(executor), variants["unpinned"]),
        ("no-owner", executor, host(executor), variants["no-owner"]),
        (
            "cross-executor-to-coordinator-host",
            executor,
            host(coordinator),
            intercept,
        ),
        (
            "cross-coordinator-to-executor-host",
            coordinator,
            host(executor),
            intercept,
        ),
        (
            "foreign-host",
            executor,
            "axon-count-store-foreign.invalid",
            intercept,
        ),
    ];
    for (case, role, target_host, resolve_to) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = spawn_relay(listener, role, target_host, resolve_to);
        relays += 1;
        println!("PAIR_LISTEN {case} {addr}");
    }
    println!("PAIR_RESULT accepted={accepted} refused={refused} relays={relays}");
    // Stay up until the driver sends `PAIR_SHUTDOWN <32 lowercase hex>\n` on stdin, then echo that
    // challenge. EOF, an over-long line or any other request panics: the test fails and prints nothing.
    let challenge = tokio::task::spawn_blocking(|| {
        use std::io::{BufRead, Read};
        let mut line = String::new();
        std::io::stdin()
            .lock()
            .take(64)
            .read_line(&mut line)
            .unwrap();
        let challenge = line
            .strip_suffix('\n')
            .and_then(|rest| rest.strip_prefix("PAIR_SHUTDOWN "))
            .filter(|c| c.len() == 32 && c.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
            .unwrap_or_else(|| panic!("invalid shutdown request"))
            .to_string();
        challenge
    })
    .await
    .unwrap();
    println!("PAIR_DONE {challenge}");
}
