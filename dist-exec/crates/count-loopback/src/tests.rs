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
