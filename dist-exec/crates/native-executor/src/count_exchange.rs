//! The qualification executor uses the same V3 task route with a scoped point Store.
use axon_native_executor::OutputConfig;
use axon_object_commit::checksum::sha256_hex;
use axon_object_commit::count_store::{
    CallError, CountReply, CountRequest, CountRole, CountStoreClient, CountStoreTransport,
    LoopbackEndpoint, ScopeBinding, MAX_REPLY_BYTES,
};
use axon_scan_task::v3::OutputRootV3;
use axum::{
    body::{to_bytes, Body},
    extract::Request,
    http::{Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::{env, error::Error, ffi::OsString, sync::Arc, time::Duration};

tokio::task_local! {
    static TASK_SHA256: String;
}

pub(super) async fn bind_task(request: Request, next: Next) -> Response {
    match (
        request.method(),
        request.uri().path(),
        request.uri().query(),
    ) {
        (&Method::GET, "/healthz", None) => return next.run(request).await,
        (&Method::POST, "/v3/tasks", None) => {}
        _ => return StatusCode::NOT_FOUND.into_response(),
    }
    let (parts, body) = request.into_parts();
    let Ok(Ok(bytes)) = tokio::time::timeout(Duration::from_secs(2), to_bytes(body, 8192)).await
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    TASK_SHA256
        .scope(
            sha256_hex(&bytes),
            next.run(Request::from_parts(parts, Body::from(bytes))),
        )
        .await
}

pub(super) fn configure(
    endpoint: OsString,
    table_prefix: &str,
) -> Result<OutputConfig, Box<dyn Error>> {
    let endpoint = LoopbackEndpoint::parse(endpoint.to_str().ok_or("invalid reducer endpoint")?)?;
    let uri = env::var("OUTPUT_URI_PREFIX")?;
    let root = OutputRootV3::parse(&uri)?;
    let execution = env::var("AXON_COUNT_REDUCER_EXECUTION")?;
    let caller = env::var("AXON_COUNT_REDUCER_CALLER")?;
    if !table_prefix.starts_with("file:///")
        || !uri.starts_with("r2://")
        || root.url() != uri
        || !axon_object_commit::synthetic::digest(&caller)
        || !axon_object_commit::synthetic::digest(&execution)
    {
        return Err("invalid COUNT reducer qualification scope".into());
    }
    let binding = ScopeBinding::new(CountRole::Executor, &root.object_prefix(), &execution)?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(2))
        .build()?;
    Ok(OutputConfig {
        root,
        store: Arc::new(CountStoreClient::new(Transport {
            binding,
            endpoint,
            client,
            caller,
        })),
    })
}

struct Transport {
    binding: ScopeBinding,
    endpoint: LoopbackEndpoint,
    client: reqwest::Client,
    caller: String,
}

impl CountStoreTransport for Transport {
    fn binding(&self) -> &ScopeBinding {
        &self.binding
    }

    fn call<'a>(
        &'a self,
        request: &'a CountRequest,
    ) -> futures::future::BoxFuture<'a, Result<CountReply, CallError>> {
        Box::pin(async move {
            if !matches!(
                request,
                CountRequest::Get { .. } | CountRequest::Create { .. }
            ) {
                return Err(CallError::NotSent(
                    "outside the reducer's point Store".into(),
                ));
            }
            let task = TASK_SHA256
                .try_with(Clone::clone)
                .map_err(|_| CallError::NotSent("missing native COUNT request identity".into()))?;
            let lost = |error: reqwest::Error| CallError::Lost(error.to_string());
            let mut reply = self
                .client
                .post(self.endpoint.url())
                .header("content-type", "application/json")
                .header("x-axon-count-reducer-caller", &self.caller)
                .header("x-axon-count-reducer-task", task)
                .header("x-axon-count-root", self.binding.root())
                .header("x-axon-count-execution", self.binding.execution_id())
                .body(request.to_wire())
                .send()
                .await
                .map_err(lost)?;
            if reply.status() != reqwest::StatusCode::OK {
                return Err(CallError::Lost("reducer Store refused the call".into()));
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = reply.chunk().await.map_err(lost)? {
                if chunk.len() > MAX_REPLY_BYTES - bytes.len() {
                    return Err(CallError::Lost(
                        "reducer Store reply exceeded its bound".into(),
                    ));
                }
                bytes.extend_from_slice(&chunk);
            }
            CountReply::from_wire(request.op(), &bytes)
                .map_err(|error| CallError::BadReply(error.to_string()))
        })
    }
}
