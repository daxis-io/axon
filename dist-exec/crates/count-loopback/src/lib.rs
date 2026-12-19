//! Isolated loopback listener for the private COUNT store startup handshake.
#![cfg(feature = "count-store-binding")]
use axon_object_commit::count_store::{CountRole, ScopeBinding, BINDING_REQUEST, FORWARD_PATH};
use axum::{
    body::to_bytes,
    extract::{Request, State},
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use std::{io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore, time::timeout};

const COORDINATOR_HOST: &str = "axon-count-store-coordinator.invalid";
const EXECUTOR_HOST: &str = "axon-count-store-executor.invalid";
const REPLY_LIMIT: usize = 4096; // ScopeBinding::from_wire's bound, not the object reply limit.
const DEADLINE: Duration = Duration::from_secs(3);

struct BindingRelay {
    authority: String,
    target: String,
    role: CountRole,
    client: reqwest::Client,
    slot: Semaphore,
}

fn host(role: CountRole) -> &'static str {
    match role {
        CountRole::Coordinator => COORDINATOR_HOST,
        CountRole::Executor => EXECUTOR_HOST,
    }
}

fn direct_client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
}

fn router(address: SocketAddr, role: CountRole, client: reqwest::Client) -> Router {
    Router::new()
        .fallback(binding)
        .with_state(Arc::new(BindingRelay {
            authority: address.to_string(),
            target: format!("http://{}{FORWARD_PATH}", host(role)),
            role,
            client,
            slot: Semaphore::new(1),
        }))
}

/// Serves the startup probe on a dedicated loopback listener. The trusted owner
/// must provide the Container's role and its matching outbound intercept.
pub async fn serve_binding(listener: TcpListener, role: CountRole) -> io::Result<()> {
    let address = listener.local_addr()?;
    if !address.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "COUNT store requires loopback",
        ));
    }
    let client = direct_client().build().map_err(io::Error::other)?;
    axum::serve(listener, router(address, role, client)).await
}

async fn binding(State(relay): State<Arc<BindingRelay>>, req: Request) -> Response {
    let mut hosts = req.headers().get_all(header::HOST).iter();
    let host = hosts.next().and_then(|value| value.to_str().ok());
    let host_matches = host == Some(relay.authority.as_str())
        || relay
            .authority
            .strip_suffix(":80")
            .is_some_and(|bare| host == Some(bare));
    if req.method() != Method::POST
        || req.uri().path_and_query().map(|part| part.as_str()) != Some(FORWARD_PATH)
        || req.uri().scheme().is_some()
        || req.uri().authority().is_some()
        || !host_matches
        || hosts.next().is_some()
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Ok(_slot) = relay.slot.try_acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match timeout(DEADLINE, handshake(&relay, req)).await {
        Ok(Ok(bytes)) => (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        Ok(Err(status)) => status.into_response(),
        Err(_) => StatusCode::REQUEST_TIMEOUT.into_response(),
    }
}

async fn handshake(relay: &BindingRelay, req: Request) -> Result<Vec<u8>, StatusCode> {
    let body = to_bytes(req.into_body(), BINDING_REQUEST.len())
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    if body != BINDING_REQUEST {
        return Err(StatusCode::BAD_REQUEST);
    }

    let bytes = read_reply(relay.client.post(&relay.target))
        .await
        .ok_or(StatusCode::BAD_GATEWAY)?;
    let bound = ScopeBinding::from_wire(&bytes).map_err(|_| StatusCode::BAD_GATEWAY)?;
    if bound.role() != relay.role {
        return Err(StatusCode::BAD_GATEWAY);
    }
    Ok(bytes)
}

async fn read_reply(request: reqwest::RequestBuilder) -> Option<Vec<u8>> {
    let mut reply = request
        .header(header::CONTENT_TYPE, "application/json")
        .body(BINDING_REQUEST)
        .send()
        .await
        .ok()?;
    if reply.status() != StatusCode::OK
        || reply
            .content_length()
            .is_some_and(|n| n > REPLY_LIMIT as u64)
    {
        return None;
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = reply.chunk().await.ok()? {
        if chunk.len() > REPLY_LIMIT - bytes.len() {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    Some(bytes)
}

#[cfg(test)]
mod tests;
