//! Private COUNT transport to the Container's intercepted HTTP origin.
use axum::{
    body::{to_bytes, Body},
    extract::{Request, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use std::{
    collections::{hash_map::RandomState, HashMap},
    hash::BuildHasher,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    time::{timeout, timeout_at, Instant},
};

const HOST: &str = "axon-count-dispatch.invalid";
const PATH: &str = "/v3/count";
const ADMIT: &str = "/v1/count-admit";
const BIND: &str = "/v1/count-bind";
const MAX_OPERATION: usize = 4096;
const GRANT_HEADERS: [&str; 2] = ["x-axon-count-epoch", "x-axon-count-generation"];
const MAX_BODY: usize = 1024 * 1024;
const MAX_REPLY: usize = 64 * 1024;
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
// The receiver caps COUNT at 10s. Allow for clock skew across the Container boundary.
const MAX_DEADLINE_LEAD_MS: u64 = 30_000;
const SIGNED_HEADERS: [&str; 3] = [
    "x-axon-count-signature-v1",
    "x-axon-count-profile-sha256",
    "x-axon-count-read-bytes",
];

struct Forwarder {
    authority: String,
    authority_admission: bool,
    client: reqwest::Client,
    slots: Semaphore,
    fingerprints: RandomState,
    sent: Mutex<HashMap<u64, u64>>,
}

fn loopback_address(setting: &str) -> Result<SocketAddr, &'static str> {
    let address = setting
        .parse::<SocketAddr>()
        .map_err(|_| "COUNT_LOOPBACK_LISTEN requires an IP address and port")?;
    if !address.ip().is_loopback() || address.port() == 0 {
        return Err("COUNT_LOOPBACK_LISTEN requires loopback and an explicit nonzero port");
    }
    Ok(address)
}

fn client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
}

fn router(address: SocketAddr, client: reqwest::Client, authority_admission: bool) -> Router {
    Router::new()
        .fallback(forward)
        .with_state(Arc::new(Forwarder {
            authority: address.to_string(),
            authority_admission,
            client,
            slots: Semaphore::new(8),
            fingerprints: RandomState::new(),
            sent: Mutex::new(HashMap::new()),
        }))
}

fn authority_admission() -> Result<bool, &'static str> {
    match std::env::var("COUNT_AUTHORITY_ADMISSION").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("0") => Ok(false),
        Ok("1") => Ok(true),
        _ => Err("invalid COUNT authority admission opt-in"),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("COUNT_STAGING_ENABLED").as_deref() != Ok("1") {
        return Err("COUNT staging is disabled".into());
    }
    let address = loopback_address(&std::env::var("COUNT_LOOPBACK_LISTEN")?)?;
    axum::serve(
        TcpListener::bind(address).await?,
        router(address, client().build()?, authority_admission()?),
    )
    .await?;
    Ok(())
}

fn single<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if values.next().is_some() {
        ""
    } else {
        value
    }
}

fn positive_decimal(value: &str) -> bool {
    value
        .parse::<u64>()
        .is_ok_and(|n| n > 0 && n <= MAX_SAFE_INTEGER && n.to_string() == value)
}

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn reject(status: StatusCode, error: &'static str) -> Response {
    (status, axum::Json(serde_json::json!({ "error": error }))).into_response()
}

async fn forward(State(state): State<Arc<Forwarder>>, req: Request) -> Response {
    let path = req.uri().path_and_query().map_or("", |part| part.as_str());
    let operation = state.authority_admission && matches!(path, ADMIT | BIND);
    if req.method() != Method::POST
        || (path != PATH && !operation)
        || req.uri().scheme().is_some()
        || req.uri().authority().is_some()
        || single(req.headers(), "host") != state.authority
    {
        return reject(StatusCode::NOT_FOUND, "not_found");
    }
    let Ok(_slot) = state.slots.try_acquire() else {
        return reject(StatusCode::SERVICE_UNAVAILABLE, "count_transport_busy");
    };
    let (parts, body) = req.into_parts();
    let path = parts.uri.path();
    let signed = SIGNED_HEADERS.map(|name| single(&parts.headers, name));
    let grant = if state.authority_admission {
        GRANT_HEADERS.map(|name| single(&parts.headers, name))
    } else {
        [""; 2]
    };
    if !operation
        && (!digest(signed[0])
            || !digest(signed[1])
            || !positive_decimal(signed[2])
            || (state.authority_admission && !grant.iter().all(|value| positive_decimal(value))))
    {
        return reject(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let limit = if operation { MAX_OPERATION } else { MAX_BODY };
    let body = match timeout(Duration::from_secs(5), to_bytes(body, limit)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return reject(StatusCode::PAYLOAD_TOO_LARGE, "invalid_body"),
        Err(_) => return reject(StatusCode::REQUEST_TIMEOUT, "count_expired"),
    };
    let Ok(task) = serde_json::from_slice::<serde_json::Value>(&body) else {
        return reject(StatusCode::BAD_REQUEST, "invalid_task_json");
    };
    let deadline = if path == ADMIT {
        &task["budget"]["deadline_at_ms"]
    } else {
        &task["deadline_at_ms"]
    };
    let Some(deadline) = deadline
        .as_u64()
        .filter(|n| *n <= MAX_SAFE_INTEGER && *n > 0)
    else {
        return reject(StatusCode::BAD_REQUEST, "invalid_count_dispatch");
    };
    if !operation
        && (task["contract_version"].as_u64() != Some(3)
            || !task["identity"]["execution_id"]
                .as_str()
                .is_some_and(digest))
    {
        return reject(StatusCode::BAD_REQUEST, "invalid_count_dispatch");
    }
    let received = Instant::now();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let remaining = deadline.saturating_sub(now);
    if remaining == 0 {
        return reject(StatusCode::REQUEST_TIMEOUT, "count_expired");
    }
    if remaining > MAX_DEADLINE_LEAD_MS {
        return reject(StatusCode::BAD_REQUEST, "invalid_count_dispatch");
    }
    let fingerprint = state.fingerprints.hash_one((path, signed, grant, &body));
    if !operation {
        // shortcut: process-local suppression, durable execution claims belong to the COUNT leaf.
        let mut sent = state.sent.lock().expect("COUNT replay lock");
        sent.retain(|_, expires| *expires > now);
        if sent.contains_key(&fingerprint) {
            return reject(StatusCode::CONFLICT, "count_transport_duplicate");
        }
        if sent.len() >= 1024 {
            return reject(StatusCode::SERVICE_UNAVAILABLE, "count_transport_busy");
        }
        sent.insert(fingerprint, deadline);
    }

    let mut outbound = state
        .client
        .post(format!("http://{HOST}{path}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body);
    if !operation {
        for (name, value) in SIGNED_HEADERS.into_iter().zip(signed) {
            outbound = outbound.header(name, value);
        }
        if state.authority_admission {
            for (name, value) in GRANT_HEADERS.into_iter().zip(grant) {
                outbound = outbound.header(name, value);
            }
        }
    }
    match timeout_at(
        received + Duration::from_millis(remaining),
        bounded_reply(outbound),
    )
    .await
    {
        Ok(Some(reply)) => reply,
        Ok(None) => reject(StatusCode::BAD_GATEWAY, "count_transport_failed"),
        Err(_) => reject(StatusCode::REQUEST_TIMEOUT, "count_expired"),
    }
}

async fn bounded_reply(request: reqwest::RequestBuilder) -> Option<Response> {
    let mut response = request.send().await.ok()?;
    let status = response.status();
    if (status != StatusCode::OK && !status.is_client_error() && !status.is_server_error())
        || response
            .content_length()
            .is_some_and(|n| n > MAX_REPLY as u64)
    {
        return None;
    }
    let mut result = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store");
    for (name, max) in [("x-axon-export-metrics", 4096), ("retry-after", 10)] {
        let value = single(response.headers(), name);
        if !value.is_empty() && value.len() <= max {
            result = result.header(name, value);
        }
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > MAX_REPLY - bytes.len() {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    result.body(Body::from(bytes)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_an_explicit_loopback_socket() {
        for address in [
            "",
            "localhost:80",
            "127.0.0.1:0",
            "0.0.0.0:80",
            "[::]:80",
            "192.0.2.1:80",
        ] {
            assert!(loopback_address(address).is_err(), "{address}");
        }
        for address in ["127.0.0.1:80", "[::1]:80"] {
            assert!(loopback_address(address).is_ok(), "{address}");
        }
    }

    #[tokio::test]
    #[ignore = "manual Miniflare smoke, with a test-only DNS override for the fixed origin"]
    async fn serve_with_local_intercept() {
        let target =
            loopback_address(&std::env::var("AXON_COUNT_TEST_INTERCEPT").unwrap()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = client().resolve(HOST, target).build().unwrap();
        println!("COUNT_TEST_LISTEN={address}");
        axum::serve(
            listener,
            router(address, client, authority_admission().unwrap()),
        )
        .await
        .unwrap();
    }
}
