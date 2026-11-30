use axon_scan_leaf::{
    IoError, ObjectStoreRangeReader, RangeFuture, RangeReader, SystemClock, TaskRejected,
};
use axon_scan_task::location::TableRoot;
use axon_scan_task::{DecodeError, ScanTaskV1};
use axum::{
    extract::{Request, State},
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Json, Router,
};
use futures::StreamExt;
use std::ops::Range;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

pub struct Config {
    pub secret: String,
    pub reader: ObjectStoreRangeReader,
    pub prefix: String,
    pub allow_root_prefix: bool,
    concurrency: usize,
    pub max_buffered_bytes: u64,
    pub max_body_bytes: usize,
    pub timeout: Duration,
    gate: Arc<Semaphore>,
}
impl Config {
    pub fn new(secret: String, reader: ObjectStoreRangeReader, prefix: String) -> Self {
        let concurrency = std::thread::available_parallelism().map_or(1, usize::from);
        Self {
            secret,
            reader,
            prefix,
            allow_root_prefix: false,
            concurrency,
            max_buffered_bytes: 1 << 30,
            max_body_bytes: 1 << 20,
            timeout: Duration::from_secs(120),
            gate: Arc::new(Semaphore::new(concurrency)),
        }
    }
    pub fn concurrency(&self) -> usize {
        self.concurrency
    }
    pub fn set_concurrency(&mut self, concurrency: usize) {
        self.concurrency = concurrency;
        self.gate = Arc::new(Semaphore::new(concurrency));
    }
}
fn error(status: StatusCode, code: &str) -> Response {
    (status, Json(serde_json::json!({"error": code}))).into_response()
}
fn method(allow: &'static str) -> Response {
    let mut response = error(StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed");
    response
        .headers_mut()
        .insert(header::ALLOW, allow.parse().unwrap());
    response
}
struct ScopedReader<'a> {
    reader: &'a ObjectStoreRangeReader,
    root: TableRoot,
}
impl RangeReader for ScopedReader<'_> {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        Box::pin(async move {
            let resolved = self
                .root
                .resolve_file(location)
                .map_err(|_| IoError::new("location outside TABLE_URI_PREFIX or invalid"))?;
            self.reader.get_range(&resolved.url, range).await
        })
    }
}
pub fn validate_prefix(prefix: &str, allow_root: bool) -> Option<TableRoot> {
    if !prefix.ends_with('/') {
        return None;
    }
    let path = if let Some(rest) = prefix.strip_prefix("file:///") {
        rest
    } else {
        let rest = prefix
            .strip_prefix("s3://")
            .or_else(|| prefix.strip_prefix("r2://"))?;
        let (authority, path) = rest.split_once('/')?;
        if authority.is_empty() || authority.contains(['@', ':', '%']) {
            return None;
        }
        path
    };
    if path.is_empty() && !allow_root {
        return None;
    }
    TableRoot::parse(prefix).ok()
}
pub fn app(config: Arc<Config>) -> Router {
    Router::new()
        .route("/scan", any(scan))
        .route("/healthz", any(health))
        .fallback(|| async { error(StatusCode::NOT_FOUND, "not_found") })
        .with_state(config)
}
async fn health(req: Request) -> Response {
    if req.method() == Method::GET {
        "ok".into_response()
    } else {
        method("GET")
    }
}
async fn scan(State(config): State<Arc<Config>>, req: Request) -> Response {
    if req.method() != Method::POST {
        return method("POST");
    }
    if config.secret.is_empty() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "secret_not_configured");
    }
    let supplied = match req.headers().get("x-leaf-shared-secret") {
        Some(value) => match value.to_str() {
            Ok(value) => value.as_bytes(),
            Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_task_json"),
        },
        None => &b""[..],
    };
    if !bool::from(config.secret.as_bytes().ct_eq(supplied)) {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    if config.concurrency == 0
        || config.max_buffered_bytes < config.concurrency as u64
        || config.timeout.is_zero()
    {
        return error(StatusCode::SERVICE_UNAVAILABLE, "invalid_config");
    }
    let Ok(_permit) = config.gate.try_acquire() else {
        let mut response = error(StatusCode::SERVICE_UNAVAILABLE, "busy");
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, "1".parse().unwrap());
        return response;
    };
    let root = match validate_prefix(&config.prefix, config.allow_root_prefix) {
        Some(root) => root,
        None => return error(StatusCode::SERVICE_UNAVAILABLE, "invalid_config"),
    };
    let start = Instant::now();
    let result = tokio::time::timeout(config.timeout, async {
        let length = req
            .headers()
            .get(header::CONTENT_LENGTH)
            .map(|h| h.to_str().ok().and_then(|s| s.parse::<usize>().ok()));
        if length.is_some_and(|n| n.is_none_or(|n| n > config.max_body_bytes)) {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "body_too_large");
        }
        let mut body = Vec::new();
        let mut stream = req.into_body().into_data_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_task_json"),
            };
            if chunk.len() > config.max_body_bytes.saturating_sub(body.len()) {
                return error(StatusCode::PAYLOAD_TOO_LARGE, "body_too_large");
            }
            body.extend_from_slice(&chunk);
        }
        let mut task = match std::str::from_utf8(&body).ok().map(ScanTaskV1::from_json) {
            Some(Ok(t)) => t,
            Some(Err(DecodeError::UnsupportedVersion(_))) => {
                return error(StatusCode::BAD_REQUEST, "unsupported_contract_version")
            }
            _ => return error(StatusCode::BAD_REQUEST, "invalid_task_json"),
        };
        let remaining = config
            .timeout
            .saturating_sub(start.elapsed())
            .as_millis()
            .min(u64::MAX as u128) as u64;
        let remaining = remaining.saturating_sub((remaining / 2).min(100));
        if remaining == 0 {
            return error(StatusCode::SERVICE_UNAVAILABLE, "lease_expired");
        }
        task.limits.deadline_ms = task.limits.deadline_ms.min(remaining);
        task.limits.max_buffered_bytes = task
            .limits
            .max_buffered_bytes
            .min(config.max_buffered_bytes / config.concurrency as u64);
        match axon_scan_leaf::execute_task(
            &task,
            &ScopedReader {
                reader: &config.reader,
                root,
            },
            &SystemClock::default(),
        )
        .await
        {
            Ok(result) => {
                eprintln!("scan completed");
                Json(result).into_response()
            }
            Err(TaskRejected::UnsupportedVersion(_)) => {
                error(StatusCode::BAD_REQUEST, "unsupported_contract_version")
            }
            Err(TaskRejected::EmptyQueryId | TaskRejected::EmptyTaskId) => {
                error(StatusCode::BAD_REQUEST, "invalid_task_identity")
            }
        }
    })
    .await;
    result.unwrap_or_else(|_| error(StatusCode::SERVICE_UNAVAILABLE, "lease_expired"))
}
