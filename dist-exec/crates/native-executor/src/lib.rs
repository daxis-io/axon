use axon_object_commit::CommitStore;
use axon_scan_leaf::{
    EpochClock, ExportOptions, IoError, ObjectStoreRangeReader, RangeFuture, RangeReader,
    SystemClock, TaskRejected, TaskRejectedV3,
};
use axon_scan_task::location::TableRoot;
use axon_scan_task::v3::{OperatorSpecV3, OutputKindV3, OutputRootV3, TaskEnvelopeV3, TaskKindV3};
use axon_scan_task::{DecodeError, ScanTask};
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

/// The output side of `POST /v3/tasks`: the authorized output root and the store under it.
/// Every task's sink root must lie inside `root`, and every key is derived below it.
pub struct OutputConfig {
    pub root: OutputRootV3,
    pub store: Arc<dyn CommitStore>,
}

pub struct Config {
    pub secret: String,
    pub reader: ObjectStoreRangeReader,
    pub prefix: String,
    pub allow_root_prefix: bool,
    /// Version 3 exports; `None` answers `/v3/tasks` with 503 `output_not_configured`.
    pub output: Option<OutputConfig>,
    /// Why the configured output is unusable (an invalid or overlapping `OUTPUT_URI_PREFIX`):
    /// `/v3/tasks` answers 503 `invalid_output_config` while `/scan` keeps serving.
    pub output_error: Option<String>,
    concurrency: usize,
    pub max_buffered_bytes: u64,
    pub max_body_bytes: usize,
    pub timeout: Duration,
    /// Where sort, merge and window tasks create their per-task scratch (spill) directories: a
    /// directory dedicated to Axon (`SCRATCH_DIR`; `None`:
    /// `axon_sort_task::scratch::default_root()`, `<OS temporary directory>/axon-scratch-<uid>`).
    pub scratch_root: Option<std::path::PathBuf>,
    /// Each sort or window task's scratch quota is at most this (`MAX_SCRATCH_BYTES`).
    pub max_scratch_bytes: Option<u64>,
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
            output: None,
            output_error: None,
            concurrency,
            max_buffered_bytes: 1 << 30,
            max_body_bytes: 1 << 20,
            timeout: Duration::from_secs(120),
            scratch_root: None,
            max_scratch_bytes: None,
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
/// Checks an output prefix against the table prefix: both are roots under the shared location
/// rules and they share no objects, so an export can never write into a table. Object stores are
/// compared by physical store (`s3://` and `r2://` name the same bucket) and decoded segments;
/// local `file:///` roots by filesystem identity as well (see [`local_roots_overlap`]).
pub fn validate_output_prefix(output: &str, table: &str, allow_root: bool) -> Option<OutputRootV3> {
    validate_prefix(output, allow_root)?;
    let root = OutputRootV3::parse(output).ok()?;
    let table = TableRoot::parse(table).ok()?;
    if root.table_root().physically_overlaps(&table)
        || local_roots_overlap(root.table_root(), &table)
    {
        return None;
    }
    Some(root)
}

/// `OUTPUT_URI_PREFIX` as the Worker reads it: unset or empty is not configured (`Ok(None)`,
/// `/v3/tasks` answers `output_not_configured`); anything else must be a valid output prefix
/// (`Err`: `invalid_output_config`).
pub fn output_prefix_setting(
    output: Option<&str>,
    table: &str,
    allow_root: bool,
) -> Result<Option<OutputRootV3>, &'static str> {
    match output {
        None | Some("") => Ok(None),
        Some(output) => validate_output_prefix(output, table, allow_root)
            .map(Some)
            .ok_or("invalid_output_config"),
    }
}

/// True when two local (`file:///`) roots can name the same files, by filesystem identity
/// (shared with the leaf's sink-root check).
pub use axon_scan_leaf::local_roots_overlap;

pub fn app(config: Arc<Config>) -> Router {
    Router::new()
        .route("/scan", any(scan))
        .route(axon_leaf_client_paths::V3_TASKS, any(v3_task))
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
        let mut task = match std::str::from_utf8(&body).ok().map(ScanTask::from_json) {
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
        let grace = (remaining / 10).clamp(100, 2_000).min(remaining / 2);
        let remaining = remaining.saturating_sub(grace);
        if remaining == 0 {
            return error(StatusCode::SERVICE_UNAVAILABLE, "lease_expired");
        }
        task.set_deadline_ms(task.deadline_ms().min(remaining));
        task.set_max_buffered_bytes(
            task.max_buffered_bytes()
                .min(config.max_buffered_bytes / config.concurrency as u64),
        );
        match axon_scan_leaf::execute(
            &task,
            &ScopedReader {
                reader: &config.reader,
                root,
            },
            &SystemClock::default(),
        )
        .await
        {
            Ok(result) => Json(result).into_response(),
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

/// Route names shared with `axon-leaf-client` (kept here so the executor does not depend on the
/// client crate).
mod axon_leaf_client_paths {
    pub const V3_TASKS: &str = "/v3/tasks";
}

/// The response header carrying out-of-band export metrics (JSON).
pub const EXPORT_METRICS_HEADER: &str = "x-axon-export-metrics";

/// `POST /v3/tasks`: one contract version 3 task: a `ScanToObjects` scan (Parquet export,
/// aggregate-state exchange or row exchange sink), or a `RunPartition` `FinalAggregate` reducer
/// or `HashJoin` over sealed inputs in the output store. Authentication, admission (`busy`),
/// body limits and the request timeout are those of `/scan`; the answer is a `TaskResultV3`
/// holding only the receipt reference, with out-of-band metrics in `x-axon-export-metrics`.
async fn v3_task(State(config): State<Arc<Config>>, req: Request) -> Response {
    if req.method() != Method::POST {
        return method("POST");
    }
    if config.secret.is_empty() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "secret_not_configured");
    }
    // The order of checks matches the Worker's `/v3/tasks`: credentials, executor
    // configuration, admission, body, contract version and identity, then the output.
    let supplied = match req.headers().get("x-leaf-shared-secret") {
        Some(value) => match value.to_str() {
            Ok(value) => value.as_bytes(),
            // An unreadable credential is a failed authentication, as on the Worker.
            Err(_) => return error(StatusCode::UNAUTHORIZED, "unauthorized"),
        },
        None => &b""[..],
    };
    if !bool::from(config.secret.as_bytes().ct_eq(supplied)) {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let root = match validate_prefix(&config.prefix, config.allow_root_prefix) {
        Some(root)
            if config.concurrency > 0
                && config.max_buffered_bytes >= config.concurrency as u64
                && !config.timeout.is_zero() =>
        {
            root
        }
        _ => return error(StatusCode::SERVICE_UNAVAILABLE, "invalid_config"),
    };
    let Ok(_permit) = config.gate.try_acquire() else {
        let mut response = error(StatusCode::SERVICE_UNAVAILABLE, "busy");
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, "1".parse().unwrap());
        return response;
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
        let mut task = match std::str::from_utf8(&body)
            .ok()
            .map(TaskEnvelopeV3::from_json)
        {
            Some(Ok(t)) => t,
            Some(Err(DecodeError::UnsupportedVersion(_))) => {
                return error(StatusCode::BAD_REQUEST, "unsupported_contract_version")
            }
            _ => return error(StatusCode::BAD_REQUEST, "invalid_task_json"),
        };
        if task.identity.validate().is_err() {
            return error(StatusCode::BAD_REQUEST, "invalid_task_identity");
        }
        let output = match (&config.output, &config.output_error) {
            (_, Some(_)) => return error(StatusCode::SERVICE_UNAVAILABLE, "invalid_output_config"),
            (Some(output), None) => output,
            (None, None) => return error(StatusCode::SERVICE_UNAVAILABLE, "output_not_configured"),
        };
        let remaining = config
            .timeout
            .saturating_sub(start.elapsed())
            .as_millis()
            .min(u64::MAX as u128) as u64;
        let grace = (remaining / 10).clamp(100, 2_000).min(remaining / 2);
        let remaining = remaining.saturating_sub(grace);
        if remaining == 0 {
            return error(StatusCode::SERVICE_UNAVAILABLE, "lease_expired");
        }
        let share = config.max_buffered_bytes / config.concurrency as u64;
        if let TaskKindV3::RunPartition { operator, .. } = &mut task.task {
            // A reducer or a join reads sealed inputs from and writes to the output store only
            // (a broadcast join also scans its probe table, through the scoped reader); its
            // absolute deadline is cut to this request's lease.
            let lease_end = axon_scan_leaf::Clock::now_ms(&EpochClock).saturating_add(remaining);
            let join = matches!(
                operator,
                OperatorSpecV3::HashJoin { .. }
                    | OperatorSpecV3::HashJoinProbeSplit { .. }
                    | OperatorSpecV3::BroadcastJoin { .. }
            );
            let sort = matches!(
                operator,
                OperatorSpecV3::SortRun { .. }
                    | OperatorSpecV3::MergeRuns { .. }
                    | OperatorSpecV3::RowNumber { .. }
            );
            // The share is split: a quarter for the output path's accounting, the rest for the
            // DataFusion memory pool (the build side and its hash table); a broadcast join's
            // fused probe scan takes a quarter of the pool's part (the leaf memory contract).
            let mut pool = share - share / 4;
            if let OperatorSpecV3::BroadcastJoin { probe, .. } = operator {
                probe.limits.deadline_ms = probe.limits.deadline_ms.min(remaining);
                probe.limits.max_buffered_bytes =
                    probe.limits.max_buffered_bytes.min((share / 4).max(1));
                pool -= share / 4;
            }
            task.deadline_at_ms = task.deadline_at_ms.min(lease_end);
            if sort {
                // As a join's: a quarter of the share for the accounting outside the pool, the
                // rest for the DataFusion pool; spills go to a per-task scratch directory.
                return match axon_sort_task::execute_run_partition(
                    &task,
                    output.store.as_ref(),
                    &output.root,
                    &EpochClock,
                    axon_sort_task::SortOptions {
                        max_buffered_bytes: Some(share / 4),
                        max_pool_bytes: Some(share - share / 4),
                        max_scratch_bytes: config.max_scratch_bytes,
                        scratch_root: config.scratch_root.clone(),
                        ..axon_sort_task::SortOptions::default()
                    },
                )
                .await
                {
                    Ok(outcome) => {
                        let mut response = Json(&outcome.result).into_response();
                        if let Ok(value) = outcome.metrics.header_json().parse() {
                            response.headers_mut().insert(EXPORT_METRICS_HEADER, value);
                        }
                        response
                    }
                    Err(TaskRejectedV3::UnsupportedVersion(_)) => {
                        error(StatusCode::BAD_REQUEST, "unsupported_contract_version")
                    }
                    Err(TaskRejectedV3::InvalidIdentity(_)) => {
                        error(StatusCode::BAD_REQUEST, "invalid_task_identity")
                    }
                };
            }
            if join {
                let reader = ScopedReader {
                    reader: &config.reader,
                    root: root.clone(),
                };
                return match axon_join_task::execute_join_task(
                    &task,
                    Some(&reader),
                    output.store.as_ref(),
                    &output.root,
                    &EpochClock,
                    axon_join_task::JoinOptions {
                        max_buffered_bytes: Some(share / 4),
                        max_pool_bytes: Some(pool),
                        ..axon_join_task::JoinOptions::default()
                    },
                )
                .await
                {
                    Ok(outcome) => {
                        let mut response = Json(&outcome.result).into_response();
                        if let Ok(value) = outcome.metrics.header_json().parse() {
                            response.headers_mut().insert(EXPORT_METRICS_HEADER, value);
                        }
                        response
                    }
                    Err(TaskRejectedV3::UnsupportedVersion(_)) => {
                        error(StatusCode::BAD_REQUEST, "unsupported_contract_version")
                    }
                    Err(TaskRejectedV3::InvalidIdentity(_)) => {
                        error(StatusCode::BAD_REQUEST, "invalid_task_identity")
                    }
                };
            }
            return match axon_reduce_task::execute_run_partition(
                &task,
                output.store.as_ref(),
                &output.root,
                &EpochClock,
                axon_reduce_task::ReduceOptions {
                    max_buffered_bytes: Some(share),
                    ..axon_reduce_task::ReduceOptions::default()
                },
            )
            .await
            {
                Ok(outcome) => {
                    let mut response = Json(&outcome.result).into_response();
                    if let Ok(value) = outcome.metrics.header_json().parse() {
                        response.headers_mut().insert(EXPORT_METRICS_HEADER, value);
                    }
                    response
                }
                Err(TaskRejectedV3::UnsupportedVersion(_)) => {
                    error(StatusCode::BAD_REQUEST, "unsupported_contract_version")
                }
                Err(TaskRejectedV3::InvalidIdentity(_)) => {
                    error(StatusCode::BAD_REQUEST, "invalid_task_identity")
                }
            };
        }
        let mut max_task_bytes = None;
        if let TaskKindV3::ScanToObjects { scan, sink } = &mut task.task {
            scan.limits.deadline_ms = scan.limits.deadline_ms.min(remaining);
            if matches!(
                sink.output,
                OutputKindV3::RowExchange | OutputKindV3::BroadcastExchange
            ) {
                // A row (or broadcast) exchange is never shrunk (its parts depend only on the
                // task): the leaf refuses one over this share.
                max_task_bytes = Some(share);
            } else {
                scan.limits.max_buffered_bytes = scan.limits.max_buffered_bytes.min(share);
            }
        }
        let reader = ScopedReader {
            reader: &config.reader,
            root,
        };
        match axon_scan_leaf::execute_scan_to_objects(
            &task,
            &reader,
            output.store.as_ref(),
            &output.root,
            &EpochClock,
            ExportOptions {
                max_task_bytes,
                ..ExportOptions::default()
            },
        )
        .await
        {
            Ok(outcome) => {
                let mut response = Json(&outcome.result).into_response();
                if let Ok(value) = outcome.metrics.header_json(&[]).parse() {
                    response.headers_mut().insert(EXPORT_METRICS_HEADER, value);
                }
                response
            }
            Err(TaskRejectedV3::UnsupportedVersion(_)) => {
                error(StatusCode::BAD_REQUEST, "unsupported_contract_version")
            }
            Err(TaskRejectedV3::InvalidIdentity(_)) => {
                error(StatusCode::BAD_REQUEST, "invalid_task_identity")
            }
        }
    })
    .await;
    result.unwrap_or_else(|_| error(StatusCode::SERVICE_UNAVAILABLE, "lease_expired"))
}
