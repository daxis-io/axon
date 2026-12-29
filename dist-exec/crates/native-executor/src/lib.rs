mod attempts;
mod metadata;
use axon_object_commit::{
    CommitStore, CountingStore, ETag, ListedObject, OpCounts, OpSnapshot, PutIfAbsent, PutIfMatch,
    StopRecordV1, StoreError, StoreFuture, StoredObject,
};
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
use bytes::Bytes;
use futures::StreamExt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::{Semaphore, SemaphorePermit};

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
    /// Why the configured output is unusable (an invalid or overlapping `OUTPUT_URI_PREFIX`, or
    /// a store that cannot be built): the STOP record it holds cannot be read, so every task
    /// route fails closed (`503 stop_unknown`; `/v3/tasks` answers `invalid_output_config`).
    /// Only an output that is **not configured** (`output: None`, `output_error: None`: the
    /// binary requires `SCAN_ONLY=1` for that) is a scan-only executor without a STOP check.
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
    /// Requests that may wait for a slot when every one is taken (`MAX_QUEUED_TASKS`, default
    /// 0: a saturated executor answers `503 busy` at once). Beyond it, `503 busy`.
    pub max_queued: usize,
    /// How long a queued request waits for a slot before `503 busy` (`QUEUE_WAIT_MS`).
    pub queue_wait: Duration,
    /// The `Retry-After` seconds of a `503 busy` or `503 stopped` (`RETRY_AFTER_SECS`).
    pub retry_after_secs: u64,
    /// How long a read of the STOP record is reused (`STOP_CHECK_MS`; 0 reads it on every
    /// request; at most [`MAX_STOP_CHECK`], which also caps a larger value set here). The
    /// record is `<OUTPUT_URI_PREFIX>_ops/stop.json`. It is read before admission, again once a
    /// request holds its slot, and before every write a running task makes: once STOP is seen a
    /// task makes no new (non-cleanup) writes.
    pub stop_check: Duration,
    /// Reuse small verified input documents across partitions on tenant-aware
    /// workers with unassigned memory. Set false to require fresh store reads.
    pub reuse_reducer_metadata: bool,
    gate: Arc<Semaphore>,
    worker_tenants: Option<attempts::Tenants>,
    queued: AtomicUsize,
    /// The last STOP read: when that read **started**, and what it found.
    stop_cache: Mutex<Option<(Instant, StopState)>>,
    /// Held while one STOP read is in flight: refreshes are serialized, so a slow, older read
    /// can never overwrite a newer one.
    stop_refresh: tokio::sync::Mutex<()>,
    counters: Arc<ExecutorCounters>,
}

/// A read of the STOP record: the record when stopped, or why it could not be read.
type StopState = Result<Option<StopRecordV1>, String>;

/// The longest a STOP read is reused (`STOP_CHECK_MS` above it is refused at startup).
pub const MAX_STOP_CHECK: Duration = Duration::from_secs(2);

/// What the executor has done since it started (`GET /v1/metrics`).
#[derive(Debug, Default)]
pub struct ExecutorCounters {
    /// Requests that passed admission (`/scan` and `/v3/tasks`).
    pub admitted: AtomicU64,
    /// Admitted after waiting in the queue.
    pub queued: AtomicU64,
    pub refused_busy: AtomicU64,
    pub refused_stopped: AtomicU64,
    pub refused_unauthorized: AtomicU64,
    /// Milliseconds admitted requests held a slot (the Container-seconds a scorecard prices).
    pub busy_ms: AtomicU64,
    /// Table reads (ranged GETs through the scoped reader).
    pub table: OpCounts,
    /// Output store operations (`/v3/tasks`).
    pub output: Arc<OpCounts>,
}

impl ExecutorCounters {
    pub fn table_snapshot(&self) -> OpSnapshot {
        self.table.snapshot()
    }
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
            max_queued: 0,
            queue_wait: Duration::from_secs(1),
            retry_after_secs: 1,
            stop_check: Duration::from_secs(1),
            reuse_reducer_metadata: true,
            gate: Arc::new(Semaphore::new(concurrency)),
            worker_tenants: None,
            queued: AtomicUsize::new(0),
            stop_cache: Mutex::new(None),
            stop_refresh: tokio::sync::Mutex::new(()),
            counters: Arc::new(ExecutorCounters::default()),
        }
    }
    /// Enable per-delivery limits on a dedicated V3 pool. The caller must
    /// provide an isolated, strongly consistent, conditional-write store
    /// shared by all native workers, separate from the query control store.
    /// Only trusted tenant-aware coordinators may hold the dispatch secret.
    pub fn set_worker_tenants(
        &mut self,
        policy: &str,
        store: Arc<dyn CommitStore>,
    ) -> Result<(), &'static str> {
        if self.output.is_none() || self.output_error.is_some() {
            return Err("AXON_WORKER_TENANTS requires a V3 output");
        }
        self.worker_tenants = Some(attempts::Tenants::parse(
            policy,
            self.concurrency,
            self.max_buffered_bytes,
            store,
        )?);
        Ok(())
    }
    pub fn counters(&self) -> &Arc<ExecutorCounters> {
        &self.counters
    }
    /// Requests running now.
    pub fn in_flight(&self) -> usize {
        self.concurrency
            .saturating_sub(self.gate.available_permits())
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
    counts: &'a OpCounts,
}
impl RangeReader for ScopedReader<'_> {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        Box::pin(async move {
            let resolved = self
                .root
                .resolve_file(location)
                .map_err(|_| IoError::new("location outside TABLE_URI_PREFIX or invalid"))?;
            if resolved
                .object_key
                .starts_with(axon_object_commit::synthetic::NAMESPACE)
            {
                return Err(IoError::new(
                    "synthetic fixture scans require the verified R2 leaf",
                ));
            }
            self.counts
                .count_range_get(self.reader.get_range(&resolved.url, range))
                .await
        })
    }
}

fn retry_after(mut response: Response, seconds: u64) -> Response {
    if let Ok(value) = seconds.max(1).to_string().parse() {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

/// The STOP record's state, reused for at most `stop_check` (capped at [`MAX_STOP_CHECK`]), its
/// reads counted with the output's operations. `None` only for a scan-only executor (no output
/// configured); a configured but unusable output is `Some(Err)`: fail closed.
async fn stop_state(config: &Config) -> Option<StopState> {
    let output = match (&config.output, &config.output_error) {
        (_, Some(error)) => {
            return Some(Err(format!(
                "the output configuration (and its STOP record) is unusable: {error}"
            )))
        }
        (Some(output), None) => output,
        (None, None) => return None,
    };
    let reuse = config.stop_check.min(MAX_STOP_CHECK);
    let requested = Instant::now();
    // Waiters may share a refresh started since arrival, within the same cache lifetime.
    let cached = |since: Option<Instant>| {
        let cache = config.stop_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache
            .as_ref()
            .filter(|(started, _)| {
                started.elapsed() < reuse && since.is_none_or(|since| *started >= since)
            })
            .map(|(_, state)| state.clone())
    };
    if let Some(state) = cached(None) {
        return Some(state);
    }
    // One refresh at a time: completions are stored in the order the reads started, never an
    // older read over a newer one, and a request that waited gets a result no older than itself.
    let _refresh = config.stop_refresh.lock().await;
    if let Some(state) = cached(Some(requested)) {
        return Some(state);
    }
    let started = Instant::now();
    let counted = CountingStore::new(output.store.as_ref(), config.counters.output.clone());
    let state = axon_object_commit::read_stop(&counted, &output.root)
        .await
        .map_err(|e| e.to_string());
    *config.stop_cache.lock().unwrap_or_else(|e| e.into_inner()) = Some((started, state.clone()));
    Some(state)
}

/// The STOP gate (after credentials and configuration, before admission, and again once a
/// request holds its slot): `503 stopped` while `<OUTPUT_URI_PREFIX>_ops/stop.json` exists,
/// `503 stop_unknown` when it cannot be read or the output configuration is unusable (fail
/// closed). A scan-only executor (no output configured) has no record to read.
async fn stop_gate(config: &Config) -> Option<Response> {
    let refuse = |code: &str| {
        config
            .counters
            .refused_stopped
            .fetch_add(1, Ordering::Relaxed);
        Some(retry_after(
            error(StatusCode::SERVICE_UNAVAILABLE, code),
            config.retry_after_secs.max(5),
        ))
    };
    match stop_state(config).await? {
        Ok(None) => None,
        Ok(Some(_)) => refuse("stopped"),
        Err(_) => refuse("stop_unknown"),
    }
}

/// A task's output store: every new write first checks the STOP record (reused as the gate's
/// reads are); once STOP is set, or cannot be read, the write is refused and the task fails
/// without writing. Reads and deletes (cleanup) pass.
struct StopFenced<'a, S: ?Sized> {
    inner: &'a S,
    config: &'a Config,
    documents: Option<metadata::Input<'a>>,
}

impl<S: CommitStore + ?Sized> StopFenced<'_, S> {
    async fn check(&self, op: &'static str, key: &str) -> Result<(), StoreError> {
        match stop_state(self.config).await {
            None | Some(Ok(None)) => Ok(()),
            Some(Ok(Some(record))) => Err(StoreError::Failed {
                op,
                key: key.into(),
                message: format!("stopped: no new writes ({})", record.describe()),
            }),
            Some(Err(why)) => Err(StoreError::Failed {
                op,
                key: key.into(),
                message: format!("the STOP record cannot be read: no new writes ({why})"),
            }),
        }
    }
}

impl<S: CommitStore + ?Sized> CommitStore for StopFenced<'_, S> {
    fn cached_document(&self, object: &axon_scan_task::v3::ObjectRefV3) -> Option<Bytes> {
        self.documents.as_ref()?.get(object)
    }

    fn remember_document(&self, object: &axon_scan_task::v3::ObjectRefV3, bytes: &Bytes) {
        if let Some(input) = &self.documents {
            input.remember(object, bytes);
        }
    }

    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            self.check("put_if_absent", key).await?;
            self.inner.put_if_absent(key, bytes).await
        })
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        self.inner.get(key, max_bytes)
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            self.check("put_if_match", key).await?;
            self.inner.put_if_match(key, bytes, etag).await
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.inner.delete(key)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.inner.list(prefix)
    }

    fn backend(&self) -> String {
        self.inner.backend()
    }
}

/// Adds the time an admitted request holds its slot to `busy_ms` when dropped.
struct Busy<'a>(&'a AtomicU64, Instant);
impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0
            .fetch_add(self.1.elapsed().as_millis() as u64, Ordering::Relaxed);
    }
}

/// One request's place in the queue, released when dropped.
struct Waiting<'a>(&'a AtomicUsize);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Bounded admission: a free slot at once; otherwise, while fewer than `max_queued` requests
/// wait, wait up to `queue_wait` for one; otherwise (or on timeout) `503 busy` with
/// `Retry-After`.
async fn admit(config: &Config) -> Result<SemaphorePermit<'_>, Response> {
    let busy = || {
        config.counters.refused_busy.fetch_add(1, Ordering::Relaxed);
        retry_after(
            error(StatusCode::SERVICE_UNAVAILABLE, "busy"),
            config.retry_after_secs,
        )
    };
    if let Ok(permit) = config.gate.try_acquire() {
        config.counters.admitted.fetch_add(1, Ordering::Relaxed);
        return Ok(permit);
    }
    let waiting = config.queued.fetch_add(1, Ordering::SeqCst);
    // Released however the wait ends, also when the waiting request is dropped.
    let place = Waiting(&config.queued);
    let permit = if waiting < config.max_queued {
        tokio::time::timeout(config.queue_wait, config.gate.acquire())
            .await
            .ok()
            .and_then(Result::ok)
    } else {
        None
    };
    drop(place);
    match permit {
        Some(permit) => {
            config.counters.admitted.fetch_add(1, Ordering::Relaxed);
            config.counters.queued.fetch_add(1, Ordering::Relaxed);
            Ok(permit)
        }
        None => Err(busy()),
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
        .route(METRICS_PATH, any(metrics))
        .route("/healthz", any(health))
        .fallback(|| async { error(StatusCode::NOT_FOUND, "not_found") })
        .with_state(config)
}
/// `GET /v1/metrics`: the executor's counters (authenticated like `/scan`; secrets are never
/// echoed).
pub const METRICS_PATH: &str = "/v1/metrics";

async fn metrics(State(config): State<Arc<Config>>, req: Request) -> Response {
    if req.method() != Method::GET {
        return method("GET");
    }
    if config.secret.is_empty() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "secret_not_configured");
    }
    if let Some(refused) = authenticate(&config, &req) {
        return refused;
    }
    let c = &config.counters;
    let stopped = match stop_state(&config).await {
        Some(Ok(record)) => serde_json::json!(record.is_some()),
        Some(Err(_)) => serde_json::json!("unknown"),
        None => serde_json::Value::Null,
    };
    let mut snapshot = serde_json::json!({
        "in_flight": config.in_flight(),
        "queued_now": config.queued.load(Ordering::SeqCst),
        "max_concurrent": config.concurrency,
        "max_queued": config.max_queued,
        "admitted": c.admitted.load(Ordering::Relaxed),
        "admitted_after_queueing": c.queued.load(Ordering::Relaxed),
        "refused_busy": c.refused_busy.load(Ordering::Relaxed),
        "refused_stopped": c.refused_stopped.load(Ordering::Relaxed),
        "refused_unauthorized": c.refused_unauthorized.load(Ordering::Relaxed),
        "busy_ms": c.busy_ms.load(Ordering::Relaxed),
        "stopped": stopped,
        "table": c.table.snapshot(),
        "output": c.output.snapshot(),
    });
    if let Some(tenants) = &config.worker_tenants {
        snapshot["worker_tenants"] = serde_json::Value::Array(tenants.metrics());
        snapshot["worker_attempt_ops"] = serde_json::json!(tenants.ops.snapshot());
    }
    Json(snapshot).into_response()
}

/// `None` when the request carries the shared secret; otherwise the `401` to answer (an
/// unreadable credential included).
fn authenticate(config: &Config, req: &Request) -> Option<Response> {
    let supplied = match req.headers().get("x-leaf-shared-secret") {
        Some(value) => match value.to_str() {
            Ok(value) => value.as_bytes(),
            Err(_) => &b"\x00"[..],
        },
        None => &b""[..],
    };
    if bool::from(config.secret.as_bytes().ct_eq(supplied)) && !supplied.is_empty() {
        None
    } else {
        config
            .counters
            .refused_unauthorized
            .fetch_add(1, Ordering::Relaxed);
        Some(error(StatusCode::UNAUTHORIZED, "unauthorized"))
    }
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
        config
            .counters
            .refused_unauthorized
            .fetch_add(1, Ordering::Relaxed);
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    if config.worker_tenants.is_some() {
        // Legacy scans have no V3 execution identity.
        return error(StatusCode::FORBIDDEN, "tenant_identity_required");
    }
    if config.concurrency == 0
        || config.max_buffered_bytes < config.concurrency as u64
        || config.timeout.is_zero()
    {
        return error(StatusCode::SERVICE_UNAVAILABLE, "invalid_config");
    }
    if let Some(stopped) = stop_gate(&config).await {
        return stopped;
    }
    let _permit = match admit(&config).await {
        Ok(permit) => permit,
        Err(busy) => return busy,
    };
    // At dequeue: a STOP set while the request waited still refuses it.
    if let Some(stopped) = stop_gate(&config).await {
        return stopped;
    }
    let _busy = Busy(&config.counters.busy_ms, Instant::now());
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
                counts: &config.counters.table,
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
    if !bool::from(config.secret.as_bytes().ct_eq(supplied))
        || (config.worker_tenants.is_some()
            && req.headers().get_all("x-leaf-shared-secret").iter().count() != 1)
    {
        config
            .counters
            .refused_unauthorized
            .fetch_add(1, Ordering::Relaxed);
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
    if let Some(stopped) = stop_gate(&config).await {
        return stopped;
    }
    let _permit = match admit(&config).await {
        Ok(permit) => permit,
        Err(busy) => return busy,
    };
    // At dequeue: a STOP set while the request waited still refuses it.
    if let Some(stopped) = stop_gate(&config).await {
        return stopped;
    }
    let _busy = Busy(&config.counters.busy_ms, Instant::now());
    let start = Instant::now();
    // Outlive the execution future, including all its local buffers. If
    // this HTTP future is dropped the worker actor still releases the token.
    let mut attempt = None;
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
        let share = if let Some(tenants) = &config.worker_tenants {
            let permit = match tenants
                .acquire(
                    &task.identity.execution_id,
                    config.concurrency,
                    config.max_buffered_bytes,
                )
                .await
            {
                Ok(permit) => permit,
                Err(attempts::Refusal::Unknown) => {
                    return error(StatusCode::FORBIDDEN, "unknown_tenant")
                }
                Err(attempts::Refusal::Busy) => {
                    config.counters.refused_busy.fetch_add(1, Ordering::Relaxed);
                    return retry_after(
                        error(StatusCode::SERVICE_UNAVAILABLE, "busy"),
                        config.retry_after_secs,
                    );
                }
                Err(attempts::Refusal::Unavailable) => {
                    return error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "worker_admission_unavailable",
                    )
                }
            };
            let share = permit.bytes;
            let response_budget = match &task.task {
                TaskKindV3::ScanToObjects { scan, .. } => config
                    .timeout
                    .min(Duration::from_millis(scan.limits.deadline_ms)),
                TaskKindV3::RunPartition { .. } => config.timeout,
            };
            attempt = Some((permit, response_budget, task.deadline_at_ms));
            if let Some(stopped) = stop_gate(&config).await {
                return stopped;
            }
            share
        } else {
            config.max_buffered_bytes / config.concurrency as u64
        };
        let counted = CountingStore::new(output.store.as_ref(), config.counters.output.clone());
        // Once STOP is seen, the task makes no new writes (cleanup deletes still pass).
        let counted = StopFenced {
            documents: None,
            inner: &counted,
            config: &config,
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
                    &counted,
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
                    counts: &config.counters.table,
                };
                return match axon_join_task::execute_join_task(
                    &task,
                    Some(&reader),
                    &counted,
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
            // The permit identifies the admitted tenant. No other operator,
            // control read or unauthenticated pool can use the cache.
            let documents = if config.reuse_reducer_metadata {
                attempt
                    .as_ref()
                    .and_then(|(permit, _, _)| permit.documents.as_ref())
                    .and_then(|cache| cache.bind(output, &task))
            } else {
                None
            };
            let counted = StopFenced {
                documents,
                ..counted
            };
            return match axon_reduce_task::execute_run_partition(
                &task,
                &counted,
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
            counts: &config.counters.table,
        };
        match axon_scan_leaf::execute_scan_to_objects(
            &task,
            &reader,
            &counted,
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
    if let Some((permit, budget, deadline)) = attempt {
        // A failed release strands capacity. It must never turn a completed
        // task into a retryable response and cause a duplicate execution.
        let until_deadline = Duration::from_millis(
            deadline.saturating_sub(axon_scan_leaf::Clock::now_ms(&EpochClock)),
        );
        permit
            .release(budget.saturating_sub(start.elapsed()).min(until_deadline))
            .await;
    }
    result.unwrap_or_else(|_| error(StatusCode::SERVICE_UNAVAILABLE, "lease_expired"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_object_commit::{ManualClock, MemoryCommitStore};

    #[tokio::test]
    async fn reserved_namespace_refuses_before_any_metered_read() {
        use object_store::{memory::InMemory, ObjectStoreExt};
        let prefix = "r2://tables/";
        let store = Arc::new(InMemory::new());
        for (key, bytes) in [
            (
                "synthetic-orders-v1/orders.parquet",
                Bytes::from_static(b"refuse"),
            ),
            ("orders.parquet", Bytes::from_static(b"okay")),
        ] {
            store.put(&key.into(), bytes.into()).await.unwrap();
        }
        let counts = OpCounts::default();
        let reader = ScopedReader {
            reader: &ObjectStoreRangeReader::new(store, prefix),
            root: TableRoot::parse(prefix).unwrap(),
            counts: &counts,
        };
        let denied = reader
            .get_range(&format!("{prefix}synthetic-orders-v1/orders.parquet"), 0..4)
            .await;
        assert!(denied.unwrap_err().to_string().contains("verified R2 leaf"));
        assert_eq!(counts.snapshot().get, 0);
        assert_eq!(counts.snapshot().bytes_read, 0);
        assert_eq!(
            &reader
                .get_range(&format!("{prefix}orders.parquet"), 0..4)
                .await
                .unwrap()[..],
            b"okay"
        );
        assert_eq!(counts.snapshot().get, 1);
        assert_eq!(counts.snapshot().bytes_read, 4);
    }

    fn config_with_output() -> (Config, Arc<MemoryCommitStore>, OutputRootV3) {
        let store = Arc::new(MemoryCommitStore::new(Arc::new(ManualClock::new(1))));
        let root = OutputRootV3::parse("s3://exports/out/").unwrap();
        let mut config = Config::new(
            "secret".into(),
            ObjectStoreRangeReader::local(),
            "file:///tmp/tables/".into(),
        );
        config.output = Some(OutputConfig {
            root: root.clone(),
            store: store.clone(),
        });
        config.stop_check = Duration::ZERO;
        (config, store, root)
    }

    #[tokio::test]
    async fn once_stop_is_seen_a_task_makes_no_new_writes_but_cleans_up() {
        let (config, store, root) = config_with_output();
        let fenced = StopFenced {
            documents: None,
            inner: store.as_ref(),
            config: &config,
        };
        fenced
            .put_if_absent("out/part-0", Bytes::from_static(b"a"))
            .await
            .unwrap();
        axon_object_commit::set_stop(store.as_ref(), &root, &StopRecordV1::new("ops", "now", 2))
            .await
            .unwrap();
        let refused = fenced
            .put_if_absent("out/part-1", Bytes::from_static(b"b"))
            .await
            .unwrap_err();
        assert!(refused.to_string().contains("stopped"), "{refused}");
        let got = store.get("out/part-0", 8).await.unwrap().unwrap();
        assert!(fenced
            .put_if_match("out/part-0", Bytes::from_static(b"c"), &got.etag)
            .await
            .is_err());
        assert!(store.get("out/part-1", 8).await.unwrap().is_none());
        // Cleanup still passes.
        fenced.delete("out/part-0").await.unwrap();
        // An unreadable record refuses writes too (fail closed).
        let mut broken = config_with_output().0;
        broken.output_error = Some("invalid OUTPUT_URI_PREFIX".into());
        let fenced = StopFenced {
            documents: None,
            inner: store.as_ref(),
            config: &broken,
        };
        assert!(fenced
            .put_if_absent("out/part-2", Bytes::from_static(b"d"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn the_stop_cache_is_capped_and_its_reads_are_counted() {
        let (mut config, store, root) = config_with_output();
        config.stop_check = Duration::from_secs(3600);
        assert!(matches!(stop_state(&config).await, Some(Ok(None))));
        assert_eq!(
            config.counters.output.snapshot().get,
            1,
            "the STOP GET is counted"
        );
        axon_object_commit::set_stop(store.as_ref(), &root, &StopRecordV1::new("ops", "now", 2))
            .await
            .unwrap();
        // Reused (the cache is younger than the cap)...
        assert!(matches!(stop_state(&config).await, Some(Ok(None))));
        // ...but never for longer than MAX_STOP_CHECK, however long stop_check is.
        if let Some((at, _)) = config.stop_cache.lock().unwrap().as_mut() {
            *at -= MAX_STOP_CHECK;
        }
        assert!(matches!(stop_state(&config).await, Some(Ok(Some(_)))));
        assert_eq!(config.counters.output.snapshot().get, 2);
    }

    /// The first STOP read is slow: it reads the record at once but answers 300 ms later.
    struct SlowFirstStopRead {
        inner: Arc<MemoryCommitStore>,
        first: std::sync::atomic::AtomicBool,
    }

    impl CommitStore for SlowFirstStopRead {
        fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
            self.inner.put_if_absent(key, bytes)
        }
        fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
            Box::pin(async move {
                let got = self.inner.get(key, max).await;
                if key.ends_with("stop.json") && self.first.swap(false, Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                got
            })
        }
        fn put_if_match<'a>(
            &'a self,
            key: &'a str,
            bytes: Bytes,
            etag: &'a ETag,
        ) -> StoreFuture<'a, PutIfMatch> {
            self.inner.put_if_match(key, bytes, etag)
        }
        fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
            self.inner.delete(key)
        }
        fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
            self.inner.list(prefix)
        }
        fn backend(&self) -> String {
            "slow-first-stop-read".into()
        }
    }

    #[tokio::test]
    async fn a_stale_stop_read_never_overwrites_a_newer_one() {
        let (mut config, inner, root) = config_with_output();
        config.output = Some(OutputConfig {
            root: root.clone(),
            store: Arc::new(SlowFirstStopRead {
                inner: inner.clone(),
                first: std::sync::atomic::AtomicBool::new(true),
            }),
        });
        config.stop_check = Duration::from_secs(60);
        let config = Arc::new(config);
        // A: a slow read that saw no STOP.
        let slow = {
            let config = config.clone();
            tokio::spawn(async move { stop_state(&config).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        // STOP is set; B asks after it (and after A's read started).
        axon_object_commit::set_stop(inner.as_ref(), &root, &StopRecordV1::new("ops", "now", 2))
            .await
            .unwrap();
        let newer = stop_state(&config).await;
        assert!(
            matches!(newer, Some(Ok(Some(_)))),
            "B sees the STOP: {newer:?}"
        );
        assert!(matches!(slow.await.unwrap(), Some(Ok(None))));
        // A's older answer never replaced B's: the cached state is the STOP.
        assert!(matches!(stop_state(&config).await, Some(Ok(Some(_)))));
    }

    #[tokio::test]
    async fn a_dropped_waiter_releases_its_queue_place() {
        let mut config = config_with_output().0;
        config.set_concurrency(1);
        config.max_queued = 1;
        config.queue_wait = Duration::from_secs(60);
        let config = Arc::new(config);
        let held = admit(&config).await.ok().unwrap();
        let waiter = {
            let config = config.clone();
            tokio::spawn(async move { admit(&config).await.is_ok() })
        };
        while config.queued.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        waiter.abort();
        let _ = waiter.await;
        assert_eq!(config.queued.load(Ordering::SeqCst), 0, "released");
        // Capacity recovers: another request may queue (and gets the slot once it frees).
        let next = {
            let config = config.clone();
            tokio::spawn(async move { admit(&config).await.is_ok() })
        };
        while config.queued.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        drop(held);
        assert!(next.await.unwrap());
    }
}
