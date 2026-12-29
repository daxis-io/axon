//! A local stack for the front door's tests: a small Delta table, real native executors (the
//! `axon-native-executor` router over HTTP) as both pools, an optional slow proxy in front of
//! them, and the front door itself over HTTP. Everything is loopback and temporary.
#![allow(dead_code)]
use std::future::IntoFuture;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::Executor;
use axon_front_door::budget::{GlobalCapsV1, SpendGuardV1};
use axon_front_door::ops::{CountingObjectStore, TableOps};
use axon_front_door::{
    app, Catalog, FrontDoor, FrontDoorConfig, PlanDefaults, PricingV1, RunContext,
};
use axon_leaf_client::LeafClient;
use axon_object_commit::{CommitStore, CountingStore, MemoryCommitStore, OpCounts};
use axon_scan_task::v3::OutputRootV3;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::json;

pub const COORDINATOR_SECRET: &str = "coordinator-test-secret";
pub const LEAF_SECRET: &str = "leaf-test-secret";
pub const FILES: usize = 4;
pub const ROWS_PER_FILE: usize = 400;
pub const KEYS: i64 = 16;

/// Writes a Delta table (`id`, `key`, `bucket`, `payload`) of `FILES × ROWS_PER_FILE` rows.
pub fn write_table(dir: &Path) {
    std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("key", DataType::Int64, false),
        Field::new("bucket", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let field =
        |name: &str, ty: &str| json!({"name": name, "type": ty, "nullable": false, "metadata": {}});
    let schema_string = json!({"type": "struct", "fields": [
        field("id", "long"), field("key", "long"), field("bucket", "long"), field("payload", "string")
    ]})
    .to_string();
    let mut actions = vec![
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {"id": "front-door-fact", "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string, "partitionColumns": [], "configuration": {}}}),
    ];
    for file in 0..FILES {
        let ids: Vec<i64> = (0..ROWS_PER_FILE)
            .map(|r| (file * ROWS_PER_FILE + r) as i64)
            .collect();
        let columns: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from_iter_values(
                ids.iter().map(|id| id * 7_919 % KEYS),
            )),
            Arc::new(Int64Array::from_iter_values(ids.iter().map(|id| id % 4))),
            Arc::new(StringArray::from_iter_values(
                ids.iter().map(|id| format!("p{id:06}")),
            )),
        ];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let path = format!("part-{file:05}.parquet");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS_PER_FILE / 2))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(dir.join(&path)).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = std::fs::metadata(dir.join(&path)).unwrap().len();
        actions.push(
            json!({"add": {"path": path, "partitionValues": {}, "size": size,
            "modificationTime": 0, "dataChange": true,
            "stats": json!({"numRecords": ROWS_PER_FILE}).to_string()}}),
        );
    }
    let log: String = actions.iter().map(|a| format!("{a}\n")).collect();
    std::fs::write(dir.join("_delta_log/00000000000000000000.json"), log).unwrap();
}

pub fn file_url(path: &Path) -> String {
    format!("file://{}/", path.canonicalize().unwrap().display())
}

/// A temporary local stack.
pub struct Stack {
    pub _dir: tempfile::TempDir,
    pub tables: PathBuf,
    pub table_uri: String,
    pub out: PathBuf,
    pub authorized: OutputRootV3,
    /// The executors' and the coordinator's view of the output.
    pub output: Arc<dyn CommitStore>,
    pub tenant_policy: Option<String>,
    pub executor_url: String,
    pub executor_config: Arc<axon_native_executor::Config>,
    servers: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Stack {
    fn drop(&mut self) {
        for s in &self.servers {
            s.abort();
        }
    }
}

pub(super) async fn serve(router: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).into_future().await;
    });
    (url, handle)
}

impl Stack {
    /// The table, the output directory and one native executor (`concurrency` slots).
    pub async fn new(concurrency: usize) -> Stack {
        Self::with_native(
            concurrency,
            axon_scan_leaf::ObjectStoreRangeReader::local(),
            None,
            |router| router,
        )
        .await
    }

    /// Override native execution for fault injection. The coordinator still plans from the local files.
    pub async fn with_native(
        concurrency: usize,
        reader: axon_scan_leaf::ObjectStoreRangeReader,
        workers: Option<(&str, Arc<dyn CommitStore>)>,
        wrap: impl FnOnce(axum::Router) -> axum::Router,
    ) -> Stack {
        let dir = tempfile::tempdir().unwrap();
        let tables = dir.path().join("tables");
        write_table(&tables.join("fact"));
        let out = dir.path().join("out");
        std::fs::create_dir_all(&out).unwrap();
        let table_uri = file_url(&tables.join("fact"));
        // One conditional-write store shared by the executor and the coordinator (the local
        // filesystem has no compare-and-swap).
        let authorized = OutputRootV3::parse("s3://exports/out/").unwrap();
        let output: Arc<dyn CommitStore> = Arc::new(MemoryCommitStore::new(Arc::new(
            axon_object_commit::clock::SystemClock,
        )));
        let mut config =
            axon_native_executor::Config::new(LEAF_SECRET.into(), reader, file_url(&tables));
        config.set_concurrency(concurrency);
        config.max_queued = 64;
        config.queue_wait = Duration::from_secs(30);
        config.stop_check = Duration::ZERO;
        config.scratch_root = Some(dir.path().join("scratch"));
        config.output = Some(axon_native_executor::OutputConfig {
            root: authorized.clone(),
            store: output.clone(),
        });
        if let Some((policy, ledger)) = workers {
            config.set_worker_tenants(policy, ledger).unwrap();
        }
        let config = Arc::new(config);
        let (executor_url, server) = serve(wrap(axon_native_executor::app(config.clone()))).await;
        Stack {
            _dir: dir,
            tables,
            table_uri,
            out,
            authorized,
            output,
            tenant_policy: None,
            executor_url,
            executor_config: config,
            servers: vec![server],
        }
    }

    /// A proxy that delays every `/v3/tasks` call by `delay` before forwarding it.
    pub async fn slow_proxy(&mut self, delay: Duration) -> String {
        self.task_proxy(delay, None).await
    }

    pub async fn task_proxy(&mut self, delay: Duration, gate: Option<Arc<TaskGate>>) -> String {
        let target = self.executor_url.clone();
        let client = reqwest::Client::new();
        let router = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let gate = gate.clone();
            let target = target.clone();
            let client = client.clone();
            async move {
                let (parts, body) = request.into_parts();
                let bytes = axum::body::to_bytes(body, 8 << 20)
                    .await
                    .unwrap_or_default();
                if parts.uri.path().ends_with("/v3/tasks") {
                    if let Some(gate) = gate {
                        let task: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                        if task["identity"]["execution_id"] == gate.id {
                            gate.sent.add_permits(1);
                            gate.release.acquire().await.unwrap().forget();
                        }
                    }
                    tokio::time::sleep(delay).await;
                }
                let mut forward = client.request(
                    parts.method.clone(),
                    format!("{target}{}", parts.uri.path()),
                );
                for (name, value) in &parts.headers {
                    if name.as_str().starts_with("x-") || name == "content-type" {
                        forward = forward.header(name.as_str(), value.as_bytes());
                    }
                }
                match forward.body(bytes).send().await {
                    Ok(response) => {
                        let status = response.status().as_u16();
                        let headers = response.headers().clone();
                        let body = response.bytes().await.unwrap_or_default();
                        let mut builder = axum::http::Response::builder().status(status);
                        for (name, value) in &headers {
                            if name.as_str().starts_with("x-")
                                || name == "content-type"
                                || name == "retry-after"
                            {
                                builder = builder.header(name.as_str(), value.as_bytes());
                            }
                        }
                        builder.body(axum::body::Body::from(body)).unwrap()
                    }
                    Err(_) => axum::http::Response::builder()
                        .status(502)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                }
            }
        });
        let (url, server) = serve(router).await;
        self.servers.push(server);
        url
    }

    /// The front door over HTTP, dispatching to `pool` (leaf and native pools alike).
    pub async fn front_door(
        &mut self,
        pool: &str,
        leaf_secret: &str,
        max_running: usize,
        max_queued: usize,
        guard: Option<SpendGuardV1>,
    ) -> (String, Arc<FrontDoor>) {
        self.front_door_with(pool, leaf_secret, max_running, max_queued, guard, |_| {})
            .await
    }

    /// [`Self::front_door`] with `tweak` applied to its configuration before it starts.
    pub async fn front_door_with(
        &mut self,
        pool: &str,
        leaf_secret: &str,
        max_running: usize,
        max_queued: usize,
        guard: Option<SpendGuardV1>,
        tweak: impl FnOnce(&mut FrontDoorConfig),
    ) -> (String, Arc<FrontDoor>) {
        let pricing = PricingV1::from_json(include_str!("../../config/pricing.json")).unwrap();
        let guard = guard.unwrap_or_else(|| {
            SpendGuardV1::from_json(include_str!("../../config/spend-guard.local.json")).unwrap()
        });
        let client =
            |n| Arc::new(LeafClient::new(vec![pool.to_string()], leaf_secret.into(), n).unwrap());
        let table_ops = Arc::new(TableOps::default());
        let output_ops = Arc::new(OpCounts::default());
        let pool_capacity = if self.tenant_policy.is_some() { 4 } else { 2 };
        let config = FrontDoorConfig {
            coordinator_secret: COORDINATOR_SECRET.into(),
            catalog: Catalog::parse(&format!("fact={}", self.table_uri)).unwrap(),
            defaults: PlanDefaults {
                // Small tasks: several per query.
                target_task_bytes: 1,
                ..PlanDefaults::default()
            },
            pricing,
            guard,
            run: RunContext {
                table_store: Arc::new(CountingObjectStore::new(
                    Arc::new(object_store::local::LocalFileSystem::new()),
                    table_ops.clone(),
                )),
                output: Arc::new(CountingStore::new(self.output.clone(), output_ops.clone())),
                authorized: self.authorized.clone(),
                executor: Executor::Http {
                    leaf_pool: client(pool_capacity),
                    native_pool: Some(client(pool_capacity)),
                },
                leaf_endpoints: vec![],
                max_concurrency: 4,
                task_concurrency: 2,
                native_max_buffered_bytes: 64 << 20,
                scratch_root: None,
            },
            max_running,
            max_queued,
            queue_wait: Duration::from_secs(30),
            retry_after_secs: 3,
            max_planning: 8,
            stop_poll: Duration::from_millis(50),
            table_ops,
            output_ops,
            stop_owner: Some("test-owner".into()),
        };
        let mut config = config;
        tweak(&mut config);
        let door = match &self.tenant_policy {
            Some(policy) => FrontDoor::with_tenants(config, policy, leaf_secret).unwrap(),
            None => FrontDoor::new(config),
        };
        let watcher = tokio::spawn(door.clone().watch_stop());
        let (url, server) = serve(app(door.clone())).await;
        self.servers.push(server);
        self.servers.push(watcher);
        (url, door)
    }

    /// The execution record's state name (`Running`, `Published`, `Cancelled`, …) of a front
    /// door execution (its run root is `<authorized>x/<id>/`).
    pub async fn execution_state(&self, execution_id: &str) -> Option<String> {
        let root =
            OutputRootV3::parse(&format!("{}x/{execution_id}/", self.authorized.url())).ok()?;
        let key = root.execution_record(execution_id).ok()?.object_key;
        let stored = self.output.get(&key, 1 << 20).await.ok()??;
        let value: serde_json::Value = serde_json::from_slice(&stored.bytes).ok()?;
        match &value["state"] {
            serde_json::Value::String(s) => Some(s.clone()),
            serde_json::Value::Object(map) => map.keys().next().cloned(),
            _ => None,
        }
    }
}

/// Posts a query; returns the status, the Retry-After header and the JSON answer.
pub async fn post_query(
    url: &str,
    secret: Option<&str>,
    body: &serde_json::Value,
) -> (u16, Option<String>, serde_json::Value) {
    let mut request = reqwest::Client::new()
        .post(format!("{url}/v1/queries"))
        .json(body);
    if let Some(secret) = secret {
        request = request.header("x-axon-coordinator-secret", secret);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    let retry = response
        .headers()
        .get("retry-after")
        .map(|v| v.to_str().unwrap().to_string());
    (
        status,
        retry,
        response.json().await.unwrap_or(serde_json::Value::Null),
    )
}

pub async fn get_json(url: &str, path: &str, secret: Option<&str>) -> (u16, serde_json::Value) {
    let mut request = reqwest::Client::new().get(format!("{url}{path}"));
    if let Some(secret) = secret {
        request = request.header("x-axon-coordinator-secret", secret);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    (
        status,
        response.json().await.unwrap_or(serde_json::Value::Null),
    )
}

/// `SELECT key, COUNT(*), SUM(id) GROUP BY key` through remote reducers.
pub fn aggregate_query(execution_id: &str, deadline_ms: u64) -> serde_json::Value {
    json!({
        "execution_id": execution_id,
        "deadline_ms": deadline_ms,
        "query": {"kind": "aggregate", "spec": {
            "input": {"table": "fact", "projection": ["key", "id"]},
            "group_by": ["key"],
            "aggregates": [
                {"func": "count_star", "alias": "n"},
                {"func": "sum", "column": "id", "alias": "s"}
            ],
            "partitions": 4
        }}
    })
}

pub fn export_query(execution_id: &str, deadline_ms: u64) -> serde_json::Value {
    json!({
        "execution_id": execution_id,
        "deadline_ms": deadline_ms,
        "query": {"kind": "export", "spec": {
            "input": {"table": "fact", "projection": ["id", "key", "payload"],
                "predicate": [{"column": "bucket", "op": "lt", "value": 2}]},
            "partitioning": {"scheme": "hash", "columns": ["key"], "partitions": 4}
        }}
    })
}

/// A spend guard with tight global caps.
pub fn guard_with_global(max_executions: u64) -> SpendGuardV1 {
    let mut guard =
        SpendGuardV1::from_json(include_str!("../../config/spend-guard.local.json")).unwrap();
    guard.global = GlobalCapsV1 {
        window_ms: 3_600_000,
        max_usd: 1_000.0,
        max_scan_bytes: u64::MAX,
        max_executions,
    };
    guard
}

/// A table store that delays requests: once `calls` reaches `after`, the next request sleeps
/// `first` (once), and every request sleeps `each`.
#[derive(Debug)]
pub struct SlowStore {
    pub inner: Arc<dyn object_store::ObjectStore>,
    /// Publish a new Delta commit after the first snapshot was resolved, before its first footer.
    pub commit_on_footer: std::sync::Mutex<Option<(PathBuf, String)>>,
    hold_next: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    pub held: std::sync::atomic::AtomicBool,
    pub calls: std::sync::atomic::AtomicU64,
    pub after: std::sync::atomic::AtomicU64,
    pub first_ms: std::sync::atomic::AtomicU64,
    pub each_ms: std::sync::atomic::AtomicU64,
}

impl SlowStore {
    pub fn new(inner: Arc<dyn object_store::ObjectStore>) -> Self {
        Self {
            inner,
            commit_on_footer: Default::default(),
            hold_next: Default::default(),
            held: Default::default(),
            calls: Default::default(),
            after: std::sync::atomic::AtomicU64::new(u64::MAX),
            first_ms: Default::default(),
            each_ms: Default::default(),
        }
    }

    /// Block exactly one read until the sender is dropped. This lets tests
    /// establish that a cancellation, rather than completion, released a slot.
    pub fn hold_next_read(&self) -> tokio::sync::oneshot::Sender<()> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        *self.hold_next.lock().unwrap() = Some(receiver);
        sender
    }

    async fn delay(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        let held = self.hold_next.lock().unwrap().take();
        let n = self.calls.fetch_add(1, SeqCst);
        if let Some(read) = held {
            self.held.store(true, SeqCst);
            let _ = read.await;
        }
        let mut ms = self.each_ms.load(SeqCst);
        if n >= self.after.load(SeqCst) {
            ms += self.first_ms.swap(0, SeqCst);
        }
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
    }
}

impl std::fmt::Display for SlowStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Slow({})", self.inner)
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for SlowStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if location.as_ref().ends_with(".parquet") {
            if let Some((log, actions)) = self.commit_on_footer.lock().unwrap().take() {
                std::fs::write(log, actions).unwrap();
            }
        }
        self.delay().await;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.delay().await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// What a [`HookStore`] does when its trigger first matches a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    Pass,
    /// Set the STOP record (as `axon-front-door stop` writes it), then let the write through.
    Stop,
    /// Set the STOP record **and** run the STOP's fence, then let the write through.
    StopAndFence,
    /// Complete the STOP sweep and resume before the paused create becomes visible.
    StopFenceAndResume {
        tombstones: usize,
    },
    /// Set the STOP record, drop the write as if its acknowledgement were lost (ambiguous), and
    /// make the execution records unreadable from then on.
    StopThenLoseTheAck,
}

/// Chooses what a [`HookStore`] does for a write (`op`, `key`, `bytes`).
pub type Trigger = Box<dyn Fn(&str, &str, &[u8]) -> Act + Send + Sync>;
pub type BeforeIo = Box<
    dyn Fn(axon_object_commit::Op, &str) -> futures::future::BoxFuture<'static, ()> + Send + Sync,
>;

/// The coordinator's view of the output, with a one-shot hook on writes.
pub struct HookStore {
    pub inner: Arc<dyn CommitStore>,
    pub authorized: OutputRootV3,
    pub trigger: Trigger,
    pub before_io: Option<BeforeIo>,
    pub fired: std::sync::atomic::AtomicBool,
    pub unreadable_records: std::sync::atomic::AtomicBool,
}

impl HookStore {
    async fn before(&self, op: axon_object_commit::Op, key: &str) {
        if let Some(hook) = &self.before_io {
            hook(op, key).await;
        }
    }

    async fn hook(
        &self,
        op: &str,
        key: &str,
        bytes: &[u8],
    ) -> Result<bool, axon_object_commit::StoreError> {
        use std::sync::atomic::Ordering::SeqCst;
        let act = (self.trigger)(op, key, bytes);
        if act == Act::Pass || self.fired.swap(true, SeqCst) {
            return Ok(true);
        }
        let record = axon_object_commit::StopRecordV1::new("ops-oncall", "hooked", 1);
        axon_object_commit::set_stop(self.inner.as_ref(), &self.authorized, &record).await?;
        match act {
            Act::StopAndFence | Act::StopFenceAndResume { .. } => {
                let report = axon_object_commit::fence_running(
                    self.inner.as_ref(),
                    &self.authorized,
                    &axon_object_commit::clock::SystemClock,
                    "stopped: hooked",
                )
                .await?;
                assert!(report.is_complete(), "{report:?}");
                if let Act::StopFenceAndResume { tombstones } = act {
                    assert_eq!(report.tombstoned.len(), tombstones, "{report:?}");
                    assert!(
                        report.cancelled.is_empty() && report.terminal.is_empty(),
                        "{report:?}"
                    );
                    assert_eq!(
                        axon_object_commit::read_stop(self.inner.as_ref(), &self.authorized)
                            .await?,
                        Some(record)
                    );
                    axon_object_commit::clear_stop(self.inner.as_ref(), &self.authorized).await?;
                } else {
                    assert_eq!(report.cancelled.len(), 1, "{report:?}");
                }
                Ok(true)
            }
            Act::StopThenLoseTheAck => {
                self.unreadable_records.store(true, SeqCst);
                Ok(false)
            }
            _ => Ok(true),
        }
    }
}

fn lost(op: &'static str, key: &str) -> axon_object_commit::StoreError {
    axon_object_commit::StoreError::Ambiguous {
        op,
        key: key.into(),
        message: "the acknowledgement was lost".into(),
    }
}

impl CommitStore for HookStore {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
        Box::pin(async move {
            self.before(axon_object_commit::Op::PutIfAbsent, key).await;
            if !self.hook("put_if_absent", key, &bytes).await? {
                return Err(lost("put_if_absent", key));
            }
            self.inner.put_if_absent(key, bytes).await
        })
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        max: u64,
    ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
        Box::pin(async move {
            self.before(axon_object_commit::Op::Get, key).await;
            if key.ends_with("_execution.json")
                && self
                    .unreadable_records
                    .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(axon_object_commit::StoreError::Failed {
                    op: "get",
                    key: key.into(),
                    message: "storage unavailable".into(),
                });
            }
            self.inner.get(key, max).await
        })
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        Box::pin(async move {
            self.before(axon_object_commit::Op::PutIfMatch, key).await;
            if !self.hook("put_if_match", key, &bytes).await? {
                return Err(lost("put_if_match", key));
            }
            if key.ends_with("_execution.json")
                && self
                    .unreadable_records
                    .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(lost("put_if_match", key));
            }
            self.inner.put_if_match(key, bytes, etag).await
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
        Box::pin(async move {
            self.before(axon_object_commit::Op::Delete, key).await;
            self.inner.delete(key).await
        })
    }
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "hooked".into()
    }
}

/// True for the publication CAS of an execution record.
pub fn publishing(op: &str, key: &str, bytes: &[u8]) -> bool {
    op == "put_if_match"
        && key.ends_with("_execution.json")
        && std::str::from_utf8(bytes).is_ok_and(|b| b.contains("\"Published\""))
}

/// Count task dispatches for one query while holding their HTTP responses.
pub struct TaskGate {
    pub id: &'static str,
    pub sent: tokio::sync::Semaphore,
    pub release: tokio::sync::Semaphore,
}
