use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use delta_runtime_support::{map_delta_error, run_on_runtime, validate_snapshot_version};
use deltalake::arrow::array::{Array, Int64Array};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use deltalake::datafusion::execution::object_store::{
    DefaultObjectStoreRegistry, ObjectStoreRegistry,
};
use deltalake::datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use deltalake::datafusion::execution::session_state::SessionStateBuilder;
use deltalake::datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use deltalake::datafusion::prelude::SessionContext;
use deltalake::logstore::{default_logstore, LogStoreRef};
use deltalake::DeltaTable;
use futures_util::stream::{self, BoxStream, StreamExt};
use object_store::{
    path::Path, prefix::PrefixStore, CopyOptions, DynObjectStore, GetOptions, GetResult,
    GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, RenameOptions, Result as ObjectStoreResult,
};
use query_contract::{QueryError, QueryErrorCode};
use serde::{Deserialize, Serialize};
use tokio::time::{timeout_at, Instant};
use url::{Host, Url};

use super::{
    invalid_query_request, map_datafusion_error, read_only_sql_options, runtime_target,
    PreparedTable,
};

pub const MANAGED_DELTA_FIXTURE_SQL: &str =
    "SELECT COUNT(*) AS row_count, SUM(amount) AS total_amount FROM axon_table";
pub const MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION: u8 = 1;
pub const MANAGED_DELTA_MAX_READ_BYTES: u64 = 64 * 1024 * 1024;
const MANAGED_DELTA_MAX_MEMORY_BYTES: usize = 1024 * 1024 * 1024;
const MANAGED_DELTA_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScopedS3Storage {
    pub bucket: String,
    pub prefix: String,
    pub endpoint: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<String>,
    #[serde(default)]
    pub allow_http: bool,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedDeltaFixtureRequest {
    pub protocol_version: u8,
    pub query_id: String,
    pub table_uri: String,
    pub snapshot_version: i64,
    pub storage: ScopedS3Storage,
}

/// Additive fixed actor workload. Both snapshots share one read budget and deadline.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedDeltaSnapshotsRequest {
    pub protocol_version: u8,
    pub query_id: String,
    pub table_uri: String,
    pub snapshot_versions: [i64; 2],
    pub storage: ScopedS3Storage,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ManagedDeltaSnapshot {
    pub version: i64,
    pub row_count: i64,
    pub total_amount: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ManagedDeltaSnapshotsResult {
    pub query_id: String,
    pub snapshots: [ManagedDeltaSnapshot; 2],
    /// Bytes reserved before storage requests; this is not measured physical I/O.
    pub read_budget_charged_bytes: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ManagedDeltaFixtureResponse {
    Ok {
        protocol_version: u8,
        query_id: String,
        snapshot_version: i64,
        row_count: i64,
        total_amount: i64,
    },
    Error {
        protocol_version: u8,
        query_id: Option<String>,
        code: QueryErrorCode,
        message: String,
    },
}

pub fn managed_delta_fixture_response(
    request: ManagedDeltaFixtureRequest,
) -> ManagedDeltaFixtureResponse {
    let query_id = (!request.query_id.trim().is_empty()).then(|| request.query_id.clone());
    match execute_managed_delta_fixture(request) {
        Ok(result) => ManagedDeltaFixtureResponse::Ok {
            protocol_version: MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION,
            query_id: result.query_id,
            snapshot_version: result.snapshot_version,
            row_count: result.row_count,
            total_amount: result.total_amount,
        },
        Err(error) => ManagedDeltaFixtureResponse::Error {
            protocol_version: MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION,
            query_id,
            code: error.code,
            message: error.message,
        },
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedDeltaFixtureResult {
    pub query_id: String,
    pub snapshot_version: i64,
    pub row_count: i64,
    pub total_amount: i64,
}

/// Execute the legacy fixed query against one explicit Delta version.
pub fn execute_managed_delta_fixture(
    request: ManagedDeltaFixtureRequest,
) -> Result<ManagedDeltaFixtureResult, QueryError> {
    if request.protocol_version != MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION {
        return Err(invalid_query_request(format!(
            "unsupported managed Delta executor protocol version {}",
            request.protocol_version
        )));
    }
    if request.query_id.trim().is_empty() {
        return Err(invalid_query_request("query_id must not be empty"));
    }
    validate_snapshot_version(Some(request.snapshot_version), runtime_target())?;
    let (location, path) = request.storage.table_location(&request.table_uri)?;
    run_on_runtime(
        async move {
            let meter = Arc::new(ReadBudget::default());
            let storage = &request.storage;
            let snapshot = with_deadline(|storage_deadline| async move {
                let store = storage.log_store(&location, path, meter, storage_deadline)?;
                execute_snapshot(store, &location, request.snapshot_version).await
            })
            .await
            .map_err(|error| storage.redact_error(error))?;
            Ok(ManagedDeltaFixtureResult {
                query_id: request.query_id,
                snapshot_version: snapshot.version,
                row_count: snapshot.row_count,
                total_amount: snapshot.total_amount,
            })
        },
        "managed Delta fixture runtime thread panicked",
        runtime_target(),
    )
}

/// Execute both actor snapshots within one deadline and storage-read budget.
pub fn execute_managed_delta_snapshots(
    request: ManagedDeltaSnapshotsRequest,
) -> Result<ManagedDeltaSnapshotsResult, QueryError> {
    if request.protocol_version != 2
        || request.snapshot_versions != [0, 1]
        || request.query_id.is_empty()
        || request.query_id.len() > 128
    {
        return Err(invalid_query_request("unsupported actor snapshot workload"));
    }
    let (location, path) = request.storage.table_location(&request.table_uri)?;
    run_on_runtime(
        async move {
            let meter = Arc::new(ReadBudget::default());
            let storage = &request.storage;
            let request_meter = Arc::clone(&meter);
            let snapshots = with_deadline(|storage_deadline| async move {
                let store = storage.log_store(&location, path, request_meter, storage_deadline)?;
                let [first, second] = request.snapshot_versions;
                Ok([
                    execute_snapshot(Arc::clone(&store), &location, first).await?,
                    execute_snapshot(store, &location, second).await?,
                ])
            })
            .await
            .map_err(|error| storage.redact_error(error))?;
            Ok(ManagedDeltaSnapshotsResult {
                query_id: request.query_id,
                snapshots,
                read_budget_charged_bytes: MANAGED_DELTA_MAX_READ_BYTES
                    - meter.remaining.load(Ordering::Acquire),
            })
        },
        "actor snapshot runtime thread panicked",
        runtime_target(),
    )
}

async fn with_deadline<T, F: Future<Output = Result<T, QueryError>>>(
    operation: impl FnOnce(Instant) -> F,
) -> Result<T, QueryError> {
    let deadline = Instant::now() + MANAGED_DELTA_TIMEOUT;
    // Give Delta Kernel's blocking readers time to receive the transport error and unwind.
    let storage_deadline = deadline - Duration::from_millis(250);
    match timeout_at(deadline, operation(storage_deadline)).await {
        Ok(Ok(result)) if Instant::now() < deadline => Ok(result),
        Ok(Err(error)) if Instant::now() < storage_deadline => Err(error),
        _ => Err(QueryError::new(
            QueryErrorCode::ExecutionFailed,
            "managed Delta execution exceeded its 30-second deadline",
            runtime_target(),
        )),
    }
}

async fn execute_snapshot(
    store: LogStoreRef,
    location: &Url,
    version: i64,
) -> Result<ManagedDeltaSnapshot, QueryError> {
    let mut table = DeltaTable::new(store, Default::default());
    table
        .load_version(version as u64)
        .await
        .map_err(|error| map_delta_error(error, runtime_target()))?;
    if table.version() != Some(version as u64) {
        return Err(invalid_query_request(
            "requested Delta snapshot was not loaded",
        ));
    }

    // Fixture verification must read the committed Parquet even if the log carries statistics.
    let optimizer_rules = PhysicalOptimizer::new()
        .rules
        .into_iter()
        .filter(|rule| rule.name() != "aggregate_statistics")
        .collect();
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_physical_optimizer_rules(optimizer_rules)
        .with_runtime_env(Arc::new(managed_execution_runtime()?))
        .build();
    let session = SessionContext::new_with_state(state);
    let prepared = PreparedTable::register(table, location.to_string(), session).await?;
    let batches = prepared
        .session
        .sql_with_options(MANAGED_DELTA_FIXTURE_SQL, read_only_sql_options())
        .await
        .map_err(map_datafusion_error)?
        .collect()
        .await
        .map_err(map_datafusion_error)?;
    let (row_count, total_amount) = fixture_aggregate(&batches)?;
    Ok(ManagedDeltaSnapshot {
        version: prepared.version,
        row_count,
        total_amount,
    })
}

fn managed_execution_runtime() -> Result<RuntimeEnv, QueryError> {
    let registry = Arc::new(DefaultObjectStoreRegistry::new());
    // Absolute Delta file references may not fall through to the host filesystem.
    registry
        .deregister_store(&Url::parse("file:///").expect("valid local filesystem URL"))
        .map_err(map_datafusion_error)?;
    RuntimeEnvBuilder::new()
        .with_object_store_registry(registry)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .with_memory_limit(MANAGED_DELTA_MAX_MEMORY_BYTES, 1.0)
        .build()
        .map_err(map_datafusion_error)
}

fn fixture_aggregate(batches: &[RecordBatch]) -> Result<(i64, i64), QueryError> {
    let batch = batches
        .first()
        .filter(|batch| batches.len() == 1 && batch.num_rows() == 1 && batch.num_columns() == 2)
        .ok_or_else(|| {
            invalid_query_request("managed Delta fixture returned an unexpected result shape")
        })?;
    let row_count = batch.column(0).as_any().downcast_ref::<Int64Array>();
    let total_amount = batch.column(1).as_any().downcast_ref::<Int64Array>();
    match (row_count, total_amount) {
        (Some(row_count), Some(total_amount))
            if !row_count.is_null(0) && !total_amount.is_null(0) =>
        {
            Ok((row_count.value(0), total_amount.value(0)))
        }
        _ => Err(QueryError::new(
            QueryErrorCode::ExecutionFailed,
            "managed Delta fixture returned null or non-Int64 aggregate values",
            runtime_target(),
        )),
    }
}

impl ScopedS3Storage {
    pub fn validate_table_uri(&self, table_uri: &str) -> Result<(), QueryError> {
        self.table_location(table_uri).map(|_| ())
    }

    fn table_location(&self, table_uri: &str) -> Result<(Url, Path), QueryError> {
        if [
            &self.bucket,
            &self.region,
            &self.access_key_id,
            &self.secret_access_key,
        ]
        .iter()
        .any(|value| value.trim().is_empty())
        {
            return Err(invalid_query_request(
                "managed S3 storage requires a bucket, region, and credentials",
            ));
        }
        let prefix = Path::parse(self.prefix.trim_matches('/'))
            .ok()
            .filter(|prefix| !prefix.as_ref().is_empty())
            .ok_or_else(|| {
                invalid_query_request("managed S3 storage requires a directory prefix")
            })?;
        let out_of_scope = || {
            security_error("managed Delta table URI is outside the authorized S3 bucket and prefix")
        };
        let table = Url::parse(table_uri.trim())
            .map_err(|_| invalid_query_request("invalid managed table URI"))?;
        let path = Path::from_url_path(table.path()).map_err(|_| out_of_scope())?;
        if table.scheme() != "s3"
            || table.host_str() != Some(self.bucket.as_str())
            || table.port().is_some()
            || !path.prefix_matches(&prefix)
            || has_url_metadata(&table)
        {
            return Err(out_of_scope());
        }
        let endpoint = Url::parse(&self.endpoint)
            .map_err(|_| invalid_query_request("invalid managed S3 endpoint"))?;
        let loopback = match endpoint.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            Some(Host::Domain(host)) => host == "localhost",
            None => false,
        };
        if endpoint.host().is_none()
            || has_url_metadata(&endpoint)
            || !(endpoint.scheme() == "https"
                || (endpoint.scheme() == "http" && self.allow_http && loopback))
        {
            return Err(security_error(
                "managed S3 endpoint must use HTTPS unless explicit loopback HTTP is enabled for MinIO",
            ));
        }
        Ok((table, path))
    }

    fn log_store(
        &self,
        table: &Url,
        path: Path,
        meter: Arc<ReadBudget>,
        deadline: Instant,
    ) -> Result<LogStoreRef, QueryError> {
        let mut builder = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(&self.bucket)
            .with_region(&self.region)
            .with_endpoint(&self.endpoint)
            .with_access_key_id(&self.access_key_id)
            .with_secret_access_key(&self.secret_access_key)
            .with_allow_http(self.allow_http);
        if let Some(token) = &self.session_token {
            builder = builder.with_token(token);
        }
        let store = builder
            .build()
            .map_err(|_| invalid_query_request("invalid managed S3 storage configuration"))?;
        let root: Arc<DynObjectStore> = Arc::new(MeteredObjectStore {
            inner: store,
            meter,
            scope: path.clone(),
            deadline,
        });
        Ok(default_logstore(
            Arc::new(PrefixStore::new(Arc::clone(&root), path)),
            root,
            table,
            &Default::default(),
        ))
    }

    fn redact_error(&self, mut error: QueryError) -> QueryError {
        for credential in [
            Some(self.access_key_id.as_str()),
            Some(self.secret_access_key.as_str()),
            self.session_token.as_deref(),
        ]
        .into_iter()
        .flatten()
        .filter(|value| !value.is_empty())
        {
            error.message = error.message.replace(credential, "[redacted]");
        }
        error
    }
}

fn has_url_metadata(url: &Url) -> bool {
    !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
}

fn security_error(message: &str) -> QueryError {
    QueryError::new(
        QueryErrorCode::SecurityPolicyViolation,
        message,
        runtime_target(),
    )
}

#[derive(Debug)]
struct ReadBudget {
    remaining: AtomicU64,
}

impl Default for ReadBudget {
    fn default() -> Self {
        Self {
            remaining: AtomicU64::new(MANAGED_DELTA_MAX_READ_BYTES),
        }
    }
}

impl ReadBudget {
    fn reserve(&self, bytes: u64) -> ObjectStoreResult<()> {
        self.remaining
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| remaining.checked_sub(bytes))
            .map_err(|remaining| object_store::Error::NotSupported {
                source: format!("managed Delta storage-read budget exceeded: requested {bytes} bytes with {remaining} remaining").into(),
            })?;
        Ok(())
    }
}

#[derive(Debug)]
struct MeteredObjectStore {
    inner: object_store::aws::AmazonS3,
    meter: Arc<ReadBudget>,
    scope: Path,
    deadline: Instant,
}

impl fmt::Display for MeteredObjectStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("managed Delta S3")
    }
}

impl MeteredObjectStore {
    fn check_scope(&self, location: Option<&Path>) -> ObjectStoreResult<()> {
        if location.is_some_and(|path| path.prefix_matches(&self.scope)) {
            return Ok(());
        }
        Err(object_store::Error::PermissionDenied {
            path: "managed Delta S3".to_owned(),
            source: "object lies outside the authorized table directory".into(),
        })
    }
}

fn read_only_error() -> object_store::Error {
    object_store::Error::NotSupported {
        source: "managed Delta S3 is read-only".into(),
    }
}

async fn before_storage_deadline<T>(
    deadline: Instant,
    operation: impl Future<Output = T>,
) -> ObjectStoreResult<T> {
    let expired = || object_store::Error::Generic {
        store: "managed Delta S3",
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "managed Delta storage deadline elapsed",
        )),
    };
    if Instant::now() >= deadline {
        return Err(expired());
    }
    timeout_at(deadline, operation).await.map_err(|_| expired())
}

fn bounded_stream<T: Send + 'static>(
    items: BoxStream<'static, ObjectStoreResult<T>>,
    deadline: Instant,
) -> BoxStream<'static, ObjectStoreResult<T>> {
    stream::try_unfold(items, move |mut items| async move {
        let item = before_storage_deadline(deadline, items.next())
            .await?
            .transpose()?;
        Ok(item.map(|item| (item, items)))
    })
    .boxed()
}

#[async_trait]
impl ObjectStore for MeteredObjectStore {
    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        Err(read_only_error())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        Err(read_only_error())
    }

    async fn get_opts(
        &self,
        location: &Path,
        mut options: GetOptions,
    ) -> ObjectStoreResult<GetResult> {
        self.check_scope(Some(location))?;
        if options.head {
            return before_storage_deadline(self.deadline, self.inner.get_opts(location, options))
                .await?;
        }
        let meta = before_storage_deadline(
            self.deadline,
            self.inner.get_opts(
                location,
                GetOptions {
                    range: None,
                    head: true,
                    ..options.clone()
                },
            ),
        )
        .await??
        .meta;
        let range = match &options.range {
            Some(range) => {
                range
                    .as_range(meta.size)
                    .map_err(|error| object_store::Error::Generic {
                        store: "managed Delta S3",
                        source: Box::new(error),
                    })?
            }
            None => 0..meta.size,
        };
        // The payload must come from the same object identity used to calculate the charge.
        if let Some(etag) = meta
            .e_tag
            .filter(|tag| !tag.is_empty() && !tag.starts_with("W/"))
        {
            options.if_match = Some(etag);
        } else if options.version.is_none() {
            return Err(object_store::Error::NotSupported {
                source: "managed Delta metering requires an object version or strong ETag".into(),
            });
        }
        self.meter.reserve(range.end - range.start)?;
        let mut result =
            before_storage_deadline(self.deadline, self.inner.get_opts(location, options))
                .await??;
        if result.range != range || result.meta.size != meta.size {
            return Err(object_store::Error::Generic {
                store: "managed Delta S3",
                source: "object response does not match the reserved read".into(),
            });
        }
        if let GetResultPayload::Stream(body) = result.payload {
            result.payload = GetResultPayload::Stream(bounded_stream(body, self.deadline));
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<Path>>,
    ) -> BoxStream<'static, ObjectStoreResult<Path>> {
        locations
            .map(|location| location.and_then(|_| Err(read_only_error())))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        match self.check_scope(prefix) {
            Ok(()) => bounded_stream(self.inner.list(prefix), self.deadline),
            Err(error) => Box::pin(stream::once(async { Err(error) })),
        }
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        match self
            .check_scope(prefix)
            .and_then(|()| self.check_scope(Some(offset)))
        {
            Ok(()) => bounded_stream(self.inner.list_with_offset(prefix, offset), self.deadline),
            Err(error) => Box::pin(stream::once(async { Err(error) })),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.check_scope(prefix)?;
        before_storage_deadline(self.deadline, self.inner.list_with_delimiter(prefix)).await?
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> ObjectStoreResult<()> {
        Err(read_only_error())
    }

    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> ObjectStoreResult<()> {
        Err(read_only_error())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltalake::datafusion::execution::memory_pool::MemoryConsumer;

    #[test]
    fn managed_runtime_rejects_engine_reservations_above_one_gibibyte() {
        let runtime = managed_execution_runtime().unwrap();
        let reservation = MemoryConsumer::new("managed-ceiling").register(&runtime.memory_pool);
        reservation
            .try_grow(MANAGED_DELTA_MAX_MEMORY_BYTES)
            .unwrap();
        assert!(reservation.try_grow(1).is_err());
    }

    #[test]
    fn shared_read_budget_rejects_a_read_before_delegation() {
        let budget = Arc::new(ReadBudget::default());
        budget.reserve(MANAGED_DELTA_MAX_READ_BYTES / 2).unwrap();
        let next_snapshot = Arc::clone(&budget);
        assert!(next_snapshot
            .reserve(MANAGED_DELTA_MAX_READ_BYTES / 2 + 1)
            .is_err());
        next_snapshot
            .reserve(MANAGED_DELTA_MAX_READ_BYTES / 2)
            .unwrap();
    }
}
