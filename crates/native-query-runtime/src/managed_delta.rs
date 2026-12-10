//! Sealed managed Delta executor for one fixed aggregate over an explicit committed snapshot.
//!
//! # Storage invariant
//!
//! Every URL that reaches a Delta Kernel handler in this process either passed
//! [`scoped_engine::ManagedScope::admits`] (`s3://<bucket>/<table root>/...` with no port,
//! userinfo, query or fragment, and inside the table root under both of Kernel's key derivations)
//! or was resolved by the sealed DataFusion registry, which maps only `s3://<bucket>` to the
//! metered root store. Admitted URLs are never `http(s)` and never carry a query, so Kernel's
//! presigned-URL branches (`DefaultParquetHandler::read_parquet_footer`, `read_parquet_files`
//! through `PresignedUrlOpener`, and `ObjectStoreStorageHandler::read_files`), which fetch with a
//! fresh reqwest client outside every store wrapper, can never run. That holds whatever a
//! checkpoint sidecar or add action names. Writes are refused. Every refusal is a typed sentinel
//! from [`guard`] whose message never contains the refused URL.
//!
//! The metered store additionally confines every object key to the table directory, charges the
//! shared read budget before each payload GET, pins the payload to the measured object identity,
//! and fails a body that streams more or fewer bytes than were reserved.

use std::error::Error as StdError;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use delta_runtime_support::{map_delta_error, run_on_runtime, validate_snapshot_version};
use deltalake::arrow::array::{Array, Int64Array};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::datafusion::common::DataFusionError;
use deltalake::datafusion::datasource::physical_plan::{FileScanConfig, ParquetSource};
use deltalake::datafusion::datasource::source::DataSourceExec;
use deltalake::datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use deltalake::datafusion::execution::object_store::ObjectStoreRegistry;
use deltalake::datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use deltalake::datafusion::execution::session_state::SessionStateBuilder;
use deltalake::datafusion::physical_optimizer::optimizer::{
    PhysicalOptimizer, PhysicalOptimizerRule,
};
use deltalake::datafusion::physical_plan::{
    collect, visit_execution_plan, ExecutionPlan, ExecutionPlanVisitor,
};
use deltalake::datafusion::prelude::SessionContext;
use deltalake::logstore::LogStoreRef;
use deltalake::{DeltaTable, DeltaTableError};
use futures_util::stream::{self, BoxStream, StreamExt};
use object_store::{
    path::Path, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, Result as ObjectStoreResult,
};
use query_contract::{QueryError, QueryErrorCode};
use serde::{Deserialize, Serialize};
use tokio::time::{timeout_at, Instant};
use url::{Host, Url};

use self::guard::{
    classify_chain, corrupt_unless_typed, has_parquet_decode_error, limit_error, violation_error,
    ManagedLimit, ManagedStorageFault, ManagedStorageViolation, ViolationLatch,
};
use self::scoped_engine::ManagedScope;
use self::scoped_log_store::ScopedLogStore;
use super::{
    invalid_query_request, map_datafusion_error, read_only_sql_options, runtime_target,
    PreparedTable,
};

mod guard;
mod scoped_engine;
mod scoped_log_store;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

pub const MANAGED_DELTA_FIXTURE_SQL: &str =
    "SELECT COUNT(*) AS row_count, SUM(amount) AS total_amount FROM axon_table";
pub const MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION: u8 = 1;
pub const MANAGED_DELTA_MAX_READ_BYTES: u64 = 64 * 1024 * 1024;
const MANAGED_DELTA_MAX_MEMORY_BYTES: usize = 1024 * 1024 * 1024;
const MANAGED_DELTA_TIMEOUT: Duration = Duration::from_secs(30);
/// Gives Delta Kernel's blocking readers time to receive the transport error and unwind.
const STORAGE_DEADLINE_MARGIN: Duration = Duration::from_millis(250);
const MANAGED_STORE: &str = "managed Delta S3";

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
    fixture_response(query_id, execute_managed_delta_fixture(request))
}

fn fixture_response(
    query_id: Option<String>,
    result: Result<ManagedDeltaFixtureResult, QueryError>,
) -> ManagedDeltaFixtureResponse {
    match result {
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
    execute_fixture(request, ScopedS3Storage::build_inner)
}

/// Execute both actor snapshots within one deadline and storage-read budget.
pub fn execute_managed_delta_snapshots(
    request: ManagedDeltaSnapshotsRequest,
) -> Result<ManagedDeltaSnapshotsResult, QueryError> {
    execute_snapshots(request, ScopedS3Storage::build_inner)
}

#[cfg(test)]
pub(crate) fn execute_managed_delta_fixture_with_store(
    request: ManagedDeltaFixtureRequest,
    inner: Arc<dyn ObjectStore>,
) -> Result<ManagedDeltaFixtureResult, QueryError> {
    execute_fixture(request, move |_| Ok(inner))
}

#[cfg(test)]
pub(crate) fn execute_managed_delta_snapshots_with_store(
    request: ManagedDeltaSnapshotsRequest,
    inner: Arc<dyn ObjectStore>,
) -> Result<ManagedDeltaSnapshotsResult, QueryError> {
    execute_snapshots(request, move |_| Ok(inner))
}

fn execute_fixture<F>(
    request: ManagedDeltaFixtureRequest,
    store_factory: F,
) -> Result<ManagedDeltaFixtureResult, QueryError>
where
    F: FnOnce(&ScopedS3Storage) -> Result<Arc<dyn ObjectStore>, QueryError> + Send + 'static,
{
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
            let latch = Arc::new(ViolationLatch::default());
            let storage = &request.storage;
            let result = with_deadline({
                let (meter, latch) = (Arc::clone(&meter), Arc::clone(&latch));
                move |storage_deadline| async move {
                    let store = managed_log_store(
                        store_factory(storage)?,
                        &location,
                        path,
                        &storage.bucket,
                        Arc::clone(&meter),
                        storage_deadline,
                        latch,
                    )?;
                    execute_snapshot(&store, &meter, &location, request.snapshot_version).await
                }
            })
            .await;
            let snapshot =
                enforce(&latch, &meter, result).map_err(|error| storage.redact_error(error))?;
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

fn execute_snapshots<F>(
    request: ManagedDeltaSnapshotsRequest,
    store_factory: F,
) -> Result<ManagedDeltaSnapshotsResult, QueryError>
where
    F: FnOnce(&ScopedS3Storage) -> Result<Arc<dyn ObjectStore>, QueryError> + Send + 'static,
{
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
            // One log store, meter and latch serve both snapshots.
            let meter = Arc::new(ReadBudget::default());
            let latch = Arc::new(ViolationLatch::default());
            let storage = &request.storage;
            let result = with_deadline({
                let (meter, latch) = (Arc::clone(&meter), Arc::clone(&latch));
                move |storage_deadline| async move {
                    let store = managed_log_store(
                        store_factory(storage)?,
                        &location,
                        path,
                        &storage.bucket,
                        Arc::clone(&meter),
                        storage_deadline,
                        latch,
                    )?;
                    let [first, second] = request.snapshot_versions;
                    Ok([
                        execute_snapshot(&store, &meter, &location, first).await?,
                        execute_snapshot(&store, &meter, &location, second).await?,
                    ])
                }
            })
            .await;
            let snapshots =
                enforce(&latch, &meter, result).map_err(|error| storage.redact_error(error))?;
            Ok(ManagedDeltaSnapshotsResult {
                query_id: request.query_id,
                snapshots,
                read_budget_charged_bytes: meter.charged(),
            })
        },
        "actor snapshot runtime thread panicked",
        runtime_target(),
    )
}

async fn with_deadline<T, F: Future<Output = Result<T, QueryError>>>(
    operation: impl FnOnce(Instant) -> F,
) -> Result<T, QueryError> {
    with_deadline_after(MANAGED_DELTA_TIMEOUT, operation).await
}

async fn with_deadline_after<T, F: Future<Output = Result<T, QueryError>>>(
    timeout: Duration,
    operation: impl FnOnce(Instant) -> F,
) -> Result<T, QueryError> {
    let deadline = Instant::now() + timeout;
    let storage_deadline = deadline - STORAGE_DEADLINE_MARGIN;
    match timeout_at(deadline, operation(storage_deadline)).await {
        Ok(Ok(result)) if Instant::now() < deadline => Ok(result),
        Ok(Err(error)) if Instant::now() < storage_deadline => Err(error),
        _ => Err(limit_error(ManagedLimit::ExecutionDeadline)),
    }
}

/// Applies request-wide outcomes that a layer may have hidden from the returned error.
///
/// A recorded scope or write violation outranks every other outcome, including the deadline. An
/// out-of-scope access that some layer swallowed may mean a partial snapshot, so it also fails a
/// result that looks successful. An exhausted read budget names a failure whose typed error a
/// lower layer turned into text.
fn enforce<T>(
    latch: &ViolationLatch,
    meter: &ReadBudget,
    result: Result<T, QueryError>,
) -> Result<T, QueryError> {
    match result {
        Ok(_) if latch.out_of_scope() => Err(violation_error(ManagedStorageViolation::OutOfScope)),
        Ok(value) => Ok(value),
        Err(error) => Err(match latch.any() {
            Some(violation) => violation_error(violation),
            None if error.code != QueryErrorCode::ResourceExhausted && meter.exhausted() => {
                limit_error(ManagedLimit::StorageReadBudget)
            }
            None => error,
        }),
    }
}

async fn execute_snapshot(
    store: &Arc<ScopedLogStore>,
    meter: &ReadBudget,
    location: &Url,
    version: i64,
) -> Result<ManagedDeltaSnapshot, QueryError> {
    let delta = |error| classify_delta(error, meter);
    let datafusion = |error| classify_datafusion(error, meter);
    let mut table = DeltaTable::new(Arc::clone(store) as LogStoreRef, Default::default());
    table.load_version(version as u64).await.map_err(delta)?;
    if table.version() != Some(version as u64) {
        return Err(invalid_query_request(
            "requested Delta snapshot was not loaded",
        ));
    }
    ensure_amount_is_a_data_column(&table, meter)?;

    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_physical_optimizer_rules(managed_optimizer_rules()?)
        .with_runtime_env(Arc::new(managed_execution_runtime(store.registry())?))
        .build();
    let session = SessionContext::new_with_state(state);
    let prepared = PreparedTable::register(table, location.to_string(), session).await?;
    let frame = prepared
        .session
        .sql_with_options(MANAGED_DELTA_FIXTURE_SQL, read_only_sql_options())
        .await
        .map_err(datafusion)?;
    let task_context = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await.map_err(datafusion)?;
    ensure_parquet_scan(plan.as_ref())?;
    let batches = collect(plan, task_context).await.map_err(datafusion)?;
    let (row_count, total_amount) = fixture_aggregate(&batches)?;
    Ok(ManagedDeltaSnapshot {
        version: prepared.version,
        row_count,
        total_amount,
    })
}

/// Fixture verification must read the committed Parquet even if the log carries statistics.
fn managed_optimizer_rules() -> Result<Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>, QueryError>
{
    let rules = PhysicalOptimizer::new().rules;
    let available = rules.len();
    let kept: Vec<_> = rules
        .into_iter()
        .filter(|rule| rule.name() != "aggregate_statistics")
        .collect();
    // A renamed rule would otherwise leave the statistics shortcut silently enabled.
    if kept.len() + 1 != available {
        return Err(QueryError::new(
            QueryErrorCode::ExecutionFailed,
            "managed Delta executor could not disable the aggregate_statistics optimizer rule",
            runtime_target(),
        ));
    }
    Ok(kept)
}

/// delta-rs answers projections of partition columns from log metadata (`DeltaScanMetaExec`).
fn ensure_amount_is_a_data_column(
    table: &DeltaTable,
    meter: &ReadBudget,
) -> Result<(), QueryError> {
    let snapshot = table
        .snapshot()
        .map_err(|error| classify_delta(error, meter))?;
    if snapshot
        .metadata()
        .partition_columns()
        .iter()
        .any(|column| column.eq_ignore_ascii_case("amount"))
    {
        return Err(QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            "managed Delta fixture requires amount to be a data column, not a partition column",
            runtime_target(),
        ));
    }
    Ok(())
}

#[derive(Default)]
struct ScanShape {
    parquet_scans: usize,
    metadata_answers: usize,
}

impl ExecutionPlanVisitor for ScanShape {
    type Error = std::convert::Infallible;

    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> Result<bool, Self::Error> {
        if matches!(plan.name(), "DeltaScanMetaExec" | "PlaceholderRowExec") {
            self.metadata_answers += 1;
        }
        if plan
            .as_any()
            .downcast_ref::<DataSourceExec>()
            .and_then(|exec| exec.data_source().as_any().downcast_ref::<FileScanConfig>())
            .is_some_and(|config| {
                config
                    .file_source()
                    .as_any()
                    .downcast_ref::<ParquetSource>()
                    .is_some()
            })
        {
            self.parquet_scans += 1;
        }
        Ok(true)
    }
}

/// The plan must read committed Parquet; no node may answer the aggregate from metadata.
fn ensure_parquet_scan(plan: &dyn ExecutionPlan) -> Result<(), QueryError> {
    let mut shape = ScanShape::default();
    if let Err(never) = visit_execution_plan(plan, &mut shape) {
        match never {}
    }
    if shape.parquet_scans == 0 || shape.metadata_answers > 0 {
        return Err(QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            "managed Delta fixture plan must read the committed Parquet files",
            runtime_target(),
        ));
    }
    Ok(())
}

/// Maps an engine error for one request.
///
/// A Parquet decoding failure is reported as a corrupt object only when the chain shows one and no
/// storage request in this request failed: DataFusion flattens errors met while fetching a footer
/// into `ParquetError` text, so a transport failure there looks like a decoding failure.
fn classify_delta(error: DeltaTableError, meter: &ReadBudget) -> QueryError {
    if let Some(classified) = classify_chain(&error) {
        return classified;
    }
    let corrupt = has_parquet_decode_error(&error) && !meter.inner_failed();
    corrupt_unless_typed(corrupt, map_delta_error(error, runtime_target()))
}

fn classify_datafusion(error: DataFusionError, meter: &ReadBudget) -> QueryError {
    if let Some(classified) = classify_chain(&error) {
        return classified;
    }
    let corrupt = has_parquet_decode_error(&error) && !meter.inner_failed();
    corrupt_unless_typed(corrupt, map_datafusion_error(error))
}

fn managed_execution_runtime(
    registry: Arc<dyn ObjectStoreRegistry>,
) -> Result<RuntimeEnv, QueryError> {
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
        // Kernel derives keys with both `Path::from_url_path` and `Path::from`, and the scoped
        // engine admits a URL only if both stay inside the table root. A root on which they
        // disagree (percent escapes, or characters such as `~` or `[` that only `Path::from`
        // escapes) could never be read, so it is refused here.
        if table.scheme() != "s3"
            || table.host_str() != Some(self.bucket.as_str())
            || table.port().is_some()
            || !path.prefix_matches(&prefix)
            || has_url_metadata(&table)
            || Path::from(table.path()) != path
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

    fn build_inner(&self) -> Result<Arc<dyn ObjectStore>, QueryError> {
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
        Ok(Arc::new(store))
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

/// Wraps `inner` in the metered, table-scoped store and builds the request's sealed log store.
fn managed_log_store(
    inner: Arc<dyn ObjectStore>,
    table: &Url,
    path: Path,
    bucket: &str,
    meter: Arc<ReadBudget>,
    deadline: Instant,
    latch: Arc<ViolationLatch>,
) -> Result<Arc<ScopedLogStore>, QueryError> {
    let root: Arc<dyn ObjectStore> = Arc::new(MeteredObjectStore {
        inner,
        meter,
        scope: path.clone(),
        deadline,
        latch: Arc::clone(&latch),
    });
    let scope = Arc::new(ManagedScope {
        bucket: bucket.to_owned(),
        table_root: path,
        latch,
    });
    Ok(Arc::new(ScopedLogStore::try_new(root, table, scope)?))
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

fn storage_error(source: impl StdError + Send + Sync + 'static) -> object_store::Error {
    object_store::Error::Generic {
        store: MANAGED_STORE,
        source: Box::new(source),
    }
}

fn permission_denied(violation: ManagedStorageViolation) -> object_store::Error {
    object_store::Error::PermissionDenied {
        path: MANAGED_STORE.to_owned(),
        source: Box::new(violation),
    }
}

/// The request's shared storage-read budget, plus what its metered reads observed.
#[derive(Debug)]
struct ReadBudget {
    limit: u64,
    remaining: AtomicU64,
    exhausted: AtomicBool,
    inner_failed: AtomicBool,
}

impl Default for ReadBudget {
    fn default() -> Self {
        Self::new(MANAGED_DELTA_MAX_READ_BYTES)
    }
}

impl ReadBudget {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            remaining: AtomicU64::new(limit),
            exhausted: AtomicBool::new(false),
            inner_failed: AtomicBool::new(false),
        }
    }

    /// Records a failure of the inner store other than a missing object (an absent
    /// `_last_checkpoint` is routine), because a reader may later flatten it into Parquet error
    /// text that would otherwise read as a corrupt object.
    fn observe<T>(&self, result: ObjectStoreResult<T>) -> ObjectStoreResult<T> {
        if matches!(&result, Err(error) if !matches!(error, object_store::Error::NotFound { .. })) {
            self.inner_failed.store(true, Ordering::Release);
        }
        result
    }

    fn inner_failed(&self) -> bool {
        self.inner_failed.load(Ordering::Acquire)
    }

    fn reserve(&self, bytes: u64) -> ObjectStoreResult<()> {
        self.remaining
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(bytes)
            })
            .map(|_| ())
            .map_err(|_| {
                self.exhausted.store(true, Ordering::Release);
                storage_error(ManagedLimit::StorageReadBudget)
            })
    }

    fn exhausted(&self) -> bool {
        self.exhausted.load(Ordering::Acquire)
    }

    fn charged(&self) -> u64 {
        self.limit - self.remaining.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
struct MeteredObjectStore {
    inner: Arc<dyn ObjectStore>,
    meter: Arc<ReadBudget>,
    scope: Path,
    deadline: Instant,
    latch: Arc<ViolationLatch>,
}

impl fmt::Display for MeteredObjectStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(MANAGED_STORE)
    }
}

impl MeteredObjectStore {
    fn check_scope(&self, location: Option<&Path>) -> ObjectStoreResult<()> {
        if location.is_some_and(|path| path.prefix_matches(&self.scope)) {
            return Ok(());
        }
        Err(permission_denied(
            self.latch.trip(ManagedStorageViolation::OutOfScope),
        ))
    }

    fn read_only_error(&self) -> object_store::Error {
        permission_denied(self.latch.trip(ManagedStorageViolation::ReadOnly))
    }

    /// Awaits one inner-store call within the storage deadline, recording its failure.
    async fn call_inner<T>(
        &self,
        operation: impl Future<Output = ObjectStoreResult<T>>,
    ) -> ObjectStoreResult<T> {
        self.meter
            .observe(before_storage_deadline(self.deadline, operation).await?)
    }

    /// Bounds an inner-store stream by the storage deadline, recording each failed item.
    fn observed_stream<T: Send + 'static>(
        &self,
        items: BoxStream<'static, ObjectStoreResult<T>>,
    ) -> BoxStream<'static, ObjectStoreResult<T>> {
        let meter = Arc::clone(&self.meter);
        bounded_stream(
            items.map(move |item| meter.observe(item)).boxed(),
            self.deadline,
        )
    }
}

async fn before_storage_deadline<T>(
    deadline: Instant,
    operation: impl Future<Output = T>,
) -> ObjectStoreResult<T> {
    let expired = || storage_error(ManagedLimit::StorageDeadline);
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

/// Enforces the reserved length on the body itself, whichever object_store client produced it:
/// it fails as soon as the body passes `expected` bytes, and at its end if it fell short.
fn exact_length(
    body: BoxStream<'static, ObjectStoreResult<Bytes>>,
    expected: u64,
) -> BoxStream<'static, ObjectStoreResult<Bytes>> {
    stream::try_unfold((body, 0_u64), move |(mut body, received)| async move {
        match body.next().await.transpose()? {
            Some(chunk) => {
                let received = received
                    .checked_add(chunk.len() as u64)
                    .filter(|received| *received <= expected)
                    .ok_or_else(|| storage_error(ManagedStorageFault::BodyTooLong))?;
                Ok(Some((chunk, (body, received))))
            }
            None if received == expected => Ok(None),
            None => Err(storage_error(ManagedStorageFault::TruncatedBody)),
        }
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
        Err(self.read_only_error())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        Err(self.read_only_error())
    }

    async fn get_opts(
        &self,
        location: &Path,
        mut options: GetOptions,
    ) -> ObjectStoreResult<GetResult> {
        self.check_scope(Some(location))?;
        if options.head {
            return self
                .call_inner(self.inner.get_opts(location, options))
                .await;
        }
        let meta = self
            .call_inner(self.inner.get_opts(
                location,
                GetOptions {
                    range: None,
                    head: true,
                    ..options.clone()
                },
            ))
            .await?
            .meta;
        let range = match &options.range {
            Some(range) => range
                .as_range(meta.size)
                .map_err(|_| storage_error(ManagedStorageFault::SizeMismatch))?,
            None => 0..meta.size,
        };
        // `as_range` clamps a bounded range that runs past the end; callers derive bounded
        // ranges from the committed file size, so a shorter object does not match it.
        if matches!(&options.range, Some(GetRange::Bounded(requested)) if *requested != range) {
            return Err(storage_error(ManagedStorageFault::SizeMismatch));
        }
        // The payload must come from the same object identity used to calculate the charge.
        if let Some(etag) = meta
            .e_tag
            .filter(|tag| !tag.is_empty() && !tag.starts_with("W/"))
        {
            options.if_match = Some(etag);
        } else if options.version.is_none() {
            return Err(storage_error(ManagedStorageFault::MissingObjectIdentity));
        }
        self.meter.reserve(range.end - range.start)?;
        let mut result = self
            .call_inner(self.inner.get_opts(location, options))
            .await?;
        if result.range != range || result.meta.size != meta.size {
            return Err(storage_error(ManagedStorageFault::SizeMismatch));
        }
        let GetResultPayload::Stream(body) = result.payload else {
            return Err(storage_error(ManagedStorageFault::UnsupportedPayload));
        };
        let meter = Arc::clone(&self.meter);
        let body = body.map(move |chunk| meter.observe(chunk)).boxed();
        result.payload = GetResultPayload::Stream(bounded_stream(
            exact_length(body, range.end - range.start),
            self.deadline,
        ));
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<Path>>,
    ) -> BoxStream<'static, ObjectStoreResult<Path>> {
        let latch = Arc::clone(&self.latch);
        locations
            .map(move |location| {
                location.and_then(|_| {
                    Err(permission_denied(
                        latch.trip(ManagedStorageViolation::ReadOnly),
                    ))
                })
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        match self.check_scope(prefix) {
            Ok(()) => self.observed_stream(self.inner.list(prefix)),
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
            Ok(()) => self.observed_stream(self.inner.list_with_offset(prefix, offset)),
            Err(error) => Box::pin(stream::once(async { Err(error) })),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.check_scope(prefix)?;
        self.call_inner(self.inner.list_with_delimiter(prefix))
            .await
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> ObjectStoreResult<()> {
        Err(self.read_only_error())
    }

    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> ObjectStoreResult<()> {
        Err(self.read_only_error())
    }
}
