//! DataFusion-backed browser query session for UI/runtime builds.
//!
//! This crate is intentionally separate from `wasm-query-session`, which keeps the legacy narrow
//! custom runtime isolated for compatibility and eventual removal.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow_schema::{TimeUnit, DECIMAL128_MAX_PRECISION};
use query_contract::{
    BrowserHttpParquetDatasetDescriptor, BrowserHttpSnapshotDescriptor, CapabilityReport,
    ExecutionTarget, FallbackReason, PageIndexMode, ParquetInspectionSummary, PartitionColumnType,
    QueryError, QueryErrorCode, QueryMetricsSummary, QueryRequest, QueryResponse, QueryResultPage,
    QueryRuntimeLimits, MAX_QUERY_RESULT_PAGE_LIMIT,
};
use sqlparser::ast::helpers::attached_token::AttachedToken;
use sqlparser::ast::{
    Distinct as SqlDistinct, Expr as SqlExpr, GroupByExpr, Ident, LimitClause as SqlLimitClause,
    Offset as SqlOffset, OffsetRows as SqlOffsetRows, OrderByKind as SqlOrderByKind,
    Query as SqlQuery, Select, SelectFlavor, SelectItem, SetExpr as SqlSetExpr,
    Statement as SqlStatement, TableAlias, TableFactor as SqlTableFactor,
    TableWithJoins as SqlTableWithJoins, Value as SqlValue, Visit, Visitor,
    WildcardAdditionalOptions, WindowType as SqlWindowType,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use tokio::sync::Notify;
mod arrow_ipc_table;
pub use arrow_ipc_table::{
    ArrowIpcTableLimits, ArrowIpcTableSummary, DEFAULT_ARROW_IPC_TABLE_AGGREGATE_RETAINED_BYTES,
    DEFAULT_ARROW_IPC_TABLE_MAX_INPUT_BYTES, DEFAULT_ARROW_IPC_TABLE_MAX_RETAINED_BYTES,
    DEFAULT_ARROW_IPC_TABLE_MAX_ROWS,
};

use wasm_datafusion_poc::{
    parquet_type_reads_as, BrowserQueryCancellation, CursorFault, DataFusionIpcCursor,
    DataFusionScanMetricsSummary, DeltaTableDescriptor, DeltaTableFieldDataType, DeltaTableSchema,
    DeltaTableSchemaField, IpcCursorItem, QueryCancelHandle, QueryTerminal, WasmDataFusionEngine,
};
pub use wasm_datafusion_poc::{
    resolve_kernel_snapshot, ArrowIpcPhase, BrowserDataFusionMemoryMetrics, IpcCursorMetrics,
    IpcPreview, IpcStreamLimits, IpcTransportChunk, KernelReplayUsage, ManifestLogObject,
    QueryTerminalStatus,
};
use wasm_parquet_engine::column_path_may_hold;
use wasm_query_runtime::{
    runtime_target, BootstrappedBrowserFile, BootstrappedBrowserSnapshot, BrowserExecutionBudget,
    BrowserParquetConvertedType, BrowserParquetField, BrowserParquetLogicalType,
    BrowserParquetPhysicalType, BrowserParquetRepetition, BrowserParquetTimeUnit,
    BrowserPrebootstrapPruningSummary, BrowserRuntimeConfig, BrowserRuntimeInstant,
    BrowserRuntimeSession, MaterializedBrowserSnapshot, PrebootstrappedBrowserSnapshot,
    RuntimeArrowIpcResult,
};

pub const OWNER: &str = "Runtime / engine team";
pub const RESPONSIBILITY: &str =
    "DataFusion-backed browser session for UI/runtime builds over browser-safe descriptors.";
const PARQUET_DATASET_RUNTIME_VERSION: i64 = 0;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BrowserDataFusionQueryBudget {
    pub max_scan_bytes: Option<u64>,
    pub max_scan_overfetch_bytes: Option<u64>,
    pub max_output_ipc_bytes: Option<u64>,
    pub max_batches_in_flight: Option<usize>,
    pub max_rows_returned: Option<u64>,
}

impl From<BrowserDataFusionQueryBudget> for wasm_datafusion_poc::BrowserQueryBudget {
    fn from(budget: BrowserDataFusionQueryBudget) -> Self {
        Self {
            max_scan_bytes: budget.max_scan_bytes,
            max_scan_overfetch_bytes: budget.max_scan_overfetch_bytes,
            max_output_ipc_bytes: budget.max_output_ipc_bytes,
            max_batches_in_flight: budget.max_batches_in_flight,
            max_rows_returned: budget.max_rows_returned,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BrowserDataFusionSessionQueryResult {
    pub response: QueryResponse,
    pub runtime_result: RuntimeArrowIpcResult,
}

#[derive(Clone, Debug, PartialEq)]
pub enum BrowserDataFusionIpcCursorItem {
    Chunk(IpcTransportChunk),
    Terminal(BrowserDataFusionQueryTerminal),
}

#[derive(Clone, Debug, PartialEq)]
pub struct BrowserDataFusionQueryTerminal {
    pub status: QueryTerminalStatus,
    pub error: Option<QueryError>,
    pub response: Option<QueryResponse>,
    pub row_count: u64,
    pub encoded_bytes: u64,
    pub preview: IpcPreview,
    pub cursor_metrics: IpcCursorMetrics,
    pub memory_metrics: BrowserDataFusionMemoryMetrics,
    /// Set for a successful query that requested a result page.
    pub result_page: Option<BrowserDataFusionResultPageOrder>,
}

/// How the rows of a result page are ordered. Each page re-runs the statement with its own LIMIT
/// and OFFSET, so a later page continues an earlier one only if both runs put the same rows before
/// the boundary between them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BrowserDataFusionResultPageOrder {
    /// No query block has an ORDER BY and no window sorts its input, so rows arrive in the scan
    /// order of the single target partition at every OFFSET.
    Unordered,
    /// The statement sorts rows, and a run with a deeper LIMIT can order rows that tie on the sort
    /// key differently. The next page continues this one only if the rows on either side of the
    /// boundary differ in a leading ORDER BY key. `key_columns` are the output column indexes of
    /// the leading top-level ORDER BY keys, up to the first key that is not a plain output column;
    /// it is empty when no key can be compared that way.
    Ordered { key_columns: Vec<usize> },
}

pub struct BrowserDataFusionIpcCursor {
    cursor: DataFusionIpcCursor,
    completion: Option<BrowserDataFusionCursorCompletion>,
    result_page_order: Option<DataFusionResultPageOrderKeys>,
}

#[derive(Clone, Debug)]
pub struct BrowserDataFusionCursorCancellation {
    cancellation: QueryCancelHandle,
}

impl BrowserDataFusionCursorCancellation {
    pub fn cancel(&self) {
        self.cancellation.cancel();
    }

    pub fn cancel_for_deadline(&self) {
        self.cancellation.cancel_for_deadline();
    }
}

impl std::fmt::Debug for BrowserDataFusionIpcCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrowserDataFusionIpcCursor")
            .field("cursor", &self.cursor)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
struct BrowserDataFusionCursorCompletion {
    capabilities: CapabilityReport,
    fallback_file_count: u64,
    footer_reads: Option<u64>,
    bootstrap_range_read_metrics: wasm_parquet_engine::ParquetRangeReadMetrics,
    snapshot_bootstrap_duration_ms: Option<u64>,
    access_mode: Option<query_contract::BrowserAccessMode>,
    prebootstrap_pruning: BrowserPrebootstrapPruningSummary,
    files_pruned_after_bootstrap: u64,
    reuse_metrics: DataFusionSessionReuseMetrics,
    started_at: BrowserRuntimeInstant,
}

// Cloning would copy snapshot metadata while sharing DataFusion's mutable catalog.
#[derive(Debug)]
pub struct BrowserDataFusionSession {
    runtime: BrowserRuntimeSession,
    query_budget: BrowserDataFusionQueryBudget,
    datafusion: WasmDataFusionEngine,
    cancellation: BrowserDataFusionCancellation,
    tables: BTreeMap<String, CachedDataFusionTable>,
    canonical_tables: BTreeMap<String, CanonicalCheckpointTable>,
    // Caller-supplied Arrow IPC tables. Kept apart from `tables` so snapshot-cache eviction can
    // never silently drop a table the caller registered and expects to keep until disposal.
    arrow_ipc_tables: BTreeMap<String, ArrowIpcTableSummary>,
    max_cached_bytes: u64,
    next_access_millis: u64,
}

#[derive(Clone, Debug)]
struct CanonicalCheckpointTable {
    table_uri: String,
    version: u64,
}

#[derive(Clone, Debug)]
pub struct BrowserDataFusionCancellation {
    cancellation: BrowserQueryCancellation,
    bootstrap_cancelled: Arc<Notify>,
}

impl BrowserDataFusionCancellation {
    pub fn cancel_running_queries(&self) {
        self.cancellation.cancel();
        self.bootstrap_cancelled.notify_waiters();
    }
}

impl BrowserDataFusionIpcCursor {
    pub async fn next(&mut self) -> Result<Option<BrowserDataFusionIpcCursorItem>, CursorFault> {
        let Some(item) = self.cursor.next().await? else {
            return Ok(None);
        };
        Ok(Some(match item {
            IpcCursorItem::Chunk(chunk) => BrowserDataFusionIpcCursorItem::Chunk(chunk),
            IpcCursorItem::Terminal(terminal) => {
                BrowserDataFusionIpcCursorItem::Terminal(self.complete_terminal(terminal))
            }
        }))
    }

    pub fn cancel_handle(&self) -> BrowserDataFusionCursorCancellation {
        BrowserDataFusionCursorCancellation {
            cancellation: self.cursor.cancel_handle(),
        }
    }

    pub fn close(&mut self) {
        self.cursor.close();
        self.completion = None;
    }

    fn complete_terminal(&mut self, mut terminal: QueryTerminal) -> BrowserDataFusionQueryTerminal {
        let response = if terminal.status == QueryTerminalStatus::Succeeded {
            self.completion.take().and_then(|completion| {
                let scan_metrics = terminal.scan_metrics.take()?;
                let range_read_metrics = completion
                    .bootstrap_range_read_metrics
                    .merge(&scan_metrics.range_read_metrics);
                Some(QueryResponse {
                    executed_on: ExecutionTarget::BrowserWasm,
                    capabilities: completion.capabilities,
                    fallback_reason: None,
                    metrics: datafusion_query_metrics(
                        scan_metrics,
                        completion.fallback_file_count,
                        completion.footer_reads,
                        range_read_metrics,
                        completion.snapshot_bootstrap_duration_ms,
                        completion.access_mode,
                        completion.prebootstrap_pruning,
                        completion.files_pruned_after_bootstrap,
                        completion.reuse_metrics,
                        completion.started_at,
                        terminal.encoded_bytes,
                    ),
                    explain: terminal.physical_plan.take(),
                })
            })
        } else {
            self.completion = None;
            None
        };
        let result_page = if terminal.status == QueryTerminalStatus::Succeeded {
            self.result_page_order
                .as_ref()
                .map(|order| order.resolve(&terminal.preview.columns))
        } else {
            None
        };

        BrowserDataFusionQueryTerminal {
            status: terminal.status,
            error: terminal.error,
            response,
            row_count: terminal.row_count,
            encoded_bytes: terminal.encoded_bytes,
            preview: terminal.preview,
            cursor_metrics: terminal.cursor_metrics,
            memory_metrics: terminal.memory_metrics,
            result_page,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CachedDataFusionTable {
    descriptor: BrowserHttpSnapshotDescriptor,
    kernel_schema: Option<DeltaTableSchema>,
    materialized: MaterializedBrowserSnapshot,
    use_footer_admission: bool,
    last_prepared: Option<CachedPreparedDataFusionTable>,
    registered_table: Option<RegisteredDataFusionTable>,
    pending_reuse_metrics: DataFusionSessionReuseMetrics,
    cached_bytes: u64,
    last_used_millis: u64,
}

#[derive(Clone, Debug)]
struct PreparedDataFusionTable {
    descriptor: BrowserHttpSnapshotDescriptor,
    bootstrapped: BootstrappedBrowserSnapshot,
    pruning: BrowserPrebootstrapPruningSummary,
    files_pruned_after_bootstrap: u64,
    cache_key: Option<PreparedDataFusionTableCacheKey>,
    reuse_metrics: DataFusionSessionReuseMetrics,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CachedPreparedDataFusionTable {
    key: PreparedDataFusionTableCacheKey,
    bootstrapped: BootstrappedBrowserSnapshot,
    pruning: BrowserPrebootstrapPruningSummary,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RegisteredDataFusionTable {
    key: PreparedDataFusionTableCacheKey,
    query_budget: BrowserDataFusionQueryBudget,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PreparedDataFusionTableCacheKey {
    sql: String,
    table_uri: String,
    snapshot_version: i64,
    partition_column_types: BTreeMap<String, PartitionColumnType>,
    browser_compatibility: CapabilityReport,
    required_capabilities: CapabilityReport,
    descriptor_files: Vec<PreparedDescriptorFileIdentity>,
    candidate_object_identities: Vec<PreparedCandidateObjectIdentity>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PreparedDescriptorFileIdentity {
    path: String,
    size_bytes: u64,
    partition_values: BTreeMap<String, Option<String>>,
    stats: Option<String>,
    object_etag: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PreparedCandidateObjectIdentity {
    path: String,
    size_bytes: u64,
    object_etag: String,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct DataFusionSessionReuseMetrics {
    session_reuse_count: u64,
    opened_table_reuse_count: u64,
    identity_refresh_count: u64,
    access_envelope_refresh_count: u64,
}

impl BrowserDataFusionSession {
    pub fn set_external_memory_execution(&mut self, execution_id: Option<u32>) -> Option<u32> {
        self.datafusion.set_external_memory_execution(execution_id)
    }

    pub fn new(config: BrowserRuntimeConfig, max_cached_bytes: u64) -> Result<Self, QueryError> {
        let query_budget = datafusion_query_budget_from_runtime_config(&config);
        Self::new_with_query_budget(config, max_cached_bytes, query_budget)
    }

    pub fn new_with_query_budget(
        config: BrowserRuntimeConfig,
        max_cached_bytes: u64,
        query_budget: BrowserDataFusionQueryBudget,
    ) -> Result<Self, QueryError> {
        Self::new_with_query_budget_and_optional_memory_limit(
            config,
            max_cached_bytes,
            query_budget,
            None,
        )
    }

    pub fn new_with_memory_limit(
        config: BrowserRuntimeConfig,
        max_cached_bytes: u64,
        memory_limit_bytes: usize,
    ) -> Result<Self, QueryError> {
        let query_budget = datafusion_query_budget_from_runtime_config(&config);
        Self::new_with_query_budget_and_optional_memory_limit(
            config,
            max_cached_bytes,
            query_budget,
            Some(memory_limit_bytes),
        )
    }

    fn new_with_query_budget_and_optional_memory_limit(
        config: BrowserRuntimeConfig,
        max_cached_bytes: u64,
        query_budget: BrowserDataFusionQueryBudget,
        memory_limit_bytes: Option<usize>,
    ) -> Result<Self, QueryError> {
        let page_index_mode = config.page_index_mode;
        let adaptive_page_index_error_margin_us = config.adaptive_page_index_error_margin_us;
        let runtime = BrowserRuntimeSession::new(config)?;
        let metadata_cache = runtime.metadata_cache().clone();
        let range_cache = runtime.range_cache().clone();
        let mut datafusion = match memory_limit_bytes {
            Some(memory_limit_bytes) => {
                WasmDataFusionEngine::with_budget_cancellation_and_caches_and_memory_limit(
                    query_budget.into(),
                    BrowserQueryCancellation::default(),
                    metadata_cache,
                    range_cache,
                    memory_limit_bytes,
                )?
            }
            None => WasmDataFusionEngine::with_budget_cancellation_and_caches(
                query_budget.into(),
                BrowserQueryCancellation::default(),
                metadata_cache,
                range_cache,
            ),
        };
        datafusion.set_page_index_mode(page_index_mode, adaptive_page_index_error_margin_us)?;
        Ok(Self {
            runtime,
            query_budget,
            cancellation: BrowserDataFusionCancellation {
                cancellation: datafusion.cancellation_token(),
                bootstrap_cancelled: Arc::new(Notify::new()),
            },
            datafusion,
            tables: BTreeMap::new(),
            canonical_tables: BTreeMap::new(),
            arrow_ipc_tables: BTreeMap::new(),
            max_cached_bytes,
            next_access_millis: 0,
        })
    }

    pub fn runtime(&self) -> &BrowserRuntimeSession {
        &self.runtime
    }

    pub fn datafusion_query_budget(&self) -> BrowserDataFusionQueryBudget {
        self.query_budget
    }

    pub fn set_page_index_mode(
        &mut self,
        mode: PageIndexMode,
        calibration_error_margin_us: Option<u64>,
    ) -> Result<PageIndexMode, QueryError> {
        self.datafusion
            .set_page_index_mode(mode, calibration_error_margin_us)
    }

    pub fn cancellation_handle(&self) -> BrowserDataFusionCancellation {
        self.cancellation.clone()
    }

    pub fn max_cached_bytes(&self) -> u64 {
        self.max_cached_bytes
    }

    pub fn cached_bytes(&self) -> u64 {
        self.tables.values().fold(0_u64, |total, table| {
            total.saturating_add(table.cached_bytes())
        })
    }

    pub fn table_count(&self) -> usize {
        self.tables.len() + self.canonical_tables.len()
    }

    /// Returns whether the session has a snapshot-backed table with this name.
    pub fn contains_table(&self, name: &str) -> bool {
        self.tables.contains_key(name) || self.canonical_tables.contains_key(name)
    }

    pub fn table(&self, name: &str) -> Option<&CachedDataFusionTable> {
        self.tables.get(name)
    }

    pub async fn open_delta_table(
        &mut self,
        name: impl Into<String>,
        descriptor: BrowserHttpSnapshotDescriptor,
    ) -> Result<(), QueryError> {
        self.open_delta_table_with_kernel_schema(name.into(), descriptor, None)
            .await
    }

    pub async fn open_delta_table_with_kernel_schema(
        &mut self,
        name: String,
        descriptor: BrowserHttpSnapshotDescriptor,
        kernel_schema: Option<&str>,
    ) -> Result<(), QueryError> {
        let kernel_schema = kernel_schema
            .map(DeltaTableSchema::from_kernel_json)
            .transpose()?;
        // These hints are not tied to the HTTP object whose rows we execute.
        let materialized = self
            .runtime
            .materialize_snapshot_without_descriptor_stats(&descriptor)?;
        self.open_materialized_table(name, descriptor, materialized, true, kernel_schema)
            .await
    }

    pub async fn open_canonical_checkpoint_table(
        &mut self,
        name: String,
        table_uri: String,
        version: Option<u64>,
        staged_json: &str,
    ) -> Result<u64, QueryError> {
        self.open_canonical_checkpoint_table_with_cancellation(
            name,
            table_uri,
            version,
            staged_json,
            || false,
        )
        .await
    }

    /// Keeps the previous provider and metadata until admission succeeds and cancellation is
    /// checked. A successful return commits the canonical replacement.
    pub async fn open_canonical_checkpoint_table_with_cancellation(
        &mut self,
        name: String,
        table_uri: String,
        version: Option<u64>,
        staged_json: &str,
        cancelled: impl Fn() -> bool,
    ) -> Result<u64, QueryError> {
        self.ensure_snapshot_name_available(&name)?;
        if self
            .canonical_tables
            .keys()
            .any(|existing| existing != &name)
        {
            return Err(session_execution_error(
                "this browser session already has a checkpoint table",
            ));
        }
        let selected = self
            .datafusion
            .open_canonical_checkpoint_table_with_cancellation(
                name.clone(),
                &table_uri,
                version,
                staged_json,
                cancelled,
            )
            .await?;
        self.tables.remove(&name);
        self.canonical_tables.insert(
            name,
            CanonicalCheckpointTable {
                table_uri,
                version: selected,
            },
        );
        Ok(selected)
    }

    pub async fn open_parquet_dataset(
        &mut self,
        name: impl Into<String>,
        dataset: BrowserHttpParquetDatasetDescriptor,
    ) -> Result<(), QueryError> {
        let name = name.into();
        let materialized = self.runtime.materialize_parquet_dataset(&dataset)?;
        let descriptor = snapshot_descriptor_from_parquet_dataset(dataset);
        self.open_materialized_table(name, descriptor, materialized, false, None)
            .await
    }

    async fn open_materialized_table(
        &mut self,
        name: String,
        descriptor: BrowserHttpSnapshotDescriptor,
        materialized: MaterializedBrowserSnapshot,
        use_footer_admission: bool,
        kernel_schema: Option<DeltaTableSchema>,
    ) -> Result<(), QueryError> {
        // Snapshot opens replace a same-named table by deregistering it. Refuse to do that to an
        // Arrow IPC table the caller still holds.
        self.ensure_snapshot_name_available(&name)?;
        let carried_prepared = self
            .tables
            .get(&name)
            .filter(|table| {
                table.use_footer_admission == use_footer_admission
                    && table.kernel_schema == kernel_schema
            })
            .and_then(|table| table.last_prepared.as_ref())
            .and_then(|prepared| {
                let key = prepared_cache_key_for_descriptor_reopen(
                    &descriptor,
                    &prepared.bootstrapped,
                    &prepared.key.sql,
                )?;
                prepared_cache_key_matches_reopen(&prepared.key, &key).then(|| {
                    let mut prepared = prepared.clone();
                    prepared.key = key;
                    prepared
                })
            });
        let mut pending_reuse_metrics = DataFusionSessionReuseMetrics::default();
        if self.tables.contains_key(&name) {
            if carried_prepared.is_some() {
                pending_reuse_metrics.access_envelope_refresh_count = 1;
            } else if self
                .tables
                .get(&name)
                .and_then(|table| table.last_prepared.as_ref())
                .is_some()
            {
                pending_reuse_metrics.identity_refresh_count = 1;
            }
        }
        let cached_bytes = cached_table_bytes(
            &materialized,
            carried_prepared
                .as_ref()
                .map(|prepared| &prepared.bootstrapped),
        )?;
        let last_used_millis = self.bump_access_clock();

        if materialized.active_files().is_empty() {
            Self::register_datafusion_table_descriptor(
                &mut self.datafusion,
                &name,
                &descriptor,
                None,
                kernel_schema.as_ref(),
                self.query_budget,
            )
            .await?;
        } else if self.tables.contains_key(&name) || self.canonical_tables.contains_key(&name) {
            self.datafusion.deregister_table(&name)?;
        }
        self.canonical_tables.remove(&name);
        self.insert_table(
            name,
            descriptor,
            kernel_schema,
            materialized,
            use_footer_admission,
            carried_prepared,
            pending_reuse_metrics,
            cached_bytes,
            last_used_millis,
        )
    }

    pub async fn inspect_parquet(
        &mut self,
        name: &str,
        path: &str,
    ) -> Result<ParquetInspectionSummary, QueryError> {
        let file = {
            let table = self.touch_table(name)?;
            table
                .materialized
                .active_files()
                .iter()
                .find(|file| file.path() == path)
                .cloned()
                .ok_or_else(|| missing_table_file_error(name, path))?
        };

        self.runtime.inspect_parquet_file(&file).await
    }

    pub async fn sql(
        &mut self,
        name: &str,
        request: &QueryRequest,
    ) -> Result<BrowserDataFusionSessionQueryResult, QueryError> {
        let query_budget =
            datafusion_query_budget_for_request(self.query_budget, request.options.runtime_limits);
        let max_pending_encoded_batch_bytes = query_budget
            .max_output_ipc_bytes
            .and_then(|max| usize::try_from(max).ok())
            .map(|max| max.min(8 * 1024 * 1024))
            .unwrap_or(8 * 1024 * 1024);
        let mut cursor = self
            .start_arrow_ipc_cursor(
                name,
                request,
                IpcStreamLimits {
                    max_transport_chunk_bytes: 1024 * 1024,
                    max_pending_encoded_batch_bytes,
                    max_total_encoded_bytes: query_budget.max_output_ipc_bytes,
                    preview_rows: 0,
                    max_preview_string_bytes: None,
                },
            )
            .await?;
        let mut ipc_bytes = Vec::new();

        while let Some(item) = cursor.next().await.map_err(cursor_fault_error)? {
            match item {
                BrowserDataFusionIpcCursorItem::Chunk(chunk) => {
                    ipc_bytes
                        .len()
                        .checked_add(chunk.bytes.len())
                        .ok_or_else(|| {
                            session_execution_error(
                                "browser DataFusion Arrow IPC byte lengths overflowed usize",
                            )
                        })?;
                    ipc_bytes.try_reserve(chunk.bytes.len()).map_err(|_| {
                        session_execution_error(
                            "browser DataFusion could not reserve Arrow IPC result bytes",
                        )
                    })?;
                    ipc_bytes.extend_from_slice(&chunk.bytes);
                }
                BrowserDataFusionIpcCursorItem::Terminal(terminal) => {
                    if terminal.status != QueryTerminalStatus::Succeeded {
                        return Err(terminal.error.unwrap_or_else(|| {
                            session_execution_error(
                                "browser DataFusion Arrow IPC cursor stopped without an error",
                            )
                        }));
                    }
                    let response = terminal.response.ok_or_else(|| {
                        session_execution_error(
                            "browser DataFusion Arrow IPC cursor succeeded without metadata",
                        )
                    })?;
                    return Ok(BrowserDataFusionSessionQueryResult {
                        response,
                        runtime_result: RuntimeArrowIpcResult {
                            ipc_bytes: ipc_bytes.into(),
                            row_count: terminal.row_count,
                            encoded_bytes: terminal.encoded_bytes,
                            encode_duration_ms: 0,
                            scan_metrics: Vec::new(),
                        },
                    });
                }
            }
        }

        Err(session_execution_error(
            "browser DataFusion Arrow IPC cursor closed before a terminal outcome",
        ))
    }

    pub async fn start_arrow_ipc_cursor(
        &mut self,
        name: &str,
        request: &QueryRequest,
        limits: IpcStreamLimits,
    ) -> Result<BrowserDataFusionIpcCursor, QueryError> {
        if let Some(table) = self.canonical_tables.get(name) {
            if request.table_uri != table.table_uri
                || request
                    .snapshot_version
                    .is_some_and(|version| version < 0 || version as u64 != table.version)
            {
                return Err(session_execution_error(
                    "checkpoint query does not match the opened table",
                ));
            }
            validate_datafusion_sql_scope(name, &request.sql, request.parameters.len())?;
            let started_at = BrowserRuntimeInstant::now();
            let paged_sql =
                datafusion_sql_with_result_page(&request.sql, request.options.result_page)?;
            let query_budget = datafusion_query_budget_for_request(
                self.query_budget,
                request.options.runtime_limits,
            );
            self.datafusion.set_query_budget(query_budget.into());
            let result = self
                .datafusion
                .start_arrow_ipc_cursor_with_scope(
                    Some(name),
                    paged_sql.sql.as_ref(),
                    &[],
                    limits,
                    request.options.include_explain,
                    query_budget.into(),
                )
                .await;
            self.datafusion.set_query_budget(self.query_budget.into());
            return Ok(BrowserDataFusionIpcCursor {
                cursor: result?,
                completion: Some(BrowserDataFusionCursorCompletion {
                    capabilities: CapabilityReport::default(),
                    fallback_file_count: 0,
                    footer_reads: None,
                    bootstrap_range_read_metrics: Default::default(),
                    snapshot_bootstrap_duration_ms: None,
                    access_mode: None,
                    prebootstrap_pruning: Default::default(),
                    files_pruned_after_bootstrap: 0,
                    reuse_metrics: DataFusionSessionReuseMetrics::default(),
                    started_at,
                }),
                result_page_order: paged_sql.order,
            });
        }
        if self.arrow_ipc_tables.contains_key(name) {
            if request.table_uri != format!("axon-local:{name}")
                || request.snapshot_version.is_some()
            {
                return Err(invalid_datafusion_sql(
                    "query identity does not match the local Arrow IPC table",
                ));
            }
            let started_at = BrowserRuntimeInstant::now();
            validate_datafusion_sql_scope_inner(
                name,
                &request.sql,
                request.parameters.len(),
                true,
            )?;
            let paged_sql =
                datafusion_sql_with_result_page(&request.sql, request.options.result_page)?;
            let budget = datafusion_query_budget_for_request(
                self.query_budget,
                request.options.runtime_limits,
            );
            let cursor = self
                .datafusion
                .start_arrow_ipc_cursor_with_scope(
                    Some(name),
                    paged_sql.sql.as_ref(),
                    &request.parameters,
                    limits,
                    request.options.include_explain,
                    budget.into(),
                )
                .await?;
            return Ok(BrowserDataFusionIpcCursor {
                cursor,
                completion: Some(BrowserDataFusionCursorCompletion {
                    capabilities: CapabilityReport::default(),
                    fallback_file_count: 0,
                    footer_reads: None,
                    bootstrap_range_read_metrics: Default::default(),
                    snapshot_bootstrap_duration_ms: None,
                    access_mode: None,
                    prebootstrap_pruning: Default::default(),
                    files_pruned_after_bootstrap: 0,
                    reuse_metrics: Default::default(),
                    started_at,
                }),
                result_page_order: paged_sql.order,
            });
        }
        let execution_budget = self.runtime.config().execution_budget;
        let capabilities = {
            let table = self.touch_table(name)?;
            validate_datafusion_request_match(table, request)?;
            validate_datafusion_sql_scope(name, &request.sql, request.parameters.len())?;
            table.materialized.required_capabilities().clone()
        };
        let started_at = BrowserRuntimeInstant::now();
        let paged_sql = datafusion_sql_with_result_page(&request.sql, request.options.result_page)?;
        let query_budget =
            datafusion_query_budget_for_request(self.query_budget, request.options.runtime_limits);
        let has_request_budget = query_budget != self.query_budget;
        let prepared = self
            .bootstrap_datafusion_table_for_sql(name, &request.sql, query_budget.max_scan_bytes)
            .await?;
        validate_datafusion_bootstrapped_execution_budget(
            &prepared.bootstrapped,
            execution_budget,
        )?;
        let mut reuse_metrics = prepared.reuse_metrics;
        if self
            .register_prepared_datafusion_table(name, &prepared, query_budget)
            .await?
        {
            reuse_metrics.opened_table_reuse_count =
                reuse_metrics.opened_table_reuse_count.saturating_add(1);
        }

        let cursor_result = self
            .datafusion
            .start_arrow_ipc_cursor_with_scope(
                Some(name),
                paged_sql.sql.as_ref(),
                &request.parameters,
                limits,
                request.options.include_explain,
                query_budget.into(),
            )
            .await;
        let cursor = if has_request_budget {
            let restore_result = self
                .register_prepared_datafusion_table(name, &prepared, self.query_budget)
                .await;
            match (cursor_result, restore_result) {
                (Ok(cursor), Ok(_)) => cursor,
                (Err(error), Ok(_)) => return Err(error),
                (Ok(_), Err(error)) => return Err(error),
                (Err(error), Err(_)) => return Err(error),
            }
        } else {
            cursor_result?
        };

        Ok(BrowserDataFusionIpcCursor {
            cursor,
            completion: Some(BrowserDataFusionCursorCompletion {
                capabilities,
                fallback_file_count: prepared.pruning.candidate_files,
                footer_reads: prepared.bootstrapped.footer_reads(),
                bootstrap_range_read_metrics: prepared.bootstrapped.range_read_metrics().clone(),
                snapshot_bootstrap_duration_ms: prepared
                    .bootstrapped
                    .snapshot_bootstrap_duration_ms(),
                access_mode: prepared.bootstrapped.access_mode(),
                prebootstrap_pruning: prepared.pruning,
                files_pruned_after_bootstrap: prepared.files_pruned_after_bootstrap,
                reuse_metrics,
                started_at,
            }),
            result_page_order: paged_sql.order,
        })
    }

    async fn bootstrap_datafusion_table_for_sql(
        &mut self,
        name: &str,
        sql: &str,
        max_scan_bytes: Option<u64>,
    ) -> Result<PreparedDataFusionTable, QueryError> {
        let (
            descriptor,
            materialized,
            cached_prepared,
            pending_reuse_metrics,
            use_footer_admission,
            kernel_schema,
        ) = {
            let table = self
                .tables
                .get(name)
                .ok_or_else(|| missing_table_error(name))?;
            (
                table.descriptor.clone(),
                table.materialized.clone(),
                table.last_prepared.clone(),
                table.pending_reuse_metrics,
                table.use_footer_admission,
                table.kernel_schema.clone(),
            )
        };

        let execution_budget = self.runtime.config().execution_budget;
        let needs_footer_admission = |snapshot: &BootstrappedBrowserSnapshot| {
            use_footer_admission
                && (validate_datafusion_bootstrapped_execution_budget(snapshot, execution_budget)
                    .is_err()
                    || max_scan_bytes.is_some_and(|max| {
                        snapshot
                            .active_files()
                            .iter()
                            .fold(0_u64, |total, file| total.saturating_add(file.size_bytes()))
                            > max
                    }))
        };
        if let Some(cached_prepared) =
            cached_prepared.filter(|cached| !needs_footer_admission(&cached.bootstrapped))
        {
            if let Some(cache_key) =
                prepared_cache_key_for_bootstrapped(&descriptor, &cached_prepared.bootstrapped, sql)
            {
                if cache_key == cached_prepared.key {
                    let bootstrapped =
                        bootstrapped_snapshot_for_prepared_reuse(&cached_prepared.bootstrapped)?;
                    let filtered_descriptor = datafusion_descriptor_for_bootstrapped_snapshot(
                        &descriptor,
                        &bootstrapped,
                        use_footer_admission,
                    );
                    if let Some(table) = self.tables.get_mut(name) {
                        table.pending_reuse_metrics = DataFusionSessionReuseMetrics::default();
                    }
                    let mut reuse_metrics = pending_reuse_metrics;
                    reuse_metrics.session_reuse_count =
                        reuse_metrics.session_reuse_count.saturating_add(1);
                    return Ok(PreparedDataFusionTable {
                        descriptor: filtered_descriptor,
                        bootstrapped,
                        pruning: cached_prepared.pruning,
                        files_pruned_after_bootstrap: 0,
                        cache_key: Some(cache_key),
                        reuse_metrics,
                    });
                }
            }
        }

        let PrebootstrappedBrowserSnapshot {
            mut bootstrapped_snapshot,
            pruning,
        } = tokio::select! {
            biased;
            // Dropping bootstrap drops all buffered footer reads and their browser abort guards.
            _ = self.cancellation.bootstrap_cancelled.notified() => {
                return Err(session_execution_error("query cancelled during Parquet footer bootstrap"));
            }
            result = self.runtime.bootstrap_datafusion_sql_candidates_with_footer_bounds(
                &materialized, name, sql, use_footer_admission && (max_scan_bytes.is_some() || execution_budget.is_some()),
            ) => result?,
        };
        let files_pruned_after_bootstrap = if needs_footer_admission(&bootstrapped_snapshot) {
            let expected_etags = descriptor
                .active_files
                .iter()
                .filter_map(|file| Some((file.path.as_str(), file.object_etag.as_deref()?)))
                .collect::<BTreeMap<_, _>>();
            let readable_values = |stored: &BrowserParquetField| {
                let Some(declared) = &kernel_schema else {
                    return Some(i64::MIN..=i64::MAX);
                };
                let field = declared
                    .fields
                    .iter()
                    .find(|field| stored.path == [field.name.as_str()])?;
                let stored_type = datafusion_data_type_from_parquet_field(stored).ok()?;
                if !parquet_type_reads_as(&stored_type, &field.data_type) {
                    return None;
                }
                // Footer bounds exist only for integers, and conversion keeps their values.
                match field.data_type {
                    DeltaTableFieldDataType::Int8 => Some(i8::MIN.into()..=i8::MAX.into()),
                    DeltaTableFieldDataType::Int16 => Some(i16::MIN.into()..=i16::MAX.into()),
                    DeltaTableFieldDataType::Int32 => Some(i32::MIN.into()..=i32::MAX.into()),
                    DeltaTableFieldDataType::Int64 => Some(i64::MIN..=i64::MAX),
                    _ => None,
                }
            };
            bootstrapped_snapshot.retain_datafusion_footer_candidates(
                name,
                sql,
                readable_values,
                |file| {
                    expected_etags
                        .get(file.path())
                        .is_none_or(|etag| file.object_etag() == Some(etag.trim()))
                },
            ) as u64
        } else {
            0
        };
        let filtered_descriptor = datafusion_descriptor_for_bootstrapped_snapshot(
            &descriptor,
            &bootstrapped_snapshot,
            use_footer_admission,
        );
        let cached_bytes = cached_table_bytes(&materialized, Some(&bootstrapped_snapshot))?;
        // Excluded files would not be revalidated by the scan on a cache hit.
        let cache_key = (files_pruned_after_bootstrap == 0)
            .then(|| prepared_cache_key_for_bootstrapped(&descriptor, &bootstrapped_snapshot, sql))
            .flatten();

        if let Some(table) = self.tables.get_mut(name) {
            table.last_prepared = cache_key.clone().map(|key| CachedPreparedDataFusionTable {
                key,
                bootstrapped: bootstrapped_snapshot.clone(),
                pruning: pruning.clone(),
            });
            table.cached_bytes = cached_bytes;
            table.pending_reuse_metrics = DataFusionSessionReuseMetrics::default();
        }
        self.evict_to_budget(name)?;

        Ok(PreparedDataFusionTable {
            descriptor: filtered_descriptor,
            bootstrapped: bootstrapped_snapshot,
            pruning,
            files_pruned_after_bootstrap,
            cache_key,
            reuse_metrics: pending_reuse_metrics,
        })
    }

    async fn register_prepared_datafusion_table(
        &mut self,
        name: &str,
        prepared: &PreparedDataFusionTable,
        query_budget: BrowserDataFusionQueryBudget,
    ) -> Result<bool, QueryError> {
        if let Some(cache_key) = &prepared.cache_key {
            if self
                .tables
                .get(name)
                .and_then(|table| table.registered_table.as_ref())
                .is_some_and(|registered| {
                    registered.key == *cache_key && registered.query_budget == query_budget
                })
            {
                return Ok(true);
            }
        }

        let kernel_schema = self
            .tables
            .get(name)
            .and_then(|table| table.kernel_schema.as_ref());
        Self::register_datafusion_table_descriptor(
            &mut self.datafusion,
            name,
            &prepared.descriptor,
            Some(&prepared.bootstrapped),
            kernel_schema,
            query_budget,
        )
        .await?;
        if let Some(table) = self.tables.get_mut(name) {
            table.registered_table = prepared
                .cache_key
                .clone()
                .map(|key| RegisteredDataFusionTable { key, query_budget });
        }
        Ok(false)
    }

    async fn register_datafusion_table_descriptor(
        datafusion: &mut WasmDataFusionEngine,
        name: &str,
        descriptor: &BrowserHttpSnapshotDescriptor,
        bootstrapped: Option<&BootstrappedBrowserSnapshot>,
        kernel_schema: Option<&DeltaTableSchema>,
        query_budget: BrowserDataFusionQueryBudget,
    ) -> Result<(), QueryError> {
        let (schema, prefixes) = datafusion_delta_schema(descriptor, bootstrapped, kernel_schema)?;
        let object_etags = bootstrapped_object_etags_by_path(bootstrapped);
        let delta_descriptor = DeltaTableDescriptor::from_browser_http_snapshot_with_object_etags(
            name.to_string(),
            descriptor,
            schema,
            &object_etags,
        )?;
        datafusion.set_query_budget(query_budget.into());
        let _ = datafusion.deregister_table(name)?;
        datafusion
            .open_delta_table_with_file_schema_prefixes(delta_descriptor, prefixes)
            .await
    }

    pub fn remove_table(&mut self, name: &str) -> Option<CachedDataFusionTable> {
        let removed = self.tables.remove(name);
        let canonical = self.canonical_tables.remove(name).is_some();
        if removed.is_some() || canonical {
            let _ = self.datafusion.deregister_table(name);
        }
        removed
    }

    /// Disposes a snapshot-backed or Arrow IPC table. Returns `false` when no table has this name,
    /// and also when disposing an Arrow IPC table failed (use [`Self::dispose_arrow_ipc_table`] to
    /// observe that error directly).
    pub fn dispose_table(&mut self, name: &str) -> bool {
        if self.arrow_ipc_tables.contains_key(name) {
            return self.dispose_arrow_ipc_table(name).unwrap_or(false);
        }
        let existed = self.contains_table(name);
        self.remove_table(name);
        existed
    }

    fn insert_table(
        &mut self,
        name: String,
        descriptor: BrowserHttpSnapshotDescriptor,
        kernel_schema: Option<DeltaTableSchema>,
        materialized: MaterializedBrowserSnapshot,
        use_footer_admission: bool,
        last_prepared: Option<CachedPreparedDataFusionTable>,
        pending_reuse_metrics: DataFusionSessionReuseMetrics,
        cached_bytes: u64,
        last_used_millis: u64,
    ) -> Result<(), QueryError> {
        self.tables.insert(
            name.clone(),
            CachedDataFusionTable {
                descriptor,
                kernel_schema,
                materialized,
                use_footer_admission,
                last_prepared,
                registered_table: None,
                pending_reuse_metrics,
                cached_bytes,
                last_used_millis,
            },
        );
        self.evict_to_budget(&name)?;

        Ok(())
    }

    fn touch_table(&mut self, name: &str) -> Result<&mut CachedDataFusionTable, QueryError> {
        let last_used_millis = self.bump_access_clock();
        let table = self
            .tables
            .get_mut(name)
            .ok_or_else(|| missing_table_error(name))?;
        table.last_used_millis = last_used_millis;
        Ok(table)
    }

    fn bump_access_clock(&mut self) -> u64 {
        self.next_access_millis = self.next_access_millis.saturating_add(1);
        self.next_access_millis
    }

    fn evict_to_budget(&mut self, pinned_name: &str) -> Result<(), QueryError> {
        while self.cached_bytes() > self.max_cached_bytes && self.tables.len() > 1 {
            let eviction_candidate = self
                .tables
                .iter()
                .filter(|(name, _)| name.as_str() != pinned_name)
                .min_by_key(|(_, table)| table.last_used_millis)
                .map(|(name, _)| name.clone());

            let Some(eviction_candidate) = eviction_candidate else {
                break;
            };

            if self.tables.remove(&eviction_candidate).is_some() {
                self.datafusion.deregister_table(&eviction_candidate)?;
            }
        }

        Ok(())
    }
}

impl CachedDataFusionTable {
    pub fn descriptor(&self) -> &BrowserHttpSnapshotDescriptor {
        &self.descriptor
    }

    pub fn materialized_snapshot(&self) -> &MaterializedBrowserSnapshot {
        &self.materialized
    }

    pub fn last_prepared_snapshot(&self) -> Option<&BootstrappedBrowserSnapshot> {
        self.last_prepared
            .as_ref()
            .map(|prepared| &prepared.bootstrapped)
    }

    pub fn cached_bytes(&self) -> u64 {
        self.cached_bytes
    }

    pub fn last_used_millis(&self) -> u64 {
        self.last_used_millis
    }
}

fn snapshot_descriptor_from_parquet_dataset(
    dataset: BrowserHttpParquetDatasetDescriptor,
) -> BrowserHttpSnapshotDescriptor {
    BrowserHttpSnapshotDescriptor {
        table_uri: dataset.table_uri,
        snapshot_version: PARQUET_DATASET_RUNTIME_VERSION,
        partition_column_types: dataset.partition_column_types,
        browser_compatibility: dataset.browser_compatibility,
        required_capabilities: dataset.required_capabilities,
        active_files: dataset.files,
    }
}

fn datafusion_delta_schema(
    descriptor: &BrowserHttpSnapshotDescriptor,
    bootstrapped: Option<&BootstrappedBrowserSnapshot>,
    kernel_schema: Option<&DeltaTableSchema>,
) -> Result<(DeltaTableSchema, BTreeMap<String, usize>), QueryError> {
    let mut fields = Vec::new();
    let mut field_names = BTreeSet::new();

    if let Some(bootstrapped) = bootstrapped.filter(|snapshot| !snapshot.active_files().is_empty())
    {
        if let Some(declared) = kernel_schema {
            return declared_delta_schema(descriptor, bootstrapped, declared);
        }
        // A Parquet dataset declares no schema. A Delta caller that omits it gets the same
        // treatment, so the web app refuses to open a table without one.
        for field in bootstrapped.validate_uniform_schema()?.fields {
            if field_names.insert(field.name.clone()) {
                fields.push(datafusion_schema_field_from_parquet_field(&field)?);
            }
        }
    } else if let Some(kernel_schema) = kernel_schema {
        fields = kernel_schema.fields.clone();
        field_names.extend(fields.iter().map(|field| field.name.clone()));
    }

    for partition_column in descriptor_partition_columns(descriptor) {
        if field_names.insert(partition_column.clone()) {
            fields.push(DeltaTableSchemaField::new(
                partition_column.clone(),
                datafusion_partition_column_type(descriptor, &partition_column)?,
                true,
            ));
        }
    }

    Ok((DeltaTableSchema::new(fields), BTreeMap::new()))
}

/// Takes the table's columns from its declared schema and checks that every file can supply them.
///
/// Files are matched by column name. Their undeclared columns are ignored, and so is a physical copy
/// of a partition column, whose value comes from the log. Also returns, for each file that lacks the
/// last declared columns, how many data columns it does hold.
fn declared_delta_schema(
    descriptor: &BrowserHttpSnapshotDescriptor,
    bootstrapped: &BootstrappedBrowserSnapshot,
    declared: &DeltaTableSchema,
) -> Result<(DeltaTableSchema, BTreeMap<String, usize>), QueryError> {
    let partition_columns = descriptor_partition_columns(descriptor);
    if let Some(column) = partition_columns
        .iter()
        .find(|column| !declared.fields.iter().any(|field| field.name == **column))
    {
        return Err(session_execution_error(format!(
            "partition column '{column}' is not in the selected Kernel schema"
        )));
    }
    let data_fields = declared
        .fields
        .iter()
        .filter(|field| !partition_columns.contains(&field.name))
        .collect::<Vec<_>>();

    let mut prefixes = BTreeMap::new();
    for file in bootstrapped.active_files() {
        if !file.partition_values().keys().eq(partition_columns.iter()) {
            return Err(session_execution_error(
                "Kernel snapshot file has incompatible partition columns",
            ));
        }
        let held = held_declared_columns(file, &data_fields)?;
        if held < data_fields.len() {
            if !has_usable_identity(descriptor, file) {
                return Err(session_execution_error(format!(
                    "Parquet file '{}' requires a strong identity for missing Kernel columns",
                    file.path()
                )));
            }
            prefixes.insert(file.path().to_string(), held);
        }
    }

    let fields = declared
        .fields
        .iter()
        .map(|field| {
            let mut field = field.clone();
            if partition_columns.contains(&field.name) {
                field.data_type = datafusion_partition_column_type(descriptor, &field.name)?;
            }
            Ok(field)
        })
        .collect::<Result<Vec<_>, QueryError>>()?;
    Ok((DeltaTableSchema::new(fields), prefixes))
}

/// Counts the declared data columns that a file holds. Refuses the file unless the ones it lacks are
/// nullable and come last.
fn held_declared_columns(
    file: &BootstrappedBrowserFile,
    data_fields: &[&DeltaTableSchemaField],
) -> Result<usize, QueryError> {
    let mismatch = |field: &DeltaTableSchemaField, reason: String| {
        session_execution_error(format!(
            "Parquet file '{}' does not match the selected Kernel schema: column '{}' {reason}",
            file.path(),
            field.name
        ))
    };
    let physical = &file.metadata().fields;
    let mut first_missing = None;
    for (index, field) in data_fields.iter().enumerate() {
        let mut matches = physical
            .iter()
            .filter(|stored| stored.path == [field.name.as_str()]);
        let Some(stored) = matches.next() else {
            // Nulls would hide the values of a column that the file holds in another form.
            if physical
                .iter()
                .any(|stored| column_path_may_hold(&stored.path, &field.name))
            {
                return Err(mismatch(
                    field,
                    "has an unsupported name or shape in the file".to_string(),
                ));
            }
            if !field.nullable {
                return Err(mismatch(
                    field,
                    "is missing but is not nullable".to_string(),
                ));
            }
            first_missing.get_or_insert((index, *field));
            continue;
        };
        if let Some((_, missing)) = first_missing {
            return Err(mismatch(
                missing,
                format!("is missing but '{}' follows it", field.name),
            ));
        }
        if matches.next().is_some() {
            return Err(mismatch(field, "occurs more than once".to_string()));
        }
        let stored_type = datafusion_data_type_from_parquet_field(stored)?;
        if !parquet_type_reads_as(&stored_type, &field.data_type) {
            return Err(mismatch(
                field,
                format!("is {stored_type} but {} is declared", field.data_type),
            ));
        }
    }
    Ok(first_missing.map_or(data_fields.len(), |(index, _)| index))
}

/// Whether the scan can be expected to read the file whose footer showed that a column is missing.
///
/// A published object needs a strong ETag, which the scan sends as `If-Range`. A `blob:` URL has no
/// ETag and is accepted on best effort. Browsers should fail the read of a file that changed on disk
/// after it was selected, but the File API does not require it and a change can go unnoticed. The
/// scan therefore reads the footer again and refuses the file if the column has appeared. A file
/// that changes during the scan itself can still give wrong data, as in every other local read.
fn has_usable_identity(
    descriptor: &BrowserHttpSnapshotDescriptor,
    file: &BootstrappedBrowserFile,
) -> bool {
    file.object_etag()
        .and_then(strong_quoted_object_etag)
        .is_some()
        || descriptor
            .active_files
            .iter()
            .any(|active| active.path == file.path() && active.url.starts_with("blob:"))
}

fn descriptor_partition_columns(descriptor: &BrowserHttpSnapshotDescriptor) -> Vec<String> {
    let mut partition_columns = descriptor
        .partition_column_types
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    for file in &descriptor.active_files {
        partition_columns.extend(file.partition_values.keys().cloned());
    }
    partition_columns.into_iter().collect()
}

fn bootstrapped_object_etags_by_path(
    bootstrapped: Option<&BootstrappedBrowserSnapshot>,
) -> BTreeMap<String, String> {
    bootstrapped
        .into_iter()
        .flat_map(BootstrappedBrowserSnapshot::active_files)
        .filter_map(|file| {
            file.object_etag()
                .map(|object_etag| (file.path().to_string(), object_etag.to_string()))
        })
        .collect()
}

fn datafusion_descriptor_for_bootstrapped_snapshot(
    descriptor: &BrowserHttpSnapshotDescriptor,
    bootstrapped: &BootstrappedBrowserSnapshot,
    ignore_descriptor_stats: bool,
) -> BrowserHttpSnapshotDescriptor {
    let candidate_paths = bootstrapped
        .active_files()
        .iter()
        .map(|file| file.path().to_string())
        .collect::<BTreeSet<_>>();
    let mut descriptor = descriptor.clone();
    descriptor
        .active_files
        .retain(|file| candidate_paths.contains(&file.path));
    if ignore_descriptor_stats {
        for file in &mut descriptor.active_files {
            file.stats = None;
        }
    }
    descriptor
}

fn prepared_cache_key_for_bootstrapped(
    descriptor: &BrowserHttpSnapshotDescriptor,
    bootstrapped: &BootstrappedBrowserSnapshot,
    sql: &str,
) -> Option<PreparedDataFusionTableCacheKey> {
    if descriptor.table_uri != bootstrapped.table_uri()
        || descriptor.snapshot_version != bootstrapped.snapshot_version()
    {
        return None;
    }

    let mut descriptor_files = descriptor
        .active_files
        .iter()
        .map(|file| {
            let object_etag = match file.object_etag.as_deref() {
                Some(object_etag) => Some(strong_quoted_object_etag(object_etag)?),
                None => None,
            };
            Some(PreparedDescriptorFileIdentity {
                path: file.path.clone(),
                size_bytes: file.size_bytes,
                partition_values: file.partition_values.clone(),
                stats: file.stats.clone(),
                object_etag,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    descriptor_files.sort_by(|left, right| left.path.cmp(&right.path));

    let descriptor_files_by_path = descriptor_files
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect::<BTreeMap<_, _>>();
    let mut candidate_object_identities = Vec::new();
    for file in bootstrapped.active_files() {
        let descriptor_file = descriptor_files_by_path.get(file.path())?;
        if descriptor_file.size_bytes != file.size_bytes() {
            return None;
        }
        let object_etag = strong_quoted_object_etag(file.object_etag()?)?;
        if descriptor_file
            .object_etag
            .as_ref()
            .is_some_and(|descriptor_object_etag| descriptor_object_etag != &object_etag)
        {
            return None;
        }
        candidate_object_identities.push(PreparedCandidateObjectIdentity {
            path: file.path().to_string(),
            size_bytes: file.size_bytes(),
            object_etag,
        });
    }
    candidate_object_identities.sort_by(|left, right| left.path.cmp(&right.path));

    Some(PreparedDataFusionTableCacheKey {
        sql: sql.to_string(),
        table_uri: descriptor.table_uri.clone(),
        snapshot_version: descriptor.snapshot_version,
        partition_column_types: descriptor.partition_column_types.clone(),
        browser_compatibility: descriptor.browser_compatibility.clone(),
        required_capabilities: descriptor.required_capabilities.clone(),
        descriptor_files,
        candidate_object_identities,
    })
}

fn prepared_cache_key_for_descriptor_reopen(
    descriptor: &BrowserHttpSnapshotDescriptor,
    bootstrapped: &BootstrappedBrowserSnapshot,
    sql: &str,
) -> Option<PreparedDataFusionTableCacheKey> {
    let key = prepared_cache_key_for_bootstrapped(descriptor, bootstrapped, sql)?;
    let descriptor_files_by_path = key
        .descriptor_files
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect::<BTreeMap<_, _>>();
    for candidate in &key.candidate_object_identities {
        let descriptor_file = descriptor_files_by_path.get(candidate.path.as_str())?;
        if descriptor_file.object_etag.as_deref()? != candidate.object_etag {
            return None;
        }
    }
    Some(key)
}

fn prepared_cache_key_matches_reopen(
    existing: &PreparedDataFusionTableCacheKey,
    candidate: &PreparedDataFusionTableCacheKey,
) -> bool {
    if existing == candidate {
        return true;
    }
    existing.sql == candidate.sql
        && existing.table_uri == candidate.table_uri
        && existing.snapshot_version == candidate.snapshot_version
        && existing.partition_column_types == candidate.partition_column_types
        && existing.browser_compatibility == candidate.browser_compatibility
        && existing.required_capabilities == candidate.required_capabilities
        && existing.candidate_object_identities == candidate.candidate_object_identities
        && descriptor_file_identities_match_reopen(
            &existing.descriptor_files,
            &candidate.descriptor_files,
        )
}

fn descriptor_file_identities_match_reopen(
    existing: &[PreparedDescriptorFileIdentity],
    candidate: &[PreparedDescriptorFileIdentity],
) -> bool {
    if existing.len() != candidate.len() {
        return false;
    }
    existing.iter().zip(candidate).all(|(existing, candidate)| {
        existing.path == candidate.path
            && existing.size_bytes == candidate.size_bytes
            && existing.partition_values == candidate.partition_values
            && existing.stats == candidate.stats
            && match (&existing.object_etag, &candidate.object_etag) {
                (Some(existing), Some(candidate)) => existing == candidate,
                (None, Some(_)) => true,
                _ => existing.object_etag == candidate.object_etag,
            }
    })
}

fn bootstrapped_snapshot_for_prepared_reuse(
    snapshot: &BootstrappedBrowserSnapshot,
) -> Result<BootstrappedBrowserSnapshot, QueryError> {
    BootstrappedBrowserSnapshot::new_with_partition_metadata_and_telemetry(
        snapshot.table_uri(),
        snapshot.snapshot_version(),
        snapshot.active_files().to_vec(),
        snapshot.partition_column_types().clone(),
        snapshot.required_capabilities().clone(),
        Some(0),
        Some(0),
        snapshot.access_mode(),
    )
}

fn strong_quoted_object_etag(etag: &str) -> Option<String> {
    let etag = etag.trim();
    if etag.starts_with("W/") || etag.starts_with("w/") {
        return None;
    }
    if !(etag.starts_with('"') && etag.ends_with('"')) {
        return None;
    }
    Some(etag.to_string())
}

fn datafusion_partition_column_type(
    descriptor: &BrowserHttpSnapshotDescriptor,
    column: &str,
) -> Result<DeltaTableFieldDataType, QueryError> {
    match descriptor.partition_column_types.get(column) {
        Some(PartitionColumnType::String) | None => Ok(DeltaTableFieldDataType::Utf8),
        Some(PartitionColumnType::Int64) => Ok(DeltaTableFieldDataType::Int64),
        Some(PartitionColumnType::Boolean) => Ok(DeltaTableFieldDataType::Boolean),
        Some(PartitionColumnType::Unsupported) => Err(QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            format!(
                "browser DataFusion schema does not yet support partition column '{column}' type"
            ),
            runtime_target(),
        )),
    }
}

fn datafusion_schema_field_from_parquet_field(
    field: &BrowserParquetField,
) -> Result<DeltaTableSchemaField, QueryError> {
    Ok(DeltaTableSchemaField::new(
        field.name.clone(),
        datafusion_data_type_from_parquet_field(field)?,
        field.nullable,
    ))
}

fn datafusion_data_type_from_parquet_field(
    field: &BrowserParquetField,
) -> Result<DeltaTableFieldDataType, QueryError> {
    if matches!(field.repetition, BrowserParquetRepetition::Repeated)
        || field.max_definition_level > 1
        || field.max_repetition_level > 0
    {
        return Err(unsupported_datafusion_parquet_field(field));
    }

    if matches!(
        field.logical_type,
        Some(BrowserParquetLogicalType::Decimal { .. })
    ) || field.converted_type == Some(BrowserParquetConvertedType::Decimal)
    {
        return datafusion_decimal_type_from_parquet_field(field);
    }

    match &field.physical_type {
        BrowserParquetPhysicalType::Boolean if field_has_no_annotations(field) => {
            Ok(DeltaTableFieldDataType::Boolean)
        }
        BrowserParquetPhysicalType::Int32 => datafusion_int32_type_from_parquet_field(field),
        BrowserParquetPhysicalType::Int64 => datafusion_int64_type_from_parquet_field(field),
        BrowserParquetPhysicalType::Float if field_has_no_annotations(field) => {
            Ok(DeltaTableFieldDataType::Float32)
        }
        BrowserParquetPhysicalType::Double if field_has_no_annotations(field) => {
            Ok(DeltaTableFieldDataType::Float64)
        }
        BrowserParquetPhysicalType::ByteArray => {
            datafusion_byte_array_type_from_parquet_field(field)
        }
        BrowserParquetPhysicalType::Int96 | BrowserParquetPhysicalType::FixedLenByteArray => {
            Err(unsupported_datafusion_parquet_field(field))
        }
        BrowserParquetPhysicalType::Boolean
        | BrowserParquetPhysicalType::Float
        | BrowserParquetPhysicalType::Double => Err(unsupported_datafusion_parquet_field(field)),
    }
}

fn datafusion_decimal_type_from_parquet_field(
    field: &BrowserParquetField,
) -> Result<DeltaTableFieldDataType, QueryError> {
    use BrowserParquetConvertedType::Decimal;
    if field.physical_type == BrowserParquetPhysicalType::ByteArray {
        return Err(QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            format!(
                "browser DataFusion does not support Parquet BYTE_ARRAY DECIMAL field '{}'",
                field.name
            ),
            runtime_target(),
        ));
    }
    let (precision, scale) = match (&field.logical_type, &field.converted_type) {
        (Some(BrowserParquetLogicalType::Decimal { precision, scale }), None | Some(Decimal)) => {
            (Some(*precision), Some(*scale))
        }
        (None, Some(Decimal)) => (field.precision, field.scale),
        _ => return Err(unsupported_datafusion_parquet_field(field)),
    };
    let (Some(precision), Some(scale)) = (precision, scale) else {
        return Err(unsupported_datafusion_parquet_field(field));
    };
    if !(1..=i32::from(DECIMAL128_MAX_PRECISION)).contains(&precision)
        || !(0..=precision).contains(&scale)
    {
        return Err(unsupported_datafusion_parquet_field(field));
    }

    let fits_physical_type = match field.physical_type {
        BrowserParquetPhysicalType::Int32 => precision <= 9,
        BrowserParquetPhysicalType::Int64 => precision <= 18,
        BrowserParquetPhysicalType::FixedLenByteArray => field.type_length.is_some_and(|length| {
            (1..=16).contains(&length)
                && 10_u128.pow(precision as u32) <= 1_u128 << (8 * length - 1)
        }),
        _ => false,
    };
    if !fits_physical_type {
        return Err(unsupported_datafusion_parquet_field(field));
    }

    Ok(DeltaTableFieldDataType::Decimal128(
        precision as u8,
        scale as i8,
    ))
}

fn datafusion_int32_type_from_parquet_field(
    field: &BrowserParquetField,
) -> Result<DeltaTableFieldDataType, QueryError> {
    match field.logical_type.as_ref() {
        Some(BrowserParquetLogicalType::Integer {
            bit_width: 32,
            is_signed: true,
        }) => {
            return if matches!(
                field.converted_type.as_ref(),
                None | Some(BrowserParquetConvertedType::Int32)
            ) {
                Ok(DeltaTableFieldDataType::Int32)
            } else {
                Err(unsupported_datafusion_parquet_field(field))
            };
        }
        Some(BrowserParquetLogicalType::Date) => {
            return if matches!(
                field.converted_type.as_ref(),
                None | Some(BrowserParquetConvertedType::Date)
            ) {
                Ok(DeltaTableFieldDataType::Date32)
            } else {
                Err(unsupported_datafusion_parquet_field(field))
            };
        }
        Some(_) => return Err(unsupported_datafusion_parquet_field(field)),
        None => {}
    }

    match field.converted_type.as_ref() {
        None | Some(BrowserParquetConvertedType::Int32) => Ok(DeltaTableFieldDataType::Int32),
        Some(BrowserParquetConvertedType::Date) => Ok(DeltaTableFieldDataType::Date32),
        Some(_) => Err(unsupported_datafusion_parquet_field(field)),
    }
}

fn datafusion_int64_type_from_parquet_field(
    field: &BrowserParquetField,
) -> Result<DeltaTableFieldDataType, QueryError> {
    match field.logical_type.as_ref() {
        Some(BrowserParquetLogicalType::Integer {
            bit_width: 64,
            is_signed: true,
        }) => {
            return if matches!(
                field.converted_type.as_ref(),
                None | Some(BrowserParquetConvertedType::Int64)
            ) {
                Ok(DeltaTableFieldDataType::Int64)
            } else {
                Err(unsupported_datafusion_parquet_field(field))
            };
        }
        Some(BrowserParquetLogicalType::Timestamp {
            is_adjusted_to_utc: true,
            unit,
        }) => {
            let Some(time_unit) = datafusion_timestamp_time_unit(unit) else {
                return Err(unsupported_datafusion_parquet_field(field));
            };
            return if converted_timestamp_type_matches(field.converted_type.as_ref(), time_unit) {
                Ok(DeltaTableFieldDataType::Timestamp(
                    time_unit,
                    Some("UTC".into()),
                ))
            } else {
                Err(unsupported_datafusion_parquet_field(field))
            };
        }
        Some(_) => return Err(unsupported_datafusion_parquet_field(field)),
        None => {}
    }

    match field.converted_type.as_ref() {
        None | Some(BrowserParquetConvertedType::Int64) => Ok(DeltaTableFieldDataType::Int64),
        Some(BrowserParquetConvertedType::TimestampMillis) => Ok(
            DeltaTableFieldDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        ),
        Some(BrowserParquetConvertedType::TimestampMicros) => Ok(
            DeltaTableFieldDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
        Some(_) => Err(unsupported_datafusion_parquet_field(field)),
    }
}

fn datafusion_timestamp_time_unit(unit: &BrowserParquetTimeUnit) -> Option<TimeUnit> {
    match unit {
        BrowserParquetTimeUnit::Millis => Some(TimeUnit::Millisecond),
        BrowserParquetTimeUnit::Micros => Some(TimeUnit::Microsecond),
        BrowserParquetTimeUnit::Nanos => None,
    }
}

fn converted_timestamp_type_matches(
    converted_type: Option<&BrowserParquetConvertedType>,
    time_unit: TimeUnit,
) -> bool {
    matches!(
        (converted_type, time_unit),
        (None, _)
            | (
                Some(BrowserParquetConvertedType::TimestampMillis),
                TimeUnit::Millisecond
            )
            | (
                Some(BrowserParquetConvertedType::TimestampMicros),
                TimeUnit::Microsecond
            )
    )
}

fn datafusion_byte_array_type_from_parquet_field(
    field: &BrowserParquetField,
) -> Result<DeltaTableFieldDataType, QueryError> {
    match field.logical_type.as_ref() {
        Some(BrowserParquetLogicalType::String) | Some(BrowserParquetLogicalType::Json) => {
            return Ok(DeltaTableFieldDataType::Utf8);
        }
        Some(BrowserParquetLogicalType::Bson)
        | Some(BrowserParquetLogicalType::Enum)
        | Some(BrowserParquetLogicalType::Geometry { .. })
        | Some(BrowserParquetLogicalType::Geography { .. })
        | Some(BrowserParquetLogicalType::Unrecognized { .. }) => {
            return Ok(DeltaTableFieldDataType::Binary);
        }
        Some(_) => return Err(unsupported_datafusion_parquet_field(field)),
        None => {}
    }

    match field.converted_type.as_ref() {
        None => Ok(DeltaTableFieldDataType::Binary),
        Some(BrowserParquetConvertedType::Utf8) | Some(BrowserParquetConvertedType::Json) => {
            Ok(DeltaTableFieldDataType::Utf8)
        }
        Some(BrowserParquetConvertedType::Bson) | Some(BrowserParquetConvertedType::Enum) => {
            Ok(DeltaTableFieldDataType::Binary)
        }
        Some(_) => Err(unsupported_datafusion_parquet_field(field)),
    }
}

fn field_has_no_annotations(field: &BrowserParquetField) -> bool {
    field.logical_type.is_none() && field.converted_type.is_none()
}

fn unsupported_datafusion_parquet_field(field: &BrowserParquetField) -> QueryError {
    let logical_type = field
        .logical_type
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "<none>".to_string());
    let converted_type = field
        .converted_type
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "<none>".to_string());

    QueryError::new(
        QueryErrorCode::UnsupportedFeature,
        format!(
            "browser DataFusion schema does not yet support Parquet field '{}' with physical type {}, logical type {}, converted type {}, definition level {}, repetition level {}, repetition {}",
            field.name,
            field.physical_type,
            logical_type,
            converted_type,
            field.max_definition_level,
            field.max_repetition_level,
            field.repetition
        ),
        runtime_target(),
    )
}

fn datafusion_query_metrics(
    scan_metrics: DataFusionScanMetricsSummary,
    fallback_file_count: u64,
    footer_reads: Option<u64>,
    range_read_metrics: wasm_parquet_engine::ParquetRangeReadMetrics,
    snapshot_bootstrap_duration_ms: Option<u64>,
    access_mode: Option<query_contract::BrowserAccessMode>,
    prebootstrap_pruning: BrowserPrebootstrapPruningSummary,
    files_pruned_after_bootstrap: u64,
    reuse_metrics: DataFusionSessionReuseMetrics,
    started_at: BrowserRuntimeInstant,
    encoded_bytes: u64,
) -> QueryMetricsSummary {
    QueryMetricsSummary {
        bytes_fetched: scan_metrics.bytes_fetched,
        duration_ms: started_at.elapsed_ms(),
        files_touched: if scan_metrics.scan_count > 0 {
            scan_metrics.files_touched
        } else {
            fallback_file_count
        },
        files_skipped: scan_metrics
            .files_skipped
            .saturating_add(prebootstrap_pruning.files_pruned)
            .saturating_add(files_pruned_after_bootstrap),
        prebootstrap_fail_open_count: Some(prebootstrap_pruning.fail_open_count),
        prebootstrap_files_pruned: Some(prebootstrap_pruning.files_pruned),
        footer_reads_avoided: Some(prebootstrap_pruning.footer_reads_avoided),
        prebootstrap_candidate_files: Some(prebootstrap_pruning.candidate_files),
        row_groups_touched: scan_metrics.row_groups_touched,
        row_groups_skipped: scan_metrics.row_groups_skipped,
        footer_reads,
        bootstrap_footer_range_reads: Some(range_read_metrics.bootstrap_footer_range_reads),
        scan_footer_range_reads: Some(range_read_metrics.scan_footer_range_reads),
        scan_data_range_reads: Some(range_read_metrics.scan_data_range_reads),
        duplicate_range_reads: Some(range_read_metrics.duplicate_range_reads),
        coalesced_range_reads: Some(range_read_metrics.coalesced_range_reads),
        coalesced_gap_bytes_fetched: Some(range_read_metrics.coalesced_gap_bytes_fetched),
        scan_overfetch_bytes: Some(range_read_metrics.scan_overfetch_bytes()),
        footer_cache_hits: Some(range_read_metrics.footer_cache_hits),
        footer_cache_misses: Some(range_read_metrics.footer_cache_misses),
        footer_range_reads_avoided: Some(range_read_metrics.footer_range_reads_avoided),
        footer_cache_degraded_identity_reads: Some(
            range_read_metrics.footer_cache_degraded_identity_reads,
        ),
        identity_present_range_reads: Some(range_read_metrics.identity_present_range_reads),
        identity_missing_range_reads: Some(range_read_metrics.identity_missing_range_reads),
        range_cache_hits: Some(range_read_metrics.range_cache_hits),
        range_cache_misses: Some(range_read_metrics.range_cache_misses),
        range_cache_bytes_reused: Some(range_read_metrics.range_cache_bytes_reused),
        range_cache_bytes_stored: Some(range_read_metrics.range_cache_bytes_stored),
        range_cache_validation_misses: Some(range_read_metrics.range_cache_validation_misses),
        range_cache_degraded_identity_reads: Some(
            range_read_metrics.range_cache_degraded_identity_reads,
        ),
        range_readahead_requests: Some(range_read_metrics.range_readahead_requests),
        range_readahead_bytes_fetched: Some(range_read_metrics.range_readahead_bytes_fetched),
        range_readahead_bytes_used: Some(range_read_metrics.range_readahead_bytes_used),
        range_readahead_wasted_bytes: Some(range_read_metrics.range_readahead_wasted_bytes),
        descriptor_resolution_count: None,
        delta_log_manifest_list_count: None,
        delta_log_manifest_list_duration_ms: None,
        snapshot_resolve_count: None,
        snapshot_resolve_duration_ms: None,
        descriptor_cache_hit: None,
        session_reuse_count: Some(reuse_metrics.session_reuse_count),
        opened_table_reuse_count: Some(reuse_metrics.opened_table_reuse_count),
        identity_refresh_count: Some(reuse_metrics.identity_refresh_count),
        access_envelope_refresh_count: Some(reuse_metrics.access_envelope_refresh_count),
        rows_emitted: scan_metrics.rows_emitted,
        snapshot_bootstrap_duration_ms,
        access_mode,
        arrow_ipc_bytes: Some(encoded_bytes),
        arrow_ipc_chunk_count: None,
        preview_rows: None,
        preview_string_bytes: None,
        planning_duration_ms: None,
        arrow_ipc_encode_duration_ms: None,
        preview_duration_ms: None,
        coordinator_peak_staged_bytes: None,
        coordinator_staging_limit_bytes: None,
        cursor_peak_pending_encoded_bytes: None,
        cursor_peak_transport_chunk_bytes: None,
        page_index_decision: scan_metrics.page_index_decision,
        ..QueryMetricsSummary::default()
    }
}

fn cursor_fault_error(error: CursorFault) -> QueryError {
    session_execution_error(format!(
        "browser DataFusion Arrow IPC cursor fault: {error}"
    ))
}

fn session_execution_error(message: impl Into<String>) -> QueryError {
    QueryError::new(QueryErrorCode::ExecutionFailed, message, runtime_target())
}

fn validate_datafusion_request_match(
    table: &CachedDataFusionTable,
    request: &QueryRequest,
) -> Result<(), QueryError> {
    let table_uri = table.materialized.table_uri();
    if request.table_uri != table_uri {
        return Err(QueryError::new(
            QueryErrorCode::InvalidRequest,
            format!(
                "query table URI '{}' does not match open table URI '{}'",
                request.table_uri, table_uri
            ),
            runtime_target(),
        ));
    }

    if let Some(snapshot_version) = request.snapshot_version {
        let table_snapshot_version = table.materialized.snapshot_version();
        if snapshot_version != table_snapshot_version {
            return Err(QueryError::new(
                QueryErrorCode::InvalidRequest,
                format!(
                    "query snapshot version {snapshot_version} does not match open table snapshot version {table_snapshot_version}"
                ),
                runtime_target(),
            ));
        }
    }

    Ok(())
}

fn validate_datafusion_sql_scope(
    table_name: &str,
    sql: &str,
    parameter_count: usize,
) -> Result<(), QueryError> {
    validate_datafusion_sql_scope_inner(table_name, sql, parameter_count, false)
}

fn validate_datafusion_sql_scope_inner(
    table_name: &str,
    sql: &str,
    parameter_count: usize,
    local_arrow: bool,
) -> Result<(), QueryError> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql)
        .map_err(|error| invalid_datafusion_sql(format!("invalid SQL: {error}")))?;
    if statements.len() != 1 {
        return Err(invalid_datafusion_sql(
            "sql must contain exactly one read-only SELECT statement",
        ));
    }

    let statement = statements
        .into_iter()
        .next()
        .expect("statement length already checked");
    let SqlStatement::Query(query) = statement else {
        return Err(invalid_datafusion_sql(
            "only read-only SELECT statements are supported",
        ));
    };

    validate_datafusion_query_scope(table_name, query.as_ref())?;
    if local_arrow
        && query
            .visit(&mut LocalArrowTableFactors(table_name))
            .is_break()
    {
        return Err(wrong_datafusion_table_error(table_name));
    }
    let mut positions = BTreeSet::new();
    let result = sqlparser::ast::visit_expressions(query.as_ref(), |expr| {
        if let SqlExpr::Value(value) = expr {
            if let SqlValue::Placeholder(id) = &value.value {
                let Some(position) = id.strip_prefix('$').and_then(|n| n.parse::<usize>().ok())
                else {
                    return ControlFlow::Break(());
                };
                if position == 0 || position > parameter_count || id != &format!("${position}") {
                    return ControlFlow::Break(());
                }
                positions.insert(position);
            }
        }
        ControlFlow::Continue(())
    });
    if result.is_break() || positions.len() != parameter_count {
        return Err(invalid_datafusion_sql(
            "SQL parameters must match positions $1 through $N",
        ));
    }
    Ok(())
}

struct LocalArrowTableFactors<'a>(&'a str);

impl Visitor for LocalArrowTableFactors<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &SqlQuery) -> ControlFlow<Self::Break> {
        match query.body.as_ref() {
            SqlSetExpr::Select(select) if select.into.is_none() && query.with.is_none() => {
                ControlFlow::Continue(())
            }
            SqlSetExpr::Query(_) if query.with.is_none() => ControlFlow::Continue(()),
            _ => ControlFlow::Break(()),
        }
    }

    fn pre_visit_table_factor(&mut self, factor: &SqlTableFactor) -> ControlFlow<Self::Break> {
        match factor {
            SqlTableFactor::Table {
                name, args: None, ..
            } if WasmDataFusionEngine::table_names_match(self.0, &name.to_string()) => {
                ControlFlow::Continue(())
            }
            SqlTableFactor::Derived { .. } => ControlFlow::Continue(()),
            _ => ControlFlow::Break(()),
        }
    }
}

fn validate_datafusion_query_scope(table_name: &str, query: &SqlQuery) -> Result<(), QueryError> {
    if query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
        || query.with.is_some()
    {
        return Err(invalid_datafusion_sql(
            "only read-only SELECT statements are supported",
        ));
    }

    match query.body.as_ref() {
        SqlSetExpr::Select(select) => {
            validate_datafusion_select_scope(table_name, select.as_ref())?;
            validate_datafusion_query_relation_scope(table_name, query)
        }
        SqlSetExpr::Query(query) => validate_datafusion_query_scope(table_name, query.as_ref()),
        _ => Err(invalid_datafusion_sql(
            "only read-only SELECT statements are supported",
        )),
    }
}

fn validate_datafusion_select_scope(table_name: &str, select: &Select) -> Result<(), QueryError> {
    if select.into.is_some()
        || select.top.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || select.value_table_mode.is_some()
        || !select.connect_by.is_empty()
        || select.flavor != SelectFlavor::Standard
    {
        return Err(invalid_datafusion_sql(
            "only read-only SELECT statements are supported",
        ));
    }

    if select.from.len() != 1 {
        return Err(wrong_datafusion_table_error(table_name));
    }

    validate_datafusion_table_with_joins(
        table_name,
        select.from.first().expect("select.from length checked"),
    )
}

fn validate_datafusion_table_with_joins(
    table_name: &str,
    table_with_joins: &SqlTableWithJoins,
) -> Result<(), QueryError> {
    if !table_with_joins.joins.is_empty() {
        return Err(wrong_datafusion_table_error(table_name));
    }

    match &table_with_joins.relation {
        SqlTableFactor::Table {
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_hints,
            ..
        } => {
            if args.is_some()
                || !with_hints.is_empty()
                || version.is_some()
                || *with_ordinality
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_hints.is_empty()
            {
                return Err(wrong_datafusion_table_error(table_name));
            }

            // The relation visitor checks names in this scan and all subqueries.
            Ok(())
        }
        SqlTableFactor::Derived { subquery, .. } => {
            validate_datafusion_query_scope(table_name, subquery.as_ref())
        }
        _ => Err(wrong_datafusion_table_error(table_name)),
    }
}

fn validate_datafusion_query_relation_scope(
    table_name: &str,
    query: &SqlQuery,
) -> Result<(), QueryError> {
    let result = sqlparser::ast::visit_relations(query, |relation| {
        if relation.0.len() == 1
            && WasmDataFusionEngine::table_names_match(table_name, &relation.to_string())
        {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    });
    if result.is_break() {
        return Err(wrong_datafusion_table_error(table_name));
    }
    Ok(())
}

fn wrong_datafusion_table_error(table_name: &str) -> QueryError {
    invalid_datafusion_sql(format!("query must read only from table '{table_name}'"))
}

fn invalid_datafusion_sql(message: impl Into<String>) -> QueryError {
    QueryError::new(
        QueryErrorCode::InvalidRequest,
        format!(
            "browser DataFusion SQL scope does not allow: {}",
            message.into()
        ),
        runtime_target(),
    )
}

#[derive(Debug)]
struct DataFusionPagedSql<'a> {
    sql: Cow<'a, str>,
    /// Set when a result page was requested.
    order: Option<DataFusionResultPageOrderKeys>,
}

fn datafusion_sql_with_result_page(
    sql: &str,
    result_page: Option<QueryResultPage>,
) -> Result<DataFusionPagedSql<'_>, QueryError> {
    let Some(result_page) = result_page else {
        return Ok(DataFusionPagedSql {
            sql: Cow::Borrowed(sql),
            order: None,
        });
    };

    if result_page.limit == 0 {
        return Err(QueryError::new(
            QueryErrorCode::InvalidRequest,
            "browser DataFusion result page limit must be at least 1",
            runtime_target(),
        ));
    }
    if result_page.limit > MAX_QUERY_RESULT_PAGE_LIMIT {
        return Err(QueryError::new(
            QueryErrorCode::InvalidRequest,
            format!(
                "browser DataFusion result page limit {} exceeds maximum {}",
                result_page.limit, MAX_QUERY_RESULT_PAGE_LIMIT
            ),
            runtime_target(),
        ));
    }

    // The page is applied to the parsed statement and rendered back to SQL, so comments, trailing
    // semicolons and the user's own LIMIT cannot swallow or collide with the page clause.
    let mut statements = Parser::parse_sql(&GenericDialect {}, sql)
        .map_err(|error| invalid_datafusion_sql(format!("invalid SQL: {error}")))?;
    if statements.len() != 1 {
        return Err(QueryError::new(
            QueryErrorCode::InvalidRequest,
            "browser DataFusion result page requires exactly one SQL statement",
            runtime_target(),
        ));
    }
    let SqlStatement::Query(query) = statements.pop().expect("statement length already checked")
    else {
        return Err(invalid_datafusion_sql(
            "only read-only SELECT statements are supported",
        ));
    };

    let order = datafusion_result_page_order(&query);
    Ok(DataFusionPagedSql {
        sql: Cow::Owned(
            SqlStatement::Query(Box::new(sql_query_with_result_page(*query, result_page)))
                .to_string(),
        ),
        order: Some(order),
    })
}

/// The ORDER BY keys of a paged statement as written, before the output columns are known.
#[derive(Clone, Debug, Eq, PartialEq)]
enum DataFusionResultPageOrderKeys {
    Unordered,
    /// The leading top-level ORDER BY keys that name an output column, up to the first that does
    /// not. Empty when the first key is an expression or anything else in the statement sorts.
    Ordered(Vec<DataFusionOrderKey>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum DataFusionOrderKey {
    /// A bare identifier, normalized the way DataFusion normalizes it. DataFusion resolves it to the
    /// output column of that name first, so it is that column when exactly one has the name.
    Column(String),
    /// A 1-based position in the SELECT list, which DataFusion reads as that output column.
    Position(usize),
}

impl DataFusionResultPageOrderKeys {
    fn resolve(&self, output_columns: &[String]) -> BrowserDataFusionResultPageOrder {
        let Self::Ordered(keys) = self else {
            return BrowserDataFusionResultPageOrder::Unordered;
        };
        let key_columns = keys
            .iter()
            .map_while(|key| match key {
                DataFusionOrderKey::Column(name) => {
                    let mut matches = output_columns
                        .iter()
                        .enumerate()
                        .filter(|(_, column)| *column == name)
                        .map(|(index, _)| index);
                    match (matches.next(), matches.next()) {
                        (Some(index), None) => Some(index),
                        _ => None,
                    }
                }
                DataFusionOrderKey::Position(position) => position
                    .checked_sub(1)
                    .filter(|index| *index < output_columns.len()),
            })
            .collect();

        BrowserDataFusionResultPageOrder::Ordered { key_columns }
    }
}

fn datafusion_result_page_order(query: &SqlQuery) -> DataFusionResultPageOrderKeys {
    let mut sorts = DataFusionSortVisitor::default();
    let _ = query.visit(&mut sorts);
    if sorts.ordered_queries == 0 && !sorts.other_sorts {
        return DataFusionResultPageOrderKeys::Unordered;
    }

    // Only the top-level ORDER BY can be checked against output rows. A nested ORDER BY, a
    // window that partitions or orders its input, or DISTINCT ON sorts rows the page cannot see.
    let Some(order_by) = query
        .order_by
        .as_ref()
        .filter(|_| sorts.ordered_queries == 1 && !sorts.other_sorts)
    else {
        return DataFusionResultPageOrderKeys::Ordered(Vec::new());
    };
    let SqlOrderByKind::Expressions(order_by_exprs) = &order_by.kind else {
        return DataFusionResultPageOrderKeys::Ordered(Vec::new());
    };

    DataFusionResultPageOrderKeys::Ordered(
        order_by_exprs
            .iter()
            .map_while(|order_by_expr| match &order_by_expr.expr {
                SqlExpr::Identifier(ident) => {
                    Some(DataFusionOrderKey::Column(match ident.quote_style {
                        Some(_) => ident.value.clone(),
                        None => ident.value.to_ascii_lowercase(),
                    }))
                }
                SqlExpr::Value(value) => match &value.value {
                    SqlValue::Number(position, false) => position
                        .parse::<usize>()
                        .ok()
                        .map(DataFusionOrderKey::Position),
                    _ => None,
                },
                _ => None,
            })
            .collect(),
    )
}

#[derive(Default)]
struct DataFusionSortVisitor {
    ordered_queries: usize,
    other_sorts: bool,
}

impl Visitor for DataFusionSortVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &SqlQuery) -> ControlFlow<Self::Break> {
        if query.order_by.is_some() {
            self.ordered_queries += 1;
        }
        if let SqlSetExpr::Select(select) = query.body.as_ref() {
            if matches!(select.distinct, Some(SqlDistinct::On(_)))
                || !select.named_window.is_empty()
            {
                self.other_sorts = true;
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<Self::Break> {
        if let SqlExpr::Function(function) = expr {
            match &function.over {
                None => {}
                Some(SqlWindowType::WindowSpec(spec))
                    if spec.window_name.is_none()
                        && spec.partition_by.is_empty()
                        && spec.order_by.is_empty() => {}
                Some(_) => self.other_sorts = true,
            }
        }
        ControlFlow::Continue(())
    }
}

fn sql_query_with_result_page(query: SqlQuery, result_page: QueryResultPage) -> SqlQuery {
    let mut query = if query.limit_clause.is_some() || query.fetch.is_some() {
        sql_result_page_derived_query(query)
    } else {
        query
    };
    query.limit_clause = Some(SqlLimitClause::LimitOffset {
        limit: Some(sql_number(result_page.limit)),
        offset: Some(SqlOffset {
            value: sql_number(result_page.offset),
            rows: SqlOffsetRows::None,
        }),
        limit_by: Vec::new(),
    });
    query
}

// `SELECT * FROM (<query>) AS axon_result_page`, so the page applies after the query's own
// LIMIT, OFFSET or FETCH.
fn sql_result_page_derived_query(query: SqlQuery) -> SqlQuery {
    let select = Select {
        select_token: AttachedToken::empty(),
        optimizer_hint: None,
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection: vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())],
        exclude: None,
        into: None,
        from: vec![SqlTableWithJoins {
            relation: SqlTableFactor::Derived {
                lateral: false,
                subquery: Box::new(query),
                alias: Some(TableAlias {
                    explicit: true,
                    name: Ident::new("axon_result_page"),
                    columns: Vec::new(),
                }),
                sample: None,
            },
            joins: Vec::new(),
        }],
        lateral_views: Vec::new(),
        prewhere: None,
        selection: None,
        connect_by: Vec::new(),
        group_by: GroupByExpr::Expressions(Vec::new(), Vec::new()),
        cluster_by: Vec::new(),
        distribute_by: Vec::new(),
        sort_by: Vec::new(),
        having: None,
        named_window: Vec::new(),
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: SelectFlavor::Standard,
    };

    SqlQuery {
        with: None,
        body: Box::new(SqlSetExpr::Select(Box::new(select))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

fn sql_number(value: u64) -> SqlExpr {
    SqlExpr::value(SqlValue::Number(value.to_string(), false))
}

fn datafusion_query_budget_from_runtime_config(
    config: &BrowserRuntimeConfig,
) -> BrowserDataFusionQueryBudget {
    config
        .execution_budget
        .map(|execution_budget| BrowserDataFusionQueryBudget {
            max_scan_bytes: Some(execution_budget.max_bytes),
            max_scan_overfetch_bytes: None,
            max_output_ipc_bytes: Some(execution_budget.max_bytes),
            max_batches_in_flight: None,
            max_rows_returned: Some(execution_budget.max_rows),
        })
        .unwrap_or_default()
}

fn datafusion_query_budget_for_request(
    session_budget: BrowserDataFusionQueryBudget,
    request_limits: Option<QueryRuntimeLimits>,
) -> BrowserDataFusionQueryBudget {
    let Some(request_limits) = request_limits else {
        return session_budget;
    };

    BrowserDataFusionQueryBudget {
        max_scan_bytes: min_optional_budget(
            session_budget.max_scan_bytes,
            request_limits.max_scan_bytes,
        ),
        max_scan_overfetch_bytes: min_optional_budget(
            session_budget.max_scan_overfetch_bytes,
            request_limits.max_scan_overfetch_bytes,
        ),
        max_output_ipc_bytes: min_optional_budget(
            session_budget.max_output_ipc_bytes,
            request_limits.max_arrow_ipc_bytes,
        ),
        max_batches_in_flight: session_budget.max_batches_in_flight,
        max_rows_returned: min_optional_budget(
            session_budget.max_rows_returned,
            request_limits.max_result_rows,
        ),
    }
}

fn validate_datafusion_bootstrapped_execution_budget(
    bootstrapped: &BootstrappedBrowserSnapshot,
    execution_budget: Option<BrowserExecutionBudget>,
) -> Result<(), QueryError> {
    let Some(execution_budget) = execution_budget else {
        return Ok(());
    };

    let estimated_rows = bootstrapped
        .active_files()
        .iter()
        .try_fold(0_u64, |total, file| {
            total
                .checked_add(file.metadata().row_count)
                .ok_or_else(|| datafusion_budget_total_overflow_error("row"))
        })?;
    if estimated_rows > execution_budget.max_rows {
        return Err(datafusion_budget_exceeded_error(
            "row estimate",
            estimated_rows,
            execution_budget.max_rows,
        ));
    }

    let estimated_bytes = bootstrapped
        .active_files()
        .iter()
        .try_fold(0_u64, |total, file| {
            total
                .checked_add(file.size_bytes())
                .ok_or_else(|| datafusion_budget_total_overflow_error("byte"))
        })?;
    if estimated_bytes > execution_budget.max_bytes {
        return Err(datafusion_budget_exceeded_error(
            "byte estimate",
            estimated_bytes,
            execution_budget.max_bytes,
        ));
    }

    Ok(())
}

fn min_optional_budget(session_limit: Option<u64>, request_limit: Option<u64>) -> Option<u64> {
    match (session_limit, request_limit) {
        (Some(session_limit), Some(request_limit)) => Some(session_limit.min(request_limit)),
        (Some(session_limit), None) => Some(session_limit),
        (None, Some(request_limit)) => Some(request_limit),
        (None, None) => None,
    }
}

fn datafusion_budget_total_overflow_error(total_kind: &str) -> QueryError {
    QueryError::new(
        QueryErrorCode::ExecutionFailed,
        format!("browser DataFusion {total_kind} totals overflowed u64"),
        runtime_target(),
    )
}

fn datafusion_budget_exceeded_error(
    observed_kind: &str,
    observed: u64,
    max_allowed: u64,
) -> QueryError {
    QueryError::new(
        QueryErrorCode::FallbackRequired,
        format!(
            "browser DataFusion execution exceeded the configured {observed_kind} budget ({observed} > {max_allowed})"
        ),
        runtime_target(),
    )
    .with_fallback_reason(FallbackReason::BrowserRuntimeConstraint)
}

fn cached_table_bytes(
    materialized: &MaterializedBrowserSnapshot,
    bootstrapped: Option<&BootstrappedBrowserSnapshot>,
) -> Result<u64, QueryError> {
    let materialized_bytes = materialized_snapshot_bytes(materialized)?;
    let bootstrapped_bytes = bootstrapped
        .map(bootstrapped_snapshot_bytes)
        .transpose()?
        .unwrap_or(0);

    materialized_bytes
        .checked_add(bootstrapped_bytes)
        .ok_or_else(|| {
            QueryError::new(
                QueryErrorCode::ExecutionFailed,
                "browser DataFusion cached table size overflowed u64",
                runtime_target(),
            )
        })
}

fn materialized_snapshot_bytes(snapshot: &MaterializedBrowserSnapshot) -> Result<u64, QueryError> {
    snapshot
        .active_files()
        .iter()
        .try_fold(0_u64, |total, file| {
            total.checked_add(file.size_bytes()).ok_or_else(|| {
                QueryError::new(
                    QueryErrorCode::ExecutionFailed,
                    "browser DataFusion materialized snapshot size overflowed u64",
                    runtime_target(),
                )
            })
        })
}

fn bootstrapped_snapshot_bytes(snapshot: &BootstrappedBrowserSnapshot) -> Result<u64, QueryError> {
    snapshot
        .active_files()
        .iter()
        .try_fold(0_u64, |total, file| {
            let metadata = file.metadata();
            total
                .checked_add(metadata.object_size_bytes)
                .and_then(|value| value.checked_add(u64::from(metadata.footer_length_bytes)))
                .ok_or_else(|| {
                    QueryError::new(
                        QueryErrorCode::ExecutionFailed,
                        "browser DataFusion bootstrapped snapshot size overflowed u64",
                        runtime_target(),
                    )
                })
        })
}

fn missing_table_error(name: &str) -> QueryError {
    QueryError::new(
        QueryErrorCode::InvalidRequest,
        format!("browser DataFusion session does not have an open table named '{name}'"),
        runtime_target(),
    )
}

fn missing_table_file_error(name: &str, path: &str) -> QueryError {
    QueryError::new(
        QueryErrorCode::InvalidRequest,
        format!(
            "browser DataFusion session table '{name}' does not have an active parquet file at path '{path}'"
        ),
        runtime_target(),
    )
}

pub fn memory_baseline_bytes() -> u64 {
    size_of::<BrowserDataFusionSession>() as u64
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    use query_contract::{BrowserHttpFileDescriptor, CapabilityReport};

    #[test]
    fn failed_canonical_replacement_preserves_an_ordinary_table() {
        let mut session =
            BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX).unwrap();
        let descriptor = empty_delta_descriptor();
        let request = QueryRequest::new(
            descriptor.table_uri.clone(),
            "SELECT COUNT(*) FROM events",
            ExecutionTarget::BrowserWasm,
        );
        test_runtime().block_on(async {
            session
                .open_delta_table("events", descriptor)
                .await
                .unwrap();
            session
                .open_canonical_checkpoint_table(
                    "events".to_owned(),
                    "https://example.test/replacement/".to_owned(),
                    None,
                    "[]",
                )
                .await
                .unwrap_err();
            assert!(session.contains_table("events"));
            assert_eq!(
                session
                    .sql("events", &request)
                    .await
                    .unwrap()
                    .runtime_result
                    .row_count,
                1
            );
        });
    }
    #[test]
    fn empty_kernel_reopen_uses_incoming_schema_and_preserves_it_on_refusal() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let mut descriptor = empty_delta_descriptor();
        let query = |column| {
            QueryRequest::new(
                descriptor.table_uri.clone(),
                format!("SELECT COUNT({column}) FROM events"),
                ExecutionTarget::BrowserWasm,
            )
        };
        let initial_query = query("old_value");
        let next_query = query("new_value");
        let schema = |column| {
            format!(
                r#"{{"type":"struct","fields":[{{"name":"{column}","type":"long","nullable":true,"metadata":{{}}}}]}}"#
            )
        };
        test_runtime().block_on(async {
            session
                .open_delta_table_with_kernel_schema(
                    "events".into(),
                    descriptor.clone(),
                    Some(&schema("old_value")),
                )
                .await
                .unwrap();
            session.sql("events", &initial_query).await.unwrap();

            descriptor.snapshot_version += 1;
            session
                .open_delta_table_with_kernel_schema(
                    "events".into(),
                    descriptor.clone(),
                    Some(&schema("new_value")),
                )
                .await
                .unwrap();
            assert!(session.sql("events", &initial_query).await.is_err());
            session.sql("events", &next_query).await.unwrap();

            descriptor.snapshot_version += 1;
            assert!(session
                .open_delta_table_with_kernel_schema("events".into(), descriptor, Some("{}"))
                .await
                .is_err());
            session.sql("events", &next_query).await.unwrap();
        });
    }

    #[test]
    fn open_delta_table_registers_descriptor_and_sql_returns_arrow_ipc() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let descriptor = empty_delta_descriptor();
        let request = QueryRequest::new(
            descriptor.table_uri.clone(),
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        );

        test_runtime().block_on(async {
            session
                .open_delta_table("events", descriptor)
                .await
                .expect("open_delta_table should register the DataFusion table");

            let result = session
                .sql("events", &request)
                .await
                .expect("SQL should execute through the DataFusion session");

            assert!(session.contains_table("events"));
            assert!(!result.runtime_result.ipc_bytes.is_empty());
            assert_eq!(result.runtime_result.row_count, 1);
            assert_eq!(result.response.executed_on, ExecutionTarget::BrowserWasm);
            assert_eq!(result.response.metrics.rows_emitted, 0);
            assert!(result.response.explain.is_none());
        });
    }

    #[test]
    fn cursor_restores_default_registration_before_the_first_pull() {
        let default_budget = BrowserDataFusionQueryBudget {
            max_output_ipc_bytes: Some(4096),
            ..BrowserDataFusionQueryBudget::default()
        };
        let mut session = BrowserDataFusionSession::new_with_query_budget(
            BrowserRuntimeConfig::default(),
            u64::MAX,
            default_budget,
        )
        .expect("default browser runtime config should be supported");
        let descriptor = empty_delta_descriptor();
        let mut request = QueryRequest::new(
            descriptor.table_uri.clone(),
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        );
        request.options.runtime_limits = Some(QueryRuntimeLimits {
            max_arrow_ipc_bytes: Some(2048),
            ..QueryRuntimeLimits::default()
        });

        test_runtime().block_on(async {
            session
                .open_delta_table("events", descriptor)
                .await
                .unwrap();
            let mut cursor = session
                .start_arrow_ipc_cursor(
                    "events",
                    &request,
                    IpcStreamLimits {
                        max_transport_chunk_bytes: 64,
                        max_pending_encoded_batch_bytes: 2048,
                        max_total_encoded_bytes: Some(2048),
                        preview_rows: 1,
                        max_preview_string_bytes: None,
                    },
                )
                .await
                .unwrap();

            assert_eq!(session.datafusion.query_budget(), default_budget.into());
            let first = cursor.next().await.unwrap().unwrap();
            assert!(matches!(first, BrowserDataFusionIpcCursorItem::Chunk(_)));
            let terminal = loop {
                match cursor.next().await.unwrap().unwrap() {
                    BrowserDataFusionIpcCursorItem::Chunk(_) => {}
                    BrowserDataFusionIpcCursorItem::Terminal(terminal) => break terminal,
                }
            };
            assert!(terminal.memory_metrics.limit_bytes > 0);
            assert_eq!(terminal.memory_metrics.reserved_bytes, 0);
            assert!(terminal.memory_metrics.peak_bytes <= terminal.memory_metrics.limit_bytes);
        });
    }

    #[test]
    fn datafusion_session_sql_returns_explain_when_requested() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let descriptor = empty_delta_descriptor();
        let mut request = QueryRequest::new(
            descriptor.table_uri.clone(),
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        );
        request.options.include_explain = true;

        let result = test_runtime()
            .block_on(async {
                session
                    .open_delta_table("events", descriptor)
                    .await
                    .expect("open_delta_table should register the DataFusion table");
                session.sql("events", &request).await
            })
            .expect("SQL should execute through the DataFusion session");

        let explain = result
            .response
            .explain
            .as_deref()
            .expect("include_explain should populate response.explain");
        assert!(
            explain.contains("DataFusion"),
            "explain text should identify the DataFusion plan: {explain}"
        );
        assert!(
            explain.contains("events"),
            "explain text should reference the registered table: {explain}"
        );
    }

    #[test]
    fn datafusion_session_applies_request_runtime_limits() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let descriptor = empty_delta_descriptor();
        let request = QueryRequest::new(
            descriptor.table_uri.clone(),
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        )
        .with_options(query_contract::QueryExecutionOptions {
            runtime_limits: Some(query_contract::QueryRuntimeLimits {
                max_result_rows: None,
                max_arrow_ipc_bytes: Some(1),
                max_preview_string_bytes: None,
                max_scan_bytes: None,
                max_scan_overfetch_bytes: None,
            }),
            ..query_contract::QueryExecutionOptions::default()
        });

        let error = test_runtime()
            .block_on(async {
                session
                    .open_delta_table("events", descriptor)
                    .await
                    .expect("open_delta_table should register the DataFusion table");
                session.sql("events", &request).await
            })
            .expect_err("per-request Arrow IPC budget should be enforced");

        assert_eq!(error.code, QueryErrorCode::ResourceExhausted);
        assert_eq!(error.fallback_reason, None);
        assert_eq!(
            error.resource_details,
            Some(query_contract::QueryResourceDetails {
                resource: query_contract::QueryResource::ResultOutput,
                reason: query_contract::QueryResourceReason::QuotaExceeded,
            })
        );
        assert!(
            error.message.contains("max_output_ipc_bytes"),
            "error should describe the request runtime budget: {}",
            error.message
        );
    }

    #[test]
    fn result_page_wraps_datafusion_sql_with_limit_and_offset() {
        let page = QueryResultPage {
            limit: 501,
            offset: 500,
        };

        let paged_sql = datafusion_sql_with_result_page("SELECT * FROM events;", Some(page))
            .expect("valid SELECT should be pageable");

        assert_eq!(
            paged_sql.sql.as_ref(),
            "SELECT * FROM events LIMIT 501 OFFSET 500"
        );
    }

    #[test]
    fn result_page_rejects_limits_over_runtime_limit() {
        let error = datafusion_sql_with_result_page(
            "SELECT * FROM events",
            Some(QueryResultPage {
                limit: MAX_QUERY_RESULT_PAGE_LIMIT + 1,
                offset: 0,
            }),
        )
        .expect_err("oversized result pages should be rejected");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(
            error.message.contains("result page limit"),
            "error should describe the oversized result page limit: {}",
            error.message
        );
    }

    #[test]
    fn result_page_wraps_datafusion_sql_with_top_level_offset() {
        let page = QueryResultPage {
            limit: 501,
            offset: 500,
        };

        let paged_sql = datafusion_sql_with_result_page(
            "SELECT * FROM events ORDER BY id OFFSET 10;",
            Some(page),
        )
        .expect("valid SELECT with OFFSET should be pageable");

        assert_eq!(
            paged_sql.sql.as_ref(),
            "SELECT * FROM (SELECT * FROM events ORDER BY id OFFSET 10) AS axon_result_page LIMIT 501 OFFSET 500"
        );
    }

    #[test]
    fn result_page_applies_to_sql_that_ends_in_a_comment() {
        let page = QueryResultPage {
            limit: 501,
            offset: 500,
        };

        for (sql, expected) in [
            (
                "SELECT id FROM events -- check",
                "SELECT id FROM events LIMIT 501 OFFSET 500",
            ),
            (
                "SELECT id\nFROM events\nWHERE id < 600\n-- AND id % 2 = 0\n",
                "SELECT id FROM events WHERE id < 600 LIMIT 501 OFFSET 500",
            ),
            (
                "SELECT id FROM events ORDER BY id; -- done",
                "SELECT id FROM events ORDER BY id LIMIT 501 OFFSET 500",
            ),
            (
                "SELECT id FROM events /* trailing note */;",
                "SELECT id FROM events LIMIT 501 OFFSET 500",
            ),
            (
                "SELECT id FROM events LIMIT 3 -- sample",
                "SELECT * FROM (SELECT id FROM events LIMIT 3) AS axon_result_page LIMIT 501 OFFSET 500",
            ),
        ] {
            let paged_sql = datafusion_sql_with_result_page(sql, Some(page))
                .unwrap_or_else(|error| panic!("{sql:?} should be pageable: {error:?}"));
            assert_eq!(paged_sql.sql.as_ref(), expected, "{sql:?}");
        }
    }

    #[test]
    fn result_page_rejects_sql_without_a_statement() {
        for sql in ["", " ; ", "-- only a comment"] {
            let error = datafusion_sql_with_result_page(
                sql,
                Some(QueryResultPage {
                    limit: 501,
                    offset: 0,
                }),
            )
            .expect_err("empty SQL should not be paged");
            assert_eq!(error.code, QueryErrorCode::InvalidRequest, "{sql:?}");
        }
    }

    #[test]
    fn result_page_reports_how_the_statement_orders_rows() {
        use DataFusionOrderKey::{Column, Position};
        use DataFusionResultPageOrderKeys::{Ordered, Unordered};

        let page = QueryResultPage {
            limit: 501,
            offset: 0,
        };
        for (sql, expected) in [
            ("SELECT id FROM events WHERE id < 10", Unordered),
            ("SELECT id FROM events LIMIT 3 -- sample", Unordered),
            (
                "SELECT category, COUNT(*) AS n FROM events GROUP BY category",
                Unordered,
            ),
            ("SELECT id, COUNT(*) OVER () AS n FROM events", Unordered),
            (
                "SELECT category, array_agg(id ORDER BY id) AS ids FROM events GROUP BY category",
                Unordered,
            ),
            (
                "SELECT id, category FROM events ORDER BY category DESC, id",
                Ordered(vec![Column("category".into()), Column("id".into())]),
            ),
            (
                "SELECT id % 4 AS Bucket, \"Id\" FROM events ORDER BY BUCKET, \"Id\", 1",
                Ordered(vec![
                    Column("bucket".into()),
                    Column("Id".into()),
                    Position(1),
                ]),
            ),
            (
                "SELECT id FROM events ORDER BY category, id % 4, id LIMIT 10",
                Ordered(vec![Column("category".into())]),
            ),
            ("SELECT id FROM events ORDER BY id % 4", Ordered(Vec::new())),
            ("SELECT id FROM events ORDER BY events.id", Ordered(Vec::new())),
            (
                "SELECT * FROM (SELECT id FROM events ORDER BY id LIMIT 10) AS t",
                Ordered(Vec::new()),
            ),
            (
                "SELECT id FROM events WHERE id IN (SELECT id FROM events ORDER BY id LIMIT 2) ORDER BY id",
                Ordered(Vec::new()),
            ),
            (
                "SELECT id, SUM(id) OVER (ORDER BY category ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM events",
                Ordered(Vec::new()),
            ),
            (
                "SELECT id, ROW_NUMBER() OVER (PARTITION BY category) AS n FROM events ORDER BY id",
                Ordered(Vec::new()),
            ),
            (
                "SELECT id, SUM(id) OVER w AS s FROM events WINDOW w AS (ORDER BY id)",
                Ordered(Vec::new()),
            ),
            (
                "SELECT DISTINCT ON (category) category, id FROM events ORDER BY category, id",
                Ordered(Vec::new()),
            ),
        ] {
            let paged_sql = datafusion_sql_with_result_page(sql, Some(page))
                .unwrap_or_else(|error| panic!("{sql:?} should be pageable: {error:?}"));
            assert_eq!(paged_sql.order, Some(expected), "{sql:?}");
        }

        let unpaged = datafusion_sql_with_result_page("SELECT id FROM events ORDER BY id", None)
            .expect("SQL without a result page passes through");
        assert_eq!(unpaged.order, None);
    }

    #[test]
    fn result_page_order_keys_resolve_to_single_matching_output_columns() {
        use DataFusionOrderKey::{Column, Position};

        let columns = ["id".to_string(), "category".to_string(), "id_2".to_string()];
        let order = DataFusionResultPageOrderKeys::Ordered(vec![
            Column("category".into()),
            Position(1),
            Column("missing".into()),
            Column("id_2".into()),
        ]);
        assert_eq!(
            order.resolve(&columns),
            BrowserDataFusionResultPageOrder::Ordered {
                key_columns: vec![1, 0]
            }
        );

        let duplicated = ["id".to_string(), "id".to_string()];
        assert_eq!(
            DataFusionResultPageOrderKeys::Ordered(vec![Column("id".into())]).resolve(&duplicated),
            BrowserDataFusionResultPageOrder::Ordered {
                key_columns: Vec::new()
            }
        );
        assert_eq!(
            DataFusionResultPageOrderKeys::Ordered(vec![Position(3)]).resolve(&duplicated),
            BrowserDataFusionResultPageOrder::Ordered {
                key_columns: Vec::new()
            }
        );
        assert_eq!(
            DataFusionResultPageOrderKeys::Unordered.resolve(&duplicated),
            BrowserDataFusionResultPageOrder::Unordered
        );
    }

    #[test]
    fn cursor_terminal_reports_the_result_page_order() {
        for (sql, result_page, expected) in [
            (
                "SELECT COUNT(*) AS rows FROM events",
                Some(QueryResultPage {
                    limit: 501,
                    offset: 0,
                }),
                Some(BrowserDataFusionResultPageOrder::Unordered),
            ),
            (
                "SELECT COUNT(*) AS rows FROM events ORDER BY rows -- check",
                Some(QueryResultPage {
                    limit: 501,
                    offset: 0,
                }),
                Some(BrowserDataFusionResultPageOrder::Ordered {
                    key_columns: vec![0],
                }),
            ),
            (
                "SELECT COUNT(*) AS rows FROM events ORDER BY rows",
                None,
                None,
            ),
        ] {
            let mut session =
                BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
                    .expect("default browser runtime config should be supported");
            let descriptor = empty_delta_descriptor();
            let mut request = QueryRequest::new(
                descriptor.table_uri.clone(),
                sql,
                ExecutionTarget::BrowserWasm,
            );
            request.options.result_page = result_page;

            let terminal = test_runtime().block_on(async {
                session
                    .open_delta_table("events", descriptor)
                    .await
                    .unwrap();
                let mut cursor = session
                    .start_arrow_ipc_cursor("events", &request, IpcStreamLimits::default())
                    .await
                    .unwrap_or_else(|error| panic!("{sql:?} should start: {error:?}"));
                loop {
                    match cursor.next().await.unwrap().unwrap() {
                        BrowserDataFusionIpcCursorItem::Chunk(_) => {}
                        BrowserDataFusionIpcCursorItem::Terminal(terminal) => break terminal,
                    }
                }
            });

            assert_eq!(terminal.status, QueryTerminalStatus::Succeeded, "{sql:?}");
            assert_eq!(terminal.result_page, expected, "{sql:?}");
        }
    }

    #[test]
    fn sql_requires_table_to_be_opened_before_query_execution() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let request = QueryRequest::new(
            "gs://axon-fixtures/empty",
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        );

        let error = test_runtime()
            .block_on(session.sql("events", &request))
            .expect_err("SQL must fail before the table is opened");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(error.message.contains("open table named 'events'"));
    }

    #[test]
    fn datafusion_sql_rejects_request_for_a_different_table_uri() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let descriptor = empty_delta_descriptor();
        let request = QueryRequest::new(
            "gs://axon-fixtures/different",
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        );

        let error = test_runtime()
            .block_on(async {
                session
                    .open_delta_table("events", descriptor)
                    .await
                    .expect("open_delta_table should register the DataFusion table");
                session.sql("events", &request).await
            })
            .expect_err("DataFusion SQL should keep table/query descriptor matching");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(error.message.contains("does not match open table"));
    }

    #[test]
    fn disposed_datafusion_table_can_be_reopened_with_the_same_name() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");

        test_runtime().block_on(async {
            session
                .open_delta_table("events", empty_delta_descriptor())
                .await
                .expect("first open should register the DataFusion table");
            assert!(session.dispose_table("events"));

            session
                .open_delta_table("events", empty_delta_descriptor())
                .await
                .expect("dispose should deregister the DataFusion table name");
        });
    }

    #[test]
    fn opening_existing_datafusion_table_replaces_registered_descriptor() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let first_descriptor = delta_descriptor("gs://axon-fixtures/empty-v1", 1);
        let second_descriptor = delta_descriptor("gs://axon-fixtures/empty-v2", 2);
        let mut second_request = QueryRequest::new(
            second_descriptor.table_uri.clone(),
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        );
        second_request.snapshot_version = Some(second_descriptor.snapshot_version);
        let first_request = QueryRequest::new(
            first_descriptor.table_uri.clone(),
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        );

        test_runtime().block_on(async {
            session
                .open_delta_table("events", first_descriptor)
                .await
                .expect("first open should register the DataFusion table");
            session
                .open_delta_table("events", second_descriptor)
                .await
                .expect("same-name open should replace the registered DataFusion table");

            session
                .sql("events", &second_request)
                .await
                .expect("query should run against the replacement descriptor");
            let error = session
                .sql("events", &first_request)
                .await
                .expect_err("old descriptor should no longer match the open table");

            assert_eq!(error.code, QueryErrorCode::InvalidRequest);
            assert!(error.message.contains("does not match open table"));
        });
    }

    #[test]
    fn datafusion_sql_rejects_non_select_statements_before_execution() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let request = QueryRequest::new(
            "gs://axon-fixtures/empty",
            "CREATE TABLE copied AS SELECT * FROM events",
            ExecutionTarget::BrowserWasm,
        );

        let error = test_runtime()
            .block_on(async {
                session
                    .open_delta_table("events", empty_delta_descriptor())
                    .await
                    .expect("open_delta_table should register the DataFusion table");
                session.sql("events", &request).await
            })
            .expect_err("DataFusion SQL should reject non-SELECT statements");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(error.message.contains("read-only SELECT"));
    }

    #[test]
    fn datafusion_sql_rejects_scalar_subquery_against_other_open_table() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let events = delta_descriptor("gs://axon-fixtures/events", 1);
        let metrics = delta_descriptor("gs://axon-fixtures/metrics", 1);
        let request = QueryRequest::new(
            events.table_uri.clone(),
            "SELECT (SELECT COUNT(*) FROM metrics) AS leaked FROM events",
            ExecutionTarget::BrowserWasm,
        );

        let error = test_runtime()
            .block_on(async {
                session
                    .open_delta_table("events", events)
                    .await
                    .expect("events table should open");
                session
                    .open_delta_table("metrics", metrics)
                    .await
                    .expect("metrics table should open");
                session.sql("events", &request).await
            })
            .expect_err("DataFusion SQL should reject nested reads from another table");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(error.message.contains("read only from table 'events'"));
    }

    #[test]
    fn datafusion_sql_rejects_exists_subquery_against_other_open_table() {
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("default browser runtime config should be supported");
        let events = delta_descriptor("gs://axon-fixtures/events", 1);
        let metrics = delta_descriptor("gs://axon-fixtures/metrics", 1);
        let request = QueryRequest::new(
            events.table_uri.clone(),
            "SELECT COUNT(*) AS rows FROM events WHERE EXISTS (SELECT 1 FROM metrics)",
            ExecutionTarget::BrowserWasm,
        );

        let error = test_runtime()
            .block_on(async {
                session
                    .open_delta_table("events", events)
                    .await
                    .expect("events table should open");
                session
                    .open_delta_table("metrics", metrics)
                    .await
                    .expect("metrics table should open");
                session.sql("events", &request).await
            })
            .expect_err("DataFusion SQL should reject predicate subqueries from another table");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(error.message.contains("read only from table 'events'"));
    }

    // Host tests cannot fetch a blob URL, so this checks the admission decision alone. The web
    // app's delta-schema-changes tests read such files.
    #[test]
    fn a_browser_local_file_is_accepted_without_an_etag() {
        let snapshot = large_bootstrapped_snapshot();
        let declared = DeltaTableSchema::new(vec![
            DeltaTableSchemaField::new("payload", DeltaTableFieldDataType::Binary, true),
            DeltaTableSchemaField::new("added", DeltaTableFieldDataType::Int32, true),
        ]);
        let mut descriptor = delta_descriptor(snapshot.table_uri(), snapshot.snapshot_version());
        descriptor.active_files.push(BrowserHttpFileDescriptor {
            path: "part-000.parquet".to_string(),
            url: "blob:https://axon.invalid/2cf91b7c".to_string(),
            size_bytes: 128,
            partition_values: BTreeMap::new(),
            stats: None,
            object_etag: None,
        });

        let (schema, prefixes) =
            datafusion_delta_schema(&descriptor, Some(&snapshot), Some(&declared)).unwrap();
        assert_eq!(schema, declared);
        assert_eq!(
            prefixes,
            BTreeMap::from([("part-000.parquet".to_string(), 1)])
        );

        descriptor.active_files[0].url = "https://axon.invalid/part-000.parquet".to_string();
        let error =
            datafusion_delta_schema(&descriptor, Some(&snapshot), Some(&declared)).unwrap_err();
        assert!(error.message.contains("requires a strong identity"));
    }

    #[test]
    fn datafusion_sql_rejects_bootstrapped_tables_over_configured_byte_budget() {
        let snapshot = large_bootstrapped_snapshot();
        let budget = BrowserExecutionBudget {
            max_rows: u64::MAX,
            max_bytes: 1,
        };

        let error = validate_datafusion_bootstrapped_execution_budget(&snapshot, Some(budget))
            .expect_err("DataFusion SQL should reject tables over the byte budget");

        assert_eq!(error.code, QueryErrorCode::FallbackRequired);
    }

    #[test]
    fn schema_adapter_unannotated_byte_array_parquet_field_maps_to_datafusion_binary() {
        let field = byte_array_field("payload", None, None);

        let data_type = datafusion_data_type_from_parquet_field(&field)
            .expect("browser DataFusion should use Arrow binary for unannotated BYTE_ARRAY");

        assert_eq!(data_type, DeltaTableFieldDataType::Binary);
    }

    #[test]
    fn schema_adapter_string_byte_array_parquet_fields_map_to_datafusion_utf8() {
        let cases = [
            byte_array_field(
                "string_logical",
                Some(BrowserParquetLogicalType::String),
                None,
            ),
            byte_array_field(
                "utf8_converted",
                None,
                Some(BrowserParquetConvertedType::Utf8),
            ),
        ];

        for field in cases {
            let data_type = datafusion_data_type_from_parquet_field(&field)
                .expect("browser DataFusion should mirror Arrow string BYTE_ARRAY mapping");

            assert_eq!(
                data_type,
                DeltaTableFieldDataType::Utf8,
                "field {}",
                field.name
            );
        }
    }

    #[test]
    fn schema_adapter_json_byte_array_parquet_fields_map_to_datafusion_utf8() {
        let cases = [
            byte_array_field("json_logical", Some(BrowserParquetLogicalType::Json), None),
            byte_array_field(
                "json_converted",
                None,
                Some(BrowserParquetConvertedType::Json),
            ),
        ];

        for field in cases {
            let data_type = datafusion_data_type_from_parquet_field(&field)
                .expect("browser DataFusion should mirror Arrow JSON BYTE_ARRAY mapping");

            assert_eq!(
                data_type,
                DeltaTableFieldDataType::Utf8,
                "field {}",
                field.name
            );
        }
    }

    #[test]
    fn schema_adapter_arrow_binary_byte_array_annotations_map_to_datafusion_binary() {
        let cases = [
            byte_array_field("bson_logical", Some(BrowserParquetLogicalType::Bson), None),
            byte_array_field(
                "bson_converted",
                None,
                Some(BrowserParquetConvertedType::Bson),
            ),
            byte_array_field("enum_logical", Some(BrowserParquetLogicalType::Enum), None),
            byte_array_field(
                "enum_converted",
                None,
                Some(BrowserParquetConvertedType::Enum),
            ),
            byte_array_field(
                "geometry_logical",
                Some(BrowserParquetLogicalType::Geometry { crs: None }),
                None,
            ),
            byte_array_field(
                "geography_logical",
                Some(BrowserParquetLogicalType::Geography {
                    crs: None,
                    algorithm: None,
                }),
                None,
            ),
            byte_array_field(
                "unrecognized_logical",
                Some(BrowserParquetLogicalType::Unrecognized { field_id: 123 }),
                None,
            ),
        ];

        for field in cases {
            let data_type = datafusion_data_type_from_parquet_field(&field)
                .expect("browser DataFusion should mirror Arrow binary BYTE_ARRAY mapping");

            assert_eq!(
                data_type,
                DeltaTableFieldDataType::Binary,
                "field {}",
                field.name
            );
        }
    }

    #[test]
    fn schema_adapter_date_parquet_fields_map_to_datafusion_date32() {
        let cases = [
            parquet_field(
                "date_logical",
                BrowserParquetPhysicalType::Int32,
                Some(BrowserParquetLogicalType::Date),
                None,
            ),
            parquet_field(
                "date_converted",
                BrowserParquetPhysicalType::Int32,
                None,
                Some(BrowserParquetConvertedType::Date),
            ),
            parquet_field(
                "date_logical_and_converted",
                BrowserParquetPhysicalType::Int32,
                Some(BrowserParquetLogicalType::Date),
                Some(BrowserParquetConvertedType::Date),
            ),
        ];

        for field in cases {
            let data_type = datafusion_data_type_from_parquet_field(&field)
                .expect("browser DataFusion should mirror Arrow DATE mapping");

            assert_eq!(
                data_type,
                DeltaTableFieldDataType::Date32,
                "field {}",
                field.name
            );
        }
    }

    #[test]
    fn schema_adapter_utc_timestamp_parquet_fields_map_to_datafusion_timestamps() {
        let cases = [
            (
                parquet_field(
                    "timestamp_millis_logical",
                    BrowserParquetPhysicalType::Int64,
                    Some(BrowserParquetLogicalType::Timestamp {
                        is_adjusted_to_utc: true,
                        unit: BrowserParquetTimeUnit::Millis,
                    }),
                    None,
                ),
                DeltaTableFieldDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            ),
            (
                parquet_field(
                    "timestamp_micros_logical",
                    BrowserParquetPhysicalType::Int64,
                    Some(BrowserParquetLogicalType::Timestamp {
                        is_adjusted_to_utc: true,
                        unit: BrowserParquetTimeUnit::Micros,
                    }),
                    None,
                ),
                DeltaTableFieldDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ),
            (
                parquet_field(
                    "timestamp_millis_converted",
                    BrowserParquetPhysicalType::Int64,
                    None,
                    Some(BrowserParquetConvertedType::TimestampMillis),
                ),
                DeltaTableFieldDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            ),
            (
                parquet_field(
                    "timestamp_micros_converted",
                    BrowserParquetPhysicalType::Int64,
                    None,
                    Some(BrowserParquetConvertedType::TimestampMicros),
                ),
                DeltaTableFieldDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ),
        ];

        for (field, expected) in cases {
            let data_type = datafusion_data_type_from_parquet_field(&field)
                .expect("browser DataFusion should mirror Arrow UTC timestamp mapping");

            assert_eq!(data_type, expected, "field {}", field.name);
        }
    }

    #[test]
    fn schema_adapter_unsupported_timestamp_shapes_remain_explicitly_unsupported() {
        let cases = [
            parquet_field(
                "timestamp_local_micros",
                BrowserParquetPhysicalType::Int64,
                Some(BrowserParquetLogicalType::Timestamp {
                    is_adjusted_to_utc: false,
                    unit: BrowserParquetTimeUnit::Micros,
                }),
                None,
            ),
            parquet_field(
                "timestamp_nanos",
                BrowserParquetPhysicalType::Int64,
                Some(BrowserParquetLogicalType::Timestamp {
                    is_adjusted_to_utc: true,
                    unit: BrowserParquetTimeUnit::Nanos,
                }),
                None,
            ),
            parquet_field(
                "time_micros",
                BrowserParquetPhysicalType::Int64,
                Some(BrowserParquetLogicalType::Time {
                    is_adjusted_to_utc: true,
                    unit: BrowserParquetTimeUnit::Micros,
                }),
                None,
            ),
            parquet_field(
                "timestamp_conflicting_converted",
                BrowserParquetPhysicalType::Int64,
                Some(BrowserParquetLogicalType::Timestamp {
                    is_adjusted_to_utc: true,
                    unit: BrowserParquetTimeUnit::Millis,
                }),
                Some(BrowserParquetConvertedType::TimestampMicros),
            ),
        ];

        for field in cases {
            let error = datafusion_data_type_from_parquet_field(&field)
                .expect_err("unsupported timestamp field shapes should fail explicitly");

            assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
            assert!(
                error.message.contains(&field.name),
                "error should include the unsupported field name: {}",
                error.message
            );
        }
    }

    #[test]
    fn schema_adapter_uses_logical_decimal_precision_and_scale() {
        let field = parquet_field(
            "amount",
            BrowserParquetPhysicalType::Int64,
            Some(BrowserParquetLogicalType::Decimal {
                precision: 15,
                scale: 2,
            }),
            None,
        );
        assert_eq!(
            datafusion_data_type_from_parquet_field(&field).unwrap(),
            DeltaTableFieldDataType::Decimal128(15, 2)
        );
    }

    #[test]
    fn schema_adapter_refuses_valid_byte_array_decimal_annotations() {
        let mut field = parquet_field(
            "amount",
            BrowserParquetPhysicalType::ByteArray,
            Some(BrowserParquetLogicalType::Decimal {
                precision: 10,
                scale: 2,
            }),
            Some(BrowserParquetConvertedType::Decimal),
        );
        field.precision = Some(10);
        field.scale = Some(2);
        for logical_type in [field.logical_type.clone(), None] {
            field.logical_type = logical_type;
            let error = datafusion_data_type_from_parquet_field(&field).unwrap_err();
            assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
            assert_eq!(
                error.message,
                "browser DataFusion does not support Parquet BYTE_ARRAY DECIMAL field 'amount'"
            );
        }
    }

    #[test]
    fn schema_adapter_rejects_decimals_outside_the_decoder_domain() {
        use BrowserParquetPhysicalType::{Boolean, FixedLenByteArray, Int32, Int64};
        for (physical, precision, scale, width) in [
            (Int32, 0, 0, None),
            (FixedLenByteArray, 39, 2, Some(16)),
            (Int64, 10, -1, None),
            (Int64, 10, 11, None),
            (Int32, 10, 2, None),
            (Int64, 19, 2, None),
            (FixedLenByteArray, 10, 2, Some(4)),
            (FixedLenByteArray, 38, 2, Some(17)),
            (FixedLenByteArray, 2, 2, None),
            (Boolean, 2, 2, None),
        ] {
            let mut field = parquet_field(
                "amount",
                physical,
                None,
                Some(BrowserParquetConvertedType::Decimal),
            );
            field.precision = Some(precision);
            field.scale = Some(scale);
            field.type_length = width;
            let error = datafusion_data_type_from_parquet_field(&field).unwrap_err();
            assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
            assert!(error.message.contains("amount"));
        }
    }

    #[test]
    fn schema_adapter_unsupported_parquet_shapes_remain_explicitly_unsupported() {
        let cases = [
            parquet_field(
                "list_payload",
                BrowserParquetPhysicalType::ByteArray,
                Some(BrowserParquetLogicalType::List),
                None,
            ),
            parquet_field(
                "map_payload",
                BrowserParquetPhysicalType::ByteArray,
                Some(BrowserParquetLogicalType::Map),
                None,
            ),
            parquet_field(
                "variant_payload",
                BrowserParquetPhysicalType::ByteArray,
                Some(BrowserParquetLogicalType::Variant {
                    specification_version: Some(1),
                }),
                None,
            ),
            parquet_field(
                "unknown_payload",
                BrowserParquetPhysicalType::ByteArray,
                Some(BrowserParquetLogicalType::Unknown),
                None,
            ),
            parquet_field(
                "fixed_payload",
                BrowserParquetPhysicalType::FixedLenByteArray,
                None,
                None,
            ),
            parquet_field(
                "legacy_timestamp",
                BrowserParquetPhysicalType::Int96,
                None,
                None,
            ),
        ];

        for field in cases {
            let error = datafusion_data_type_from_parquet_field(&field)
                .expect_err("unsupported browser field shapes should fail explicitly");

            assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
            assert!(
                error.message.contains("logical type"),
                "error should include annotation details: {}",
                error.message
            );
            assert!(
                error.message.contains("converted type"),
                "error should include annotation details: {}",
                error.message
            );
        }
    }

    #[test]
    fn unsupported_classification_messages_use_stable_runtime_categories() {
        let schema_error = datafusion_data_type_from_parquet_field(&parquet_field(
            "timestamp_local_micros",
            BrowserParquetPhysicalType::Int64,
            Some(BrowserParquetLogicalType::Timestamp {
                is_adjusted_to_utc: false,
                unit: BrowserParquetTimeUnit::Micros,
            }),
            None,
        ))
        .expect_err("local timestamp schema should remain unsupported");

        assert_eq!(schema_error.code, QueryErrorCode::UnsupportedFeature);
        assert!(
            schema_error
                .message
                .starts_with("browser DataFusion schema does not yet support"),
            "schema error should use stable category wording: {}",
            schema_error.message
        );

        let sql_error = validate_datafusion_sql_scope(
            "events",
            "CREATE TABLE copied AS SELECT * FROM events",
            0,
        )
        .expect_err("non-SELECT SQL should remain outside browser DataFusion scope");

        assert_eq!(sql_error.code, QueryErrorCode::InvalidRequest);
        assert!(
            sql_error
                .message
                .starts_with("browser DataFusion SQL scope does not allow"),
            "SQL scope error should use stable category wording: {}",
            sql_error.message
        );
    }

    #[test]
    fn schema_adapter_repeated_nested_parquet_shapes_remain_explicitly_unsupported() {
        let mut field = parquet_field(
            "repeated_list_payload",
            BrowserParquetPhysicalType::ByteArray,
            Some(BrowserParquetLogicalType::List),
            None,
        );
        field.repetition = BrowserParquetRepetition::Repeated;
        field.max_repetition_level = 1;

        let error = datafusion_data_type_from_parquet_field(&field)
            .expect_err("actual repeated browser field shapes should fail explicitly");

        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert!(
            error.message.contains("repeated_list_payload"),
            "error should include the unsupported field name: {}",
            error.message
        );
        assert!(
            error.message.contains("physical type BYTE_ARRAY"),
            "error should include physical type details: {}",
            error.message
        );
        assert!(
            error.message.contains("logical type LIST"),
            "error should include logical type details: {}",
            error.message
        );
        assert!(
            error.message.contains("converted type <none>"),
            "error should include converted type details: {}",
            error.message
        );
    }

    #[test]
    fn schema_adapter_non_repeated_nested_leaf_remains_explicitly_unsupported() {
        let mut field = parquet_field(
            "nested_payload",
            BrowserParquetPhysicalType::ByteArray,
            None,
            None,
        );
        field.repetition = BrowserParquetRepetition::Optional;
        field.max_definition_level = 2;
        field.max_repetition_level = 0;

        let error = datafusion_data_type_from_parquet_field(&field)
            .expect_err("non-repeated nested leaf field shapes should fail explicitly");

        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert!(
            error.message.contains("nested_payload"),
            "error should include the unsupported field name: {}",
            error.message
        );
        assert!(
            error.message.contains("physical type BYTE_ARRAY"),
            "error should include physical type details: {}",
            error.message
        );
        assert!(
            error.message.contains("definition level 2"),
            "error should include definition level details: {}",
            error.message
        );
        assert!(
            error.message.contains("repetition level 0"),
            "error should include repetition level details: {}",
            error.message
        );
    }

    fn byte_array_field(
        name: &str,
        logical_type: Option<BrowserParquetLogicalType>,
        converted_type: Option<BrowserParquetConvertedType>,
    ) -> BrowserParquetField {
        parquet_field(
            name,
            BrowserParquetPhysicalType::ByteArray,
            logical_type,
            converted_type,
        )
    }

    fn parquet_field(
        name: &str,
        physical_type: BrowserParquetPhysicalType,
        logical_type: Option<BrowserParquetLogicalType>,
        converted_type: Option<BrowserParquetConvertedType>,
    ) -> BrowserParquetField {
        BrowserParquetField {
            name: name.to_string(),
            path: vec![name.to_string()],
            physical_type,
            logical_type,
            converted_type,
            repetition: BrowserParquetRepetition::Optional,
            nullable: true,
            max_definition_level: 1,
            max_repetition_level: 0,
            type_length: None,
            precision: None,
            scale: None,
        }
    }

    fn empty_delta_descriptor() -> BrowserHttpSnapshotDescriptor {
        delta_descriptor("gs://axon-fixtures/empty", 1)
    }

    fn delta_descriptor(table_uri: &str, snapshot_version: i64) -> BrowserHttpSnapshotDescriptor {
        BrowserHttpSnapshotDescriptor {
            table_uri: table_uri.to_string(),
            snapshot_version,
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            active_files: Vec::<BrowserHttpFileDescriptor>::new(),
        }
    }

    fn large_bootstrapped_snapshot() -> BootstrappedBrowserSnapshot {
        let metadata = wasm_query_runtime::BrowserParquetFileMetadata {
            object_size_bytes: 128,
            footer_length_bytes: 8,
            row_group_count: 1,
            row_count: 1,
            fields: vec![byte_array_field("payload", None, None)],
            field_stats: BTreeMap::new(),
        };
        let file = wasm_query_runtime::BootstrappedBrowserFile::new(
            "part-000.parquet",
            128,
            BTreeMap::new(),
            metadata,
        )
        .expect("bootstrapped file should construct");

        BootstrappedBrowserSnapshot::new("gs://axon-fixtures/large", 1, vec![file])
            .expect("large bootstrapped snapshot should construct")
    }

    fn test_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Runtime::new().expect("tokio runtime should be created")
    }
}
