//! Native scan coordinator: resolves one Delta snapshot with `delta_kernel` and emits
//! [`ScanTaskV1`]s, or [`ScanTaskV2`]s when the request needs contract version 2 (output
//! partitioning or `COUNT(DISTINCT)`).
//!
//! The coordinator replays the log **once**, at a pinned version (or the latest version, which is
//! then recorded), checks the reader protocol with kernel's own read-support check and then
//! against [`SUPPORTED_READER_FEATURES`] (shared with leaves in `axon_scan_task::delta`), builds a
//! kernel scan with the requested projection and predicate, and turns every selected file into
//! row-group-granular work using the file's Parquet footer. Every task of a plan, and every retry
//! of a task, carries the same snapshot version, schemas, predicate and per-file deletion vector,
//! so leaves never read `_delta_log`.
//!
//! # What a task carries
//!
//! * `physical_schema` / `logical_schema`: kernel `StructType` (Delta schema) JSON. The logical
//!   schema holds the requested projection plus every top-level column the predicate references,
//!   in table order; `projection` names the output columns only. Physical columns match Parquet
//!   root fields per column mapping mode: `None` by name, `Name` by physical name, `Id` by field
//!   id only, never by name. In `Id` mode every file must carry field ids on all columns and
//!   nested struct fields, whatever the projection, or the plan fails with
//!   [`PlanError::MissingFieldId`].
//! * `physical_predicate`: the kernel's physical (column-mapped) form of the predicate, kernel
//!   `Predicate` serde JSON. It is a best-effort pruning hint; it may name partition columns that
//!   do not exist in the data files.
//! * `residual_filter`: the request predicate in logical column names, kernel `Predicate` serde
//!   JSON. Kernel file skipping is best-effort, so leaves must evaluate it on every logical row
//!   after deletion vectors and the transform have been applied.
//! * Per file: `path` is the file's **canonical absolute URL**, `ResolvedLocation::url` from
//!   `TableRoot::resolve_file` (percent-encoded; its once-decoded path is the object key). Roots, files and deletion vectors follow the shared contract
//!   (`axon_scan_task::location`): the root is validated on its original spelling (see
//!   [`table_root_uri`]); each file and deletion vector is resolved before any footer read.
//!   Another scheme or authority is [`PlanError::CrossStorePath`]; anything else outside the root
//!   is [`PlanError::PathOutsideTableRoot`]. Then the log's `size`, `modificationTime` and
//!   `stats.numRecords` (absent or malformed stats become `null`; footers drive sizing either
//!   way), `partition_values`
//!   keyed exactly as `add.partitionValues` (physical names under column mapping) with every
//!   partition column present and nulls explicit, the exact `add.deletionVector` descriptor, the
//!   kernel transform (`Expression` serde JSON, partition values embedded as typed literals), and
//!   the assigned row groups with file-relative `first_row_index`.
//!
//! # Task identity
//!
//! `task_id` is `<sequence>-<fingerprint>`. The sequence orders tasks within a plan. The FNV-1a
//! fingerprint covers the query id, table root, snapshot version, the request (projection,
//! predicate, aggregate, limits, target bytes) and the task's files and row groups. Task ids are
//! therefore unique within a `query_id` across scans that differ in any of those inputs; two
//! byte-identical scans in one query describe identical work and get identical ids.
//!
//! # Contract version
//!
//! A request emits version 1 tasks unless it sets `output_partitions` or uses
//! `AggFuncV2::CountDistinct`; then every task of the plan is version 2. Version 1 tasks, and
//! their ids, are byte-for-byte what a request without those features always produced (the
//! version 2 limit `max_distinct_values` is not part of a version 1 task or its identity).

mod broadcast;
mod export;
mod footer;
mod join;
mod packing;
mod protocol;
mod reduce;
mod scan_files;
mod skew;
mod sort;

use std::collections::HashSet;
use std::sync::Arc;

use axon_scan_task::{
    CONTRACT_VERSION, CONTRACT_VERSION_V2, ColumnMappingModeV1, DvStorageTypeV1, FileTaskV1,
    KeyHashV2, MAX_OUTPUT_PARTITIONS, OutputPartitioningV2, PartialAggSpecV1, PartialAggSpecV2,
    RowGroupRefV1, ScanTask, ScanTaskV1, ScanTaskV2, TableRefV1, TaskLimitsV1, TaskLimitsV2,
    ValidationError,
};
use delta_kernel::schema::{DataType, PrimitiveType};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::{Engine, KernelError, Predicate, Snapshot};
use delta_kernel_default_engine::DefaultEngineBuilder;
use delta_kernel_default_engine::storage::store_from_url;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::path::Path;
use object_store::signer::Url;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::footer::{ColumnMatch, FooterInfo, ProjectedColumns};
use crate::scan_files::{LogFile, PartitionKeys};
use axon_scan_task::location::{LocationError, ResolvedLocation, TableRoot};

pub use axon_scan_task;
pub use axon_scan_task::delta::SUPPORTED_READER_FEATURES;
pub use broadcast::{
    BROADCAST_STAGE_ID, BroadcastJoinPlan, BroadcastSpec, DEFAULT_BROADCAST_BUILD_BYTES,
    DEFAULT_BROADCAST_REPLICATED_BYTES, EquiJoinPlan, JoinRoute, RouteChoice, RoutedPlan,
    plan_equijoin,
};
pub use export::{
    EMPTY_TASK_ID, EXPORT_STAGE_ID, EmptyExportTask, ExportPlan, ExportSpec, ExportTask,
};
pub use join::{
    DEFAULT_EXCHANGE_LEAF_BUFFERED_BYTES, DEFAULT_EXCHANGE_NATIVE_BUFFERED_BYTES,
    DEFAULT_JOIN_BATCH_ROWS, DEFAULT_JOIN_BUFFERED_BYTES, DEFAULT_JOIN_BUILD_BYTES,
    DEFAULT_JOIN_OUTPUT_BYTES, DEFAULT_JOIN_OUTPUT_ROWS, DEFAULT_JOIN_PART_BYTES,
    DEFAULT_JOIN_POOL_BYTES, ExchangeStage, ExchangeTask, JOIN_STAGE_ID, JoinPlan, JoinSpec,
    JoinTask, LEFT_STAGE_ID, RIGHT_STAGE_ID, plan_join,
};
pub use reduce::{
    DEFAULT_REDUCER_BUFFERED_BYTES, DEFAULT_REDUCER_PART_BYTES, FINAL_STAGE_ID, PARTIAL_STAGE_ID,
    PartialTask, ReducePlan, ReduceSpec, ReducerTask,
};
pub use skew::{
    DEFAULT_SKEW_MAX_SPLITS, DEFAULT_SKEW_PROBE_BYTES, HotBuildPartition, JoinUnit, PartitionLoad,
    SkewLayout, SkewSpec,
};
pub use sort::{
    DEFAULT_MAX_TOP_K_ROWS, DEFAULT_MERGE_FAN_IN, DEFAULT_SORT_BATCH_ROWS,
    DEFAULT_SORT_BUFFERED_BYTES, DEFAULT_SORT_PART_BYTES, DEFAULT_SORT_POOL_BYTES,
    DEFAULT_SORT_SCRATCH_BYTES, MERGE_STAGE_PREFIX, MergePass, MergeTask, OrderBySpec,
    RESULT_STAGE_ID, RowNumberSpec, SORT_SCAN_STAGE_ID, SORT_STAGE_ID, SortPlan, SortTask,
    WINDOW_STAGE_ID, WindowPlan, WindowTask, default_sort_limits, plan_order_by, plan_row_number,
};

/// Default suffix length read to fetch a Parquet footer in one request.
pub const DEFAULT_FOOTER_PREFETCH_BYTES: u64 = 64 * 1024;
/// Default number of footers read concurrently.
pub const DEFAULT_FOOTER_CONCURRENCY: usize = 16;

/// What to scan. Column names are logical (pre-column-mapping) top-level names.
#[derive(Debug, Clone)]
pub struct ScanRequest {
    pub query_id: String,
    /// Pin this version; `None` resolves the latest version and records it in the plan.
    pub snapshot_version: Option<u64>,
    /// Output columns. An empty projection reads no data columns (for example `COUNT(*)`).
    pub projection: Vec<String>,
    /// Row filter in logical column names. Used for kernel file skipping and shipped to leaves
    /// as the residual filter.
    pub predicate: Option<Predicate>,
    /// `AggFuncV2::CountDistinct` makes the plan contract version 2.
    pub aggregate: Option<PartialAggSpecV2>,
    /// Copied into every task (version 1 tasks omit `max_distinct_values`).
    pub limits: TaskLimitsV2,
    /// Hash-partition aggregate groups by their `group_by` keys into this many partitions
    /// (1 through 4096) with `axon-key-hash-v1`. Requires `aggregate`; makes the plan version 2.
    pub output_partitions: Option<u32>,
    /// Row groups are packed into a task until its projected compressed bytes would exceed this.
    pub target_task_bytes: u64,
}

/// Where a task must run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Placement {
    /// Fits a leaf: every row group's projected uncompressed bytes are within
    /// `limits.max_buffered_bytes`.
    Leaf,
    /// One row group's projected columns exceed `limits.max_buffered_bytes`, the leaf memory
    /// floor; run it on a native worker.
    Native,
}

/// One emitted task and its sizing.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedTask {
    /// Version 1 unless the request uses version 2 features.
    pub task: ScanTask,
    pub placement: Placement,
    pub projected_compressed_bytes: u64,
    pub projected_uncompressed_bytes: u64,
    pub max_row_group_uncompressed_bytes: u64,
    pub worker_reads: usize,
}

/// Planning statistics.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanStats {
    /// Files selected by the kernel scan (after file skipping).
    pub files: u64,
    /// Selected files whose footer holds no rows; they produce no task.
    pub files_without_rows: u64,
    /// Files whose row groups span more than one task.
    pub split_files: u64,
    pub row_groups: u64,
    /// Physical rows in the planned row groups, before deletion vectors.
    pub rows: u64,
    /// Sum of DV cardinalities over planned files.
    pub rows_deleted_by_dv: u64,
    pub tasks: u64,
    pub leaf_tasks: u64,
    pub native_tasks: u64,
    pub projected_compressed_bytes: u64,
    pub projected_uncompressed_bytes: u64,
    pub footer_requests: u64,
    pub footer_bytes_fetched: u64,
}

/// A resolved scan: one snapshot version and the tasks that read it.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanPlan {
    /// The contract version of every task (1, or 2 for partitioning / `COUNT(DISTINCT)`).
    pub contract_version: u32,
    pub snapshot_version: u64,
    /// Table root URL every task's file paths resolve against.
    pub table_root: String,
    /// Effective reader features of the snapshot (all allowlisted).
    pub reader_features: Vec<String>,
    pub tasks: Vec<PlannedTask>,
    pub stats: PlanStats,
    /// What every task of the plan shares (table, schemas, residual filter), also when the
    /// snapshot selects no files: an export derives its output schema from it.
    pub template: PlanTemplate,
}

/// The parts every task of a plan shares.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanTemplate {
    pub table: TableRefV1,
    pub physical_schema: Value,
    pub logical_schema: Value,
    pub residual_filter: Option<Value>,
}

#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    #[error("invalid scan request: {0}")]
    InvalidRequest(String),
    #[error("unsupported table feature {feature}: {reason}")]
    UnsupportedFeature { feature: String, reason: String },
    #[error("delta kernel: {0}")]
    Kernel(#[from] KernelError),
    #[error("invalid Delta log: {0}")]
    InvalidLog(String),
    /// **Unsupported in Milestone 1:** a data file or deletion vector names another object store
    /// than the table root (another scheme, compared case-insensitively, or another authority
    /// as written), as tables made with `SHALLOW CLONE` or imported files can. Raised before any
    /// footer read.
    #[error(
        "{path} is outside the store of table root {table_root} ({reason}); files outside the \
         table root (e.g. SHALLOW CLONE) are unsupported in Milestone 1"
    )]
    CrossStorePath {
        path: String,
        reason: String,
        table_root: String,
    },
    /// **Unsupported in Milestone 1:** a data file or deletion vector is not a valid location
    /// strictly below the table root under `axon_scan_task::location`: it lives elsewhere in
    /// the same store (e.g. a `SHALLOW CLONE` pointing at its source table) or is not canonical
    /// (dot or empty segments, decoded `/`, `\`, NUL, `?` or `#`, a relative `p` vector).
    /// Raised before any footer read.
    ///
    /// For a **local** root it is also raised, with reason [`LOCAL_SYMLINK_ESCAPE`], when a
    /// symlink in a data file's or deletion vector's path resolves outside the canonical root
    /// (checked immediately before that file's footer read). Local tables are trusted dev/test
    /// targets in M1: the check is plan-time only and the window until leaves read the file is
    /// accepted; object stores have no symlinks.
    #[error(
        "{path} is not a valid location strictly below table root {table_root} ({reason}); \
         files outside the table root (e.g. SHALLOW CLONE) are unsupported in Milestone 1"
    )]
    PathOutsideTableRoot {
        path: String,
        reason: String,
        table_root: String,
    },
    /// Column mapping `Id`: a data file column (top-level, or a nested struct field) carries no
    /// Parquet field id, so the file cannot be read by id (Delta forbids falling back to names).
    /// Checked for every file whatever the projection; leaves report the same file as `Corrupt`.
    #[error("{path}: column {column} has no parquet field id (column mapping mode id)")]
    MissingFieldId { path: String, column: String },
    #[error("reading {path}: {source}")]
    ObjectStore {
        path: String,
        source: object_store::Error,
    },
    #[error("parquet footer of {path}: {message}")]
    Footer { path: String, message: String },
    #[error("{path} does not match its add action: {message}")]
    FileMismatch { path: String, message: String },
    #[error("serializing {what}: {source}")]
    Serialize {
        what: String,
        source: serde_json::Error,
    },
    #[error("task {task_id} fails contract validation: {source}")]
    InvalidTask {
        task_id: String,
        source: ValidationError,
    },
    #[error("internal: {0}")]
    Internal(String),
    /// A join key the row exchange cannot route: not projected, or not an integer or string
    /// column (the explicit key coercion covers `tinyint` through `bigint` as `bigint`, and
    /// `string`). Raised at planning, before anything is started.
    #[error("unsupported join key {side}.{column}: {reason}")]
    UnsupportedJoinKey {
        side: String,
        column: String,
        reason: String,
    },
    /// The two sides' join keys coerce to different types (for example an integer and a
    /// string), so equal SQL values could not meet in one partition. Raised at planning.
    #[error(
        "join keys {left_column} ({left_type}) and {right_column} ({right_type}) have \
         different key types"
    )]
    JoinKeyMismatch {
        left_column: String,
        left_type: String,
        right_column: String,
        right_type: String,
    },
    /// A sort key that is not a projected column, or an `ORDER BY` exchange routing column that
    /// is not a projected integer or string column. Raised at planning.
    #[error("unsupported sort key {column}: {reason}")]
    UnsupportedSortKey { column: String, reason: String },
    /// A `PARTITION BY` key the row exchange cannot route (the join's key rules: a projected
    /// integer or string column). Raised at planning.
    #[error("unsupported PARTITION BY key {column}: {reason}")]
    UnsupportedPartitionKey { column: String, reason: String },
    /// `ROW_NUMBER()` without declared tie-breaker columns: rows tied on the `ORDER BY` keys
    /// would be numbered in an arbitrary order, so the result would not be deterministic.
    #[error(
        "ROW_NUMBER needs declared tie-breaker columns: without them rows tied on the ORDER BY          keys are numbered in an arbitrary order"
    )]
    MissingTieBreaker,
    /// A top-k outside its admission bounds: `k = 0`, or `offset + k` over the cap (top-k
    /// memory is proportional to it).
    #[error("invalid top-k: {0}")]
    InvalidTopK(String),
}

/// Plans scans of one Delta table.
pub struct ScanCoordinator {
    table_uri: String,
    engine: Arc<dyn Engine>,
    store: Arc<dyn ObjectStore>,
    footer_prefetch_bytes: u64,
    footer_concurrency: usize,
    extended_leaf_json: bool,
    max_row_groups_per_task: usize,
    worker_budget: Option<(usize, u64)>,
}

impl std::fmt::Debug for ScanCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanCoordinator")
            .field("table_uri", &self.table_uri)
            .field("footer_prefetch_bytes", &self.footer_prefetch_bytes)
            .field("footer_concurrency", &self.footer_concurrency)
            .field("extended_leaf_json", &self.extended_leaf_json)
            .finish_non_exhaustive()
    }
}

impl ScanCoordinator {
    /// A coordinator using the kernel default engine and an object store derived from the URI
    /// (`file://`, `s3://`, `gs://`, `az://`, ... or a local path; see [`table_root_uri`]).
    pub fn try_new(table_uri: &str) -> Result<Self, PlanError> {
        let root_uri = table_root_uri(table_uri)?;
        let url = Url::parse(&root_uri).map_err(|e| {
            PlanError::InvalidRequest(format!("table root {root_uri:?} is not a URL: {e}"))
        })?;
        let store = store_from_url(&url)?;
        let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
        // Keep the caller's spelling: each plan canonicalises it and rebases log paths spelled
        // through it (see `table_root_uri`).
        Ok(Self::new(table_uri, engine, store))
    }

    /// A coordinator with a caller-supplied engine and store. `store` must resolve object paths
    /// the way the kernel default engine does: the decoded URL path of each file, rooted at the
    /// store. `table_uri` is validated when a scan is planned.
    pub fn new(
        table_uri: impl Into<String>,
        engine: Arc<dyn Engine>,
        store: Arc<dyn ObjectStore>,
    ) -> Self {
        Self {
            table_uri: table_uri.into(),
            engine,
            store,
            footer_prefetch_bytes: DEFAULT_FOOTER_PREFETCH_BYTES,
            footer_concurrency: DEFAULT_FOOTER_CONCURRENCY,
            extended_leaf_json: false,
            max_row_groups_per_task: usize::MAX,
            worker_budget: None,
        }
    }

    /// Bytes read from the end of each file in the first footer request (at least 8).
    pub fn with_footer_prefetch_bytes(mut self, bytes: u64) -> Self {
        self.footer_prefetch_bytes = bytes.max(8);
        self
    }

    /// Number of footers read concurrently (at least 1).
    pub fn with_footer_concurrency(mut self, concurrency: usize) -> Self {
        self.footer_concurrency = concurrency.max(1);
        self
    }

    /// Budget Worker reads and hold back bytes for file-level buffers when packing slices.
    pub fn with_worker_budget(mut self, max_reads: usize, headroom: u64) -> Self {
        self.worker_budget = Some((max_reads, headroom));
        self
    }

    /// Bound each task even when its projected columns cost zero compressed bytes.
    pub fn with_max_row_groups_per_task(mut self, max: usize) -> Self {
        self.max_row_groups_per_task = max.max(1);
        self
    }

    /// Enable the extended kernel JSON wire format only when every eligible leaf decodes it.
    ///
    /// Leave this disabled for mixed or unknown leaf versions. Existing representable requests
    /// have the same task bytes either way. A request requiring the extension fails at planning
    /// when disabled instead of reaching a worker that cannot decode it.
    pub fn with_extended_leaf_json(mut self) -> Self {
        self.extended_leaf_json = true;
        self
    }

    /// Resolves the snapshot once and emits validated tasks in a deterministic order.
    pub async fn plan_scan(&self, request: ScanRequest) -> Result<ScanPlan, PlanError> {
        validate_request(&request)?;
        // The root is validated on its original spelling before the kernel or `Url` sees it.
        let roots = plan_roots(&self.table_uri)?;
        let engine = self.engine.clone();
        let blocking_request = request.clone();
        // The kernel API is synchronous and drives its own I/O; keep it off the async workers.
        let resolved = tokio::task::spawn_blocking(move || {
            resolve(
                engine.as_ref(),
                &roots.canonical,
                roots.alias.as_deref(),
                &blocking_request,
            )
        })
        .await
        .map_err(|e| PlanError::Internal(format!("snapshot resolution task failed: {e}")))??;

        if !self.extended_leaf_json {
            require_legacy_leaf_wire(
                resolved.physical_predicate.as_ref(),
                resolved.residual_filter.as_ref(),
                &resolved.files,
            )?;
        }

        let projected = Arc::new(resolved.projected.clone());
        let local_root = resolved.local_root.as_deref();
        let table_root = resolved.table_root.as_str();
        let footers: Vec<FooterInfo> =
            futures::stream::iter(resolved.files.iter().zip(&resolved.local_keys))
                .map(|((file, location), keys)| {
                    let (store, projected) = (self.store.clone(), projected.clone());
                    async move {
                        // Immediately before this file's footer read.
                        if let Some(root_dir) = local_root {
                            check_local_containment(root_dir, keys, table_root)?;
                        }
                        footer::read_footer(
                            store,
                            location.clone(),
                            file.path.clone(),
                            file.size,
                            self.footer_prefetch_bytes,
                            projected,
                        )
                        .await
                    }
                })
                .buffered(self.footer_concurrency)
                .try_collect()
                .await?;

        build_plan(
            &request,
            resolved,
            footers,
            self.max_row_groups_per_task,
            self.worker_budget,
        )
    }
}

/// Plans a scan of `table_uri` with the default engine. See [`ScanCoordinator::plan_scan`].
pub async fn plan_scan(table_uri: &str, request: ScanRequest) -> Result<ScanPlan, PlanError> {
    ScanCoordinator::try_new(table_uri)?
        .plan_scan(request)
        .await
}

fn validate_request(request: &ScanRequest) -> Result<(), PlanError> {
    let invalid = |m: String| Err(PlanError::InvalidRequest(m));
    if request.query_id.is_empty() {
        return invalid("query_id is empty".into());
    }
    if request.target_task_bytes == 0 {
        return invalid("target_task_bytes must be positive".into());
    }
    let l = &request.limits;
    if l.max_buffered_bytes == 0
        || l.max_groups == 0
        || l.max_output_bytes == 0
        || l.deadline_ms == 0
        || l.max_distinct_values == 0
    {
        return invalid("all limits must be positive".into());
    }
    if let Some(n) = request.output_partitions {
        if !(1..=MAX_OUTPUT_PARTITIONS).contains(&n) {
            return invalid(format!(
                "output_partitions {n} is outside 1..={MAX_OUTPUT_PARTITIONS}"
            ));
        }
        if request.aggregate.is_none() {
            return invalid("output_partitions requires an aggregate".into());
        }
    }
    let mut seen = HashSet::new();
    for column in &request.projection {
        if !seen.insert(column) {
            return invalid(format!("column {column} is projected twice"));
        }
    }
    if let Some(agg) = &request.aggregate {
        let referenced = agg
            .group_by
            .iter()
            .chain(agg.aggs.iter().filter_map(|a| a.column.as_ref()));
        for column in referenced {
            if !seen.contains(column) {
                return invalid(format!("aggregate column {column} is not projected"));
            }
        }
        for a in &agg.aggs {
            if a.func == axon_scan_task::AggFuncV2::CountDistinct && a.column.is_none() {
                return invalid(format!("COUNT(DISTINCT) {} needs a column", a.alias));
            }
        }
    }
    Ok(())
}

/// Everything the kernel resolves for one plan.
struct Resolved {
    snapshot_version: u64,
    table_root: String,
    column_mapping_mode: ColumnMappingModeV1,
    reader_features: Vec<String>,
    physical_schema: Value,
    logical_schema: Value,
    physical_predicate: Option<Value>,
    residual_filter: Option<Value>,
    projected: ProjectedColumns,
    /// Files sorted by resolved URL (`LogFile::path`), with their object-store locations.
    files: Vec<(LogFile, Path)>,
    /// Per file (aligned with `files`): `(display path, object key)` of the data file and of a
    /// `p`/`u` deletion vector, checked against `local_root` before the footer read.
    local_keys: Vec<Vec<(String, String)>>,
    /// The canonical directory of a local (`file:///`) root; `None` for object stores.
    local_root: Option<std::path::PathBuf>,
}

/// Prevent a newer coordinator from sending unsupported fields or literal shapes to old leaves.
fn require_legacy_leaf_wire(
    physical_predicate: Option<&Value>,
    residual_filter: Option<&Value>,
    files: &[(LogFile, Path)],
) -> Result<(), PlanError> {
    use axon_scan_task::kernel_json::has_wide_bits;

    let extension = if physical_predicate
        .into_iter()
        .chain(residual_filter)
        .any(has_wide_bits)
    {
        Some("a predicate contains a wide decimal literal".to_string())
    } else {
        files.iter().find_map(|(file, _)| {
            if !file.non_finite_partitions.is_empty() {
                Some(format!("{} has non-finite partition literals", file.path))
            } else if file.transform.as_ref().is_some_and(has_wide_bits) {
                Some(format!(
                    "{} has a wide decimal literal in its transform",
                    file.path
                ))
            } else {
                None
            }
        })
    };
    if let Some(reason) = extension {
        return Err(PlanError::UnsupportedFeature {
            feature: "extended_leaf_json".into(),
            reason: format!("{reason}; the target leaf pool must support extended kernel JSON"),
        });
    }
    Ok(())
}

/// Kernel JSON for a task field, with decimals wider than 64 bits carried as digit strings
/// ([`axon_scan_task::kernel_json`]).
fn to_json<T: Serialize + ?Sized>(what: &str, value: &T) -> Result<Value, PlanError> {
    axon_scan_task::kernel_json::to_value(value).map_err(|source| PlanError::Serialize {
        what: what.to_string(),
        source,
    })
}

/// Unsupported-table errors raised by the kernel itself are also feature rejections.
pub(crate) fn snapshot_error(error: KernelError) -> PlanError {
    match error {
        KernelError::Unsupported(reason) => PlanError::UnsupportedFeature {
            feature: "kernel".to_string(),
            reason,
        },
        other => PlanError::Kernel(other),
    }
}

fn resolve(
    engine: &dyn Engine,
    table_uri: &str,
    alias: Option<&str>,
    request: &ScanRequest,
) -> Result<Resolved, PlanError> {
    let mut builder = Snapshot::builder_for(table_uri);
    if let Some(version) = request.snapshot_version {
        builder = builder.at_version(version);
    }
    let snapshot = builder.build(engine).map_err(snapshot_error)?;
    // Log replay must have used the same root as footer reads and tasks will.
    let root = parse_root(table_uri)?;
    let kernel_root = snapshot.table_root().as_str();
    if TableRoot::parse(kernel_root).ok().as_ref() != Some(&root) {
        return Err(PlanError::InvalidRequest(format!(
            "the kernel resolved table root {table_uri:?} to {kernel_root:?}; \
             the root changed while planning"
        )));
    }

    let config = snapshot.table_configuration();
    // Kernel's read-support check first, then Axon's allowlist as a further restriction.
    let reader_features = protocol::check_reader_protocol(config)?;
    let mode = config.column_mapping_mode();
    let column_mapping_mode = match mode {
        ColumnMappingMode::None => ColumnMappingModeV1::None,
        ColumnMappingMode::Id => ColumnMappingModeV1::Id,
        ColumnMappingMode::Name => ColumnMappingModeV1::Name,
    };

    // Read schema: projection plus predicate columns, in table order.
    let table_schema = snapshot.schema();
    let mut needed: HashSet<String> = request.projection.iter().cloned().collect();
    if let Some(predicate) = &request.predicate {
        for column in predicate.references() {
            let top = column.path().first().ok_or_else(|| {
                PlanError::InvalidRequest("predicate references an empty column name".into())
            })?;
            needed.insert(top.clone());
        }
    }
    if let Some(missing) = needed.iter().find(|c| table_schema.field(c).is_none()) {
        return Err(PlanError::InvalidRequest(format!(
            "column {missing} is not in the table schema"
        )));
    }
    let read_columns: Vec<&String> = table_schema
        .field_names()
        .filter(|name| needed.contains(*name))
        .collect();
    let read_schema = table_schema.project(&read_columns)?;

    // Partition keys exactly as add.partitionValues spells them.
    let partition_fields = config
        .metadata()
        .partition_columns()
        .iter()
        .map(|logical| {
            table_schema.field(logical).ok_or_else(|| {
                PlanError::InvalidLog(format!("partition column {logical} not in schema"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let partition_keys = PartitionKeys {
        keys: partition_fields
            .iter()
            .map(|field| field.physical_name(mode).to_string())
            .collect(),
        // Float and double partition columns the read schema holds: kernel's transform carries
        // their literals, and a NaN or infinite one is lost in its JSON.
        floats: partition_fields
            .iter()
            .filter(|field| read_columns.contains(&field.name()))
            .filter_map(|field| match field.data_type() {
                DataType::Primitive(p @ (PrimitiveType::Float | PrimitiveType::Double)) => {
                    Some((field.physical_name(mode).to_string(), p.clone()))
                }
                _ => None,
            })
            .collect(),
    };

    let scan = snapshot
        .clone()
        .scan_builder()
        .with_schema(read_schema)
        .with_predicate(request.predicate.clone().map(Arc::new))
        .build()?;

    let projected = ProjectedColumns::new(
        match mode {
            ColumnMappingMode::Id => ColumnMatch::FieldId,
            ColumnMappingMode::None | ColumnMappingMode::Name => ColumnMatch::Name,
        },
        scan.physical_schema().clone(),
    );

    let mut files = Vec::new();
    for metadata in scan.scan_metadata(engine)? {
        scan_files::collect_batch(&metadata?, &partition_keys, &mut files)?;
    }
    let alias = alias
        .map(|spelling| RootAlias::new(spelling, &root))
        .transpose()
        .map_err(|e| {
            PlanError::InvalidRequest(format!("table root alias of {table_uri:?}: {e}"))
        })?;
    let mut files = files
        .into_iter()
        .map(|file| {
            resolve_file(
                table_uri,
                &root,
                alias.as_ref(),
                snapshot.table_root(),
                file,
            )
        })
        .collect::<Result<Vec<_>, PlanError>>()?;
    files.sort_by(|a, b| a.0.0.path.cmp(&b.0.0.path));
    if let Some(pair) = files.windows(2).find(|w| w[0].0.0.path == w[1].0.0.path) {
        return Err(PlanError::InvalidLog(format!(
            "file {} selected twice",
            pair[0].0.0.path
        )));
    }
    let (files, local_keys): (Vec<_>, Vec<_>) = files.into_iter().unzip();
    let local_root = local_root_dir(&root)
        .map_err(|e| PlanError::InvalidRequest(format!("table root {table_uri:?}: {e}")))?
        .map(std::path::PathBuf::from);

    // Kernel's serde JSON writes NaN and infinity as null, so a predicate literal of that kind
    // cannot reach a leaf (partition values in transforms are restored by the leaf from the raw
    // partition values; a predicate has no such source). Refuse it here, before any footer read.
    let residual_filter = request
        .predicate
        .as_ref()
        .map(|p| to_json("residual filter", p))
        .transpose()?;
    if residual_filter
        .as_ref()
        .is_some_and(axon_scan_task::kernel_json::has_non_finite_floats)
    {
        return Err(PlanError::UnsupportedFeature {
            feature: "non-finite float literal".to_string(),
            reason: "kernel's predicate JSON cannot carry NaN or infinity".to_string(),
        });
    }

    Ok(Resolved {
        snapshot_version: snapshot.version(),
        table_root: table_uri.to_string(),
        column_mapping_mode,
        reader_features,
        physical_schema: to_json("physical schema", scan.physical_schema().as_ref())?,
        logical_schema: to_json("logical schema", scan.logical_schema().as_ref())?,
        physical_predicate: scan
            .physical_predicate()
            .map(|p| to_json("physical predicate", p.as_ref()))
            .transpose()?,
        residual_filter,
        projected,
        files,
        local_keys,
        local_root,
    })
}

/// The bytes of a path segment that stay unescaped in a `file://` root (RFC 3986 `pchar`
/// without `%`), as `axon_scan_task::location` writes canonical URLs.
fn encode_local_segment(segment: &str) -> String {
    let mut encoded = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@".contains(&b) {
            encoded.push(char::from(b));
        } else {
            encoded.push_str(&format!("%{b:02X}"));
        }
    }
    encoded
}

/// Whether `input` starts with an RFC 3986 scheme (`alpha *( alpha / digit / "+" / "-" / "." )`
/// followed by `:` in its first segment), as `axon_scan_task::location` detects absolute URLs.
fn has_uri_scheme(input: &str) -> bool {
    let first = input.split('/').next().unwrap_or_default();
    first.split_once(':').is_some_and(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'-' | b'.'))
    })
}

/// `file:///` plus the segments of the absolute local `path`, each percent-encoded and otherwise
/// unchanged: `.`/`..` are not resolved and empty segments (repeated or trailing `/`) are kept,
/// so [`TableRoot::parse`] judges the path exactly as spelled.
fn local_path_uri(path: &str) -> String {
    let body = path.strip_prefix('/').unwrap_or(path);
    let segments: Vec<String> = body.split('/').map(encode_local_segment).collect();
    format!("file:///{}", segments.join("/"))
}

/// The table root URI a scan is planned against. Log replay, footer reads and every emitted task
/// use exactly this root.
///
/// 1. The caller's original spelling is validated with [`TableRoot::parse`] before any `Url`
///    parsing or normalisation. A URI (anything starting with an RFC 3986 scheme and `:`, e.g.
///    `s3://b/t`, `file:///t` or `file:/t`) is taken as written. A local path (absolute,
///    or relative to the current directory) becomes `file:///` plus its percent-encoded
///    segments, keeping dot segments and repeated or trailing `/`, so `/t/../u`, `/t//u` and
///    `/t//` are rejected rather than normalised (`/t` and `/t/` are accepted).
/// 2. A local root (`file` scheme with an empty or `localhost` authority, or `file:/p`) is then
///    canonicalised **once**: symlinks are resolved here, the canonical path is re-encoded and validated, and
///    that URL is what the kernel, the footer reader and the tasks see. The kernel canonicalises
///    local roots too; planning checks that it resolved the same root (see `resolve`), so a
///    symlink retargeted mid-plan cannot mix one table's log with another table's files.
/// 3. When a local root's original spelling differs from its canonical path (a symlinked root
///    or ancestor, e.g. macOS `/tmp` -> `/private/tmp`), an absolute data-file or `p`
///    deletion-vector location in the log that is lexically below **either** spelling is
///    rebased onto the canonical root (an absolute URL: the canonical root's URL plus the
///    segments below that spelling in the contract's canonical encoding, validated with the
///    shared contract), then gets the usual plan-time symlink-escape check. Tasks carry the canonical URL; a rebased `p` vector is re-spelled to its canonical
///    URL, the rest of its descriptor exact. Any other absolute location (e.g. a third spelling
///    through another symlink) keeps today's errors. Object-store roots are unaffected.
///
/// The result ends in exactly one `/`. Errors are [`PlanError::InvalidRequest`].
pub fn table_root_uri(table_uri: &str) -> Result<String, PlanError> {
    plan_roots(table_uri).map(|roots| roots.canonical)
}

/// The roots one plan uses.
struct PlanRoots {
    /// The canonical root URI ([`table_root_uri`]): log replay, footer reads and tasks use it.
    canonical: String,
    /// The caller's validated spelling of a local root when it differs from the canonical root
    /// (a symlinked root or ancestor, e.g. macOS `/tmp`), so absolute log paths written under it
    /// can be rebased onto the canonical root.
    alias: Option<String>,
}

fn plan_roots(table_uri: &str) -> Result<PlanRoots, PlanError> {
    let invalid =
        |reason: String| PlanError::InvalidRequest(format!("table root {table_uri:?}: {reason}"));
    let original = if has_uri_scheme(table_uri) {
        table_uri.to_string()
    } else if table_uri.starts_with('/') {
        local_path_uri(table_uri)
    } else {
        let cwd =
            std::env::current_dir().map_err(|e| invalid(format!("no current directory: {e}")))?;
        let cwd = cwd
            .to_str()
            .ok_or_else(|| invalid("current directory is not UTF-8".into()))?;
        local_path_uri(&format!("{}/{table_uri}", cwd.trim_end_matches('/')))
    };
    let root = TableRoot::parse(&original).map_err(|e| invalid(e.to_string()))?;
    let local_dir = local_root_dir(&root).map_err(|e| invalid(e.to_string()))?;
    let local = local_dir.is_some();
    let mut uri = if let Some(path) = local_dir {
        let canonical = std::fs::canonicalize(&path)
            .map_err(|e| invalid(format!("cannot resolve local root {path:?}: {e}")))?;
        let canonical = canonical
            .to_str()
            .ok_or_else(|| invalid("canonical local root is not UTF-8".into()))?;
        let uri = local_path_uri(canonical);
        TableRoot::parse(&uri).map_err(|e| invalid(format!("canonical root {uri:?}: {e}")))?;
        uri
    } else {
        original.clone()
    };
    if !uri.ends_with('/') {
        uri.push('/');
    }
    let alias = (local && TableRoot::parse(&uri).ok().as_ref() != Some(&root)).then_some(original);
    Ok(PlanRoots {
        canonical: uri,
        alias,
    })
}

/// A local root's original spelling, whose absolute locations are rebased onto the canonical
/// root.
struct RootAlias {
    root: TableRoot,
    /// The contract's canonical URL of the alias root, ending in `/`.
    alias_prefix: String,
    /// The contract's canonical URL of the canonical root, ending in `/`.
    canonical_prefix: String,
}

/// The shared contract's canonical URL of `root`, ending in `/` (from a placeholder child).
fn canonical_root_url(root: &TableRoot) -> Result<String, LocationError> {
    let probe = root.resolve_file("_")?.url;
    Ok(probe.strip_suffix('_').unwrap_or(&probe).to_string())
}

impl RootAlias {
    fn new(spelling: &str, canonical: &TableRoot) -> Result<Self, LocationError> {
        let root = TableRoot::parse(spelling)?;
        Ok(Self {
            alias_prefix: canonical_root_url(&root)?,
            canonical_prefix: canonical_root_url(canonical)?,
            root,
        })
    }

    /// `path` rebased onto `canonical` when it is an absolute URL lexically strictly below this
    /// spelling; `None` when `path` is relative or not below the alias.
    ///
    /// The rebased location is composed as an **absolute** URL: the canonical root's URL plus
    /// the segments below the alias exactly as the contract's canonical form encodes them (no
    /// decode or re-encode), then validated with the shared contract. A relative remainder is
    /// never resolved, since a first segment such as `a:b.parquet` would read as a scheme.
    fn rebase(
        &self,
        canonical: &TableRoot,
        path: &str,
    ) -> Option<Result<ResolvedLocation, LocationError>> {
        if !has_uri_scheme(path) {
            return None;
        }
        let below = self.root.resolve_file(path).ok()?;
        // Whole segments: both URLs come from the contract's encoder and the prefix ends in `/`.
        let segments = below.url.strip_prefix(&self.alias_prefix)?;
        Some(canonical.resolve_file(&format!("{}{segments}", self.canonical_prefix)))
    }
}

fn parse_root(root_uri: &str) -> Result<TableRoot, PlanError> {
    TableRoot::parse(root_uri)
        .map_err(|e| PlanError::InvalidRequest(format!("table root {root_uri:?}: {e}")))
}

/// Resolves `add.path` and its deletion vector with the shared contract rules
/// (`axon_scan_task::location`), before any footer read, and returns the file's canonical URL
/// (emitted as `FileTaskV1.path`) and its object-store location.
///
/// A deletion vector's location must also agree with kernel: the URL kernel's
/// `DeletionVectorDescriptor::absolute_path` derives from the snapshot's table root
/// (`kernel_root`) must resolve, under the same containment policy, to exactly the location Axon
/// derived (its own UUID/Z85 decoding for `u`, the logged URL for `p`). Axon's policy stays on
/// top: a location kernel accepts but Axon's contract refuses is still refused.
#[allow(clippy::type_complexity)]
fn resolve_file(
    root_uri: &str,
    root: &TableRoot,
    alias: Option<&RootAlias>,
    kernel_root: &Url,
    mut file: LogFile,
) -> Result<((LogFile, Path), Vec<(String, String)>), PlanError> {
    let refused = |path: &str, error: LocationError| match error {
        LocationError::CrossStore => PlanError::CrossStorePath {
            path: path.to_string(),
            reason: error.to_string(),
            table_root: root_uri.to_string(),
        },
        LocationError::OutsideRoot | LocationError::Invalid(_) => PlanError::PathOutsideTableRoot {
            path: path.to_string(),
            reason: error.to_string(),
            table_root: root_uri.to_string(),
        },
    };
    // Below the canonical root, or an absolute URL below the caller's spelling of a local root
    // (rebased onto the canonical root); anything else keeps the canonical root's error.
    let rebased = |path: &str, error: LocationError| match alias.and_then(|a| a.rebase(root, path))
    {
        Some(Ok(location)) => Ok(location),
        Some(Err(rebase_error)) => Err(refused(path, rebase_error)),
        None => Err(refused(path, error)),
    };
    let resolved = match root.resolve_file(&file.path) {
        Ok(location) => location,
        Err(error) => rebased(&file.path, error)?,
    };
    let mut keys = vec![(resolved.url.clone(), resolved.object_key.clone())];
    if let Some(dv) = file.deletion_vector.as_mut() {
        let location = match root.resolve_deletion_vector(dv) {
            Ok(location) => location,
            Err(error) if dv.storage_type == DvStorageTypeV1::AbsolutePath => {
                let location = rebased(&dv.path_or_inline_dv, error)?;
                // Re-spell the `p` vector onto the canonical root: the same file, in the
                // spelling leaves resolve against `root_uri`; the rest of the descriptor is exact.
                dv.path_or_inline_dv = location.url.clone();
                Some(location)
            }
            Err(error) => return Err(refused(&dv.path_or_inline_dv, error)),
        };
        // Kernel's path for the logged descriptor (before any rebasing), resolved the same way.
        let kernel = file
            .kernel_deletion_vector
            .as_ref()
            .ok_or_else(|| PlanError::Internal(format!("no kernel descriptor for {}", file.path)))?
            .absolute_path(kernel_root)
            .map_err(|e| PlanError::InvalidLog(format!("deletion vector of {}: {e}", file.path)))?;
        let kernel_location = kernel.as_ref().map(|url| {
            root.resolve_file(url.as_str())
                .or_else(|error| rebased(url.as_str(), error))
                .ok()
                .map(|location| location.url)
        });
        let axon_location = location.as_ref().map(|location| location.url.clone());
        let agrees = match (&kernel_location, &axon_location) {
            (None, None) => true,
            (Some(Some(kernel)), Some(axon)) => kernel == axon,
            _ => false,
        };
        if !agrees {
            return Err(PlanError::InvalidLog(format!(
                "deletion vector {:?} of {}: kernel derives {:?}, Axon resolves {:?}",
                dv.path_or_inline_dv,
                file.path,
                kernel.map(|url| url.to_string()),
                axon_location
            )));
        }
        if let Some(location) = location {
            keys.push((dv.path_or_inline_dv.clone(), location.object_key));
        }
    }
    let location = Path::parse(&resolved.object_key).map_err(|e| {
        PlanError::InvalidLog(format!("invalid object key {}: {e}", resolved.object_key))
    })?;
    file.path = resolved.url;
    Ok(((file, location), keys))
}

/// The reason given when a local symlink leaves the table root.
pub const LOCAL_SYMLINK_ESCAPE: &str =
    "local symlink escapes the table root — local tables are trusted dev/test targets in M1";

/// Local tables only (trusted dev/test targets in M1): resolves symlinks in the data file's and
/// deletion vector's paths and refuses any whose canonical path is not strictly below the
/// canonical table root. A missing file is left to the read that follows. This runs at plan
/// time only; the window until leaves read the file is accepted for trusted local tables.
fn check_local_containment(
    root_dir: &std::path::Path,
    keys: &[(String, String)],
    table_root: &str,
) -> Result<(), PlanError> {
    for (display, key) in keys {
        let refused = |reason: String| PlanError::PathOutsideTableRoot {
            path: display.clone(),
            reason,
            table_root: table_root.to_string(),
        };
        match std::fs::canonicalize(std::path::Path::new("/").join(key)) {
            Ok(canonical) if canonical.starts_with(root_dir) && canonical != root_dir => {}
            Ok(_) => return Err(refused(LOCAL_SYMLINK_ESCAPE.to_string())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(refused(format!("cannot resolve local path: {e}"))),
        }
    }
    Ok(())
}

/// The decoded directory of a local (`file:///`) root, from the contract's canonical form of a
/// placeholder child (which also covers `file:/p` and `file://localhost/p`); `None` otherwise.
fn local_root_dir(root: &TableRoot) -> Result<Option<String>, LocationError> {
    let probe = root.resolve_file("_")?;
    Ok(probe.url.starts_with("file:///").then(|| {
        let key = probe.object_key;
        format!("/{}", key.strip_suffix('_').unwrap_or(&key))
    }))
}

fn build_plan(
    request: &ScanRequest,
    resolved: Resolved,
    footers: Vec<FooterInfo>,
    max_row_groups_per_task: usize,
    worker_budget: Option<(usize, u64)>,
) -> Result<ScanPlan, PlanError> {
    let mut stats = PlanStats {
        files: resolved.files.len() as u64,
        ..PlanStats::default()
    };
    for ((file, _), footer) in resolved.files.iter().zip(&footers) {
        check_footer(file, footer)?;
        stats.footer_requests += footer.requests;
        stats.footer_bytes_fetched += footer.bytes_fetched;
        if footer.total_rows == 0 {
            stats.files_without_rows += 1;
        } else if let Some(dv) = &file.deletion_vector {
            stats.rows_deleted_by_dv += dv.cardinality as u64;
        }
    }

    let row_groups: Vec<_> = footers.iter().map(|f| f.row_groups.clone()).collect();
    let file_reads =
        worker_budget.map(|_| {
            resolved
                .files
                .iter()
                .map(|(file, _)| {
                    // One suffix probe and one possible exact footer read. An on-disk
                    // deletion vector can need a version-byte read and its own range.
                    2 + 2 * usize::from(file.deletion_vector.as_ref().is_some_and(|dv| {
                        dv.storage_type != axon_scan_task::DvStorageTypeV1::Inline
                    }))
                })
                .collect::<Vec<_>>()
        });
    let drafts = packing::pack(
        &row_groups,
        request.target_task_bytes,
        request
            .limits
            .max_buffered_bytes
            .saturating_sub(worker_budget.map_or(0, |(_, headroom)| headroom)),
        max_row_groups_per_task,
        worker_budget
            .zip(file_reads.as_deref())
            .map(|((max_reads, _), overhead)| (max_reads, overhead)),
    );

    let table = TableRefV1 {
        root_uri: resolved.table_root.clone(),
        snapshot_version: resolved.snapshot_version,
        column_mapping_mode: resolved.column_mapping_mode.clone(),
        reader_features: resolved.reader_features.clone(),
    };
    let version = contract_version(request);
    let plan_identity = plan_identity(request, &resolved, version)?;
    let mut tasks_per_file = vec![0u32; resolved.files.len()];
    let mut tasks = Vec::with_capacity(drafts.len());
    for (seq, draft) in drafts.into_iter().enumerate() {
        let files: Vec<FileTaskV1> = draft
            .slices
            .iter()
            .map(|slice| {
                tasks_per_file[slice.file] += 1;
                let file = &resolved.files[slice.file].0;
                FileTaskV1 {
                    path: file.path.clone(),
                    size: file.size,
                    modification_time: file.modification_time,
                    num_records: file.num_records,
                    partition_values: file.partition_values.clone(),
                    deletion_vector: file.deletion_vector.clone(),
                    transform: file.transform.clone(),
                    non_finite_partitions: file.non_finite_partitions.clone(),
                    row_groups: slice
                        .row_groups
                        .iter()
                        .map(|rg| RowGroupRefV1 {
                            index: rg.index,
                            first_row_index: rg.first_row_index,
                            num_rows: rg.num_rows,
                        })
                        .collect(),
                }
            })
            .collect();
        for slice in &draft.slices {
            stats.row_groups += slice.row_groups.len() as u64;
            stats.rows += slice.row_groups.iter().map(|rg| rg.num_rows).sum::<u64>();
        }
        let task_id = task_id(seq, &plan_identity, &files);
        let task = if version == CONTRACT_VERSION {
            ScanTask::V1(ScanTaskV1 {
                contract_version: CONTRACT_VERSION,
                query_id: request.query_id.clone(),
                task_id: task_id.clone(),
                attempt: 0,
                table: table.clone(),
                physical_schema: resolved.physical_schema.clone(),
                logical_schema: resolved.logical_schema.clone(),
                physical_predicate: resolved.physical_predicate.clone(),
                files,
                projection: request.projection.clone(),
                residual_filter: resolved.residual_filter.clone(),
                aggregate: v1_aggregate(request)?,
                limits: request.limits.to_v1(),
            })
        } else {
            ScanTask::V2(ScanTaskV2 {
                contract_version: CONTRACT_VERSION_V2,
                query_id: request.query_id.clone(),
                task_id: task_id.clone(),
                attempt: 0,
                table: table.clone(),
                physical_schema: resolved.physical_schema.clone(),
                logical_schema: resolved.logical_schema.clone(),
                physical_predicate: resolved.physical_predicate.clone(),
                files,
                projection: request.projection.clone(),
                residual_filter: resolved.residual_filter.clone(),
                aggregate: request.aggregate.clone(),
                output_partitioning: output_partitioning(request),
                limits: request.limits.clone(),
            })
        };
        // Every emitted task must satisfy the contract.
        task.validate()
            .map_err(|source| PlanError::InvalidTask { task_id, source })?;
        match draft.placement {
            Placement::Leaf => stats.leaf_tasks += 1,
            Placement::Native => stats.native_tasks += 1,
        }
        stats.projected_compressed_bytes += draft.projected_compressed_bytes;
        stats.projected_uncompressed_bytes += draft.projected_uncompressed_bytes;
        tasks.push(PlannedTask {
            task,
            placement: draft.placement,
            projected_compressed_bytes: draft.projected_compressed_bytes,
            projected_uncompressed_bytes: draft.projected_uncompressed_bytes,
            max_row_group_uncompressed_bytes: draft.max_row_group_uncompressed_bytes,
            worker_reads: draft.worker_reads,
        });
    }
    stats.tasks = tasks.len() as u64;
    stats.split_files = tasks_per_file.iter().filter(|&&n| n > 1).count() as u64;

    let template = PlanTemplate {
        table,
        physical_schema: resolved.physical_schema,
        logical_schema: resolved.logical_schema,
        residual_filter: resolved.residual_filter,
    };
    Ok(ScanPlan {
        contract_version: version,
        snapshot_version: resolved.snapshot_version,
        table_root: resolved.table_root,
        reader_features: resolved.reader_features,
        tasks,
        stats,
        template,
    })
}

/// Rejects files whose footer contradicts the add action, by the row-count rule leaves apply
/// to the same file ([`axon_scan_task::delta::check_file_rows`]).
fn check_footer(file: &LogFile, footer: &FooterInfo) -> Result<(), PlanError> {
    axon_scan_task::delta::check_file_rows(
        file.num_records,
        file.deletion_vector.as_ref().map(|dv| dv.cardinality),
        footer.total_rows,
    )
    .map_err(|error| PlanError::FileMismatch {
        path: file.path.clone(),
        message: error.to_string(),
    })
}

/// The contract version a request needs: 2 for output partitioning or `COUNT(DISTINCT)`.
pub fn contract_version(request: &ScanRequest) -> u32 {
    let distinct = request
        .aggregate
        .as_ref()
        .is_some_and(PartialAggSpecV2::requires_v2);
    if request.output_partitions.is_some() || distinct {
        CONTRACT_VERSION_V2
    } else {
        CONTRACT_VERSION
    }
}

fn v1_aggregate(request: &ScanRequest) -> Result<Option<PartialAggSpecV1>, PlanError> {
    request
        .aggregate
        .clone()
        .map(PartialAggSpecV1::try_from)
        .transpose()
        .map_err(|e| PlanError::Internal(format!("version 1 aggregate: {e}")))
}

fn output_partitioning(request: &ScanRequest) -> Option<OutputPartitioningV2> {
    request
        .output_partitions
        .map(|num_partitions| OutputPartitioningV2 {
            num_partitions,
            hash: KeyHashV2::AxonKeyHashV1,
        })
}

/// Canonical bytes of everything that scopes a plan's task ids: query id, table root, snapshot
/// version and the request. Version 1 plans serialize exactly the version 1 request fields under
/// the version 1 scheme, so their ids are unchanged; version 2 plans add the distinct limit and
/// partitioning under their own scheme.
fn plan_identity(
    request: &ScanRequest,
    resolved: &Resolved,
    version: u32,
) -> Result<Vec<u8>, PlanError> {
    #[derive(Serialize)]
    struct Identity<'a> {
        scheme: &'static str,
        query_id: &'a str,
        table_root: &'a str,
        snapshot_version: u64,
        projection: &'a [String],
        predicate: &'a Option<Value>,
        aggregate: &'a Option<PartialAggSpecV1>,
        limits: &'a TaskLimitsV1,
        target_task_bytes: u64,
    }
    #[derive(Serialize)]
    struct IdentityV2<'a> {
        scheme: &'static str,
        query_id: &'a str,
        table_root: &'a str,
        snapshot_version: u64,
        projection: &'a [String],
        predicate: &'a Option<Value>,
        aggregate: &'a Option<PartialAggSpecV2>,
        output_partitioning: Option<OutputPartitioningV2>,
        limits: &'a TaskLimitsV2,
        target_task_bytes: u64,
    }
    let bytes = if version == CONTRACT_VERSION {
        serde_json::to_vec(&Identity {
            scheme: "axon-scan-coordinator/task-id/1",
            query_id: &request.query_id,
            table_root: &resolved.table_root,
            snapshot_version: resolved.snapshot_version,
            projection: &request.projection,
            predicate: &resolved.residual_filter,
            aggregate: &v1_aggregate(request)?,
            limits: &request.limits.to_v1(),
            target_task_bytes: request.target_task_bytes,
        })
    } else {
        serde_json::to_vec(&IdentityV2 {
            scheme: "axon-scan-coordinator/task-id/2",
            query_id: &request.query_id,
            table_root: &resolved.table_root,
            snapshot_version: resolved.snapshot_version,
            projection: &request.projection,
            predicate: &resolved.residual_filter,
            aggregate: &request.aggregate,
            output_partitioning: output_partitioning(request),
            limits: &request.limits,
            target_task_bytes: request.target_task_bytes,
        })
    };
    bytes.map_err(|source| PlanError::Serialize {
        what: "task identity".to_string(),
        source,
    })
}

/// `<sequence>-<fingerprint>`; see the crate docs for the identity scope.
fn task_id(seq: usize, plan_identity: &[u8], files: &[FileTaskV1]) -> String {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    let mut feed = |bytes: &[u8]| {
        for b in bytes {
            hash ^= u64::from(*b);
            hash = hash.wrapping_mul(PRIME);
        }
    };
    feed(&(plan_identity.len() as u64).to_le_bytes());
    feed(plan_identity);
    for file in files {
        feed(file.path.as_bytes());
        feed(&[0]);
        for rg in &file.row_groups {
            feed(&rg.index.to_le_bytes());
        }
    }
    format!("{seq:05}-{hash:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_scan_task::DeletionVectorDescriptorV1;

    fn log_file(dv: DeletionVectorDescriptorV1, kernel: DeletionVectorDescriptorV1) -> LogFile {
        LogFile {
            path: "f.parquet".into(),
            size: 1,
            modification_time: 0,
            num_records: None,
            partition_values: Default::default(),
            kernel_deletion_vector: Some(scan_files::kernel_descriptor("f", &kernel).unwrap()),
            deletion_vector: Some(dv),
            transform: None,
            non_finite_partitions: Vec::new(),
        }
    }

    fn uuid_dv(path: &str) -> DeletionVectorDescriptorV1 {
        DeletionVectorDescriptorV1 {
            storage_type: DvStorageTypeV1::Uuid,
            path_or_inline_dv: path.into(),
            offset: Some(1),
            size_in_bytes: 40,
            cardinality: 1,
        }
    }

    #[test]
    fn legacy_leaf_wire_admits_ordinary_payloads_only() {
        let small = serde_json::json!({"Decimal": {"bits": 42}});
        let wide = serde_json::json!({"Decimal": {"bits": "12345678901234567890123456789"}});
        let file = log_file(
            uuid_dv("vBn[lx{q8@P<9BNH/isA"),
            uuid_dv("vBn[lx{q8@P<9BNH/isA"),
        );
        let mut files = [(file, Path::from("f.parquet"))];
        assert!(require_legacy_leaf_wire(Some(&small), Some(&small), &files).is_ok());
        for predicates in [(Some(&wide), None), (None, Some(&wide))] {
            assert!(matches!(
                require_legacy_leaf_wire(predicates.0, predicates.1, &files),
                Err(PlanError::UnsupportedFeature { feature, .. }) if feature == "extended_leaf_json"
            ));
        }
        files[0].0.transform = Some(wide);
        assert!(require_legacy_leaf_wire(None, None, &files).is_err());
        files[0].0.transform = None;
        files[0].0.non_finite_partitions.push("part".into());
        assert!(require_legacy_leaf_wire(None, None, &files).is_err());
    }

    /// Kernel's `absolute_path` must name the location Axon resolves for the same descriptor.
    #[test]
    fn deletion_vector_paths_must_agree_with_kernel() {
        let root_uri = "s3://bucket/table/";
        let root = TableRoot::parse(root_uri).unwrap();
        let kernel_root = Url::parse(root_uri).unwrap();
        let resolve = |file| resolve_file(root_uri, &root, None, &kernel_root, file);

        // Agreement, with and without a random prefix.
        for path in [
            "vBn[lx{q8@P<9BNH/isA",
            "abvBn[lx{q8@P<9BNH/isA",
            "a bvBn[lx{q8@P<9BNH/isA",
        ] {
            let ((file, _), keys) = resolve(log_file(uuid_dv(path), uuid_dv(path))).unwrap();
            assert_eq!(keys.len(), 2, "{path}");
            assert!(
                keys[1]
                    .1
                    .ends_with("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin")
            );
            assert_eq!(file.deletion_vector, Some(uuid_dv(path)));
        }
        // Kernel derives another object than Axon (a descriptor pair that disagrees).
        let e = resolve(log_file(
            uuid_dv("vBn[lx{q8@P<9BNH/isA"),
            uuid_dv("xxvBn[lx{q8@P<9BNH/isA"),
        ))
        .unwrap_err();
        assert!(
            matches!(&e, PlanError::InvalidLog(m) if m.contains("kernel derives")),
            "{e:?}"
        );
        // A `p` vector: kernel's URL and Axon's resolution of the same URL agree.
        let mut p = uuid_dv("s3://bucket/table/dv/x.bin");
        p.storage_type = DvStorageTypeV1::AbsolutePath;
        assert!(resolve(log_file(p.clone(), p)).is_ok());
    }
}
