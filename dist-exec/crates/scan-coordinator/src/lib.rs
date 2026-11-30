//! Native scan coordinator: resolves one Delta snapshot with `delta_kernel` and emits
//! [`ScanTaskV1`]s.
//!
//! The coordinator replays the log **once**, at a pinned version (or the latest version, which is
//! then recorded), checks the reader protocol against [`SUPPORTED_READER_FEATURES`], builds a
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
//!   id only, never by name. In `Id` mode a file column without a field id at a level the scan
//!   reads fails the plan with [`PlanError::MissingFieldId`].
//! * `physical_predicate`: the kernel's physical (column-mapped) form of the predicate, kernel
//!   `Predicate` serde JSON. It is a best-effort pruning hint; it may name partition columns that
//!   do not exist in the data files.
//! * `residual_filter`: the request predicate in logical column names, kernel `Predicate` serde
//!   JSON. Kernel file skipping is best-effort, so leaves must evaluate it on every logical row
//!   after deletion vectors and the transform have been applied.
//! * Per file: `path` is the file's **absolute URL**: `add.path` resolved against
//!   `table.root_uri` with URL join semantics (still percent-encoded; percent-decode the URL path
//!   to get the object key). Every data file and `p`/`u` deletion vector is checked at plan time
//!   with the leaves' containment rule: strictly below `table.root_uri` after one strict
//!   percent-decode, with no dot or empty segments, `\`, NUL, `?` or `#` (refused, never
//!   normalised). Another scheme or authority is [`PlanError::CrossStorePath`]; anything else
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

mod footer;
mod location;
mod packing;
mod protocol;
mod scan_files;

use std::collections::HashSet;
use std::sync::Arc;

use axon_scan_task::{
    ColumnMappingModeV1, DvStorageTypeV1, FileTaskV1, PartialAggSpecV1, RowGroupRefV1, ScanTaskV1,
    TableRefV1, TaskLimitsV1, ValidationError, CONTRACT_VERSION,
};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::{Engine, KernelError, Predicate, Snapshot};
use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::signer::Url;
use object_store::ObjectStore;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::footer::{ColumnMatch, FooterInfo, ProjectedColumns};
use crate::location::{Refusal, TableRoot};
use crate::scan_files::{LogFile, PartitionKeys};

pub use axon_scan_task;
pub use protocol::SUPPORTED_READER_FEATURES;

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
    pub aggregate: Option<PartialAggSpecV1>,
    pub limits: TaskLimitsV1,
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
    pub task: ScanTaskV1,
    pub placement: Placement,
    pub projected_compressed_bytes: u64,
    pub projected_uncompressed_bytes: u64,
    pub max_row_group_uncompressed_bytes: u64,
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
    pub snapshot_version: u64,
    /// Table root URL every task's file paths resolve against.
    pub table_root: String,
    /// Effective reader features of the snapshot (all allowlisted).
    pub reader_features: Vec<String>,
    pub tasks: Vec<PlannedTask>,
    pub stats: PlanStats,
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
    /// A data file or deletion vector names another object store than the table root: the
    /// scheme differs (case-insensitively) or the authority differs as written (userinfo, host
    /// case or an explicit port all count). Milestone 1 plans only same-store files.
    #[error("{path} is outside the store of table root {table_root}: {reason}")]
    CrossStorePath {
        path: String,
        reason: String,
        table_root: String,
    },
    /// A data file or deletion vector in the table's store is not strictly below the table root
    /// after one percent-decode, or is not canonical (dot or empty segments, `\`, NUL, `?`,
    /// `#`). Raised before any footer read; leaves enforce the same rule.
    #[error("{path} is not strictly below table root {table_root}: {reason}")]
    PathOutsideTableRoot {
        path: String,
        reason: String,
        table_root: String,
    },
    /// Column mapping `Id`: a data file column at a level the scan reads carries no Parquet
    /// field id, so the file cannot be read by id (Delta forbids falling back to names). Leaves
    /// report the same file as `Corrupt`.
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
}

/// Plans scans of one Delta table.
pub struct ScanCoordinator {
    table_uri: String,
    engine: Arc<dyn Engine>,
    store: Arc<dyn ObjectStore>,
    footer_prefetch_bytes: u64,
    footer_concurrency: usize,
}

impl std::fmt::Debug for ScanCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanCoordinator")
            .field("table_uri", &self.table_uri)
            .field("footer_prefetch_bytes", &self.footer_prefetch_bytes)
            .field("footer_concurrency", &self.footer_concurrency)
            .finish_non_exhaustive()
    }
}

impl ScanCoordinator {
    /// A coordinator using the kernel default engine and an object store derived from the URI
    /// (a local path, `file://`, `s3://`, `gs://`, `az://`, ...).
    pub fn try_new(table_uri: &str) -> Result<Self, PlanError> {
        let url = delta_kernel::try_parse_uri(table_uri)?;
        let store = store_from_url(&url)?;
        let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
        Ok(Self::new(url.as_str(), engine, store))
    }

    /// A coordinator with a caller-supplied engine and store. `store` must resolve object paths
    /// the way the kernel default engine does: the URL path of each file, rooted at the store.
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

    /// Resolves the snapshot once and emits validated tasks in a deterministic order.
    pub async fn plan_scan(&self, request: ScanRequest) -> Result<ScanPlan, PlanError> {
        validate_request(&request)?;
        let engine = self.engine.clone();
        let table_uri = self.table_uri.clone();
        let blocking_request = request.clone();
        // The kernel API is synchronous and drives its own I/O; keep it off the async workers.
        let resolved = tokio::task::spawn_blocking(move || {
            resolve(engine.as_ref(), &table_uri, &blocking_request)
        })
        .await
        .map_err(|e| PlanError::Internal(format!("snapshot resolution task failed: {e}")))??;

        let projected = Arc::new(resolved.projected.clone());
        let footers: Vec<FooterInfo> = futures::stream::iter(resolved.files.iter())
            .map(|(file, location)| {
                footer::read_footer(
                    self.store.clone(),
                    location.clone(),
                    file.path.clone(),
                    file.size,
                    self.footer_prefetch_bytes,
                    projected.clone(),
                )
            })
            .buffered(self.footer_concurrency)
            .try_collect()
            .await?;

        build_plan(&request, resolved, footers)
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
    {
        return invalid("all limits must be positive".into());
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
}

fn to_json<T: Serialize + ?Sized>(what: &str, value: &T) -> Result<Value, PlanError> {
    serde_json::to_value(value).map_err(|source| PlanError::Serialize {
        what: what.to_string(),
        source,
    })
}

/// Unsupported-table errors raised by the kernel itself are also feature rejections.
fn snapshot_error(error: KernelError) -> PlanError {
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
    request: &ScanRequest,
) -> Result<Resolved, PlanError> {
    let mut builder = Snapshot::builder_for(table_uri);
    if let Some(version) = request.snapshot_version {
        builder = builder.at_version(version);
    }
    let snapshot = builder.build(engine).map_err(snapshot_error)?;

    let config = snapshot.table_configuration();
    let protocol = config.protocol();
    let listed: Option<Vec<String>> = protocol
        .reader_features()
        .map(|features| features.iter().map(|f| f.to_string()).collect());
    let reader_features =
        protocol::effective_reader_features(protocol.min_reader_version(), listed.as_deref())?;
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
    let partition_keys = PartitionKeys(
        config
            .metadata()
            .partition_columns()
            .iter()
            .map(|logical| {
                table_schema
                    .field(logical)
                    .map(|field| field.physical_name(mode).to_string())
                    .ok_or_else(|| {
                        PlanError::InvalidLog(format!("partition column {logical} not in schema"))
                    })
            })
            .collect::<Result<_, _>>()?,
    );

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
    let table_root = snapshot.table_root();
    let root = TableRoot::parse(table_root.as_str()).map_err(|reason| {
        PlanError::InvalidRequest(format!(
            "table root {table_root} is not canonical: {reason}"
        ))
    })?;
    let mut files = files
        .into_iter()
        .map(|file| resolve_file(table_root, &root, file))
        .collect::<Result<Vec<_>, PlanError>>()?;
    files.sort_by(|a, b| a.0.path.cmp(&b.0.path));
    if let Some(pair) = files.windows(2).find(|w| w[0].0.path == w[1].0.path) {
        return Err(PlanError::InvalidLog(format!(
            "file {} selected twice",
            pair[0].0.path
        )));
    }

    Ok(Resolved {
        snapshot_version: snapshot.version(),
        table_root: table_root.to_string(),
        column_mapping_mode,
        reader_features,
        physical_schema: to_json("physical schema", scan.physical_schema().as_ref())?,
        logical_schema: to_json("logical schema", scan.logical_schema().as_ref())?,
        physical_predicate: scan
            .physical_predicate()
            .map(|p| to_json("physical predicate", p.as_ref()))
            .transpose()?,
        residual_filter: request
            .predicate
            .as_ref()
            .map(|p| to_json("residual filter", p))
            .transpose()?,
        projected,
        files,
    })
}

/// Checks `add.path` (and a `p`/`u` deletion vector) against the table root exactly as leaves do,
/// then resolves the file to its absolute URL and object location.
fn resolve_file(
    table_root: &Url,
    root: &TableRoot,
    mut file: LogFile,
) -> Result<(LogFile, Path), PlanError> {
    let refused = |path: &str, refusal: Refusal| match refusal {
        Refusal::OtherStore(reason) => PlanError::CrossStorePath {
            path: path.to_string(),
            reason,
            table_root: table_root.to_string(),
        },
        Refusal::OutsideRoot(reason) => PlanError::PathOutsideTableRoot {
            path: path.to_string(),
            reason,
            table_root: table_root.to_string(),
        },
    };
    root.check(&file.path)
        .map_err(|refusal| refused(&file.path, refusal))?;
    if let Some(dv) = &file.deletion_vector {
        let checked = match dv.storage_type {
            DvStorageTypeV1::AbsolutePath => root.check(&dv.path_or_inline_dv).map(|_| ()),
            DvStorageTypeV1::Uuid => location::check_uuid_dv_prefix(&dv.path_or_inline_dv),
            DvStorageTypeV1::Inline => Ok(()),
        };
        checked.map_err(|refusal| refused(&dv.path_or_inline_dv, refusal))?;
    }
    let url = table_root
        .join(&file.path)
        .map_err(|e| PlanError::InvalidLog(format!("cannot resolve path {}: {e}", file.path)))?;
    // The emitted URL must pass the same check the leaf will apply to it.
    root.contains(url.as_str())
        .map_err(|refusal| refused(url.as_str(), refusal))?;
    let location = Path::from_url_path(url.path())
        .map_err(|e| PlanError::InvalidLog(format!("invalid object path {}: {e}", file.path)))?;
    file.path = url.to_string();
    Ok((file, location))
}

fn build_plan(
    request: &ScanRequest,
    resolved: Resolved,
    footers: Vec<FooterInfo>,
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
    let drafts = packing::pack(
        &row_groups,
        request.target_task_bytes,
        request.limits.max_buffered_bytes,
    );

    let table = TableRefV1 {
        root_uri: resolved.table_root.clone(),
        snapshot_version: resolved.snapshot_version,
        column_mapping_mode: resolved.column_mapping_mode.clone(),
        reader_features: resolved.reader_features.clone(),
    };
    let plan_identity = plan_identity(request, &resolved)?;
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
        let task = ScanTaskV1 {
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
            aggregate: request.aggregate.clone(),
            limits: request.limits.clone(),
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
        });
    }
    stats.tasks = tasks.len() as u64;
    stats.split_files = tasks_per_file.iter().filter(|&&n| n > 1).count() as u64;

    Ok(ScanPlan {
        snapshot_version: resolved.snapshot_version,
        table_root: resolved.table_root,
        reader_features: resolved.reader_features,
        tasks,
        stats,
    })
}

/// Rejects files whose footer contradicts the add action.
fn check_footer(file: &LogFile, footer: &FooterInfo) -> Result<(), PlanError> {
    let mismatch = |message: String| {
        Err(PlanError::FileMismatch {
            path: file.path.clone(),
            message,
        })
    };
    match (&file.deletion_vector, file.num_records) {
        // Without a DV, numRecords must be exact.
        (None, Some(n)) if n != footer.total_rows => {
            return mismatch(format!(
                "stats.numRecords is {n} but the footer holds {} rows",
                footer.total_rows
            ));
        }
        // A DV cannot delete more rows than the file has.
        (Some(dv), _) if dv.cardinality < 0 || dv.cardinality as u64 > footer.total_rows => {
            return mismatch(format!(
                "deletion vector cardinality {} exceeds the footer's {} rows",
                dv.cardinality, footer.total_rows
            ));
        }
        _ => {}
    }
    Ok(())
}

/// Canonical bytes of everything that scopes a plan's task ids: query id, table root, snapshot
/// version and the request.
fn plan_identity(request: &ScanRequest, resolved: &Resolved) -> Result<Vec<u8>, PlanError> {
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
    serde_json::to_vec(&Identity {
        scheme: "axon-scan-coordinator/task-id/1",
        query_id: &request.query_id,
        table_root: &resolved.table_root,
        snapshot_version: resolved.snapshot_version,
        projection: &request.projection,
        predicate: &resolved.residual_filter,
        aggregate: &request.aggregate,
        limits: &request.limits,
        target_task_bytes: request.target_task_bytes,
    })
    .map_err(|source| PlanError::Serialize {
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
