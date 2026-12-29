//! From a [`QuerySpecV1`] to the drivers' requests and specs, and to the [`PlanShape`] the
//! estimate needs. Tables come from the deployment's catalog only. Planning reads metadata (the
//! Delta log, Parquet footers) and pins each input's snapshot version, so the estimate and the
//! run read the same snapshot.
use std::collections::BTreeMap;
use std::sync::Arc;

use axon_scan_coordinator::{
    ExportSpec, JoinRoute, JoinSpec, OrderBySpec, Placement, PlanStats, ReduceSpec, RowNumberSpec,
    ScanCoordinator, ScanRequest, DEFAULT_REDUCER_BUFFERED_BYTES,
};
use axon_scan_task::v3::{
    PartitionSchemeV3, PartitioningSpecV3, SortKeyV3, PARTITIONING_VERSION_V3,
};
use axon_scan_task::{AggFuncV2, AggSpecV2, FileTaskV1, PartialAggSpecV2, TaskLimitsV2};
use delta_kernel::expressions::{Expression, Scalar};
use delta_kernel::Predicate;
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::ObjectStore;

use crate::api::{
    AggFuncV1, CmpOpV1, ComparisonV1, InputV1, PartitioningV1, QuerySpecV1, ReducerPartitionsV1,
    RouteV1, SortKeyV1,
};
use crate::budget::{PlanShape, ScanShape};

/// The tables a deployment serves: name → table root URI.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Catalog {
    tables: BTreeMap<String, String>,
    pub(crate) max_outstanding_per_table: Option<usize>,
}

impl Catalog {
    /// `name=uri,name=uri` (each URI a table root ending in `/`).
    pub fn parse(spec: &str) -> Result<Self, String> {
        let mut tables = BTreeMap::new();
        for entry in spec.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            let (name, uri) = entry
                .split_once('=')
                .ok_or_else(|| format!("catalog entry {entry:?} is not name=uri"))?;
            let (name, uri) = (name.trim(), uri.trim());
            if name.is_empty() || !uri.ends_with('/') {
                return Err(format!(
                    "catalog entry {entry:?}: empty name or URI without '/'"
                ));
            }
            axon_scan_task::location::TableRoot::parse(uri)
                .map_err(|e| format!("catalog entry {entry:?}: {e}"))?;
            if tables.insert(name.to_string(), uri.to_string()).is_some() {
                return Err(format!("catalog names {name:?} twice"));
            }
        }
        if tables.is_empty() {
            return Err("the catalog names no table".into());
        }
        Ok(Self {
            tables,
            ..Self::default()
        })
    }

    /// Per physical table, across planning, queued work, execution and estimates.
    /// Aliases share a limit. The server's catalog is the authority for membership.
    pub fn with_max_outstanding_per_table(mut self, limit: usize) -> Result<Self, String> {
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&limit) {
            return Err("MAX_OUTSTANDING_PER_TABLE must be positive and fit a semaphore".into());
        }
        self.max_outstanding_per_table = Some(limit);
        Ok(self)
    }

    pub fn uri(&self, name: &str) -> Option<&str> {
        self.tables.get(name).map(String::as_str)
    }

    pub fn uris(&self) -> impl Iterator<Item = &str> {
        self.tables.values().map(String::as_str)
    }
}

/// Request defaults the client does not choose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanDefaults {
    /// The leaf memory floor (row groups over it run natively).
    pub leaf_max_buffered_bytes: u64,
    pub target_task_bytes: u64,
    pub max_output_bytes: u64,
    pub max_groups: u64,
    pub max_distinct_values: u64,
    /// Per-slot planning allowance for adaptive reducers. Zero disables coalescing.
    /// Set no higher than the smallest eligible native executor's share.
    pub adaptive_reducer_bytes: u64,
    /// Reserve whole files for candidate aggregate leaf tasks before enabling
    /// AXON_SMALL_PARQUET_READS on any scan Worker.
    pub small_parquet_reads: bool,
}

impl Default for PlanDefaults {
    fn default() -> Self {
        Self {
            leaf_max_buffered_bytes: 16 << 20,
            target_task_bytes: 32 << 20,
            max_output_bytes: 32 << 20,
            max_groups: 1 << 20,
            max_distinct_values: 1 << 24,
            adaptive_reducer_bytes: 64 << 20,
            small_parquet_reads: false,
        }
    }
}

/// A planned query: the driver call to make. Built once per query and moved into its actor, so
/// the variants' size difference does not matter.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum Planned {
    Aggregate {
        uri: String,
        request: ScanRequest,
        spec: ReduceSpec,
    },
    Export {
        uri: String,
        request: ScanRequest,
        spec: ExportSpec,
    },
    Join {
        left: (String, ScanRequest),
        right: (String, ScanRequest),
        spec: JoinSpec,
    },
    OrderBy {
        uri: String,
        request: ScanRequest,
        spec: OrderBySpec,
    },
    RowNumber {
        uri: String,
        request: ScanRequest,
        spec: RowNumberSpec,
    },
}

/// A typed planning failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlanFailure {
    #[error("unknown table {0:?}")]
    UnknownTable(String),
    #[error("invalid query: {0}")]
    Invalid(String),
    #[error("planning failed: {0}")]
    Plan(String),
}

fn literal(value: &serde_json::Value) -> Result<Expression, PlanFailure> {
    match value {
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(|v| Expression::Literal(Scalar::Long(v)))
            .ok_or_else(|| PlanFailure::Invalid(format!("{n} is not a 64-bit integer"))),
        serde_json::Value::String(s) => Ok(Expression::Literal(Scalar::String(s.clone()))),
        serde_json::Value::Object(obj) if obj.len() == 1 && obj.contains_key("date32") => obj
            ["date32"]
            .as_i64()
            .and_then(|days| i32::try_from(days).ok())
            .map(|days| Expression::Literal(Scalar::Date(days)))
            .ok_or_else(|| PlanFailure::Invalid("date32 requires a signed 32-bit day".into())),
        other => Err(PlanFailure::Invalid(format!(
            "comparison value {other} must be an integer, string or date32"
        ))),
    }
}

/// The AND of `comparisons` as a kernel predicate (logical column names).
pub fn predicate(comparisons: &[ComparisonV1]) -> Result<Option<Predicate>, PlanFailure> {
    let mut preds = Vec::new();
    for c in comparisons {
        let column = Expression::column([c.column.as_str()]);
        let value = literal(&c.value)?;
        preds.push(match c.op {
            CmpOpV1::Eq => Predicate::eq(column, value),
            CmpOpV1::Ne => Predicate::ne(column, value),
            CmpOpV1::Lt => Predicate::lt(column, value),
            CmpOpV1::Le => Predicate::le(column, value),
            CmpOpV1::Gt => Predicate::gt(column, value),
            CmpOpV1::Ge => Predicate::ge(column, value),
        });
    }
    Ok(match preds.len() {
        0 => None,
        1 => preds.pop(),
        _ => Some(Predicate::and_from(preds)),
    })
}

fn sort_keys(keys: &[SortKeyV1]) -> Vec<SortKeyV3> {
    keys.iter()
        .map(|k| SortKeyV3 {
            column: k.column.clone(),
            descending: k.descending,
            nulls_first: k.nulls_first,
        })
        .collect()
}

fn request(
    execution_id: &str,
    input: &InputV1,
    defaults: &PlanDefaults,
    deadline_ms: u64,
) -> Result<ScanRequest, PlanFailure> {
    if input.projection.is_empty() {
        return Err(PlanFailure::Invalid(
            "an input must project a column".into(),
        ));
    }
    Ok(ScanRequest {
        query_id: execution_id.into(),
        snapshot_version: input.snapshot_version,
        projection: input.projection.clone(),
        predicate: predicate(&input.predicate)?,
        aggregate: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: defaults.leaf_max_buffered_bytes,
            max_groups: defaults.max_groups,
            max_output_bytes: defaults.max_output_bytes,
            deadline_ms,
            max_distinct_values: defaults.max_distinct_values,
        },
        output_partitions: None,
        // A request may only lower the deployment's task size (never zero, never above it).
        target_task_bytes: match input.target_task_bytes {
            None => defaults.target_task_bytes,
            Some(0) => {
                return Err(PlanFailure::Invalid(
                    "target_task_bytes must be positive".into(),
                ))
            }
            Some(t) => t.min(defaults.target_task_bytes),
        },
    })
}

/// This intentionally uses physical rows before DVs and filters. Each selected row
/// contributes at most one partial group and at most one final group. No reliance
/// on selectivity, cardinality estimates, compression ratio or hash uniformity.
fn fits_one_reducer(
    stats: &PlanStats,
    schema: &serde_json::Value,
    aggregate: &PartialAggSpecV2,
    limits: &TaskLimitsV2,
    allowance: u64,
) -> bool {
    // One fixed-width key and at most two integer states cost 64 + 3 * 32
    // bytes/group in scan-reducer::group_state_bytes. reduce-task::Held charges
    // twice that. Allow a further 256 bytes per serialized group, 192 bytes
    // slack per row, and 16 MiB for chunk, ledger, protocol documents and encoder.
    // This is a planning screen. Actual task and executor limits remain in force.
    const BYTES_PER_ROW: u64 = 2 * 160 + 256 + 192;
    const OVERHEAD: u64 = 16 << 20;
    if !(1..=65_536).contains(&stats.rows)
        || stats.rows > limits.max_groups
        || stats.rows * 256 > limits.max_output_bytes
        || OVERHEAD + stats.rows * BYTES_PER_ROW > allowance.min(DEFAULT_REDUCER_BUFFERED_BYTES)
        || !(1..=128).contains(&stats.tasks)
        || !(1..=128).contains(&stats.row_groups)
        || !(1..=16 << 20).contains(&stats.projected_uncompressed_bytes)
        || !(1..=2).contains(&aggregate.aggs.len())
    {
        return false;
    }
    let [key] = aggregate.group_by.as_slice() else {
        return false;
    };
    let Some(fields) = schema.get("fields").and_then(|f| f.as_array()) else {
        return false;
    };
    let integer = |column: &str| {
        let mut found = fields.iter().filter(|f| f["name"].as_str() == Some(column));
        let ty = found.next().and_then(|f| f["type"].as_str());
        found.next().is_none() && matches!(ty, Some("byte" | "short" | "integer" | "long"))
    };
    integer(key)
        && aggregate
            .aggs
            .iter()
            .all(|a| match (a.func, a.column.as_deref()) {
                (AggFuncV2::CountStar, None) => true,
                (AggFuncV2::Count | AggFuncV2::Sum, Some(column)) => integer(column),
                _ => false,
            })
}

/// Mirror the static bounds of scan-leaf-worker's Staging::plan. Worker-local
/// headroom and key checks may rule out staging later, so reserve conservatively.
/// Staging is private to one task: a file split across tasks is charged each time.
fn staged_scan_bytes(files: &[FileTaskV1], projected: u64) -> Result<u64, PlanFailure> {
    const MAX_FILES: usize = 8;
    const MAX_FILE: u64 = 768 << 10;
    const MAX_TOTAL: u64 = 5 << 20;
    if files.len() > MAX_FILES {
        return Ok(projected);
    }
    let mut total = 0u64;
    for file in files {
        if file.deletion_vector.is_some() || !(1..=MAX_FILE).contains(&file.size) {
            return Ok(projected);
        }
        total = add_scan_bytes(total, file.size)?;
        if total > MAX_TOTAL {
            return Ok(projected);
        }
    }
    Ok(projected.max(total))
}

fn add_scan_bytes(total: u64, bytes: u64) -> Result<u64, PlanFailure> {
    total
        .checked_add(bytes)
        .ok_or_else(|| PlanFailure::Plan("scan byte estimate overflow".into()))
}

/// Plans `request` once (metadata only), pinning snapshot version and output
/// partition count together. The shape used for admission and the driver spec
/// both come from this same request. Only an opt-in aggregate passes an allowance.
async fn scan_shape(
    uri: &str,
    store: &Arc<dyn ObjectStore>,
    request: &mut ScanRequest,
    adaptive_bytes: Option<u64>,
    small_parquet_reads: bool,
) -> Result<(ScanShape, u64), PlanFailure> {
    let (_read_scope, kernel_store) = crate::ops::kernel_reads(store.clone());
    let engine = Arc::new(DefaultEngineBuilder::new(kernel_store).build());
    let plan = ScanCoordinator::new(uri, engine, store.clone())
        .plan_scan(request.clone())
        .await
        .map_err(|e| PlanFailure::Plan(e.to_string()))?;
    request.snapshot_version = Some(plan.snapshot_version);
    if let (Some(bytes), Some(aggregate), Some(2..)) = (
        adaptive_bytes,
        &request.aggregate,
        request.output_partitions,
    ) {
        if fits_one_reducer(
            &plan.stats,
            &plan.template.logical_schema,
            aggregate,
            &request.limits,
            bytes,
        ) {
            request.output_partitions = Some(1);
        }
    }
    let mut shape = ScanShape {
        files: plan.stats.files,
        row_groups: plan.stats.row_groups,
        columns: request.projection.len() as u64,
        aggregate: request.aggregate.is_some(),
        ..ScanShape::default()
    };
    let reserve_files =
        small_parquet_reads && shape.aggregate && !crate::synthetic::is_fixture(uri);
    for task in &plan.tasks {
        let bytes = if reserve_files && task.placement == Placement::Leaf {
            staged_scan_bytes(task.task.files(), task.projected_compressed_bytes)?
        } else {
            task.projected_compressed_bytes
        };
        shape.compressed_bytes = add_scan_bytes(shape.compressed_bytes, bytes)?;
        shape.uncompressed_bytes =
            add_scan_bytes(shape.uncompressed_bytes, task.projected_uncompressed_bytes)?;
        match task.placement {
            Placement::Leaf => shape.leaf_tasks += 1,
            Placement::Native => shape.native_tasks += 1,
        }
    }
    Ok((shape, plan.snapshot_version))
}

fn agg(func: AggFuncV1) -> AggFuncV2 {
    match func {
        AggFuncV1::CountStar => AggFuncV2::CountStar,
        AggFuncV1::Count => AggFuncV2::Count,
        AggFuncV1::CountDistinct => AggFuncV2::CountDistinct,
        AggFuncV1::Sum => AggFuncV2::Sum,
        AggFuncV1::Min => AggFuncV2::Min,
        AggFuncV1::Max => AggFuncV2::Max,
        AggFuncV1::Avg => AggFuncV2::Avg,
    }
}

/// Plans `query` for `execution_id` into `output_root` (inside the authorized root).
pub async fn plan(
    query: &QuerySpecV1,
    execution_id: &str,
    catalog: &Catalog,
    store: &Arc<dyn ObjectStore>,
    output_root: &str,
    defaults: &PlanDefaults,
    deadline_ms: u64,
) -> Result<(Planned, PlanShape), PlanFailure> {
    let uri = |input: &InputV1| {
        catalog
            .uri(&input.table)
            .map(str::to_string)
            .ok_or_else(|| PlanFailure::UnknownTable(input.table.clone()))
    };
    let partitions = |n: u32| {
        if (1..=4096).contains(&n) {
            Ok(n)
        } else {
            Err(PlanFailure::Invalid(format!(
                "partitions {n} must be in 1..=4096"
            )))
        }
    };
    let mut shape = PlanShape::default();
    let planned = match query {
        QuerySpecV1::Aggregate(q) => {
            let uri = uri(&q.input)?;
            let mut req = request(execution_id, &q.input, defaults, deadline_ms)?;
            req.limits.max_groups = crate::synthetic::group_limit(&uri, defaults);
            if q.aggregates.is_empty() {
                return Err(PlanFailure::Invalid(
                    "an aggregate needs an aggregate".into(),
                ));
            }
            req.aggregate = Some(PartialAggSpecV2 {
                group_by: q.group_by.clone(),
                aggs: q
                    .aggregates
                    .iter()
                    .map(|a| AggSpecV2 {
                        func: agg(a.func),
                        column: a.column.clone(),
                        alias: a.alias.clone(),
                    })
                    .collect(),
            });
            let (fallback, adaptive_bytes) = match q.partitions {
                ReducerPartitionsV1::Fixed(p) => (partitions(p)?, None),
                ReducerPartitionsV1::Auto { auto } => {
                    (partitions(auto)?, Some(defaults.adaptive_reducer_bytes))
                }
            };
            req.output_partitions = (!q.group_by.is_empty()).then_some(fallback);
            let (scan, version) = scan_shape(
                &uri,
                store,
                &mut req,
                adaptive_bytes,
                defaults.small_parquet_reads,
            )
            .await?;
            let p = req.output_partitions.unwrap_or(1);
            shape.snapshot_versions.push(version);
            shape.run_tasks = u64::from(p);
            shape.run_stages = 1;
            shape.run_bytes = (scan.uncompressed_bytes / 20).max(1);
            shape.scans.push(scan);
            Planned::Aggregate {
                uri,
                request: req,
                spec: ReduceSpec::new(output_root, p),
            }
        }
        QuerySpecV1::Export(q) => {
            let uri = uri(&q.input)?;
            let mut req = request(execution_id, &q.input, defaults, deadline_ms)?;
            let scheme = match &q.partitioning {
                PartitioningV1::Single => PartitionSchemeV3::Single,
                PartitioningV1::Columns { columns } => PartitionSchemeV3::Columns {
                    columns: columns.clone(),
                },
                PartitioningV1::Hash {
                    columns,
                    partitions: n,
                } => PartitionSchemeV3::Hash {
                    hash: axon_scan_task::KeyHashV2::AxonKeyHashV1,
                    columns: columns.clone(),
                    num_partitions: partitions(*n)?,
                },
            };
            let (scan, version) = scan_shape(&uri, store, &mut req, None, false).await?;
            shape.snapshot_versions.push(version);
            shape.scans.push(scan);
            Planned::Export {
                uri,
                request: req,
                spec: ExportSpec::new(
                    output_root,
                    PartitioningSpecV3 {
                        version: PARTITIONING_VERSION_V3,
                        scheme,
                    },
                ),
            }
        }
        QuerySpecV1::Join(q) => {
            let (luri, ruri) = (uri(&q.left)?, uri(&q.right)?);
            let mut lreq = request(execution_id, &q.left, defaults, deadline_ms)?;
            let mut rreq = request(execution_id, &q.right, defaults, deadline_ms)?;
            let p = partitions(q.partitions)?;
            let lkeys: Vec<&str> = q.left_keys.iter().map(String::as_str).collect();
            let rkeys: Vec<&str> = q.right_keys.iter().map(String::as_str).collect();
            let mut spec = JoinSpec::new(output_root, p, &lkeys, &rkeys);
            spec.route = match q.route {
                RouteV1::Auto => JoinRoute::Auto,
                RouteV1::Hash => JoinRoute::Hash,
                RouteV1::Broadcast => JoinRoute::Broadcast,
            };
            spec.output_names = q.output_names.clone();
            let (left, lv) = scan_shape(&luri, store, &mut lreq, None, false).await?;
            let (right, rv) = scan_shape(&ruri, store, &mut rreq, None, false).await?;
            shape.snapshot_versions = vec![lv, rv];
            shape.run_tasks = u64::from(p).max(left.leaf_tasks + left.native_tasks);
            shape.run_stages = 1;
            shape.run_bytes = left.uncompressed_bytes + right.uncompressed_bytes;
            shape.scans = vec![left, right];
            Planned::Join {
                left: (luri, lreq),
                right: (ruri, rreq),
                spec,
            }
        }
        QuerySpecV1::OrderBy(q) => {
            let uri = uri(&q.input)?;
            let mut req = request(execution_id, &q.input, defaults, deadline_ms)?;
            if q.sort_tasks == 0 || q.order.is_empty() {
                return Err(PlanFailure::Invalid(
                    "ORDER BY needs keys and at least one sort task".into(),
                ));
            }
            let mut spec = OrderBySpec::new(output_root, sort_keys(&q.order), q.sort_tasks);
            spec.limit = q.limit;
            spec.offset = q.offset;
            let (scan, version) = scan_shape(&uri, store, &mut req, None, false).await?;
            shape.snapshot_versions.push(version);
            let sorts = u64::from(q.sort_tasks);
            let fan_in = u64::from(spec.fan_in.max(2));
            let (mut runs, mut merges, mut passes) = (sorts, 0u64, 0u64);
            while runs > fan_in {
                runs = runs.div_ceil(fan_in);
                merges += runs;
                passes += 1;
            }
            shape.run_tasks = sorts + merges + 1;
            shape.run_stages = 2 + passes;
            shape.run_bytes = scan.uncompressed_bytes * (2 + passes);
            shape.scans.push(scan);
            Planned::OrderBy {
                uri,
                request: req,
                spec,
            }
        }
        QuerySpecV1::RowNumber(q) => {
            let uri = uri(&q.input)?;
            let mut req = request(execution_id, &q.input, defaults, deadline_ms)?;
            let p = partitions(q.partitions)?;
            let by: Vec<&str> = q.partition_by.iter().map(String::as_str).collect();
            let spec =
                RowNumberSpec::new(output_root, p, &by, sort_keys(&q.order), sort_keys(&q.ties));
            let (scan, version) = scan_shape(&uri, store, &mut req, None, false).await?;
            shape.snapshot_versions.push(version);
            shape.run_tasks = u64::from(p);
            shape.run_stages = 1;
            shape.run_bytes = scan.uncompressed_bytes;
            shape.scans.push(scan);
            Planned::RowNumber {
                uri,
                request: req,
                spec,
            }
        }
    };
    Ok((planned, shape))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_file_floor_never_discounts_projected_bytes_or_partially_stages_a_task() {
        let file = FileTaskV1 {
            path: "a.parquet".into(),
            size: 640 << 10,
            modification_time: 0,
            num_records: None,
            partition_values: Default::default(),
            deletion_vector: None,
            transform: None,
            row_groups: vec![],
            non_finite_partitions: vec![],
        };
        let mut files = vec![file; 8];
        for (i, f) in files.iter_mut().enumerate() {
            f.path = format!("{i}.parquet");
        }
        assert_eq!(staged_scan_bytes(&files, 7).unwrap(), 5 << 20);
        assert_eq!(staged_scan_bytes(&files, 6 << 20).unwrap(), 6 << 20);
        files[0].size += 1;
        assert_eq!(staged_scan_bytes(&files, 7).unwrap(), 7);
        files[0].size = (768 << 10) + 1;
        assert_eq!(staged_scan_bytes(&files[..2], 7).unwrap(), 7);
        assert!(matches!(
            add_scan_bytes(u64::MAX, 1),
            Err(PlanFailure::Plan(_))
        ));
    }

    #[test]
    fn adaptive_reducer_requires_known_bounded_state() {
        let schema = serde_json::json!({"type": "struct", "fields": [
            {"name": "k", "type": "long"}, {"name": "id", "type": "integer"}
        ]});
        let mut stats = PlanStats {
            tasks: 1,
            row_groups: 4,
            rows: 65_536,
            projected_uncompressed_bytes: 2 << 20,
            ..PlanStats::default()
        };
        let mut limits = TaskLimitsV2 {
            max_buffered_bytes: 16 << 20,
            max_groups: 65_536,
            max_output_bytes: 32 << 20,
            deadline_ms: 60_000,
            max_distinct_values: 1 << 20,
        };
        let mut agg = PartialAggSpecV2 {
            group_by: vec!["k".into()],
            aggs: vec![
                AggSpecV2 {
                    func: AggFuncV2::CountStar,
                    column: None,
                    alias: "n".into(),
                },
                AggSpecV2 {
                    func: AggFuncV2::Sum,
                    column: Some("id".into()),
                    alias: "s".into(),
                },
            ],
        };
        let bytes = PlanDefaults::default().adaptive_reducer_bytes;
        assert!(fits_one_reducer(&stats, &schema, &agg, &limits, bytes));
        assert!(!fits_one_reducer(&stats, &schema, &agg, &limits, bytes - 1));
        assert!(!fits_one_reducer(&stats, &schema, &agg, &limits, 0));
        let fits = |s: &PlanStats, a: &PartialAggSpecV2, l: &TaskLimitsV2| {
            fits_one_reducer(s, &schema, a, l, bytes)
        };
        limits.max_groups -= 1;
        assert!(!fits(&stats, &agg, &limits));
        limits.max_groups = u64::MAX;
        limits.max_output_bytes = 1;
        assert!(!fits(&stats, &agg, &limits));
        limits.max_output_bytes = 32 << 20;
        // A DV or a selective predicate can't make a large input qualify.
        stats.rows_deleted_by_dv = 65_535;
        for n in [65_537, u64::MAX, 0] {
            stats.rows = n;
            assert!(!fits_one_reducer(&stats, &schema, &agg, &limits, u64::MAX));
        }
        stats.rows_deleted_by_dv = 0;
        stats.rows = 1;
        for s in [
            PlanStats {
                tasks: 0,
                ..stats.clone()
            },
            PlanStats {
                row_groups: 129,
                ..stats.clone()
            },
            PlanStats {
                projected_uncompressed_bytes: 0,
                ..stats.clone()
            },
            PlanStats {
                projected_uncompressed_bytes: (16 << 20) + 1,
                ..stats.clone()
            },
        ] {
            assert!(!fits(&s, &agg, &limits));
        }
        assert!(fits(&stats, &agg, &limits));
        for ty in ["string", "binary", "double", "decimal(10,2)", "array"] {
            for i in [0, 1] {
                let mut bad = schema.clone();
                bad["fields"][i]["type"] = ty.into();
                assert!(!fits_one_reducer(&stats, &bad, &agg, &limits, bytes));
            }
        }
        assert!(!fits_one_reducer(
            &stats,
            &serde_json::Value::Null,
            &agg,
            &limits,
            bytes
        ));
        agg.aggs[1].func = AggFuncV2::CountDistinct;
        assert!(!fits(&stats, &agg, &limits));
        agg.aggs[1].func = AggFuncV2::Count;
        assert!(fits(&stats, &agg, &limits));
        agg.group_by.push("id".into());
        assert!(!fits(&stats, &agg, &limits));
        agg.group_by.clear();
        assert!(!fits(&stats, &agg, &limits));
    }

    #[test]
    fn adaptive_partitions_are_opt_in_and_strict() {
        for (text, expected) in [
            ("4", ReducerPartitionsV1::Fixed(4)),
            (r#"{"auto":4}"#, ReducerPartitionsV1::Auto { auto: 4 }),
        ] {
            assert_eq!(
                serde_json::from_str::<ReducerPartitionsV1>(text).unwrap(),
                expected
            );
            assert_eq!(serde_json::to_string(&expected).unwrap(), text);
        }
        for bad in [
            r#"{"auto":2,"partitions":4}"#,
            r#"{"auto":null}"#,
            r#"{"auto":"2"}"#,
            "null",
            "true",
            "-1",
        ] {
            assert!(
                serde_json::from_str::<ReducerPartitionsV1>(bad).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn the_catalog_is_an_allowlist_of_table_roots() {
        let catalog = Catalog::parse("fact=s3://tables/fact/, dim=s3://tables/dim/").unwrap();
        assert_eq!(catalog.uri("fact"), Some("s3://tables/fact/"));
        assert_eq!(catalog.uri("other"), None);
        for bad in [
            "",
            "fact",
            "fact=s3://tables/fact",
            "a=s3://t/a/,a=s3://t/b/",
            "=s3://t/",
        ] {
            assert!(Catalog::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_input_may_only_lower_the_task_packing() {
        let defaults = PlanDefaults::default();
        let input = |target: Option<u64>| InputV1 {
            table: "fact".into(),
            projection: vec!["id".into()],
            predicate: vec![],
            snapshot_version: None,
            target_task_bytes: target,
        };
        let packing = |target| {
            request("q", &input(target), &defaults, 1_000)
                .unwrap()
                .target_task_bytes
        };
        assert_eq!(packing(None), defaults.target_task_bytes);
        assert_eq!(packing(Some(1 << 20)), 1 << 20);
        assert_eq!(packing(Some(1 << 40)), defaults.target_task_bytes);
        // Zero is refused at the request boundary (never clamped, never a panic).
        let zero = request("q", &input(Some(0)), &defaults, 1_000).unwrap_err();
        assert!(zero.to_string().contains("positive"), "{zero}");
        // A deployment whose default is smaller than an override: capped, no panic.
        let tiny = PlanDefaults {
            target_task_bytes: 1,
            ..PlanDefaults::default()
        };
        assert_eq!(
            request("q", &input(Some(1 << 20)), &tiny, 1_000)
                .unwrap()
                .target_task_bytes,
            1
        );
    }

    #[test]
    fn comparisons_become_kernel_predicates() {
        let c = |column: &str, op, value| ComparisonV1 {
            column: column.into(),
            op,
            value,
        };
        assert_eq!(predicate(&[]).unwrap(), None);
        let one = predicate(&[c("bucket", CmpOpV1::Lt, serde_json::json!(8))]).unwrap();
        assert_eq!(
            one,
            Some(Predicate::lt(
                Expression::column(["bucket"]),
                Expression::Literal(Scalar::Long(8))
            ))
        );
        assert!(predicate(&[
            c("bucket", CmpOpV1::Ge, serde_json::json!(2)),
            c("region", CmpOpV1::Eq, serde_json::json!("north")),
        ])
        .unwrap()
        .is_some());
        for bad in [
            serde_json::json!(1.5),
            serde_json::json!(null),
            serde_json::json!([1]),
        ] {
            assert!(predicate(&[c("x", CmpOpV1::Eq, bad)]).is_err());
        }
    }
}
