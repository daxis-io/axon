//! Planning a distributed inner equijoin over object storage (contract version 3, Milestone 3
//! PR 4: hash exchange and partitioned hash join).
//!
//! [`plan_join`] plans each input exactly as [`ScanCoordinator::plan_scan`] does (one pinned
//! snapshot per table, row-group-granular tasks, the same task ids and placement) and turns the
//! pair into three stages of one execution, all under one output root:
//!
//! - **Stage 1a (`left`) and 1b (`right`)**: one `ScanToObjects` task per scan task of that
//!   input, on the placement the scan planned (Workers or native), each with a `RowExchange`
//!   sink: its filtered rows routed by `axon-key-hash-v1` over its join keys into `P` hash
//!   partitions as `axon-row-exchange-v1` Arrow IPC parts. Both inputs carry the **same
//!   routing** (hash, explicit key coercion, `P`); keys whose types do not coerce to one key type
//!   (integers to `bigint`, strings to `string`) are refused here, with a typed
//!   [`PlanError::JoinKeyMismatch`] or [`PlanError::UnsupportedJoinKey`], before anything is
//!   started.
//! - **Stage 2 (`join`)**: one `RunPartition` `HashJoin` task per partition, native placement
//!   only, reading only its partition of both sealed exchanges and writing the joined rows as
//!   Parquet parts of its own output partition (hash-partitioned by the left key columns'
//!   output names).
//!
//! A join envelope names both exchange seals, so it is built only once both are sealed
//! ([`JoinPlan::join_envelope`]). The plan digest covers all three stages; it never depends on
//! a seal.
use axon_scan_leaf::export::{
    join_output_schema, row_exchange_spec, DEFAULT_PART_TARGET_BYTES_NATIVE,
    DEFAULT_PART_TARGET_BYTES_WORKER,
};
use axon_scan_task::v3::{
    validate_id, ChecksumV3, HashJoinLimitsV3, HashJoinSpecV3, JoinSideV3, JoinTypeV3, ObjectRefV3,
    OperatorSpecV3, OutputKindV3, OutputRootV3, PartitionSchemeV3, PartitioningSpecV3,
    PlannedTaskV3, RowExchangeSpecV3, SealedInputRefV3, SinkLimitsV3, SinkSpecV3, StagePlanV3,
    TaskEnvelopeV3, TaskIdentityV3, TaskKindV3, CONTRACT_VERSION_V3, PARTITIONING_VERSION_V3,
};
use axon_scan_task::{
    KeyHashV2, LeafErrorKindV1, ScanTask, ScanTaskV1, ScanTaskV2, CONTRACT_VERSION_V2,
    MAX_OUTPUT_PARTITIONS,
};
use sha2::{Digest, Sha256};

use crate::broadcast::{BroadcastSpec, JoinRoute};
use crate::export::{EmptyExportTask, EMPTY_TASK_ID};
use crate::skew::SkewSpec;
use crate::{Placement, PlanError, PlanStats, ScanCoordinator, ScanRequest};

/// The default stage of the left input's exchange.
pub const LEFT_STAGE_ID: &str = "left";
/// The default stage of the right input's exchange.
pub const RIGHT_STAGE_ID: &str = "right";
/// The default stage of the partition joins.
pub const JOIN_STAGE_ID: &str = "join";
/// The default largest exchange part a join reads (the exchange's hard part ceiling at the
/// native 32 MiB target).
pub const DEFAULT_JOIN_PART_BYTES: u64 = 64 << 20;
/// The default build partition a join admits (sum of its exchange parts).
pub const DEFAULT_JOIN_BUILD_BYTES: u64 = 192 << 20;
/// The default DataFusion memory pool of one join.
pub const DEFAULT_JOIN_POOL_BYTES: u64 = 512 << 20;
/// The default DataFusion batch size of one join.
pub const DEFAULT_JOIN_BATCH_ROWS: u64 = 8192;
/// The default output rows of one join partition.
pub const DEFAULT_JOIN_OUTPUT_ROWS: u64 = 1 << 32;
/// The default output bytes (Arrow memory) of one join partition.
pub const DEFAULT_JOIN_OUTPUT_BYTES: u64 = 64 << 30;
/// The default accounting bound of a join's output path.
pub const DEFAULT_JOIN_BUFFERED_BYTES: u64 = 256 << 20;
/// The default `max_buffered_bytes` of an exchange task placed on a Worker (at most): the
/// Worker's default per-task share (16 MiB `MAX_BUFFERED_BYTES`, one scan at a time).
pub const DEFAULT_EXCHANGE_LEAF_BUFFERED_BYTES: u64 = 16 << 20;
/// The default `max_buffered_bytes` of an exchange task placed natively (at least).
pub const DEFAULT_EXCHANGE_NATIVE_BUFFERED_BYTES: u64 = 128 << 20;

/// How a distributed join is planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinSpec {
    /// The output root of all three stages (a `location` root URL inside every executor's
    /// authorized output root).
    pub output_root: String,
    /// Hash partitions, one join task each (1 through 4096).
    pub partitions: u32,
    /// The left input's key columns, pairwise equal to `right_keys` (1..=32).
    pub left_keys: Vec<String>,
    pub right_keys: Vec<String>,
    /// One unique name per output column (the left projection, then the right one); `None`
    /// keeps the projected names, which must then be unique across both sides.
    pub output_names: Option<Vec<String>>,
    /// `None`: the side with fewer planned rows (after deletion vectors) builds.
    pub build_side: Option<JoinSideV3>,
    pub left_stage_id: String,
    pub right_stage_id: String,
    pub join_stage_id: String,
    /// Per-task caps of both exchange stages.
    pub exchange_limits: SinkLimitsV3,
    /// Per-join caps of the join stage's output.
    pub output_limits: SinkLimitsV3,
    /// Per-join caps; `None` takes the defaults (`DEFAULT_JOIN_*`).
    pub join: Option<HashJoinLimitsV3>,
    /// `None`: 4 MiB for Worker tasks, 32 MiB for native tasks and joins.
    pub part_target_bytes: Option<u64>,
    /// An exchange task's `max_buffered_bytes` is fixed in the plan by its placement: at most
    /// `leaf_max_buffered_bytes` on a Worker, at least `native_max_buffered_bytes` natively
    /// (starting from the request's). Executors never shrink an exchange task (its parts depend
    /// only on the task, so a retry rewrites identical bytes anywhere); one whose share is
    /// smaller refuses it with `LimitExceeded`.
    pub leaf_max_buffered_bytes: u64,
    pub native_max_buffered_bytes: u64,
    /// Which route runs the join: [`JoinRoute::Auto`] (the default) lets the planner choose
    /// ([`crate::plan_equijoin`]); `Hash` and `Broadcast` force one (tests).
    pub route: JoinRoute,
    /// The broadcast route's stage id and caps.
    pub broadcast: BroadcastSpec,
    /// The hash route's skew controls.
    pub skew: SkewSpec,
}

impl JoinSpec {
    pub fn new(
        output_root: impl Into<String>,
        partitions: u32,
        left_keys: &[&str],
        right_keys: &[&str],
    ) -> Self {
        Self {
            output_root: output_root.into(),
            partitions,
            left_keys: left_keys.iter().map(|k| k.to_string()).collect(),
            right_keys: right_keys.iter().map(|k| k.to_string()).collect(),
            output_names: None,
            build_side: None,
            left_stage_id: LEFT_STAGE_ID.into(),
            right_stage_id: RIGHT_STAGE_ID.into(),
            join_stage_id: JOIN_STAGE_ID.into(),
            exchange_limits: SinkLimitsV3 {
                max_parts: 10_000,
                max_open_partitions: 64,
                max_bytes: 16 << 30,
            },
            output_limits: SinkLimitsV3 {
                max_parts: 10_000,
                max_open_partitions: 1,
                max_bytes: 16 << 30,
            },
            join: None,
            part_target_bytes: None,
            leaf_max_buffered_bytes: DEFAULT_EXCHANGE_LEAF_BUFFERED_BYTES,
            native_max_buffered_bytes: DEFAULT_EXCHANGE_NATIVE_BUFFERED_BYTES,
            route: JoinRoute::Auto,
            broadcast: BroadcastSpec::default(),
            skew: SkewSpec::default(),
        }
    }

    /// The default per-join caps.
    pub fn default_join_limits() -> HashJoinLimitsV3 {
        HashJoinLimitsV3 {
            max_part_bytes: DEFAULT_JOIN_PART_BYTES,
            max_build_bytes: DEFAULT_JOIN_BUILD_BYTES,
            max_pool_bytes: DEFAULT_JOIN_POOL_BYTES,
            batch_rows: DEFAULT_JOIN_BATCH_ROWS,
            max_output_rows: DEFAULT_JOIN_OUTPUT_ROWS,
            max_output_bytes: DEFAULT_JOIN_OUTPUT_BYTES,
            max_buffered_bytes: DEFAULT_JOIN_BUFFERED_BYTES,
        }
    }
}

/// One exchange task: its scan (attempt 0 until a fence is granted), placement and sink.
#[derive(Debug, Clone, PartialEq)]
pub struct ExchangeTask {
    pub scan: ScanTaskV2,
    pub placement: Placement,
    pub sink: SinkSpecV3,
}

impl ExchangeTask {
    pub fn task_id(&self) -> &str {
        &self.scan.task_id
    }
}

/// One input's exchange stage.
#[derive(Debug, Clone, PartialEq)]
pub struct ExchangeStage {
    pub stage_id: String,
    pub snapshot_version: u64,
    pub table_root: String,
    pub spec: RowExchangeSpecV3,
    /// The exchange's schema fingerprint ([`RowExchangeSpecV3::fingerprint`]).
    pub fingerprint: String,
    pub tasks: Vec<ExchangeTask>,
    /// The stage's single known-empty task when the snapshot selects no files.
    pub empty: Option<EmptyExportTask>,
    pub stats: PlanStats,
}

impl ExchangeStage {
    /// Planned rows after deletion vectors (the build-side heuristic).
    pub fn planned_rows(&self) -> u64 {
        self.stats
            .rows
            .saturating_sub(self.stats.rows_deleted_by_dv)
    }
}

/// One join task: always native placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinTask {
    pub task_id: String,
    pub partition: u32,
    pub sink: SinkSpecV3,
}

/// A planned distributed join.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinPlan {
    pub execution_id: String,
    /// SHA-256 of all three stages (every scan at attempt 0, every sink, both exchange specs,
    /// the join spec and the join caps).
    pub plan_digest: String,
    pub output_root: String,
    pub num_partitions: u32,
    pub spec: HashJoinSpecV3,
    pub join_limits: HashJoinLimitsV3,
    pub left: ExchangeStage,
    pub right: ExchangeStage,
    pub join_stage_id: String,
    /// The join stage's schema fingerprint (the joined rows').
    pub output_fingerprint: String,
    /// The join stage's partitioning (by the left key columns' output names).
    pub output_partitioning: PartitioningSpecV3,
    pub exchange_limits: SinkLimitsV3,
    pub output_limits: SinkLimitsV3,
    /// One join per partition (the unsplit layout; the skew controls may split some).
    pub joins: Vec<JoinTask>,
    /// The skew controls the run applies once both exchanges are sealed.
    pub skew: SkewSpec,
}

fn identity(
    plan: &JoinPlan,
    stage: &str,
    task: &str,
    fence: u64,
    invocation: &str,
) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: plan.execution_id.clone(),
        plan_digest: plan.plan_digest.clone(),
        stage_id: stage.into(),
        task_id: task.into(),
        fence,
        invocation_id: invocation.into(),
    }
}

impl JoinPlan {
    pub fn stage(&self, side: JoinSideV3) -> &ExchangeStage {
        match side {
            JoinSideV3::Left => &self.left,
            JoinSideV3::Right => &self.right,
        }
    }

    /// The immutable plan of `side`'s exchange stage.
    pub fn exchange_stage_plan(&self, side: JoinSideV3) -> StagePlanV3 {
        let stage = self.stage(side);
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: stage.stage_id.clone(),
            output_root: self.output_root.clone(),
            output: OutputKindV3::RowExchange,
            schema_fingerprint: stage.fingerprint.clone(),
            partitioning: stage.spec.partitioning(),
            limits: self.exchange_limits.clone(),
            tasks: stage
                .tasks
                .iter()
                .map(|t| t.scan.task_id.clone())
                .chain(stage.empty.iter().map(|e| e.task_id.clone()))
                .map(|task_id| PlannedTaskV3 {
                    task_id,
                    output_partition: None,
                })
                .collect(),
        }
    }

    /// The join stage's immutable plan: one task per partition, each assigned its partition.
    pub fn join_stage_plan(&self) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: self.join_stage_id.clone(),
            output_root: self.output_root.clone(),
            output: OutputKindV3::ParquetExport,
            schema_fingerprint: self.output_fingerprint.clone(),
            partitioning: self.output_partitioning.clone(),
            limits: self.output_limits.clone(),
            tasks: self
                .joins
                .iter()
                .map(|j| PlannedTaskV3 {
                    task_id: j.task_id.clone(),
                    output_partition: Some(j.partition),
                })
                .collect(),
        }
    }

    /// The envelope of `side`'s exchange task `index` for one invocation of a granted `fence`.
    pub fn exchange_envelope(
        &self,
        side: JoinSideV3,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let stage = self.stage(side);
        let task = stage.tasks.get(index).ok_or_else(|| {
            PlanError::InvalidRequest(format!("no {} exchange task {index}", stage.stage_id))
        })?;
        let mut scan = task.scan.clone();
        scan.attempt = u32::try_from(fence)
            .map_err(|_| PlanError::InvalidRequest(format!("fence {fence} exceeds u32")))?;
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: identity(self, &stage.stage_id, &scan.task_id, fence, invocation_id),
            deadline_at_ms,
            task: TaskKindV3::ScanToObjects {
                scan: Box::new(scan),
                sink: task.sink.clone(),
            },
        };
        envelope.validate().map_err(|e| {
            PlanError::InvalidRequest(format!("{} exchange task {index}: {e}", stage.stage_id))
        })?;
        Ok(envelope)
    }

    /// The envelope of join `index` for one invocation of a granted `fence`, reading both
    /// exchanges through their seals.
    pub fn join_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
        left_seal: &ObjectRefV3,
        right_seal: &ObjectRefV3,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let join = self
            .joins
            .get(index)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no join {index}")))?;
        let input = |side: JoinSideV3, seal: &ObjectRefV3| {
            let stage = self.stage(side);
            SealedInputRefV3 {
                port: HashJoinSpecV3::port(side),
                input_root: self.output_root.clone(),
                stage_id: stage.stage_id.clone(),
                partition: join.partition,
                schema_fingerprint: stage.fingerprint.clone(),
                seal: seal.clone(),
            }
        };
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: identity(
                self,
                &self.join_stage_id,
                &join.task_id,
                fence,
                invocation_id,
            ),
            deadline_at_ms,
            task: TaskKindV3::RunPartition {
                operator: OperatorSpecV3::HashJoin {
                    spec: Box::new(self.spec.clone()),
                    partition: join.partition,
                    limits: self.join_limits.clone(),
                },
                inputs: vec![
                    input(JoinSideV3::Left, left_seal),
                    input(JoinSideV3::Right, right_seal),
                ],
                output_partition: Some(join.partition),
                sink: join.sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("join {index}: {e}")))?;
        Ok(envelope)
    }
}

/// The version 2 scan of a planned version 1 row task (rows only, no partitioning).
fn as_v2(task: ScanTaskV1, limits: &axon_scan_task::TaskLimitsV2) -> ScanTaskV2 {
    ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: task.query_id,
        task_id: task.task_id,
        attempt: 0,
        table: task.table,
        physical_schema: task.physical_schema,
        logical_schema: task.logical_schema,
        physical_predicate: task.physical_predicate,
        files: task.files,
        projection: task.projection,
        residual_filter: task.residual_filter,
        aggregate: None,
        output_partitioning: None,
        limits: limits.clone(),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn digest_part(out: &mut Vec<u8>, what: &str, bytes: &[u8]) {
    out.extend_from_slice(what.as_bytes());
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn json(what: &str, value: &impl serde::Serialize) -> Result<Vec<u8>, PlanError> {
    serde_json::to_vec(value).map_err(|source| PlanError::Serialize {
        what: what.into(),
        source,
    })
}

/// What a consumer of an exchange (a join side, a sort, a window) holds of one input at most, in
/// part ceilings: the part being verified ([`PART_VERIFY_FACTOR`] times its size) and three more
/// alive (the batches queued for DataFusion and the one being sent).
pub(crate) const EXCHANGE_PART_HOLD: u64 = 3 + 3;
/// A consumer reads an exchange part at this many times its size while it verifies it (its
/// bytes, a canonical batch copy and the re-encoding): `axon_join_task::PART_VERIFY_FACTOR` and
/// `axon_sort_task::PART_VERIFY_FACTOR`.
const PART_VERIFY_FACTOR: u64 = 3;

/// The largest exchange part target a consumer with `max_buffered_bytes` (outside its pool)
/// reading `inputs` exchanges at once can hold: each input's [`EXCHANGE_PART_HOLD`] part
/// ceilings (twice the target) within half the buffer (the other half is the consumer's output
/// path's). Exchange sinks are planned at most this, so the consumer never refuses a part its
/// planner produced.
pub(crate) fn consumer_part_target(max_buffered_bytes: u64, inputs: u64) -> u64 {
    const { assert!(EXCHANGE_PART_HOLD > PART_VERIFY_FACTOR) };
    (max_buffered_bytes / 2 / (inputs.max(1) * EXCHANGE_PART_HOLD) / 2).max(1)
}

/// One input planned as a scan (each side is planned once, whichever route runs it).
#[derive(Debug, Clone)]
pub(crate) struct ScannedSide {
    pub(crate) side: &'static str,
    pub(crate) keys: Vec<String>,
    pub(crate) limits: axon_scan_task::TaskLimitsV2,
    pub(crate) plan: crate::ScanPlan,
    /// The plan's template as a version 2 row scan with no files: an exchange spec derives
    /// from it, so it exists (and is fingerprinted) even when the snapshot selects no files.
    pub(crate) template: ScanTaskV2,
}

impl ScannedSide {
    /// Planned rows after deletion vectors.
    pub(crate) fn planned_rows(&self) -> u64 {
        self.plan
            .stats
            .rows
            .saturating_sub(self.plan.stats.rows_deleted_by_dv)
    }

    /// The projected columns' uncompressed Parquet bytes of every planned task: the planner's
    /// estimate of the side's decoded size.
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.plan
            .tasks
            .iter()
            .map(|t| t.projected_uncompressed_bytes)
            .fold(0u64, u64::saturating_add)
    }

    /// The side's row exchange spec routed into `partitions` partitions (typed key errors).
    pub(crate) fn exchange_spec(&self, partitions: u32) -> Result<RowExchangeSpecV3, PlanError> {
        let side = self.side;
        let keys = &self.keys;
        row_exchange_spec(&self.template, keys, partitions).map_err(|e| {
            if e.kind == LeafErrorKindV1::UnsupportedFeature && e.message.starts_with("join key") {
                PlanError::UnsupportedJoinKey {
                    side: side.into(),
                    column: keys
                        .iter()
                        .find(|k| e.message.starts_with(&format!("join key {k} ")))
                        .cloned()
                        .unwrap_or_default(),
                    reason: e.message.clone(),
                }
            } else {
                PlanError::InvalidRequest(format!("{side} row exchange: {e}"))
            }
        })
    }

    /// The side's scan tasks as version 2 row scans (attempt 0), with their placements.
    pub(crate) fn scans(&self) -> Result<Vec<(ScanTaskV2, Placement)>, PlanError> {
        self.plan
            .tasks
            .iter()
            .map(|planned| match &planned.task {
                ScanTask::V1(task) => Ok((as_v2(task.clone(), &self.limits), planned.placement)),
                ScanTask::V2(_) => Err(PlanError::Internal(
                    "a row plan produced a version 2 task".into(),
                )),
            })
            .collect()
    }
}

/// Plans one input as a scan of rows: no aggregate, no output partitions, its join keys
/// projected, its table sharing no objects with the output root. No key named (an `ORDER BY`'s
/// one-partition exchange) routes on the first projected column the exchange can route (an
/// integer or string column), found from the schema alone.
pub(crate) async fn scan_side(
    coordinator: &ScanCoordinator,
    request: ScanRequest,
    side: &'static str,
    keys: &[String],
    output: &OutputRootV3,
) -> Result<ScannedSide, PlanError> {
    let invalid = |m: String| PlanError::InvalidRequest(m);
    if request.aggregate.is_some() || request.output_partitions.is_some() {
        return Err(invalid(format!(
            "the {side} input of a join reads rows: no aggregate and no output partitions"
        )));
    }
    let limits = request.limits.clone();
    let query_id = request.query_id.clone();
    let projection = request.projection.clone();
    let plan = coordinator.plan_scan(request).await?;
    let table = axon_scan_task::location::TableRoot::parse(&plan.table_root)
        .map_err(|e| invalid(format!("{side} table root: {e}")))?;
    if output.table_root().physically_overlaps(&table) {
        return Err(invalid(format!(
            "output root {} shares objects with the {side} table root {}",
            output.url(),
            table.url()
        )));
    }
    let template = ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id,
        task_id: EMPTY_TASK_ID.into(),
        attempt: 0,
        table: plan.template.table.clone(),
        physical_schema: plan.template.physical_schema.clone(),
        logical_schema: plan.template.logical_schema.clone(),
        physical_predicate: None,
        files: Vec::new(),
        projection: projection.clone(),
        residual_filter: plan.template.residual_filter.clone(),
        aggregate: None,
        output_partitioning: None,
        limits: limits.clone(),
    };
    let first_routable: Vec<String>;
    let keys = if keys.is_empty() {
        first_routable = projection
            .iter()
            .find(|c| row_exchange_spec(&template, std::slice::from_ref(c), 1).is_ok())
            .cloned()
            .into_iter()
            .collect();
        if first_routable.is_empty() {
            return Err(PlanError::UnsupportedJoinKey {
                side: side.into(),
                column: "*".into(),
                reason: "no projected integer or string column to route the exchange on".into(),
            });
        }
        first_routable.as_slice()
    } else {
        keys
    };
    for key in keys {
        if !projection.contains(key) {
            return Err(PlanError::UnsupportedJoinKey {
                side: side.into(),
                column: key.clone(),
                reason: "a join key must be projected".into(),
            });
        }
    }
    let scanned = ScannedSide {
        side,
        keys: keys.to_vec(),
        limits,
        plan,
        template,
    };
    // Key types are checked (typed) whatever route runs the join.
    scanned.exchange_spec(1)?;
    Ok(scanned)
}

/// One scanned input as an exchange stage routed into `partitions` partitions: a row exchange
/// (`OutputKindV3::RowExchange`, the hash route) or a broadcast build
/// (`OutputKindV3::BroadcastExchange`, single routing). Its sinks' part target is at most
/// `max_part_target` (see [`consumer_part_target`]), so its consumer can hold its parts.
pub(crate) fn exchange_stage(
    scanned: &ScannedSide,
    stage_id: &str,
    partitions: u32,
    output_kind: OutputKindV3,
    spec: &JoinSpec,
    max_part_target: u64,
) -> Result<ExchangeStage, PlanError> {
    let exchange = scanned.exchange_spec(partitions)?;
    let fingerprint = exchange.fingerprint();
    // The consumer must be able to hold the parts: verify one while others of its input are
    // alive, within its planned buffer.
    let target = |placement: Placement| {
        spec.part_target_bytes
            .unwrap_or(match placement {
                Placement::Leaf => DEFAULT_PART_TARGET_BYTES_WORKER,
                Placement::Native => DEFAULT_PART_TARGET_BYTES_NATIVE,
            })
            .min(max_part_target)
    };
    let sink = |placement: Placement| SinkSpecV3 {
        output: output_kind,
        output_root: spec.output_root.clone(),
        partitioning: exchange.partitioning(),
        schema_fingerprint: fingerprint.clone(),
        part_target_bytes: target(placement).min(spec.exchange_limits.max_bytes),
        limits: spec.exchange_limits.clone(),
    };
    let mut tasks = Vec::with_capacity(scanned.plan.tasks.len());
    for (mut scan, placement) in scanned.scans()? {
        // The task's buffer is fixed here, by placement: executors refuse rather than shrink it.
        scan.limits.max_buffered_bytes = match placement {
            Placement::Leaf => scan
                .limits
                .max_buffered_bytes
                .min(spec.leaf_max_buffered_bytes),
            Placement::Native => scan
                .limits
                .max_buffered_bytes
                .max(spec.native_max_buffered_bytes),
        };
        tasks.push(ExchangeTask {
            sink: sink(placement),
            placement,
            scan,
        });
    }
    let empty = tasks.is_empty().then(|| EmptyExportTask {
        task_id: EMPTY_TASK_ID.into(),
        sink: sink(Placement::Leaf),
    });
    Ok(ExchangeStage {
        stage_id: stage_id.into(),
        snapshot_version: scanned.plan.snapshot_version,
        table_root: scanned.plan.table_root.clone(),
        spec: exchange,
        fingerprint,
        tasks,
        empty,
        stats: scanned.plan.stats.clone(),
    })
}

/// Checks a join request's identifiers, partition count and key pairs, and parses its output
/// root (the checks every route shares).
pub(crate) fn check_request(
    left: &ScanRequest,
    right: &ScanRequest,
    spec: &JoinSpec,
    stage_ids: &[&str],
) -> Result<OutputRootV3, PlanError> {
    let invalid = |m: String| PlanError::InvalidRequest(m);
    if right.query_id != left.query_id {
        return Err(invalid(
            "both inputs of a join need the same query_id (the execution id)".into(),
        ));
    }
    validate_id("query_id", &left.query_id).map_err(|e| invalid(e.to_string()))?;
    for (i, id) in stage_ids.iter().enumerate() {
        validate_id("stage_id", id).map_err(|e| invalid(e.to_string()))?;
        if stage_ids[..i].contains(id) {
            return Err(invalid("the join's stages need distinct ids".into()));
        }
    }
    if !(1..=MAX_OUTPUT_PARTITIONS).contains(&spec.partitions) {
        return Err(invalid(format!(
            "partitions {} is outside 1..=4096",
            spec.partitions
        )));
    }
    if spec.left_keys.is_empty() || spec.left_keys.len() != spec.right_keys.len() {
        return Err(invalid(
            "a join needs one or more key pairs (left_keys and right_keys of equal length)".into(),
        ));
    }
    OutputRootV3::parse(&spec.output_root).map_err(|e| invalid(format!("output root: {e}")))
}

/// Explicit key coercion: both sides route on the same key types, or the plan is refused.
pub(crate) fn check_key_types(
    left: &RowExchangeSpecV3,
    right: &RowExchangeSpecV3,
    spec: &JoinSpec,
) -> Result<(), PlanError> {
    for (i, (l, r)) in left
        .routing
        .key_types
        .iter()
        .zip(&right.routing.key_types)
        .enumerate()
    {
        if l != r {
            let field_type = |exchange: &RowExchangeSpecV3, column: &str| {
                exchange
                    .field(column)
                    .map(|f| format!("{:?}", f.data_type))
                    .unwrap_or_default()
            };
            return Err(PlanError::JoinKeyMismatch {
                left_column: spec.left_keys[i].clone(),
                left_type: format!("{} as {l:?}", field_type(left, &spec.left_keys[i])),
                right_column: spec.right_keys[i].clone(),
                right_type: format!("{} as {r:?}", field_type(right, &spec.right_keys[i])),
            });
        }
    }
    Ok(())
}

/// The join's output names: the request's, or the projected names of both sides.
pub(crate) fn output_names(
    left: &RowExchangeSpecV3,
    right: &RowExchangeSpecV3,
    spec: &JoinSpec,
) -> Vec<String> {
    match &spec.output_names {
        Some(names) => names.clone(),
        None => left
            .fields
            .iter()
            .chain(&right.fields)
            .map(|f| f.name.clone())
            .collect(),
    }
}

/// Plans an inner equijoin of `left`'s and `right`'s rows as three stages over object storage
/// (see the module docs): the hash route, whatever the sizes. Each input is planned by its own
/// coordinator (its own table and pinned snapshot); both requests must name the same
/// `query_id`, the execution id.
pub async fn plan_join(
    left: (&ScanCoordinator, ScanRequest),
    right: (&ScanCoordinator, ScanRequest),
    spec: JoinSpec,
) -> Result<JoinPlan, PlanError> {
    let output = check_request(
        &left.1,
        &right.1,
        &spec,
        &[
            &spec.left_stage_id,
            &spec.right_stage_id,
            &spec.join_stage_id,
        ],
    )?;
    let left_side = scan_side(left.0, left.1, "left", &spec.left_keys, &output).await?;
    let right_side = scan_side(right.0, right.1, "right", &spec.right_keys, &output).await?;
    hash_plan(&left_side, &right_side, spec, &output)
}

/// The hash route of two scanned inputs: both exchanged into `spec.partitions` hash partitions,
/// one join per partition (split into probe sub-tasks by the skew controls at run time).
pub(crate) fn hash_plan(
    left_side: &ScannedSide,
    right_side: &ScannedSide,
    spec: JoinSpec,
    output: &OutputRootV3,
) -> Result<JoinPlan, PlanError> {
    let invalid = |m: String| PlanError::InvalidRequest(m);
    let execution_id = left_side.template.query_id.clone();
    let join_limits = spec
        .join
        .clone()
        .unwrap_or_else(JoinSpec::default_join_limits);
    join_limits
        .validate()
        .map_err(|e| invalid(format!("join limits: {e}")))?;
    // Every join (a probe split's too) reads both sides at once: their parts fit the join's
    // buffer together.
    let max_part_target = consumer_part_target(join_limits.max_buffered_bytes, 2);
    let left_stage = exchange_stage(
        left_side,
        &spec.left_stage_id,
        spec.partitions,
        OutputKindV3::RowExchange,
        &spec,
        max_part_target,
    )?;
    let right_stage = exchange_stage(
        right_side,
        &spec.right_stage_id,
        spec.partitions,
        OutputKindV3::RowExchange,
        &spec,
        max_part_target,
    )?;
    check_key_types(&left_stage.spec, &right_stage.spec, &spec)?;
    let output_names = output_names(&left_stage.spec, &right_stage.spec, &spec);
    let build_side =
        spec.build_side
            .unwrap_or(if left_stage.planned_rows() <= right_stage.planned_rows() {
                JoinSideV3::Left
            } else {
                JoinSideV3::Right
            });
    let join_spec = HashJoinSpecV3 {
        join_type: JoinTypeV3::Inner,
        left: left_stage.spec.clone(),
        right: right_stage.spec.clone(),
        build_side,
        output_names,
    };
    join_spec
        .validate()
        .map_err(|e| invalid(format!("join spec: {e}")))?;
    let (output_schema, output_fingerprint) =
        join_output_schema(&join_spec).map_err(|e| invalid(format!("join output: {e}")))?;
    let output_partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: join_spec.output_key_columns(),
            num_partitions: spec.partitions,
        },
    };
    axon_scan_leaf::export::check_partitioning(&output_schema, &output_partitioning)
        .map_err(|e| invalid(format!("join output partitioning: {e}")))?;
    let target = spec
        .part_target_bytes
        .unwrap_or(DEFAULT_PART_TARGET_BYTES_NATIVE)
        .min(spec.output_limits.max_bytes);
    let joins: Vec<JoinTask> = (0..spec.partitions)
        .map(|partition| JoinTask {
            task_id: format!("join-{partition:05}"),
            partition,
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: spec.output_root.clone(),
                partitioning: output_partitioning.clone(),
                schema_fingerprint: output_fingerprint.clone(),
                part_target_bytes: target,
                limits: spec.output_limits.clone(),
            },
        })
        .collect();
    let mut digest = Vec::new();
    for stage in [&left_stage, &right_stage] {
        digest_part(&mut digest, "table", stage.table_root.as_bytes());
        digest_part(
            &mut digest,
            "snapshot",
            &stage.snapshot_version.to_le_bytes(),
        );
        digest_part(&mut digest, "stage", stage.stage_id.as_bytes());
        for task in &stage.tasks {
            digest_part(
                &mut digest,
                "task",
                &json("exchange task", &(&task.scan, &task.sink))?,
            );
        }
        if let Some(empty) = &stage.empty {
            digest_part(
                &mut digest,
                "empty",
                &json("empty task", &(&empty.task_id, &empty.sink))?,
            );
        }
    }
    digest_part(&mut digest, "join", spec.join_stage_id.as_bytes());
    digest_part(&mut digest, "spec", &json("join spec", &join_spec)?);
    digest_part(&mut digest, "limits", &json("join limits", &join_limits)?);
    spec.skew.validate()?;
    digest_part(&mut digest, "skew", &json("skew controls", &spec.skew)?);
    for join in &joins {
        digest_part(
            &mut digest,
            "partition",
            &json("join task", &(&join.task_id, join.partition, &join.sink))?,
        );
    }
    let plan = JoinPlan {
        execution_id,
        plan_digest: sha256_hex(&digest),
        output_root: spec.output_root,
        num_partitions: spec.partitions,
        spec: join_spec,
        join_limits,
        left: left_stage,
        right: right_stage,
        join_stage_id: spec.join_stage_id,
        output_fingerprint,
        output_partitioning,
        exchange_limits: spec.exchange_limits,
        output_limits: spec.output_limits,
        joins,
        skew: spec.skew,
    };
    // Every envelope must validate before anything is registered or dispatched.
    for side in [JoinSideV3::Left, JoinSideV3::Right] {
        for index in 0..plan.stage(side).tasks.len() {
            plan.exchange_envelope(side, index, 1, "plan-check", 1)?;
        }
    }
    let seal = |stage: &str| -> Result<ObjectRefV3, PlanError> {
        Ok(ObjectRefV3 {
            key: output
                .stage_seal(&plan.execution_id, stage)
                .map_err(|e| invalid(e.to_string()))?
                .object_key,
            bytes: 1,
            checksum: ChecksumV3::sha256("0".repeat(64)),
        })
    };
    let (left_seal, right_seal) = (seal(&plan.left.stage_id)?, seal(&plan.right.stage_id)?);
    for index in 0..plan.joins.len() {
        plan.join_envelope(index, 1, "plan-check", 1, &left_seal, &right_seal)?;
    }
    for stage in [
        plan.exchange_stage_plan(JoinSideV3::Left),
        plan.exchange_stage_plan(JoinSideV3::Right),
        plan.join_stage_plan(),
    ] {
        stage
            .validate()
            .map_err(|e| invalid(format!("stage plan {}: {e}", stage.stage_id)))?;
    }
    Ok(plan)
}
