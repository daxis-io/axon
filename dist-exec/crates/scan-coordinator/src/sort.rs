//! Planning distributed `ORDER BY`, top-k and `ROW_NUMBER()` over object storage (contract
//! version 3, Milestone 3 PR 6).
//!
//! **`ORDER BY` and top-k** ([`plan_order_by`]): stage 1 (`scan`) is one `ScanToObjects` task per
//! scan task, on the placement the scan planned (Workers or native), writing its filtered rows,
//! unsorted, as `axon-row-exchange-v1` parts of one partition (routed by one projected integer or
//! string column; with one partition the route is trivial). Stage 2 (`sort`) is `P` native
//! `SortRun` tasks, each sorting a **disjoint** contiguous group of the stage 1 tasks into one
//! sorted run (`fetch = offset + k` for top-k). Then merge passes of fan-in `F`: while more than
//! `F` runs remain, a stage `merge-<n>` of `ceil(R / F)` `MergeRuns` tasks merges consecutive
//! groups of at most `F` runs into one run each; the last stage (`result`) is one `MergeRuns`
//! task that merges the remaining runs, skips `offset` rows, keeps `k`, and writes the ordered
//! Parquet result (part sequence = global order) under the ordered fingerprint
//! ([`axon_scan_task::v3::ordered_parquet_fingerprint`]) that declares the order in the
//! manifest.
//!
//! **`ROW_NUMBER()`** ([`plan_row_number`]): stage 1 hash-exchanges rows by the `PARTITION BY`
//! keys into `P` partitions (the join's routing and key coercion: integer and string keys only);
//! stage 2 (`window`) is one native `RowNumber` task per partition. A request without declared
//! tie-breaker columns is refused ([`PlanError::MissingTieBreaker`]): ROW_NUMBER over an order
//! with ties numbers tied rows in an arbitrary order, so its result would not be deterministic.
//!
//! An envelope that reads a stage names its seal, so it is built only once that stage is sealed.
//! The plan digest covers every stage; it never depends on a seal.
use axon_scan_leaf::export::{DEFAULT_PART_TARGET_BYTES_NATIVE, ordered_output, row_number_output};
use axon_scan_task::MAX_OUTPUT_PARTITIONS;
use axon_scan_task::v3::sort::MAX_SORT_INPUT_TASKS_V3;
use axon_scan_task::v3::{
    CONTRACT_VERSION_V3, ChecksumV3, JoinKeyTypeV3, MAX_MERGE_FAN_IN_V3, MAX_SORT_FETCH_ROWS_V3,
    MergeRunsSpecV3, ObjectRefV3, OperatorSpecV3, OutputKindV3, OutputRootV3, PartitioningSpecV3,
    PlannedTaskV3, RowExchangeSpecV3, RowNumberSpecV3, SealedInputRefV3, SinkLimitsV3, SinkSpecV3,
    SortKeyV3, SortLimitsV3, SortRunSpecV3, SortedRunSpecV3, StagePlanV3, TaskEnvelopeV3,
    TaskIdentityV3, TaskKindV3, validate_id,
};
use sha2::{Digest, Sha256};

use crate::export::EmptyExportTask;
use crate::join::{ExchangeStage, JoinSpec, consumer_part_target, exchange_stage, scan_side};
use crate::{PlanError, ScanCoordinator, ScanRequest};

/// The default stage of the row exchange.
pub const SORT_SCAN_STAGE_ID: &str = "scan";
/// The default stage of the sort tasks.
pub const SORT_STAGE_ID: &str = "sort";
/// The default prefix of intermediate merge stages (`merge-1`, `merge-2`, ...).
pub const MERGE_STAGE_PREFIX: &str = "merge";
/// The default stage of the final merge (the ordered result).
pub const RESULT_STAGE_ID: &str = "result";
/// The default stage of the windows.
pub const WINDOW_STAGE_ID: &str = "window";
/// The default largest input part a sort, merge or window reads.
pub const DEFAULT_SORT_PART_BYTES: u64 = 64 << 20;
/// The default DataFusion memory pool of one sort, merge or window: what a native executor with
/// a 128 MiB per-task share gives its pool (three quarters of the share).
pub const DEFAULT_SORT_POOL_BYTES: u64 = 96 << 20;
/// The default scratch quota of one sort or window.
pub const DEFAULT_SORT_SCRATCH_BYTES: u64 = 16 << 30;
/// The default DataFusion batch size.
pub const DEFAULT_SORT_BATCH_ROWS: u64 = 8192;
/// The default accounting bound outside the pool: what a native executor with a 128 MiB per-task
/// share leaves outside its pool (a quarter). Executors only lower it, and runs are sized from
/// it (a merge refuses a run part over its per-cursor share), so plan with the executors'.
pub const DEFAULT_SORT_BUFFERED_BYTES: u64 = 32 << 20;
/// The default merge fan-in.
pub const DEFAULT_MERGE_FAN_IN: u32 = 16;
/// The default cap of `offset + k` (top-k memory is proportional to it).
pub const DEFAULT_MAX_TOP_K_ROWS: u64 = 1 << 20;
/// What a merge cursor can hold at once, in part ceilings: the part being verified (three times
/// its size), the parts behind DataFusion's current batch and the channel slot, those two batch
/// copies, and the order check's retained key of the last row
/// (`axon_sort_task::MERGE_CURSOR_HOLD`).
const MERGE_PART_FACTOR: u64 = 3 + 2 + 2 + 1;

/// The default per-task caps of sorts, merges and windows.
pub fn default_sort_limits() -> SortLimitsV3 {
    SortLimitsV3 {
        max_part_bytes: DEFAULT_SORT_PART_BYTES,
        max_pool_bytes: DEFAULT_SORT_POOL_BYTES,
        max_scratch_bytes: DEFAULT_SORT_SCRATCH_BYTES,
        batch_rows: DEFAULT_SORT_BATCH_ROWS,
        max_buffered_bytes: DEFAULT_SORT_BUFFERED_BYTES,
    }
}

fn default_sink_limits(max_open_partitions: u32) -> SinkLimitsV3 {
    SinkLimitsV3 {
        max_parts: 10_000,
        max_open_partitions,
        max_bytes: 16 << 30,
    }
}

/// How a distributed `ORDER BY` (optionally top-k) is planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderBySpec {
    /// The output root of every stage.
    pub output_root: String,
    /// The order: `ORDER BY` keys, then any tie keys (a total order makes the result sequence
    /// deterministic; ties otherwise keep an arbitrary order among equal keys).
    pub order: Vec<SortKeyV3>,
    /// Sort tasks (runs): at most the number of stage 1 tasks, at least enough that none lists
    /// more than 4,096 of them.
    pub sort_tasks: u32,
    /// Runs one merge reads (2..=64).
    pub fan_in: u32,
    /// Rows skipped by the final merge.
    pub offset: u64,
    /// `LIMIT k`: rows kept after the offset (`None`: all). `k = 0` is refused.
    pub limit: Option<u64>,
    /// The cap of `offset + k` at admission ([`PlanError::InvalidTopK`] beyond it).
    pub max_top_k_rows: u64,
    /// The stage 1 exchange's routing column (an integer or string column of the projection);
    /// `None` takes the first projected integer or string column, whatever its position.
    pub routing_column: Option<String>,
    pub scan_stage_id: String,
    pub sort_stage_id: String,
    pub merge_stage_prefix: String,
    pub result_stage_id: String,
    pub exchange_limits: SinkLimitsV3,
    /// Caps of every run a sort or intermediate merge writes.
    pub run_limits: SinkLimitsV3,
    /// Caps of the final merge's output.
    pub output_limits: SinkLimitsV3,
    /// Per-task caps of sorts and merges; `None` takes [`default_sort_limits`].
    pub sort: Option<SortLimitsV3>,
    /// `None`: 4 MiB for Worker exchange tasks, 32 MiB native; runs are sized so a merge's
    /// cursors fit its buffer.
    pub part_target_bytes: Option<u64>,
    pub leaf_max_buffered_bytes: u64,
    pub native_max_buffered_bytes: u64,
}

impl OrderBySpec {
    pub fn new(output_root: impl Into<String>, order: Vec<SortKeyV3>, sort_tasks: u32) -> Self {
        let join = JoinSpec::new("s3://unused/", 1, &[], &[]);
        Self {
            output_root: output_root.into(),
            order,
            sort_tasks,
            fan_in: DEFAULT_MERGE_FAN_IN,
            offset: 0,
            limit: None,
            max_top_k_rows: DEFAULT_MAX_TOP_K_ROWS,
            routing_column: None,
            scan_stage_id: SORT_SCAN_STAGE_ID.into(),
            sort_stage_id: SORT_STAGE_ID.into(),
            merge_stage_prefix: MERGE_STAGE_PREFIX.into(),
            result_stage_id: RESULT_STAGE_ID.into(),
            exchange_limits: join.exchange_limits,
            run_limits: default_sink_limits(1),
            output_limits: default_sink_limits(1),
            sort: None,
            part_target_bytes: None,
            leaf_max_buffered_bytes: join.leaf_max_buffered_bytes,
            native_max_buffered_bytes: join.native_max_buffered_bytes,
        }
    }
}

/// How a distributed `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` is planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowNumberSpec {
    pub output_root: String,
    /// Hash partitions, one window task each (1..=4096).
    pub partitions: u32,
    /// The `PARTITION BY` columns (integer or string columns of the projection, 1..=32).
    pub partition_by: Vec<String>,
    /// The `ORDER BY` keys.
    pub order: Vec<SortKeyV3>,
    /// The declared tie-breakers (at least one: [`PlanError::MissingTieBreaker`] otherwise).
    pub ties: Vec<SortKeyV3>,
    /// The row number column.
    pub output_name: String,
    pub scan_stage_id: String,
    pub window_stage_id: String,
    pub exchange_limits: SinkLimitsV3,
    pub output_limits: SinkLimitsV3,
    /// Per-window caps; `None` takes [`default_sort_limits`].
    pub window: Option<SortLimitsV3>,
    pub part_target_bytes: Option<u64>,
    pub leaf_max_buffered_bytes: u64,
    pub native_max_buffered_bytes: u64,
}

impl RowNumberSpec {
    pub fn new(
        output_root: impl Into<String>,
        partitions: u32,
        partition_by: &[&str],
        order: Vec<SortKeyV3>,
        ties: Vec<SortKeyV3>,
    ) -> Self {
        let join = JoinSpec::new("s3://unused/", 1, &[], &[]);
        Self {
            output_root: output_root.into(),
            partitions,
            partition_by: partition_by.iter().map(|c| c.to_string()).collect(),
            order,
            ties,
            output_name: "row_number".into(),
            scan_stage_id: SORT_SCAN_STAGE_ID.into(),
            window_stage_id: WINDOW_STAGE_ID.into(),
            exchange_limits: join.exchange_limits,
            output_limits: default_sink_limits(1),
            window: None,
            part_target_bytes: None,
            leaf_max_buffered_bytes: join.leaf_max_buffered_bytes,
            native_max_buffered_bytes: join.native_max_buffered_bytes,
        }
    }
}

/// One `SortRun` task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortTask {
    pub task_id: String,
    /// The stage 1 tasks it sorts (a contiguous group in plan order).
    pub input_tasks: Vec<String>,
    pub sink: SinkSpecV3,
}

/// One `MergeRuns` task of a merge pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeTask {
    pub task_id: String,
    /// The runs (tasks of the previous stage) it merges.
    pub runs: Vec<String>,
    pub sink: SinkSpecV3,
}

/// One merge pass: a stage of merge tasks. The last pass is the final merge (one task).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergePass {
    pub stage_id: String,
    pub tasks: Vec<MergeTask>,
}

/// A planned distributed `ORDER BY`.
#[derive(Debug, Clone, PartialEq)]
pub struct SortPlan {
    pub execution_id: String,
    pub plan_digest: String,
    pub output_root: String,
    pub exchange: ExchangeStage,
    pub sort_stage_id: String,
    pub run: SortedRunSpecV3,
    pub sorts: Vec<SortTask>,
    /// In order; the last is the final merge.
    pub passes: Vec<MergePass>,
    pub fan_in: u32,
    pub offset: u64,
    pub limit: Option<u64>,
    pub limits: SortLimitsV3,
    /// The ordered result's stage fingerprint.
    pub output_fingerprint: String,
    pub exchange_limits: SinkLimitsV3,
    pub run_limits: SinkLimitsV3,
    pub output_limits: SinkLimitsV3,
}

/// A planned distributed `ROW_NUMBER()`.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowPlan {
    pub execution_id: String,
    pub plan_digest: String,
    pub output_root: String,
    pub exchange: ExchangeStage,
    pub window_stage_id: String,
    pub spec: RowNumberSpecV3,
    pub limits: SortLimitsV3,
    pub output_fingerprint: String,
    pub output_partitioning: PartitioningSpecV3,
    pub exchange_limits: SinkLimitsV3,
    pub output_limits: SinkLimitsV3,
    /// One per partition, in partition order.
    pub windows: Vec<WindowTask>,
}

/// One `RowNumber` task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowTask {
    pub task_id: String,
    pub partition: u32,
    pub sink: SinkSpecV3,
}

fn identity(
    execution_id: &str,
    plan_digest: &str,
    stage: &str,
    task: &str,
    fence: u64,
    invocation: &str,
) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: execution_id.into(),
        plan_digest: plan_digest.into(),
        stage_id: stage.into(),
        task_id: task.into(),
        fence,
        invocation_id: invocation.into(),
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

/// Digests the exchange stage (as the join does).
fn digest_exchange(digest: &mut Vec<u8>, stage: &ExchangeStage) -> Result<(), PlanError> {
    digest_part(digest, "table", stage.table_root.as_bytes());
    digest_part(digest, "snapshot", &stage.snapshot_version.to_le_bytes());
    digest_part(digest, "stage", stage.stage_id.as_bytes());
    for task in &stage.tasks {
        digest_part(
            digest,
            "task",
            &json("exchange task", &(&task.scan, &task.sink))?,
        );
    }
    if let Some(empty) = &stage.empty {
        digest_part(
            digest,
            "empty",
            &json("empty task", &(&empty.task_id, &empty.sink))?,
        );
    }
    Ok(())
}

/// The exchange stage's planned task ids (the known-empty task included), in plan order.
fn exchange_task_ids(stage: &ExchangeStage) -> Vec<String> {
    stage
        .tasks
        .iter()
        .map(|t| t.scan.task_id.clone())
        .chain(
            stage
                .empty
                .iter()
                .map(|e: &EmptyExportTask| e.task_id.clone()),
        )
        .collect()
}

fn exchange_stage_plan(
    execution_id: &str,
    plan_digest: &str,
    output_root: &str,
    stage: &ExchangeStage,
    limits: &SinkLimitsV3,
) -> StagePlanV3 {
    StagePlanV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: execution_id.into(),
        plan_digest: plan_digest.into(),
        stage_id: stage.stage_id.clone(),
        output_root: output_root.into(),
        output: OutputKindV3::RowExchange,
        schema_fingerprint: stage.fingerprint.clone(),
        partitioning: stage.spec.partitioning(),
        limits: limits.clone(),
        tasks: exchange_task_ids(stage)
            .into_iter()
            .map(|task_id| PlannedTaskV3 {
                task_id,
                output_partition: None,
            })
            .collect(),
    }
}

fn exchange_envelope(
    execution_id: &str,
    plan_digest: &str,
    stage: &ExchangeStage,
    index: usize,
    fence: u64,
    invocation_id: &str,
    deadline_at_ms: u64,
) -> Result<TaskEnvelopeV3, PlanError> {
    let task = stage.tasks.get(index).ok_or_else(|| {
        PlanError::InvalidRequest(format!("no {} exchange task {index}", stage.stage_id))
    })?;
    let mut scan = task.scan.clone();
    scan.attempt = u32::try_from(fence)
        .map_err(|_| PlanError::InvalidRequest(format!("fence {fence} exceeds u32")))?;
    let envelope = TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity(
            execution_id,
            plan_digest,
            &stage.stage_id,
            &scan.task_id,
            fence,
            invocation_id,
        ),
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

/// A placeholder seal reference for checking envelopes before anything is sealed.
fn placeholder_seal(
    output: &OutputRootV3,
    execution_id: &str,
    stage: &str,
) -> Result<ObjectRefV3, PlanError> {
    Ok(ObjectRefV3 {
        key: output
            .stage_seal(execution_id, stage)
            .map_err(|e| PlanError::InvalidRequest(e.to_string()))?
            .object_key,
        bytes: 1,
        checksum: ChecksumV3::sha256("0".repeat(64)),
    })
}

/// Plans `request` as a row exchange stage routed on `keys` into `partitions` partitions, as a
/// join plans each input (`scan_side`, `exchange_stage`), its part target capped at
/// `max_part_target`.
#[allow(clippy::too_many_arguments)]
async fn plan_exchange(
    coordinator: &ScanCoordinator,
    request: ScanRequest,
    stage_id: &str,
    keys: &[String],
    partitions: u32,
    join: &JoinSpec,
    output: &OutputRootV3,
    max_part_target: u64,
) -> Result<ExchangeStage, PlanError> {
    let scanned = scan_side(coordinator, request, "input", keys, output).await?;
    exchange_stage(
        &scanned,
        stage_id,
        partitions,
        OutputKindV3::RowExchange,
        join,
        max_part_target,
    )
}

/// Checks that every key names a projected column of the exchange.
fn check_keys(spec: &RowExchangeSpecV3, keys: &[SortKeyV3]) -> Result<(), PlanError> {
    for key in keys {
        if spec.field(&key.column).is_none() {
            return Err(PlanError::UnsupportedSortKey {
                column: key.column.clone(),
                reason: "a sort key must be a projected column".into(),
            });
        }
    }
    Ok(())
}

/// The join planner's exchange settings for one input routed on `keys` into `partitions`.
#[allow(clippy::too_many_arguments)]
fn exchange_spec(
    output_root: &str,
    partitions: u32,
    exchange_limits: &SinkLimitsV3,
    part_target_bytes: Option<u64>,
    leaf_max_buffered_bytes: u64,
    native_max_buffered_bytes: u64,
) -> JoinSpec {
    let mut spec = JoinSpec::new(output_root, partitions, &[], &[]);
    spec.exchange_limits = exchange_limits.clone();
    spec.part_target_bytes = part_target_bytes;
    spec.leaf_max_buffered_bytes = leaf_max_buffered_bytes;
    spec.native_max_buffered_bytes = native_max_buffered_bytes;
    spec
}

impl SortPlan {
    /// Stage ids in run order: the exchange, the sorts, every merge pass.
    pub fn stage_ids(&self) -> Vec<String> {
        let mut ids = vec![self.exchange.stage_id.clone(), self.sort_stage_id.clone()];
        ids.extend(self.passes.iter().map(|p| p.stage_id.clone()));
        ids
    }

    /// The final merge's stage (the result).
    pub fn result_stage_id(&self) -> &str {
        self.passes
            .last()
            .map(|p| p.stage_id.as_str())
            .unwrap_or_default()
    }

    /// The number of merge passes (the final merge included).
    pub fn merge_passes(&self) -> usize {
        self.passes.len()
    }

    pub fn exchange_stage_plan(&self) -> StagePlanV3 {
        exchange_stage_plan(
            &self.execution_id,
            &self.plan_digest,
            &self.output_root,
            &self.exchange,
            &self.exchange_limits,
        )
    }

    fn run_stage_plan(
        &self,
        stage_id: &str,
        output: OutputKindV3,
        fingerprint: &str,
        limits: &SinkLimitsV3,
        tasks: Vec<String>,
    ) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: stage_id.into(),
            output_root: self.output_root.clone(),
            output,
            schema_fingerprint: fingerprint.into(),
            partitioning: PartitioningSpecV3::single(),
            limits: limits.clone(),
            tasks: tasks
                .into_iter()
                .map(|task_id| PlannedTaskV3 {
                    task_id,
                    output_partition: Some(0),
                })
                .collect(),
        }
    }

    /// Every stage's immutable plan, in run order.
    pub fn stage_plans(&self) -> Vec<StagePlanV3> {
        let mut plans = vec![self.exchange_stage_plan()];
        plans.push(self.run_stage_plan(
            &self.sort_stage_id,
            OutputKindV3::SortedRunExchange,
            &self.run.fingerprint(),
            &self.run_limits,
            self.sorts.iter().map(|s| s.task_id.clone()).collect(),
        ));
        for (i, pass) in self.passes.iter().enumerate() {
            let last = i + 1 == self.passes.len();
            let (output, fingerprint, limits) = if last {
                (
                    OutputKindV3::ParquetExport,
                    self.output_fingerprint.clone(),
                    &self.output_limits,
                )
            } else {
                (
                    OutputKindV3::SortedRunExchange,
                    self.run.fingerprint(),
                    &self.run_limits,
                )
            };
            plans.push(self.run_stage_plan(
                &pass.stage_id,
                output,
                &fingerprint,
                limits,
                pass.tasks.iter().map(|t| t.task_id.clone()).collect(),
            ));
        }
        plans
    }

    /// The envelope of exchange task `index` for one invocation of a granted `fence`.
    pub fn exchange_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        exchange_envelope(
            &self.execution_id,
            &self.plan_digest,
            &self.exchange,
            index,
            fence,
            invocation_id,
            deadline_at_ms,
        )
    }

    /// The fetch of every sort and intermediate merge: `offset + k` for top-k.
    fn keep(&self) -> Option<u64> {
        self.limit.map(|k| k.saturating_add(self.offset))
    }

    /// The envelope of sort task `index`, reading the sealed exchange.
    pub fn sort_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
        exchange_seal: &ObjectRefV3,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let sort = self
            .sorts
            .get(index)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no sort task {index}")))?;
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: identity(
                &self.execution_id,
                &self.plan_digest,
                &self.sort_stage_id,
                &sort.task_id,
                fence,
                invocation_id,
            ),
            deadline_at_ms,
            task: TaskKindV3::RunPartition {
                operator: OperatorSpecV3::SortRun {
                    spec: Box::new(SortRunSpecV3 {
                        input: self.exchange.spec.clone(),
                        input_tasks: sort.input_tasks.clone(),
                        run: self.run.clone(),
                        fetch: self.keep(),
                    }),
                    limits: self.limits.clone(),
                },
                inputs: vec![SealedInputRefV3 {
                    port: 0,
                    input_root: self.output_root.clone(),
                    stage_id: self.exchange.stage_id.clone(),
                    partition: 0,
                    schema_fingerprint: self.exchange.fingerprint.clone(),
                    seal: exchange_seal.clone(),
                }],
                output_partition: Some(0),
                sink: sort.sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("sort task {index}: {e}")))?;
        Ok(envelope)
    }

    /// The stage a merge pass reads: the sorts for the first pass, else the previous pass.
    pub fn merge_input_stage(&self, pass: usize) -> &str {
        match pass.checked_sub(1) {
            Some(previous) => &self.passes[previous].stage_id,
            None => &self.sort_stage_id,
        }
    }

    /// The envelope of task `index` of merge pass `pass`, reading the sealed input stage.
    pub fn merge_envelope(
        &self,
        pass: usize,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
        input_seal: &ObjectRefV3,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let stage = self
            .passes
            .get(pass)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no merge pass {pass}")))?;
        let task = stage.tasks.get(index).ok_or_else(|| {
            PlanError::InvalidRequest(format!("no task {index} in merge pass {pass}"))
        })?;
        let last = pass + 1 == self.passes.len();
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: identity(
                &self.execution_id,
                &self.plan_digest,
                &stage.stage_id,
                &task.task_id,
                fence,
                invocation_id,
            ),
            deadline_at_ms,
            task: TaskKindV3::RunPartition {
                operator: OperatorSpecV3::MergeRuns {
                    spec: Box::new(MergeRunsSpecV3 {
                        run: self.run.clone(),
                        runs: task.runs.clone(),
                        offset: if last { self.offset } else { 0 },
                        fetch: if last { self.limit } else { self.keep() },
                    }),
                    limits: self.limits.clone(),
                },
                inputs: vec![SealedInputRefV3 {
                    port: 0,
                    input_root: self.output_root.clone(),
                    stage_id: self.merge_input_stage(pass).into(),
                    partition: 0,
                    schema_fingerprint: self.run.fingerprint(),
                    seal: input_seal.clone(),
                }],
                output_partition: Some(0),
                sink: task.sink.clone(),
            },
        };
        envelope.validate().map_err(|e| {
            PlanError::InvalidRequest(format!("merge pass {pass} task {index}: {e}"))
        })?;
        Ok(envelope)
    }
}

impl WindowPlan {
    pub fn exchange_stage_plan(&self) -> StagePlanV3 {
        exchange_stage_plan(
            &self.execution_id,
            &self.plan_digest,
            &self.output_root,
            &self.exchange,
            &self.exchange_limits,
        )
    }

    pub fn window_stage_plan(&self) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: self.window_stage_id.clone(),
            output_root: self.output_root.clone(),
            output: OutputKindV3::ParquetExport,
            schema_fingerprint: self.output_fingerprint.clone(),
            partitioning: self.output_partitioning.clone(),
            limits: self.output_limits.clone(),
            tasks: self
                .windows
                .iter()
                .map(|w| PlannedTaskV3 {
                    task_id: w.task_id.clone(),
                    output_partition: Some(w.partition),
                })
                .collect(),
        }
    }

    pub fn exchange_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        exchange_envelope(
            &self.execution_id,
            &self.plan_digest,
            &self.exchange,
            index,
            fence,
            invocation_id,
            deadline_at_ms,
        )
    }

    /// The envelope of window `index`, reading its partition of the sealed exchange.
    pub fn window_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
        exchange_seal: &ObjectRefV3,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let window = self
            .windows
            .get(index)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no window {index}")))?;
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: identity(
                &self.execution_id,
                &self.plan_digest,
                &self.window_stage_id,
                &window.task_id,
                fence,
                invocation_id,
            ),
            deadline_at_ms,
            task: TaskKindV3::RunPartition {
                operator: OperatorSpecV3::RowNumber {
                    spec: Box::new(self.spec.clone()),
                    partition: window.partition,
                    limits: self.limits.clone(),
                },
                inputs: vec![SealedInputRefV3 {
                    port: 0,
                    input_root: self.output_root.clone(),
                    stage_id: self.exchange.stage_id.clone(),
                    partition: window.partition,
                    schema_fingerprint: self.exchange.fingerprint.clone(),
                    seal: exchange_seal.clone(),
                }],
                output_partition: Some(window.partition),
                sink: window.sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("window {index}: {e}")))?;
        Ok(envelope)
    }
}

/// Plans a distributed `ORDER BY` (top-k with `spec.limit`) of `request`'s rows (see the module
/// docs). `request.query_id` is the execution id.
pub async fn plan_order_by(
    coordinator: &ScanCoordinator,
    request: ScanRequest,
    spec: OrderBySpec,
) -> Result<SortPlan, PlanError> {
    let invalid = |m: String| PlanError::InvalidRequest(m);
    let execution_id = request.query_id.clone();
    let mut stage_ids = vec![
        ("query_id", execution_id.clone()),
        ("scan_stage_id", spec.scan_stage_id.clone()),
        ("sort_stage_id", spec.sort_stage_id.clone()),
        ("result_stage_id", spec.result_stage_id.clone()),
    ];
    stage_ids.push((
        "merge_stage_prefix",
        format!("{}-1", spec.merge_stage_prefix),
    ));
    for (field, id) in &stage_ids {
        validate_id(field, id).map_err(|e| invalid(e.to_string()))?;
    }
    if spec.order.is_empty() {
        return Err(invalid("ORDER BY needs at least one sort key".into()));
    }
    if !(2..=MAX_MERGE_FAN_IN_V3 as u32).contains(&spec.fan_in) {
        return Err(invalid(format!("fan_in {} is outside 2..=64", spec.fan_in)));
    }
    if spec.sort_tasks == 0 {
        return Err(invalid("sort_tasks must be positive".into()));
    }
    if spec.limit == Some(0) {
        return Err(PlanError::InvalidTopK(
            "LIMIT 0 is refused: a top-k keeps at least one row".into(),
        ));
    }
    let keep = spec
        .limit
        .map(|k| k.saturating_add(spec.offset))
        .unwrap_or(spec.offset);
    let cap = spec.max_top_k_rows.min(MAX_SORT_FETCH_ROWS_V3);
    if keep > cap {
        return Err(PlanError::InvalidTopK(format!(
            "offset + k is {keep} rows, over the cap of {cap} (top-k memory is proportional to \
             offset + k)"
        )));
    }
    let output =
        OutputRootV3::parse(&spec.output_root).map_err(|e| invalid(format!("output root: {e}")))?;
    let limits = spec.sort.clone().unwrap_or_else(default_sort_limits);
    limits
        .validate()
        .map_err(|e| invalid(format!("sort limits: {e}")))?;
    // The routing column: the requested one, else the first projected integer or string column
    // (`scan_side` picks it). With one partition every row routes to partition 0: the column only
    // satisfies the row exchange's routing.
    if request.projection.is_empty() {
        return Err(invalid("ORDER BY needs a projection".into()));
    }
    let routing: Vec<String> = spec.routing_column.iter().cloned().collect();
    let join = exchange_spec(
        &spec.output_root,
        1,
        &spec.exchange_limits,
        spec.part_target_bytes,
        spec.leaf_max_buffered_bytes,
        spec.native_max_buffered_bytes,
    );
    let exchange = plan_exchange(
        coordinator,
        request,
        &spec.scan_stage_id,
        &routing,
        1,
        &join,
        &output,
        // Every sort task reads one exchange within its planned buffer.
        consumer_part_target(limits.max_buffered_bytes, 1),
    )
    .await
    .map_err(|e| match e {
        PlanError::UnsupportedJoinKey { column, reason, .. } => PlanError::UnsupportedSortKey {
            column,
            reason: format!(
                "the exchange of an ORDER BY routes on a projected integer or string column \
                 (project one, or set routing_column): {reason}"
            ),
        },
        other => other,
    })?;
    check_keys(&exchange.spec, &spec.order)?;
    let run = SortedRunSpecV3 {
        fields: exchange.spec.fields.clone(),
        order: spec.order.clone(),
    };
    run.validate()
        .map_err(|e| invalid(format!("sort order: {e}")))?;
    let (_, output_fingerprint) =
        ordered_output(&run).map_err(|e| invalid(format!("ordered output: {e}")))?;
    // Sort tasks: disjoint contiguous groups of the exchange's tasks.
    let inputs = exchange_task_ids(&exchange);
    // At most the exchange's task count, and enough that no sort lists more than 4,096 tasks.
    let p = (spec.sort_tasks as usize)
        .min(inputs.len())
        .max(inputs.len().div_ceil(MAX_SORT_INPUT_TASKS_V3))
        .max(1);
    // Each run part must fit a merge cursor's share of the buffer, counting everything a cursor
    // holds at once (MERGE_PART_FACTOR part ceilings): the ceiling (twice the target) within it.
    let per_part = limits.max_buffered_bytes / 2 / u64::from(spec.fan_in) / MERGE_PART_FACTOR;
    let run_target = (per_part / 2)
        .min(
            spec.part_target_bytes
                .unwrap_or(DEFAULT_PART_TARGET_BYTES_NATIVE),
        )
        .min(spec.run_limits.max_bytes)
        .max(1);
    let run_sink = SinkSpecV3 {
        output: OutputKindV3::SortedRunExchange,
        output_root: spec.output_root.clone(),
        partitioning: PartitioningSpecV3::single(),
        schema_fingerprint: run.fingerprint(),
        part_target_bytes: run_target,
        limits: spec.run_limits.clone(),
    };
    let sorts: Vec<SortTask> = (0..p)
        .map(|j| {
            let start = j * inputs.len() / p;
            let end = (j + 1) * inputs.len() / p;
            SortTask {
                task_id: format!("sort-{j:05}"),
                input_tasks: inputs[start..end].to_vec(),
                sink: run_sink.clone(),
            }
        })
        .collect();
    // Merge passes: groups of at most F consecutive runs until one merge remains.
    let fan_in = spec.fan_in as usize;
    let mut runs: Vec<String> = sorts.iter().map(|s| s.task_id.clone()).collect();
    let mut passes = Vec::new();
    let result_sink = SinkSpecV3 {
        output: OutputKindV3::ParquetExport,
        output_root: spec.output_root.clone(),
        partitioning: PartitioningSpecV3::single(),
        schema_fingerprint: output_fingerprint.clone(),
        part_target_bytes: spec
            .part_target_bytes
            .unwrap_or(DEFAULT_PART_TARGET_BYTES_NATIVE)
            .min(spec.output_limits.max_bytes),
        limits: spec.output_limits.clone(),
    };
    loop {
        if runs.len() <= fan_in {
            passes.push(MergePass {
                stage_id: spec.result_stage_id.clone(),
                tasks: vec![MergeTask {
                    task_id: format!("{}-00000", spec.result_stage_id),
                    runs: runs.clone(),
                    sink: result_sink.clone(),
                }],
            });
            break;
        }
        let pass = passes.len() + 1;
        let stage_id = format!("{}-{pass}", spec.merge_stage_prefix);
        let tasks: Vec<MergeTask> = runs
            .chunks(fan_in)
            .enumerate()
            .map(|(i, group)| MergeTask {
                task_id: format!("{stage_id}-{i:05}"),
                runs: group.to_vec(),
                sink: run_sink.clone(),
            })
            .collect();
        runs = tasks.iter().map(|t| t.task_id.clone()).collect();
        passes.push(MergePass { stage_id, tasks });
    }
    let mut ids: Vec<&str> = vec![&exchange.stage_id, &spec.sort_stage_id];
    ids.extend(passes.iter().map(|p| p.stage_id.as_str()));
    let unique: std::collections::HashSet<&str> = ids.iter().copied().collect();
    if unique.len() != ids.len() {
        return Err(invalid("every stage needs a distinct id".into()));
    }
    if ids.len() > axon_scan_task::v3::MAX_STAGES_V3 {
        return Err(invalid("the plan needs more than 256 stages".into()));
    }
    let mut digest = Vec::new();
    digest_exchange(&mut digest, &exchange)?;
    digest_part(&mut digest, "order-by", spec.sort_stage_id.as_bytes());
    digest_part(&mut digest, "run", &json("run", &run)?);
    digest_part(&mut digest, "limits", &json("sort limits", &limits)?);
    digest_part(
        &mut digest,
        "top-k",
        &json("top-k", &(spec.offset, spec.limit))?,
    );
    for sort in &sorts {
        digest_part(
            &mut digest,
            "sort",
            &json("sort task", &(&sort.task_id, &sort.input_tasks, &sort.sink))?,
        );
    }
    for pass in &passes {
        digest_part(&mut digest, "pass", pass.stage_id.as_bytes());
        for task in &pass.tasks {
            digest_part(
                &mut digest,
                "merge",
                &json("merge task", &(&task.task_id, &task.runs, &task.sink))?,
            );
        }
    }
    let plan = SortPlan {
        execution_id,
        plan_digest: sha256_hex(&digest),
        output_root: spec.output_root,
        exchange,
        sort_stage_id: spec.sort_stage_id,
        run,
        sorts,
        passes,
        fan_in: spec.fan_in,
        offset: spec.offset,
        limit: spec.limit,
        limits,
        output_fingerprint,
        exchange_limits: spec.exchange_limits,
        run_limits: spec.run_limits,
        output_limits: spec.output_limits,
    };
    // Every envelope and stage plan must validate before anything is registered or dispatched.
    for index in 0..plan.exchange.tasks.len() {
        plan.exchange_envelope(index, 1, "plan-check", 1)?;
    }
    let exchange_seal = placeholder_seal(&output, &plan.execution_id, &plan.exchange.stage_id)?;
    for index in 0..plan.sorts.len() {
        plan.sort_envelope(index, 1, "plan-check", 1, &exchange_seal)?;
    }
    for pass in 0..plan.passes.len() {
        let seal = placeholder_seal(&output, &plan.execution_id, plan.merge_input_stage(pass))?;
        for index in 0..plan.passes[pass].tasks.len() {
            plan.merge_envelope(pass, index, 1, "plan-check", 1, &seal)?;
        }
    }
    for stage in plan.stage_plans() {
        stage
            .validate()
            .map_err(|e| invalid(format!("stage plan {}: {e}", stage.stage_id)))?;
    }
    Ok(plan)
}

/// Plans a distributed `ROW_NUMBER()` of `request`'s rows (see the module docs).
pub async fn plan_row_number(
    coordinator: &ScanCoordinator,
    request: ScanRequest,
    spec: RowNumberSpec,
) -> Result<WindowPlan, PlanError> {
    let invalid = |m: String| PlanError::InvalidRequest(m);
    let execution_id = request.query_id.clone();
    for (field, id) in [
        ("query_id", execution_id.as_str()),
        ("scan_stage_id", spec.scan_stage_id.as_str()),
        ("window_stage_id", spec.window_stage_id.as_str()),
    ] {
        validate_id(field, id).map_err(|e| invalid(e.to_string()))?;
    }
    if spec.scan_stage_id == spec.window_stage_id {
        return Err(invalid("the two stages need distinct ids".into()));
    }
    // Without declared tie-breakers, rows tied on the ORDER BY keys would be numbered in an
    // arbitrary order: the result would not be deterministic, so the request is refused.
    if spec.ties.is_empty() {
        return Err(PlanError::MissingTieBreaker);
    }
    if !(1..=MAX_OUTPUT_PARTITIONS).contains(&spec.partitions) {
        return Err(invalid(format!(
            "partitions {} is outside 1..=4096",
            spec.partitions
        )));
    }
    if spec.partition_by.is_empty() {
        return Err(invalid("ROW_NUMBER needs PARTITION BY columns".into()));
    }
    let output =
        OutputRootV3::parse(&spec.output_root).map_err(|e| invalid(format!("output root: {e}")))?;
    let limits = spec.window.clone().unwrap_or_else(default_sort_limits);
    limits
        .validate()
        .map_err(|e| invalid(format!("window limits: {e}")))?;
    let join = exchange_spec(
        &spec.output_root,
        spec.partitions,
        &spec.exchange_limits,
        spec.part_target_bytes,
        spec.leaf_max_buffered_bytes,
        spec.native_max_buffered_bytes,
    );
    let exchange = plan_exchange(
        coordinator,
        request,
        &spec.scan_stage_id,
        &spec.partition_by,
        spec.partitions,
        &join,
        &output,
        consumer_part_target(limits.max_buffered_bytes, 1),
    )
    .await
    .map_err(|e| match e {
        PlanError::UnsupportedJoinKey { column, reason, .. } => {
            PlanError::UnsupportedPartitionKey { column, reason }
        }
        other => other,
    })?;
    debug_assert!(
        exchange
            .spec
            .routing
            .key_types
            .iter()
            .all(|t| matches!(t, JoinKeyTypeV3::Int64 | JoinKeyTypeV3::Utf8))
    );
    let window_spec = RowNumberSpecV3 {
        input: exchange.spec.clone(),
        order: spec.order.clone(),
        ties: spec.ties.clone(),
        output_name: spec.output_name.clone(),
    };
    check_keys(&exchange.spec, &window_spec.window_order())?;
    let (_, output_fingerprint) =
        row_number_output(&window_spec).map_err(|e| invalid(format!("window output: {e}")))?;
    let output_partitioning = exchange.spec.partitioning();
    let target = spec
        .part_target_bytes
        .unwrap_or(DEFAULT_PART_TARGET_BYTES_NATIVE)
        .min(spec.output_limits.max_bytes);
    let windows: Vec<WindowTask> = (0..spec.partitions)
        .map(|partition| WindowTask {
            task_id: format!("window-{partition:05}"),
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
    digest_exchange(&mut digest, &exchange)?;
    digest_part(&mut digest, "window", spec.window_stage_id.as_bytes());
    digest_part(&mut digest, "spec", &json("window spec", &window_spec)?);
    digest_part(&mut digest, "limits", &json("window limits", &limits)?);
    for window in &windows {
        digest_part(
            &mut digest,
            "partition",
            &json(
                "window task",
                &(&window.task_id, window.partition, &window.sink),
            )?,
        );
    }
    let plan = WindowPlan {
        execution_id,
        plan_digest: sha256_hex(&digest),
        output_root: spec.output_root,
        exchange,
        window_stage_id: spec.window_stage_id,
        spec: window_spec,
        limits,
        output_fingerprint,
        output_partitioning,
        exchange_limits: spec.exchange_limits,
        output_limits: spec.output_limits,
        windows,
    };
    for index in 0..plan.exchange.tasks.len() {
        plan.exchange_envelope(index, 1, "plan-check", 1)?;
    }
    let seal = placeholder_seal(&output, &plan.execution_id, &plan.exchange.stage_id)?;
    for index in 0..plan.windows.len() {
        plan.window_envelope(index, 1, "plan-check", 1, &seal)?;
    }
    for stage in [plan.exchange_stage_plan(), plan.window_stage_plan()] {
        stage
            .validate()
            .map_err(|e| invalid(format!("stage plan {}: {e}", stage.stage_id)))?;
    }
    Ok(plan)
}
