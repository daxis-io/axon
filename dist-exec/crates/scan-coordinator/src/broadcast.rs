//! Route selection and the broadcast route of a distributed inner equijoin (Milestone 3 PR 5).
//!
//! [`plan_equijoin`] plans each input once as a scan, checks the key types (typed, whatever the
//! route) and chooses the route ([`RouteChoice`]):
//!
//! - **Broadcast** of the *dimension*: the smaller side that is estimated to decode to at most
//!   [`BroadcastSpec::max_build_bytes`] **and** whose replication to every probe task stays
//!   within [`BroadcastSpec::max_replicated_bytes`] (`estimated build bytes × the other side's
//!   planned scan tasks`; no probe task replicates nothing). The estimate is the side's planned
//!   tasks' projected uncompressed Parquet bytes. `JoinSpec::build_side` does not steer this
//!   choice: it applies to the hash route and to a forced route.
//! - **Hash** otherwise ([`crate::plan_join`], with skew controls at run time).
//!
//! [`JoinSpec::route`] can force either route (tests): a forced broadcast (of `build_side`, else
//! the smaller side) skips the estimate, and the run declines it with a typed `LimitExceeded`
//! once the sealed build is measured.
//!
//! The broadcast route is two stages of one execution under one output root:
//!
//! - **`broadcast`**: one `ScanToObjects` task per scan task of the build side, on its planned
//!   placement (Workers or native), each with a `BroadcastExchange` sink: its filtered rows in
//!   the `axon-row-exchange-v1` codec with single routing (one partition). The stage is
//!   **sealed once** and is the whole broadcast build.
//! - **`join`**: one `RunPartition` `BroadcastJoin` task per scan task of the **probe** side
//!   (never exchanged), native placement only: it runs that probe scan itself (fused) and joins
//!   its rows with the whole sealed build, writing Parquet parts (`Single` partitioning). A probe
//!   side that selects no files plans one known-empty join task the coordinator completes.
//!
//! The run admits the sealed build before any probe task starts: its manifest bytes (the
//! decoded estimate) must be within the lower of `max_build_bytes` and the join tasks' own
//! decoded cap and, times the number of probe tasks, within `max_replicated_bytes`; otherwise it
//! is a typed `LimitExceeded` and nothing is published. Each join task checks the decoded cap again, from the manifest before reading and
//! from the decoded batches while reading.
use axon_scan_leaf::export::{join_output_schema, DEFAULT_PART_TARGET_BYTES_NATIVE};
use axon_scan_task::v3::{
    BroadcastJoinLimitsV3, ChecksumV3, HashJoinSpecV3, JoinSideV3, JoinTypeV3, ObjectRefV3,
    OperatorSpecV3, OutputKindV3, OutputRootV3, PartitioningSpecV3, PlannedTaskV3,
    SealedInputRefV3, SinkLimitsV3, SinkSpecV3, StagePlanV3, TaskEnvelopeV3, TaskIdentityV3,
    TaskKindV3, CONTRACT_VERSION_V3,
};
use axon_scan_task::ScanTaskV2;
use sha2::{Digest, Sha256};

use crate::export::{EmptyExportTask, EMPTY_TASK_ID};
use crate::join::{
    check_key_types, check_request, exchange_stage, hash_plan, output_names, scan_side, ScannedSide,
};
use crate::{
    ExchangeStage, JoinPlan, JoinSpec, PlanError, PlanStats, ScanCoordinator, ScanRequest,
};

/// The default stage of the broadcast build.
pub const BROADCAST_STAGE_ID: &str = "broadcast";
/// The default decoded size of a broadcast build (Arrow bytes).
pub const DEFAULT_BROADCAST_BUILD_BYTES: u64 = 64 << 20;
/// The default replication budget: the broadcast build's bytes times the probe tasks.
pub const DEFAULT_BROADCAST_REPLICATED_BYTES: u64 = 4 << 30;

/// Which route runs a join.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize, serde::Deserialize,
)]
pub enum JoinRoute {
    /// The planner chooses (broadcast when the dimension fits its caps, else hash).
    #[default]
    Auto,
    /// Hash exchange of both sides and one join per partition (skew controls apply).
    Hash,
    /// Broadcast the build side; one fused probe scan + join per probe scan task.
    Broadcast,
}

/// The broadcast route's stage id and caps.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct BroadcastSpec {
    /// The broadcast build's stage (distinct from the join's).
    pub stage_id: String,
    /// The broadcast build's decoded Arrow bytes: the planner's estimate (auto route), the
    /// run's admission of the sealed build, and every join task's cap.
    pub max_build_bytes: u64,
    /// The build's bytes times the number of probe tasks (each holds a copy).
    pub max_replicated_bytes: u64,
    /// Per-join caps; `None` derives them from the hash route's (`JoinSpec::join`), with
    /// `max_build_bytes` as the decoded build cap.
    pub limits: Option<BroadcastJoinLimitsV3>,
}

impl Default for BroadcastSpec {
    fn default() -> Self {
        Self {
            stage_id: BROADCAST_STAGE_ID.into(),
            max_build_bytes: DEFAULT_BROADCAST_BUILD_BYTES,
            max_replicated_bytes: DEFAULT_BROADCAST_REPLICATED_BYTES,
            limits: None,
        }
    }
}

/// The planner's route decision and its inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteChoice {
    /// `Hash` or `Broadcast`.
    pub route: JoinRoute,
    /// The request forced the route.
    pub forced: bool,
    /// The broadcast build side (the dimension) the decision measured.
    pub dimension: JoinSideV3,
    /// The dimension's estimated decoded bytes.
    pub estimated_build_bytes: u64,
    /// The other side's planned scan tasks (the broadcast route's probe tasks).
    pub probe_tasks: u64,
    pub reason: String,
}

/// One side considered as the broadcast build.
#[derive(Debug, Clone, Copy)]
struct Candidate {
    side: JoinSideV3,
    estimated: u64,
    rows: u64,
    probe_tasks: u64,
    replicated: u64,
    fits: bool,
}

/// A planned broadcast join.
#[derive(Debug, Clone, PartialEq)]
pub struct BroadcastJoinPlan {
    pub execution_id: String,
    /// SHA-256 of both stages (every build scan and sink, every probe scan, the join spec and
    /// caps).
    pub plan_digest: String,
    pub output_root: String,
    /// Both exchange specs route to one partition; `build_side` is the broadcast side.
    pub spec: HashJoinSpecV3,
    pub limits: BroadcastJoinLimitsV3,
    /// The broadcast build stage (`BroadcastExchange` sinks).
    pub build: ExchangeStage,
    pub probe_table_root: String,
    pub probe_snapshot_version: u64,
    pub probe_stats: PlanStats,
    /// One probe scan per join task (attempt 0 until a fence is granted).
    pub probes: Vec<ScanTaskV2>,
    pub join_stage_id: String,
    /// The join stage's single known-empty task when the probe selects no files.
    pub empty_join: Option<EmptyExportTask>,
    pub output_fingerprint: String,
    /// `Single`.
    pub output_partitioning: PartitioningSpecV3,
    pub exchange_limits: SinkLimitsV3,
    pub output_limits: SinkLimitsV3,
    /// Every join task's sink.
    pub join_sink: SinkSpecV3,
    /// The run's admission of the sealed build: the lower of the route's cap and the join
    /// tasks' own decoded cap (`limits.max_build_bytes`), so no join that must decline is ever
    /// fenced.
    pub max_build_bytes: u64,
    pub max_replicated_bytes: u64,
}

impl BroadcastJoinPlan {
    pub fn build_side(&self) -> JoinSideV3 {
        self.spec.build_side
    }

    pub fn probe_side(&self) -> JoinSideV3 {
        match self.spec.build_side {
            JoinSideV3::Left => JoinSideV3::Right,
            JoinSideV3::Right => JoinSideV3::Left,
        }
    }

    /// The broadcast build stage's immutable plan.
    pub fn build_stage_plan(&self) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: self.build.stage_id.clone(),
            output_root: self.output_root.clone(),
            output: OutputKindV3::BroadcastExchange,
            schema_fingerprint: self.build.fingerprint.clone(),
            partitioning: self.build.spec.partitioning(),
            limits: self.exchange_limits.clone(),
            tasks: self
                .build
                .tasks
                .iter()
                .map(|t| t.scan.task_id.clone())
                .chain(self.build.empty.iter().map(|e| e.task_id.clone()))
                .map(|task_id| PlannedTaskV3 {
                    task_id,
                    output_partition: None,
                })
                .collect(),
        }
    }

    /// The join tasks' ids: one per probe scan task (its task id), or the known-empty task.
    pub fn join_task_ids(&self) -> Vec<String> {
        self.probes
            .iter()
            .map(|p| p.task_id.clone())
            .chain(self.empty_join.iter().map(|e| e.task_id.clone()))
            .collect()
    }

    /// The join stage's immutable plan.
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
                .join_task_ids()
                .into_iter()
                .map(|task_id| PlannedTaskV3 {
                    task_id,
                    output_partition: None,
                })
                .collect(),
        }
    }

    fn identity(&self, stage: &str, task: &str, fence: u64, invocation: &str) -> TaskIdentityV3 {
        TaskIdentityV3 {
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: stage.into(),
            task_id: task.into(),
            fence,
            invocation_id: invocation.into(),
        }
    }

    /// The envelope of broadcast build task `index` for one invocation of a granted `fence`.
    pub fn build_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let task =
            self.build.tasks.get(index).ok_or_else(|| {
                PlanError::InvalidRequest(format!("no broadcast build task {index}"))
            })?;
        let mut scan = task.scan.clone();
        scan.attempt = u32::try_from(fence)
            .map_err(|_| PlanError::InvalidRequest(format!("fence {fence} exceeds u32")))?;
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: self.identity(&self.build.stage_id, &scan.task_id, fence, invocation_id),
            deadline_at_ms,
            task: TaskKindV3::ScanToObjects {
                scan: Box::new(scan),
                sink: task.sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("broadcast build task {index}: {e}")))?;
        Ok(envelope)
    }

    /// The envelope of join task `index` (probe scan `index`) for one invocation of a granted
    /// `fence`, reading the broadcast build through its seal.
    pub fn join_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
        build_seal: &ObjectRefV3,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let probe = self
            .probes
            .get(index)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no broadcast join {index}")))?;
        let mut probe = probe.clone();
        probe.attempt = u32::try_from(fence)
            .map_err(|_| PlanError::InvalidRequest(format!("fence {fence} exceeds u32")))?;
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: self.identity(&self.join_stage_id, &probe.task_id, fence, invocation_id),
            deadline_at_ms,
            task: TaskKindV3::RunPartition {
                operator: OperatorSpecV3::BroadcastJoin {
                    spec: Box::new(self.spec.clone()),
                    probe: Box::new(probe),
                    limits: self.limits.clone(),
                },
                inputs: vec![SealedInputRefV3 {
                    port: HashJoinSpecV3::port(self.build_side()),
                    input_root: self.output_root.clone(),
                    stage_id: self.build.stage_id.clone(),
                    partition: 0,
                    schema_fingerprint: self.build.fingerprint.clone(),
                    seal: build_seal.clone(),
                }],
                output_partition: None,
                sink: self.join_sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("broadcast join {index}: {e}")))?;
        Ok(envelope)
    }
}

/// A join planned on its route.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutedPlan {
    Hash(Box<JoinPlan>),
    Broadcast(Box<BroadcastJoinPlan>),
}

/// A planned inner equijoin: the route chosen and its plan.
#[derive(Debug, Clone, PartialEq)]
pub struct EquiJoinPlan {
    pub choice: RouteChoice,
    pub plan: RoutedPlan,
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

/// Plans an inner equijoin of `left`'s and `right`'s rows on the route the planner chooses (or
/// the request forces): see the module docs. Each input is planned once, by its own coordinator;
/// both requests must name the same `query_id`, the execution id.
pub async fn plan_equijoin(
    left: (&ScanCoordinator, ScanRequest),
    right: (&ScanCoordinator, ScanRequest),
    spec: JoinSpec,
) -> Result<EquiJoinPlan, PlanError> {
    let output = check_request(
        &left.1,
        &right.1,
        &spec,
        &[
            &spec.left_stage_id,
            &spec.right_stage_id,
            &spec.join_stage_id,
            &spec.broadcast.stage_id,
        ],
    )?;
    let left_side = scan_side(left.0, left.1, "left", &spec.left_keys, &output).await?;
    let right_side = scan_side(right.0, right.1, "right", &spec.right_keys, &output).await?;
    // Key types are refused (typed) before the route matters.
    check_key_types(
        &left_side.exchange_spec(1)?,
        &right_side.exchange_spec(1)?,
        &spec,
    )?;
    let b = &spec.broadcast;
    if b.max_build_bytes == 0 || b.max_replicated_bytes == 0 {
        return Err(PlanError::InvalidRequest(
            "broadcast caps must be positive".into(),
        ));
    }
    // Each side as the broadcast build: its estimate and its replication to the other side's
    // planned probe tasks (zero probe tasks replicate nothing), against both caps.
    let candidate = |side: JoinSideV3| {
        let (build, probe) = match side {
            JoinSideV3::Left => (&left_side, &right_side),
            JoinSideV3::Right => (&right_side, &left_side),
        };
        let estimated = build.estimated_bytes();
        let probe_tasks = probe.plan.tasks.len() as u64;
        let replicated = estimated.saturating_mul(probe_tasks);
        Candidate {
            side,
            estimated,
            rows: build.planned_rows(),
            probe_tasks,
            replicated,
            fits: estimated <= b.max_build_bytes && replicated <= b.max_replicated_bytes,
        }
    };
    let (left_candidate, right_candidate) =
        (candidate(JoinSideV3::Left), candidate(JoinSideV3::Right));
    let (smaller, larger) = if (left_candidate.estimated, left_candidate.rows)
        <= (right_candidate.estimated, right_candidate.rows)
    {
        (left_candidate, right_candidate)
    } else {
        (right_candidate, left_candidate)
    };
    let describe = |c: &Candidate| {
        format!(
            "the {:?} side is estimated at {} bytes (cap {}), {} bytes replicated to {} probe \
             tasks (cap {})",
            c.side,
            c.estimated,
            b.max_build_bytes,
            c.replicated,
            c.probe_tasks,
            b.max_replicated_bytes
        )
    };
    let forced_side = |requested: Option<JoinSideV3>| match requested {
        Some(JoinSideV3::Left) => left_candidate,
        Some(JoinSideV3::Right) => right_candidate,
        None => smaller,
    };
    // `build_side` applies to the hash route and to a forced route; the planner's own choice
    // broadcasts the smaller side that fits both caps, whatever `build_side` says.
    let (route, forced, dimension, reason) = match spec.route {
        crate::JoinRoute::Hash => (
            JoinRoute::Hash,
            true,
            forced_side(spec.build_side),
            "the request forces the hash route".to_string(),
        ),
        crate::JoinRoute::Broadcast => (
            JoinRoute::Broadcast,
            true,
            forced_side(spec.build_side),
            "the request forces the broadcast route (the sealed build is admitted at run time)"
                .to_string(),
        ),
        crate::JoinRoute::Auto => match [smaller, larger].into_iter().find(|c| c.fits) {
            Some(eligible) => (
                JoinRoute::Broadcast,
                false,
                eligible,
                format!(
                    "broadcasts the smaller eligible side: {}{}",
                    describe(&eligible),
                    if eligible.side == smaller.side {
                        String::new()
                    } else {
                        format!(" (the smaller side does not fit: {})", describe(&smaller))
                    }
                ),
            ),
            None => (
                JoinRoute::Hash,
                false,
                smaller,
                format!(
                    "falls back to the hash route: no side fits both broadcast caps ({}; {})",
                    describe(&smaller),
                    describe(&larger)
                ),
            ),
        },
    };
    let Candidate {
        side: dimension,
        estimated,
        probe_tasks,
        ..
    } = dimension;
    let choice = RouteChoice {
        route,
        forced,
        dimension,
        estimated_build_bytes: estimated,
        probe_tasks,
        reason,
    };
    let plan = match route {
        JoinRoute::Broadcast => RoutedPlan::Broadcast(Box::new(broadcast_plan(
            &left_side,
            &right_side,
            dimension,
            &spec,
            &output,
        )?)),
        _ => RoutedPlan::Hash(Box::new(hash_plan(&left_side, &right_side, spec, &output)?)),
    };
    Ok(EquiJoinPlan { choice, plan })
}

/// The broadcast route of two scanned inputs with `build_side` broadcast.
fn broadcast_plan(
    left_side: &ScannedSide,
    right_side: &ScannedSide,
    build_side: JoinSideV3,
    spec: &JoinSpec,
    output: &OutputRootV3,
) -> Result<BroadcastJoinPlan, PlanError> {
    let invalid = |m: String| PlanError::InvalidRequest(m);
    let execution_id = left_side.template.query_id.clone();
    let (build_scanned, probe_scanned) = match build_side {
        JoinSideV3::Left => (left_side, right_side),
        JoinSideV3::Right => (right_side, left_side),
    };
    let limits = match &spec.broadcast.limits {
        Some(limits) => limits.clone(),
        None => {
            let j = spec
                .join
                .clone()
                .unwrap_or_else(JoinSpec::default_join_limits);
            BroadcastJoinLimitsV3 {
                max_part_bytes: j.max_part_bytes,
                max_build_bytes: spec.broadcast.max_build_bytes,
                max_pool_bytes: j.max_pool_bytes,
                batch_rows: j.batch_rows,
                max_output_rows: j.max_output_rows,
                max_output_bytes: j.max_output_bytes,
                max_buffered_bytes: j.max_buffered_bytes,
            }
        }
    };
    limits
        .validate()
        .map_err(|e| invalid(format!("broadcast join limits: {e}")))?;
    // The build's part target is not capped by its consumer's buffer: the broadcast join reads
    // it under its own contract (each part charged before it is fetched, a typed
    // `LimitExceeded` when the buffer cannot hold it; at the defaults one native part fits).
    let build = exchange_stage(
        build_scanned,
        &spec.broadcast.stage_id,
        1,
        OutputKindV3::BroadcastExchange,
        spec,
        u64::MAX,
    )?;
    let probe_spec = probe_scanned.exchange_spec(1)?;
    let (left_spec, right_spec) = match build_side {
        JoinSideV3::Left => (build.spec.clone(), probe_spec),
        JoinSideV3::Right => (probe_spec, build.spec.clone()),
    };
    check_key_types(&left_spec, &right_spec, spec)?;
    let join_spec = HashJoinSpecV3 {
        join_type: JoinTypeV3::Inner,
        output_names: output_names(&left_spec, &right_spec, spec),
        left: left_spec,
        right: right_spec,
        build_side,
    };
    join_spec
        .validate()
        .map_err(|e| invalid(format!("join spec: {e}")))?;
    let (_, output_fingerprint) =
        join_output_schema(&join_spec).map_err(|e| invalid(format!("join output: {e}")))?;

    let output_partitioning = PartitioningSpecV3::single();
    let join_sink = SinkSpecV3 {
        output: OutputKindV3::ParquetExport,
        output_root: spec.output_root.clone(),
        partitioning: output_partitioning.clone(),
        schema_fingerprint: output_fingerprint.clone(),
        part_target_bytes: spec
            .part_target_bytes
            .unwrap_or(DEFAULT_PART_TARGET_BYTES_NATIVE)
            .min(spec.output_limits.max_bytes),
        limits: spec.output_limits.clone(),
    };
    // Probe scans run inside the native join tasks: their placement is native whatever the
    // scan planned.
    let probes: Vec<ScanTaskV2> = probe_scanned
        .scans()?
        .into_iter()
        .map(|(scan, _)| scan)
        .collect();
    let empty_join = probes.is_empty().then(|| EmptyExportTask {
        task_id: EMPTY_TASK_ID.into(),
        sink: join_sink.clone(),
    });
    let mut digest = Vec::new();
    digest_part(&mut digest, "route", b"broadcast");
    digest_part(&mut digest, "table", build.table_root.as_bytes());
    digest_part(
        &mut digest,
        "snapshot",
        &build.snapshot_version.to_le_bytes(),
    );
    digest_part(&mut digest, "stage", build.stage_id.as_bytes());
    for task in &build.tasks {
        digest_part(
            &mut digest,
            "build task",
            &json("build task", &(&task.scan, &task.sink))?,
        );
    }
    if let Some(empty) = &build.empty {
        digest_part(
            &mut digest,
            "empty build",
            &json("empty task", &(&empty.task_id, &empty.sink))?,
        );
    }
    digest_part(
        &mut digest,
        "probe table",
        probe_scanned.plan.table_root.as_bytes(),
    );
    digest_part(
        &mut digest,
        "probe snapshot",
        &probe_scanned.plan.snapshot_version.to_le_bytes(),
    );
    for probe in &probes {
        digest_part(&mut digest, "probe", &json("probe scan", probe)?);
    }
    digest_part(&mut digest, "join", spec.join_stage_id.as_bytes());
    digest_part(&mut digest, "spec", &json("join spec", &join_spec)?);
    digest_part(&mut digest, "limits", &json("broadcast limits", &limits)?);
    digest_part(&mut digest, "sink", &json("join sink", &join_sink)?);
    let max_build_bytes = spec.broadcast.max_build_bytes.min(limits.max_build_bytes);
    digest_part(
        &mut digest,
        "admission",
        &json(
            "broadcast admission",
            &(max_build_bytes, spec.broadcast.max_replicated_bytes),
        )?,
    );
    let plan = BroadcastJoinPlan {
        execution_id,
        plan_digest: sha256_hex(&digest),
        output_root: spec.output_root.clone(),
        spec: join_spec,
        limits,
        build,
        probe_table_root: probe_scanned.plan.table_root.clone(),
        probe_snapshot_version: probe_scanned.plan.snapshot_version,
        probe_stats: probe_scanned.plan.stats.clone(),
        probes,
        join_stage_id: spec.join_stage_id.clone(),
        empty_join,
        output_fingerprint,
        output_partitioning,
        exchange_limits: spec.exchange_limits.clone(),
        output_limits: spec.output_limits.clone(),
        join_sink,
        max_build_bytes,
        max_replicated_bytes: spec.broadcast.max_replicated_bytes,
    };
    // Every envelope must validate before anything is registered or dispatched.
    for index in 0..plan.build.tasks.len() {
        plan.build_envelope(index, 1, "plan-check", 1)?;
    }
    let seal = ObjectRefV3 {
        key: output
            .stage_seal(&plan.execution_id, &plan.build.stage_id)
            .map_err(|e| invalid(e.to_string()))?
            .object_key,
        bytes: 1,
        checksum: ChecksumV3::sha256("0".repeat(64)),
    };
    for index in 0..plan.probes.len() {
        plan.join_envelope(index, 1, "plan-check", 1, &seal)?;
    }
    for stage in [plan.build_stage_plan(), plan.join_stage_plan()] {
        stage
            .validate()
            .map_err(|e| invalid(format!("stage plan {}: {e}", stage.stage_id)))?;
    }
    Ok(plan)
}
