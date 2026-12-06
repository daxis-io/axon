//! Planning a two-stage partitioned aggregation over object storage (contract version 3,
//! workload 3 with remote reducers).
//!
//! [`ScanCoordinator::plan_reduce`] plans the scan exactly as [`ScanCoordinator::plan_scan`]
//! does (one pinned snapshot, row-group-granular tasks, the same task ids and placement) and
//! turns it into two stages of one execution, both under one output root:
//!
//! - **Stage 1 (`partial`)**: one `ScanToObjects` task per scan task, on the placement the scan
//!   planned (Workers or native), each with an `AggregateStateExchange` sink: its partial
//!   aggregate states routed by `axon-key-hash-v1` into `P` hash partitions over the group keys
//!   (a global aggregate has one group, so one partition and `Single` partitioning). The sink's
//!   fingerprint is the aggregate-state spec's (the aggregate plus the leaf's input types).
//! - **Stage 2 (`final`)**: one `RunPartition` `FinalAggregate` task per partition, native
//!   placement only, reading only its partition of stage 1's seal and writing finalized rows as
//!   Parquet parts of its own output partition (hash-partitioned by the group keys).
//!
//! A stage 2 envelope names stage 1's seal, so it is built only once stage 1 is sealed
//! ([`ReducePlan::final_envelope`]). The plan digest covers both stages; it never depends on
//! the seal.
use axon_scan_leaf::export::{
    agg_state_spec, DEFAULT_PART_TARGET_BYTES_NATIVE, DEFAULT_PART_TARGET_BYTES_WORKER,
};
use axon_scan_task::v3::{
    validate_id, AggStateSpecV3, FinalAggregateLimitsV3, ObjectRefV3, OperatorSpecV3, OutputKindV3,
    OutputRootV3, PartitionSchemeV3, PartitioningSpecV3, PlannedTaskV3, SealedInputRefV3,
    SinkLimitsV3, SinkSpecV3, StagePlanV3, TaskEnvelopeV3, TaskIdentityV3, TaskKindV3,
    CONTRACT_VERSION_V3, PARTITIONING_VERSION_V3,
};
use axon_scan_task::{
    KeyHashV2, OutputPartitioningV2, ScanTask, ScanTaskV1, ScanTaskV2, CONTRACT_VERSION_V2,
    MAX_OUTPUT_PARTITIONS,
};
use sha2::{Digest, Sha256};

use crate::export::EmptyExportTask;
use crate::{Placement, PlanError, PlanStats, ScanCoordinator, ScanRequest};

/// The default stage of partial aggregate states.
pub const PARTIAL_STAGE_ID: &str = "partial";
/// The default stage of the final reducers.
pub const FINAL_STAGE_ID: &str = "final";
/// The default largest input part a reducer reads.
pub const DEFAULT_REDUCER_PART_BYTES: u64 = 64 << 20;
/// The default reducer buffer (an input part and its decoded chunk, or the output encoder).
pub const DEFAULT_REDUCER_BUFFERED_BYTES: u64 = 256 << 20;

/// How a two-stage aggregation writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReduceSpec {
    /// The output root of both stages (a `location` root URL inside every executor's authorized
    /// output root).
    pub output_root: String,
    /// Hash partitions, one reducer each (1 through 4096). A global aggregate always uses one.
    pub partitions: u32,
    pub partial_stage_id: String,
    pub final_stage_id: String,
    /// Per-task caps of stage 1 (each invocation of each scan task).
    pub partial_limits: SinkLimitsV3,
    /// Per-reducer caps of stage 2's output.
    pub final_limits: SinkLimitsV3,
    /// Per-reducer caps; `None` takes `max_groups` and `max_distinct_values` from the request
    /// (the same per-reducer caps version 2 applies) and the default part and buffer bounds.
    pub reducer: Option<FinalAggregateLimitsV3>,
    /// Stage 1's part target; `None`: 4 MiB for Worker tasks, 32 MiB for native tasks.
    pub part_target_bytes: Option<u64>,
    /// The reducers' output part target; `None`: 32 MiB.
    pub reducer_part_target_bytes: Option<u64>,
}

impl ReduceSpec {
    pub fn new(output_root: impl Into<String>, partitions: u32) -> Self {
        Self {
            output_root: output_root.into(),
            partitions,
            partial_stage_id: PARTIAL_STAGE_ID.into(),
            final_stage_id: FINAL_STAGE_ID.into(),
            partial_limits: SinkLimitsV3 {
                max_parts: 10_000,
                max_open_partitions: 1,
                max_bytes: 16 << 30,
            },
            final_limits: SinkLimitsV3 {
                max_parts: 10_000,
                max_open_partitions: 1,
                max_bytes: 16 << 30,
            },
            reducer: None,
            part_target_bytes: None,
            reducer_part_target_bytes: None,
        }
    }
}

/// One stage 1 task: its scan (attempt 0 until a fence is granted), placement and sink.
#[derive(Debug, Clone, PartialEq)]
pub struct PartialTask {
    pub scan: ScanTaskV2,
    pub placement: Placement,
    pub sink: SinkSpecV3,
}

impl PartialTask {
    pub fn task_id(&self) -> &str {
        &self.scan.task_id
    }
}

/// One stage 2 reducer: always native placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReducerTask {
    pub task_id: String,
    pub partition: u32,
    pub sink: SinkSpecV3,
}

/// A planned two-stage aggregation.
#[derive(Debug, Clone, PartialEq)]
pub struct ReducePlan {
    pub execution_id: String,
    /// SHA-256 of both stages (every scan at attempt 0, every sink, the aggregate-state spec and
    /// the reducer caps).
    pub plan_digest: String,
    pub snapshot_version: u64,
    pub table_root: String,
    pub output_root: String,
    pub num_partitions: u32,
    pub spec: AggStateSpecV3,
    /// Stage 1's schema fingerprint ([`AggStateSpecV3::fingerprint`]).
    pub state_fingerprint: String,
    /// Stage 2's schema fingerprint (the finalized rows').
    pub output_fingerprint: String,
    pub partitioning: PartitioningSpecV3,
    pub partial_stage_id: String,
    pub final_stage_id: String,
    pub partial_limits: SinkLimitsV3,
    pub final_limits: SinkLimitsV3,
    pub reducer_limits: FinalAggregateLimitsV3,
    pub partial: Vec<PartialTask>,
    /// Stage 1's single known-empty task when the snapshot selects no files.
    pub empty: Option<EmptyExportTask>,
    pub reducers: Vec<ReducerTask>,
    pub stats: PlanStats,
}

impl ReducePlan {
    /// Stage 1's immutable plan.
    pub fn partial_stage_plan(&self) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: self.partial_stage_id.clone(),
            output_root: self.output_root.clone(),
            output: OutputKindV3::AggregateStateExchange,
            schema_fingerprint: self.state_fingerprint.clone(),
            partitioning: self.partitioning.clone(),
            limits: self.partial_limits.clone(),
            tasks: self
                .partial
                .iter()
                .map(|t| t.scan.task_id.clone())
                .chain(self.empty.iter().map(|e| e.task_id.clone()))
                .map(|task_id| PlannedTaskV3 {
                    task_id,
                    output_partition: None,
                })
                .collect(),
        }
    }

    /// Stage 2's immutable plan: one task per partition, each assigned its partition.
    pub fn final_stage_plan(&self) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: self.final_stage_id.clone(),
            output_root: self.output_root.clone(),
            output: OutputKindV3::ParquetExport,
            schema_fingerprint: self.output_fingerprint.clone(),
            partitioning: self.partitioning.clone(),
            limits: self.final_limits.clone(),
            tasks: self
                .reducers
                .iter()
                .map(|r| PlannedTaskV3 {
                    task_id: r.task_id.clone(),
                    output_partition: Some(r.partition),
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

    /// The envelope of stage 1 task `index` for one invocation of a granted `fence`.
    pub fn partial_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let task = self
            .partial
            .get(index)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no partial task {index}")))?;
        let mut scan = task.scan.clone();
        scan.attempt = u32::try_from(fence)
            .map_err(|_| PlanError::InvalidRequest(format!("fence {fence} exceeds u32")))?;
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: self.identity(&self.partial_stage_id, &scan.task_id, fence, invocation_id),
            deadline_at_ms,
            task: TaskKindV3::ScanToObjects {
                scan: Box::new(scan),
                sink: task.sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("partial task {index}: {e}")))?;
        Ok(envelope)
    }

    /// The envelope of reducer `index` for one invocation of a granted `fence`, reading stage 1
    /// through its seal `partial_seal`.
    pub fn final_envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
        partial_seal: &ObjectRefV3,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let reducer = self
            .reducers
            .get(index)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no reducer {index}")))?;
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: self.identity(&self.final_stage_id, &reducer.task_id, fence, invocation_id),
            deadline_at_ms,
            task: TaskKindV3::RunPartition {
                operator: OperatorSpecV3::FinalAggregate {
                    spec: self.spec.clone(),
                    partition: reducer.partition,
                    limits: self.reducer_limits.clone(),
                },
                inputs: vec![SealedInputRefV3 {
                    port: 0,
                    input_root: self.output_root.clone(),
                    stage_id: self.partial_stage_id.clone(),
                    partition: reducer.partition,
                    schema_fingerprint: self.state_fingerprint.clone(),
                    seal: partial_seal.clone(),
                }],
                output_partition: Some(reducer.partition),
                sink: reducer.sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("reducer {index}: {e}")))?;
        Ok(envelope)
    }
}

/// The version 2 shape of a planned aggregate task.
fn as_v2(task: ScanTask, limits: &axon_scan_task::TaskLimitsV2) -> ScanTaskV2 {
    match task {
        ScanTask::V2(task) => task,
        ScanTask::V1(task) => {
            let ScanTaskV1 {
                query_id,
                task_id,
                table,
                physical_schema,
                logical_schema,
                physical_predicate,
                files,
                projection,
                residual_filter,
                aggregate,
                ..
            } = task;
            ScanTaskV2 {
                contract_version: CONTRACT_VERSION_V2,
                query_id,
                task_id,
                attempt: 0,
                table,
                physical_schema,
                logical_schema,
                physical_predicate,
                files,
                projection,
                residual_filter,
                aggregate: aggregate.map(Into::into),
                output_partitioning: None,
                limits: limits.clone(),
            }
        }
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

impl ScanCoordinator {
    /// Plans `request`'s aggregate as two stages over object storage (see the module docs). The
    /// execution id is the request's `query_id`; `request.output_partitions` is ignored in favour
    /// of `spec.partitions`.
    pub async fn plan_reduce(
        &self,
        mut request: ScanRequest,
        spec: ReduceSpec,
    ) -> Result<ReducePlan, PlanError> {
        let invalid = |m: String| PlanError::InvalidRequest(m);
        let aggregate = request
            .aggregate
            .clone()
            .ok_or_else(|| invalid("a two-stage aggregation needs an aggregate".into()))?;
        for (field, id) in [
            ("query_id", request.query_id.as_str()),
            ("partial_stage_id", spec.partial_stage_id.as_str()),
            ("final_stage_id", spec.final_stage_id.as_str()),
        ] {
            validate_id(field, id).map_err(|e| invalid(e.to_string()))?;
        }
        if spec.partial_stage_id == spec.final_stage_id {
            return Err(invalid("the two stages need distinct ids".into()));
        }
        if !(1..=MAX_OUTPUT_PARTITIONS).contains(&spec.partitions) {
            return Err(invalid(format!(
                "partitions {} is outside 1..=4096",
                spec.partitions
            )));
        }
        let output = OutputRootV3::parse(&spec.output_root)
            .map_err(|e| invalid(format!("output root: {e}")))?;
        let grouped = !aggregate.group_by.is_empty();
        let num_partitions = if grouped { spec.partitions } else { 1 };
        let partitioning = if grouped {
            PartitioningSpecV3 {
                version: PARTITIONING_VERSION_V3,
                scheme: PartitionSchemeV3::Hash {
                    hash: KeyHashV2::AxonKeyHashV1,
                    columns: aggregate.group_by.clone(),
                    num_partitions,
                },
            }
        } else {
            PartitioningSpecV3::single()
        };
        request.output_partitions = grouped.then_some(num_partitions);
        let limits = request.limits.clone();
        let query_id = request.query_id.clone();
        let projection = request.projection.clone();
        let plan = self.plan_scan(request).await?;
        let table = axon_scan_task::location::TableRoot::parse(&plan.table_root)
            .map_err(|e| invalid(format!("table root: {e}")))?;
        if output.table_root().physically_overlaps(&table) {
            return Err(invalid(format!(
                "output root {} shares objects with table root {}",
                output.url(),
                table.url()
            )));
        }
        let output_partitioning = grouped.then_some(OutputPartitioningV2 {
            num_partitions,
            hash: KeyHashV2::AxonKeyHashV1,
        });
        // The aggregate-state spec comes from the plan's template, so it is known (and
        // fingerprinted) even when the snapshot selects no files.
        let probe = ScanTaskV2 {
            contract_version: CONTRACT_VERSION_V2,
            query_id: query_id.clone(),
            task_id: crate::export::EMPTY_TASK_ID.into(),
            attempt: 0,
            table: plan.template.table.clone(),
            physical_schema: plan.template.physical_schema.clone(),
            logical_schema: plan.template.logical_schema.clone(),
            physical_predicate: None,
            files: Vec::new(),
            projection,
            residual_filter: plan.template.residual_filter.clone(),
            aggregate: Some(aggregate.clone()),
            output_partitioning,
            limits: limits.clone(),
        };
        let state = agg_state_spec(&probe).map_err(|e| invalid(format!("aggregate state: {e}")))?;
        let state_fingerprint = state.fingerprint();
        let (output_schema, output_fingerprint) = axon_reduce_task::output_schema(&state)
            .map_err(|e| invalid(format!("final aggregate schema: {e}")))?;
        // The reducers' output partitioning must route the finalized rows (checked for every
        // plan, populated or empty, as an export's is).
        axon_scan_leaf::export::check_partitioning(&output_schema, &partitioning)
            .map_err(|e| invalid(format!("final aggregate partitioning: {e}")))?;
        let target = |placement: Placement| {
            spec.part_target_bytes.unwrap_or(match placement {
                Placement::Leaf => DEFAULT_PART_TARGET_BYTES_WORKER,
                Placement::Native => DEFAULT_PART_TARGET_BYTES_NATIVE,
            })
        };
        let partial_sink = |placement: Placement| SinkSpecV3 {
            output: OutputKindV3::AggregateStateExchange,
            output_root: spec.output_root.clone(),
            partitioning: partitioning.clone(),
            schema_fingerprint: state_fingerprint.clone(),
            part_target_bytes: target(placement).min(spec.partial_limits.max_bytes),
            limits: spec.partial_limits.clone(),
        };
        let mut partial = Vec::with_capacity(plan.tasks.len());
        for planned in plan.tasks {
            let mut scan = as_v2(planned.task, &limits);
            scan.output_partitioning = output_partitioning;
            partial.push(PartialTask {
                sink: partial_sink(planned.placement),
                placement: planned.placement,
                scan,
            });
        }
        let empty = partial.is_empty().then(|| EmptyExportTask {
            task_id: crate::export::EMPTY_TASK_ID.into(),
            sink: partial_sink(Placement::Leaf),
        });
        let reducers: Vec<ReducerTask> = (0..num_partitions)
            .map(|partition| ReducerTask {
                task_id: format!("reduce-{partition:05}"),
                partition,
                sink: SinkSpecV3 {
                    output: OutputKindV3::ParquetExport,
                    output_root: spec.output_root.clone(),
                    partitioning: partitioning.clone(),
                    schema_fingerprint: output_fingerprint.clone(),
                    part_target_bytes: spec
                        .reducer_part_target_bytes
                        .unwrap_or(DEFAULT_PART_TARGET_BYTES_NATIVE)
                        .min(spec.final_limits.max_bytes),
                    limits: spec.final_limits.clone(),
                },
            })
            .collect();
        let reducer_limits = spec.reducer.clone().unwrap_or(FinalAggregateLimitsV3 {
            max_groups: limits.max_groups,
            max_distinct_values: limits.max_distinct_values,
            max_part_bytes: DEFAULT_REDUCER_PART_BYTES,
            max_buffered_bytes: DEFAULT_REDUCER_BUFFERED_BYTES,
        });
        let json = |what: &str, value: &dyn erased::Json| {
            value.to_json().map_err(|source| PlanError::Serialize {
                what: what.into(),
                source,
            })
        };
        let mut digest = Vec::new();
        digest_part(&mut digest, "table", plan.table_root.as_bytes());
        digest_part(
            &mut digest,
            "snapshot",
            &plan.snapshot_version.to_le_bytes(),
        );
        digest_part(&mut digest, "partial", spec.partial_stage_id.as_bytes());
        digest_part(&mut digest, "final", spec.final_stage_id.as_bytes());
        digest_part(&mut digest, "spec", &json("aggregate-state spec", &state)?);
        digest_part(
            &mut digest,
            "reducer",
            &json("reducer limits", &reducer_limits)?,
        );
        for task in &partial {
            digest_part(
                &mut digest,
                "task",
                &json("partial task", &(&task.scan, &task.sink))?,
            );
        }
        if let Some(empty) = &empty {
            digest_part(
                &mut digest,
                "empty",
                &json("empty task", &(&empty.task_id, &empty.sink))?,
            );
        }
        for reducer in &reducers {
            digest_part(
                &mut digest,
                "reduce",
                &json(
                    "reducer",
                    &(&reducer.task_id, reducer.partition, &reducer.sink),
                )?,
            );
        }
        let plan = ReducePlan {
            execution_id: query_id,
            plan_digest: sha256_hex(&digest),
            snapshot_version: plan.snapshot_version,
            table_root: plan.table_root,
            output_root: spec.output_root,
            num_partitions,
            spec: state,
            state_fingerprint,
            output_fingerprint,
            partitioning,
            partial_stage_id: spec.partial_stage_id,
            final_stage_id: spec.final_stage_id,
            partial_limits: spec.partial_limits,
            final_limits: spec.final_limits,
            reducer_limits,
            partial,
            empty,
            reducers,
            stats: plan.stats,
        };
        // Every envelope must validate before anything is registered or dispatched.
        for index in 0..plan.partial.len() {
            plan.partial_envelope(index, 1, "plan-check", 1)?;
        }
        let seal = ObjectRefV3 {
            key: output
                .stage_seal(&plan.execution_id, &plan.partial_stage_id)
                .map_err(|e| invalid(e.to_string()))?
                .object_key,
            bytes: 1,
            checksum: axon_scan_task::v3::ChecksumV3::sha256("0".repeat(64)),
        };
        for index in 0..plan.reducers.len() {
            plan.final_envelope(index, 1, "plan-check", 1, &seal)?;
        }
        for stage in [plan.partial_stage_plan(), plan.final_stage_plan()] {
            stage
                .validate()
                .map_err(|e| invalid(format!("stage plan {}: {e}", stage.stage_id)))?;
        }
        Ok(plan)
    }
}

/// Serialization of the digest's inputs through one object-safe call.
mod erased {
    pub trait Json {
        fn to_json(&self) -> Result<Vec<u8>, serde_json::Error>;
    }

    impl<T: serde::Serialize> Json for T {
        fn to_json(&self) -> Result<Vec<u8>, serde_json::Error> {
            serde_json::to_vec(self)
        }
    }
}
