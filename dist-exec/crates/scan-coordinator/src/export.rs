//! Planning a manifest-only Parquet export (contract version 3, workload 4).
//!
//! [`ScanCoordinator::plan_export`] plans the scan exactly as [`ScanCoordinator::plan_scan`]
//! does (one pinned snapshot, row-group-granular tasks, the same task ids and placement) and
//! turns every task into the version 2 scan a `ScanToObjects` envelope carries, plus one
//! [`SinkSpecV3`] per task: the export's output root, partitioning, caps and schema
//! fingerprint, and a part target of 4 MiB for Worker (leaf) tasks and 32 MiB for native tasks
//! unless the spec fixes one. The fingerprint is the leaf's own output schema
//! ([`axon_scan_leaf::export::export_fingerprint`]), so a leaf refuses a task whose sink does not
//! describe what it will write.
//!
//! The plan is bounded by tasks, never by output: the coordinator later holds one receipt
//! reference per task and a seal, whatever the export writes.
use axon_scan_leaf::export::{
    check_export_partitioning, export_fingerprint, DEFAULT_PART_TARGET_BYTES_NATIVE,
    DEFAULT_PART_TARGET_BYTES_WORKER,
};
use axon_scan_task::v3::{
    validate_id, OutputKindV3, OutputRootV3, PartitioningSpecV3, PlannedTaskV3, SinkLimitsV3,
    SinkSpecV3, StagePlanV3, TaskEnvelopeV3, TaskIdentityV3, TaskKindV3, CONTRACT_VERSION_V3,
};
use axon_scan_task::{ScanTask, ScanTaskV1, ScanTaskV2, CONTRACT_VERSION_V2};
use sha2::{Digest, Sha256};

use crate::{Placement, PlanError, PlanStats, ScanCoordinator, ScanRequest};

/// The default stage of an export.
pub const EXPORT_STAGE_ID: &str = "export";

/// Where and how an export writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportSpec {
    /// The output root (a `location` root URL). Executors accept it only inside their
    /// configured authorized output root.
    pub output_root: String,
    pub partitioning: PartitioningSpecV3,
    /// `None`: 4 MiB for leaf tasks, 32 MiB for native tasks.
    pub part_target_bytes: Option<u64>,
    /// Per-task caps (each invocation of each task).
    pub limits: SinkLimitsV3,
    /// The stage id ([`EXPORT_STAGE_ID`] by default).
    pub stage_id: String,
}

impl ExportSpec {
    pub fn new(output_root: impl Into<String>, partitioning: PartitioningSpecV3) -> Self {
        Self {
            output_root: output_root.into(),
            partitioning,
            part_target_bytes: None,
            limits: SinkLimitsV3 {
                max_parts: 10_000,
                max_open_partitions: 64,
                max_bytes: 64 << 30,
            },
            stage_id: EXPORT_STAGE_ID.into(),
        }
    }
}

/// One export task: its scan (attempt 0 until an attempt is granted), placement and sink.
#[derive(Debug, Clone, PartialEq)]
pub struct ExportTask {
    pub scan: ScanTaskV2,
    pub placement: Placement,
    pub sink: SinkSpecV3,
}

impl ExportTask {
    pub fn task_id(&self) -> &str {
        &self.scan.task_id
    }
}

/// The task id of a known-empty export's single task.
pub const EMPTY_TASK_ID: &str = "empty";

/// The single task of an export whose snapshot selects no files (an empty table, or a predicate
/// that prunes every file). Its output is known to be empty: the coordinator completes it itself
/// by writing an empty receipt (zero parts) through the commit protocol's writer, then accepts,
/// seals and publishes it like any task, so the export still publishes a verified zero-row
/// result.
#[derive(Debug, Clone, PartialEq)]
pub struct EmptyExportTask {
    pub task_id: String,
    pub sink: SinkSpecV3,
}

/// A planned export: one stage of `ScanToObjects` tasks, or one known-empty task.
#[derive(Debug, Clone, PartialEq)]
pub struct ExportPlan {
    pub execution_id: String,
    /// SHA-256 of the plan (every task's scan at attempt 0 and its sink).
    pub plan_digest: String,
    pub stage_id: String,
    pub snapshot_version: u64,
    pub table_root: String,
    pub output_root: String,
    pub schema_fingerprint: String,
    pub partitioning: PartitioningSpecV3,
    /// Every task's sink caps; the stage plan carries them and acceptance enforces them.
    pub limits: SinkLimitsV3,
    pub tasks: Vec<ExportTask>,
    /// Set exactly when `tasks` is empty.
    pub empty: Option<EmptyExportTask>,
    pub stats: PlanStats,
}

impl ExportPlan {
    /// The immutable stage plan the coordinator registers before any attempt.
    pub fn stage_plan(&self) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: self.stage_id.clone(),
            output_root: self.output_root.clone(),
            output: OutputKindV3::ParquetExport,
            schema_fingerprint: self.schema_fingerprint.clone(),
            partitioning: self.partitioning.clone(),
            limits: self.limits.clone(),
            tasks: self
                .tasks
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

    /// The envelope of task `index` for one invocation of a granted `fence`.
    pub fn envelope(
        &self,
        index: usize,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let task = self
            .tasks
            .get(index)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no export task {index}")))?;
        let mut scan = task.scan.clone();
        scan.attempt = u32::try_from(fence)
            .map_err(|_| PlanError::InvalidRequest(format!("fence {fence} exceeds u32")))?;
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: TaskIdentityV3 {
                execution_id: self.execution_id.clone(),
                plan_digest: self.plan_digest.clone(),
                stage_id: self.stage_id.clone(),
                task_id: scan.task_id.clone(),
                fence,
                invocation_id: invocation_id.into(),
            },
            deadline_at_ms,
            task: TaskKindV3::ScanToObjects {
                scan: Box::new(scan),
                sink: task.sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("export task {index}: {e}")))?;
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

impl ScanCoordinator {
    /// Plans a manifest-only Parquet export of `request`'s rows (no aggregate, no output
    /// partitions). The execution id is the request's `query_id`.
    pub async fn plan_export(
        &self,
        request: ScanRequest,
        spec: ExportSpec,
    ) -> Result<ExportPlan, PlanError> {
        let invalid = |m: String| PlanError::InvalidRequest(m);
        if request.aggregate.is_some() || request.output_partitions.is_some() {
            return Err(invalid(
                "an export writes rows: no aggregate and no output partitions".into(),
            ));
        }
        for (field, id) in [
            ("query_id", request.query_id.as_str()),
            ("stage_id", spec.stage_id.as_str()),
        ] {
            validate_id(field, id).map_err(|e| invalid(e.to_string()))?;
        }
        OutputRootV3::parse(&spec.output_root)
            .map_err(|e| invalid(format!("export output root: {e}")))?;
        let limits = request.limits.clone();
        let query_id = request.query_id.clone();
        let projection = request.projection.clone();
        let plan = self.plan_scan(request).await?;
        // The output may not share objects with the table under any spelling (`s3://` and
        // `r2://` name the same bucket).
        let output = OutputRootV3::parse(&spec.output_root)
            .map_err(|e| invalid(format!("export output root: {e}")))?;
        let table = axon_scan_task::location::TableRoot::parse(&plan.table_root)
            .map_err(|e| invalid(format!("table root: {e}")))?;
        if output.table_root().physically_overlaps(&table) {
            return Err(invalid(format!(
                "export output root {} shares objects with table root {}",
                output.url(),
                table.url()
            )));
        }
        let sink_for = |placement: Placement| {
            let mut sink = SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: spec.output_root.clone(),
                partitioning: spec.partitioning.clone(),
                schema_fingerprint: String::new(),
                part_target_bytes: spec.part_target_bytes.unwrap_or(match placement {
                    Placement::Leaf => DEFAULT_PART_TARGET_BYTES_WORKER,
                    Placement::Native => DEFAULT_PART_TARGET_BYTES_NATIVE,
                }),
                limits: spec.limits.clone(),
            };
            sink.part_target_bytes = sink.part_target_bytes.min(sink.limits.max_bytes);
            sink
        };
        // The output schema comes from the plan's template, so it is known (and fingerprinted)
        // even when the snapshot selects no files.
        let probe = ScanTaskV2 {
            contract_version: CONTRACT_VERSION_V2,
            query_id: query_id.clone(),
            task_id: EMPTY_TASK_ID.into(),
            attempt: 0,
            table: plan.template.table.clone(),
            physical_schema: plan.template.physical_schema.clone(),
            logical_schema: plan.template.logical_schema.clone(),
            physical_predicate: None,
            files: Vec::new(),
            projection,
            residual_filter: plan.template.residual_filter.clone(),
            aggregate: None,
            output_partitioning: None,
            limits: limits.clone(),
        };
        let mut empty_sink = sink_for(Placement::Leaf);
        // The partitioning is checked against the output schema before the plan branches on
        // its task count: an invalid spec fails the same way for populated, empty and fully
        // pruned inputs.
        check_export_partitioning(&probe, &empty_sink)
            .map_err(|e| invalid(format!("export partitioning: {e}")))?;
        let fingerprint = export_fingerprint(&probe, &empty_sink)
            .map_err(|e| invalid(format!("export schema: {e}")))?;
        empty_sink.schema_fingerprint = fingerprint.clone();
        let empty = plan.tasks.is_empty().then(|| EmptyExportTask {
            task_id: EMPTY_TASK_ID.into(),
            sink: empty_sink,
        });
        let mut tasks = Vec::with_capacity(plan.tasks.len());
        for planned in plan.tasks {
            let scan = match planned.task {
                ScanTask::V1(task) => as_v2(task, &limits),
                ScanTask::V2(_) => {
                    return Err(PlanError::Internal(
                        "a row plan produced a version 2 task".into(),
                    ))
                }
            };
            let mut sink = sink_for(planned.placement);
            sink.schema_fingerprint = fingerprint.clone();
            tasks.push(ExportTask {
                scan,
                placement: planned.placement,
                sink,
            });
        }
        let schema_fingerprint = fingerprint;
        let mut digest_input = Vec::new();
        for (what, bytes) in [
            ("table", plan.table_root.as_bytes().to_vec()),
            ("stage", spec.stage_id.as_bytes().to_vec()),
            ("snapshot", plan.snapshot_version.to_le_bytes().to_vec()),
        ] {
            digest_input.extend_from_slice(what.as_bytes());
            digest_input.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            digest_input.extend_from_slice(&bytes);
        }
        for task in &tasks {
            let json = serde_json::to_vec(&(&task.scan, &task.sink)).map_err(|source| {
                PlanError::Serialize {
                    what: "export task".into(),
                    source,
                }
            })?;
            digest_input.extend_from_slice(&(json.len() as u64).to_le_bytes());
            digest_input.extend_from_slice(&json);
        }
        if let Some(empty) = &empty {
            let json = serde_json::to_vec(&(&empty.task_id, &empty.sink)).map_err(|source| {
                PlanError::Serialize {
                    what: "empty export task".into(),
                    source,
                }
            })?;
            digest_input.extend_from_slice(b"empty");
            digest_input.extend_from_slice(&(json.len() as u64).to_le_bytes());
            digest_input.extend_from_slice(&json);
        }
        let execution_id = query_id;
        let export = ExportPlan {
            execution_id,
            plan_digest: sha256_hex(&digest_input),
            stage_id: spec.stage_id,
            snapshot_version: plan.snapshot_version,
            table_root: plan.table_root,
            output_root: spec.output_root,
            schema_fingerprint,
            partitioning: spec.partitioning,
            limits: spec.limits,
            tasks,
            empty,
            stats: plan.stats,
        };
        // Every envelope must validate (output root not overlapping the table, partition
        // columns projected, ids) before anything is dispatched.
        for index in 0..export.tasks.len() {
            export.envelope(index, 1, "plan-check", 1)?;
        }
        export
            .stage_plan()
            .validate()
            .map_err(|e| invalid(format!("stage plan: {e}")))?;
        Ok(export)
    }
}
