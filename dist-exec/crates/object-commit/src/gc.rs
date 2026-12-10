//! Garbage collection of attempts that can never be accepted.
//!
//! GC lists one stage's **data** prefix (the only use of listing in the protocol); coordinator
//! records live under `_control/` and are never listed. It deletes an object only when all of
//! these hold:
//!
//! - the stage is owned: the execution record lists it, and the stage plan names this execution,
//!   stage, plan digest and this exact root;
//! - the object is a canonical attempt object (receipt, manifest page or part at exactly the key
//!   this root derives for it) of a **planned** task; anything else, including an unplanned
//!   task's prefix or a nested root's objects, is foreign and preserved;
//! - the task's fence record exists and names this execution, plan, stage and task;
//! - the attempt can never be accepted: it lost to the frozen winner, its fence is below the
//!   record's current fence, or the task was closed;
//! - the record's latest lease has expired by more than the clock-skew allowance (a durable
//!   cutoff from the record, not a caller-supplied age).
//!
//! It never deletes a winner's objects, a seal or a record, and keeps attempts at a task's current
//! fence while the task is open and unwon (they may still win). Deleting is idempotent, so GC can
//! rerun or race another GC. Expiring whole executions is a separate, later policy.
use std::collections::BTreeMap;

use axon_scan_task::v3::{
    ExecutionRecordV3, OutputRootV3, StageObjectV3, StagePlanV3, TaskFenceRecordV3,
    ValidationErrorV3,
};

use crate::clock::Clock;
use crate::doc::{self, Document, DocumentError};
use crate::store::{get_retrying, CommitStore, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcOptions {
    /// How far the collector's clock may run ahead of the coordinators' clocks.
    pub max_clock_skew_ms: u64,
    /// Report what would be deleted without deleting anything.
    pub dry_run: bool,
}

/// What a sweep found. `deleted` lists the keys deleted (or, in a dry run, that would be).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcReport {
    pub dry_run: bool,
    pub listed: usize,
    /// The winners' objects.
    pub protected: usize,
    /// Attempts that may still win: the current fence of an open, unwon task.
    pub pending: usize,
    /// Collectable, but the task's latest lease (plus the skew allowance) has not expired.
    pub leased: usize,
    /// Not ours to judge: non-canonical keys, unplanned tasks, nested roots, missing or foreign
    /// records.
    pub foreign: usize,
    pub deleted: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GcError {
    #[error(transparent)]
    Invalid(#[from] ValidationErrorV3),
    #[error(transparent)]
    Document(#[from] DocumentError),
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The stage is not provably owned by this execution under this root; nothing is deleted.
    #[error("refusing to sweep: {0}")]
    NotOwned(&'static str),
}

enum Verdict {
    Protected,
    Pending,
    Collectable { lease_ends_at_ms: u64 },
    Foreign,
}

async fn read<S: CommitStore + ?Sized, T: Document>(
    store: &S,
    key: &str,
) -> Result<Option<T>, GcError> {
    match get_retrying(store, key, T::MAX_BYTES, 3).await? {
        Some(object) => Ok(Some(doc::decode(key, &object.bytes)?)),
        None => Ok(None),
    }
}

/// Sweeps one stage of one execution under `root`. `clock` must share the coordinators' time
/// base (milliseconds since the Unix epoch).
pub async fn sweep_stage<S: CommitStore + ?Sized>(
    store: &S,
    root: &OutputRootV3,
    clock: &dyn Clock,
    execution_id: &str,
    stage_id: &str,
    options: GcOptions,
) -> Result<GcReport, GcError> {
    let execution: ExecutionRecordV3 =
        read(store, &root.execution_record(execution_id)?.object_key)
            .await?
            .ok_or(GcError::NotOwned("the execution record is missing"))?;
    if execution.execution_id != execution_id || !execution.stages.iter().any(|s| s == stage_id) {
        return Err(GcError::NotOwned(
            "the stage is not registered by the execution",
        ));
    }
    let plan: StagePlanV3 = read(store, &root.stage_plan(execution_id, stage_id)?.object_key)
        .await?
        .ok_or(GcError::NotOwned("the stage plan is missing"))?;
    if plan.execution_id != execution_id
        || plan.stage_id != stage_id
        || plan.plan_digest != execution.plan_digest
        || OutputRootV3::parse(&plan.output_root).ok().as_ref() != Some(root)
    {
        return Err(GcError::NotOwned(
            "the stage plan names another execution, plan or root",
        ));
    }
    let mut report = GcReport {
        dry_run: options.dry_run,
        ..GcReport::default()
    };
    let listed = store
        .list(&root.stage_prefix(execution_id, stage_id)?)
        .await?;
    report.listed = listed.len();
    let now = clock.now_ms();
    let mut records: BTreeMap<String, Option<TaskFenceRecordV3>> = BTreeMap::new();
    for object in listed {
        let verdict = match root.classify(execution_id, stage_id, &object.key) {
            Some(StageObjectV3::Attempt {
                task_id,
                fence,
                invocation_id,
                ..
            }) if plan.task(&task_id).is_some() => {
                if !records.contains_key(&task_id) {
                    let key = root
                        .task_fence(execution_id, stage_id, &task_id)?
                        .object_key;
                    let record: Option<TaskFenceRecordV3> = read(store, &key).await?;
                    let record = record.filter(|r| {
                        r.is_for(execution_id, &execution.plan_digest, stage_id, &task_id)
                    });
                    records.insert(task_id.clone(), record);
                }
                match records.get(&task_id).and_then(Option::as_ref) {
                    None => Verdict::Foreign,
                    Some(record) => {
                        let lease_ends_at_ms = record
                            .max_lease_expires_at_ms
                            .saturating_add(options.max_clock_skew_ms);
                        match &record.winner {
                            Some(w) if w.fence == fence && w.invocation_id == invocation_id => {
                                Verdict::Protected
                            }
                            Some(_) => Verdict::Collectable { lease_ends_at_ms },
                            None if record.closed.is_some() || fence < record.fence => {
                                Verdict::Collectable { lease_ends_at_ms }
                            }
                            None => Verdict::Pending,
                        }
                    }
                }
            }
            _ => Verdict::Foreign,
        };
        match verdict {
            Verdict::Protected => report.protected += 1,
            Verdict::Pending => report.pending += 1,
            Verdict::Foreign => report.foreign += 1,
            Verdict::Collectable { lease_ends_at_ms } if now < lease_ends_at_ms => {
                report.leased += 1
            }
            Verdict::Collectable { .. } => {
                if !options.dry_run {
                    store.delete(&object.key).await?;
                }
                report.deleted.push(object.key);
            }
        }
    }
    report.deleted.sort();
    Ok(report)
}
