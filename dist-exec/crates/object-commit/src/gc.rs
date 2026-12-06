//! Garbage collection of losing and superseded attempts.
//!
//! GC lists one stage prefix (the only use of listing in the protocol) and deletes an attempt's
//! objects only when that attempt can **never** be accepted, judged from the CAS-protected task
//! records, and only once the object is older than the lease plus a grace period:
//!
//! - a **loser**: the task's winner is frozen and this is another invocation;
//! - **superseded**: the attempt's fence is below the task's current fence (accept rejects stale
//!   fences, and fences only grow);
//! - an **orphan**: the task is not in the immutable stage plan (accept rejects unplanned tasks).
//!
//! It never deletes the accepted winner's objects, the seal, the stage plan or any task record,
//! and it keeps attempts at a task's current fence while the task has no winner (they may still
//! win), attempts at fences never granted, unknown objects, and everything in a stage without a
//! plan. Deleting is idempotent, so GC can rerun or race another GC. Expiring whole executions
//! (scratch older than the maximum recovery time) is a separate, later policy.
use std::collections::BTreeMap;

use axon_scan_task::v3::{
    OutputRootV3, StageObjectV3, StagePlanV3, TaskFenceRecordV3, ValidationErrorV3,
};

use crate::clock::Clock;
use crate::doc::{self, DocumentError};
use crate::store::{get_retrying, CommitStore, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcOptions {
    pub lease_ms: u64,
    pub grace_ms: u64,
    /// Report what would be deleted without deleting anything.
    pub dry_run: bool,
}

/// What a sweep found. `deleted` lists the keys deleted (or, in a dry run, that would be).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcReport {
    pub dry_run: bool,
    pub listed: usize,
    /// Records, the seal and the winners' objects.
    pub protected: usize,
    /// Attempts that may still win: the current fence without a winner, or a fence never granted.
    pub pending: usize,
    /// Collectable but younger than lease + grace.
    pub young: usize,
    /// Objects GC does not recognise, or in a task whose record is missing.
    pub unknown: usize,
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
}

enum Verdict {
    Protected,
    Pending,
    Collectable,
    Unknown,
}

/// Sweeps one stage of one execution under `root`.
pub async fn sweep_stage<S: CommitStore + ?Sized>(
    store: &S,
    root: &OutputRootV3,
    clock: &dyn Clock,
    execution_id: &str,
    stage_id: &str,
    options: GcOptions,
) -> Result<GcReport, GcError> {
    let retries = 3;
    let mut report = GcReport {
        dry_run: options.dry_run,
        ..GcReport::default()
    };
    let prefix = root.stage_prefix(execution_id, stage_id)?;
    let listed = store.list(&prefix).await?;
    report.listed = listed.len();
    let plan_key = root.stage_plan(execution_id, stage_id)?.object_key;
    let plan: Option<StagePlanV3> = match get_retrying(store, &plan_key, retries).await? {
        Some(object) => Some(doc::decode(&plan_key, &object.bytes)?),
        None => None,
    };
    let now = clock.now_ms();
    let cutoff = options.lease_ms.saturating_add(options.grace_ms);
    let mut records: BTreeMap<String, Option<TaskFenceRecordV3>> = BTreeMap::new();
    for object in listed {
        let verdict = match root.classify(execution_id, stage_id, &object.key) {
            None | Some(StageObjectV3::Unknown) => Verdict::Unknown,
            Some(StageObjectV3::StagePlan | StageObjectV3::StageSeal) => Verdict::Protected,
            Some(StageObjectV3::TaskFence { .. }) => Verdict::Protected,
            Some(StageObjectV3::Attempt {
                task_id,
                fence,
                invocation_id,
                ..
            }) => match &plan {
                None => Verdict::Unknown,
                Some(plan) if !plan.tasks.contains(&task_id) => Verdict::Collectable,
                Some(_) => {
                    if !records.contains_key(&task_id) {
                        let key = root
                            .task_fence(execution_id, stage_id, &task_id)?
                            .object_key;
                        let record = match get_retrying(store, &key, retries).await? {
                            Some(object) => Some(doc::decode(&key, &object.bytes)?),
                            None => None,
                        };
                        records.insert(task_id.clone(), record);
                    }
                    match records.get(&task_id).and_then(Option::as_ref) {
                        None => Verdict::Unknown,
                        Some(record) => match &record.winner {
                            Some(w) if w.fence == fence && w.invocation_id == invocation_id => {
                                Verdict::Protected
                            }
                            Some(_) => Verdict::Collectable,
                            None if fence < record.fence => Verdict::Collectable,
                            None => Verdict::Pending,
                        },
                    }
                }
            },
        };
        match verdict {
            Verdict::Protected => report.protected += 1,
            Verdict::Pending => report.pending += 1,
            Verdict::Unknown => report.unknown += 1,
            Verdict::Collectable if object.last_modified_ms.saturating_add(cutoff) > now => {
                report.young += 1
            }
            Verdict::Collectable => {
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
