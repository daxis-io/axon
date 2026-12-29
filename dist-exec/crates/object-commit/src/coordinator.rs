//! The coordinator side: execution, stage and task records, all kept in the store.
//!
//! See the crate README's "State machine and invariants" for the normative description. In
//! short, every visibility-changing transition commits in one store operation, and closing
//! (cancellation or deadline expiry) is two-phase: an atomic decision, then fencing of every
//! object an accept or seal commits on, before it returns:
//!
//! - **accept** commits by a CAS on the task's fence record, after verifying the receipt, the
//!   whole page chain and every part. The CAS succeeds only at the current fence, with no winner,
//!   while the task is not closed and before the deadline (checked at the commit, with a
//!   clock-skew allowance).
//! - **seal** commits by creating the stage outcome object, which is create-only: closing creates
//!   a closure tombstone there, so a stage is sealed or closed, never both.
//! - **publish**, **cancel** and **deadline expiry** decide by a CAS on the execution record from
//!   `Running`, so exactly one terminal state wins. Closing then CASes every unwon task record to
//!   `closed` and tombstones every undecided stage before marking the record `fenced` and
//!   returning. While it is closing, an accept or seal that passed its checks earlier may still
//!   land, but nothing can be published; every later accept or seal returns the task's or stage's
//!   decided outcome (closing it if needed); once `cancel`/`expire_deadline` returns, nothing more
//!   commits.
//!
//! A restarted coordinator continues from the store alone. A live run may keep a bounded copy
//! of its immutable plans. A per-task record (rather than one record for the
//! whole execution) keeps acceptance off a single hot key: R2 and S3 rate-limit writes to one
//! object, and one record holding every winner would grow with the task count.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

use axon_scan_task::v3::{
    ClosureV3, CompletionReceiptRefV3, CompletionReceiptV3, ExecutionRecordV3, ExecutionStateV3,
    ObjectRefV3, OutputRootV3, SealTotalsV3, StageClosedV3, StagePlanV3, StageSealV3,
    StageWinnerV3, TaskFenceRecordV3, TaskIdentityV3, ValidationErrorV3, CONTRACT_VERSION_V3,
    MAX_ID_BYTES_V3, MAX_REASON_BYTES_V3, MAX_STAGES_V3,
};
use bytes::Bytes;
use futures::{stream, StreamExt};

use crate::checksum::object_ref;
use crate::clock::Clock;
use crate::doc::{self, Document, DocumentError};
use crate::store::{
    create_immutable, get_retrying, CommitStore, CreateError, ETag, PutIfAbsent, PutIfMatch,
    StoreError,
};
use crate::verify::{
    self, Expected, ManifestWalk, PartInspector, VerifyError, DEFAULT_MAX_PART_BYTES,
};

/// Coordinator tuning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoordinatorOptions {
    /// How long a granted attempt may run.
    pub lease_ms: u64,
    /// Compare-and-swap rounds before [`CoordError::Contention`].
    pub cas_rounds: u32,
    /// Retries of an ambiguous read or create.
    pub retries: u32,
    /// Unique per coordinator process incarnation: every fence grant is identified as
    /// `<instance_id>:<ms>:<sequence>`. Required (1..=128 bytes); native callers can use
    /// [`crate::native::random_instance_id`] (128 random bits).
    pub instance_id: String,
    /// The clock-skew allowance: a commit fails closed when `now + clock_skew_ms >= deadline`.
    pub clock_skew_ms: u64,
    /// The largest part acceptance reads (the per-part read budget).
    pub max_part_bytes: u64,
}

impl CoordinatorOptions {
    /// Defaults for everything but the required, incarnation-unique `instance_id`.
    pub fn new(instance_id: impl Into<String>) -> Self {
        Self {
            lease_ms: 120_000,
            cas_rounds: 32,
            retries: 3,
            instance_id: instance_id.into(),
            clock_skew_ms: 1_000,
            max_part_bytes: DEFAULT_MAX_PART_BYTES,
        }
    }
}

/// The longest coordinator instance id, in bytes.
pub const MAX_INSTANCE_ID_BYTES: usize = 128;

/// How many missing tasks a [`CoordError::StageIncomplete`] names.
pub const MISSING_TASKS_REPORTED: usize = 16;

/// Grant ids are unique within the process even for coordinators sharing an instance id.
static GRANT_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CoordError {
    #[error(transparent)]
    Invalid(#[from] ValidationErrorV3),
    #[error(transparent)]
    Document(#[from] DocumentError),
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Acceptance or publication verification rejected stored data.
    #[error("rejected: {0}")]
    Rejected(#[from] VerifyError),
    #[error("{what} {key} does not exist")]
    Missing { what: &'static str, key: String },
    #[error("{what} {key} already exists with different content")]
    Conflict { what: &'static str, key: String },
    #[error("the stage plan's output root {plan} is not this coordinator's root {coordinator}")]
    WrongRoot { plan: String, coordinator: String },
    #[error("the execution is already terminal: {0:?}")]
    ExecutionTerminal(ExecutionStateV3),
    #[error("the deadline has not passed yet")]
    DeadlineNotReached,
    #[error("the deadline {deadline_at_ms} has passed (now {now_ms}, skew allowance included)")]
    DeadlinePassed { deadline_at_ms: u64, now_ms: u64 },
    #[error("stage {0} is not registered in the execution record")]
    UnregisteredStage(String),
    #[error("an execution registers at most 256 stages")]
    TooManyStages,
    #[error("task {task_id} is not planned in stage {stage_id}")]
    UnplannedTask { stage_id: String, task_id: String },
    #[error("fence {presented} is stale; the task is at fence {current}")]
    StaleFence { presented: u64, current: u64 },
    #[error("fence {presented} was never granted; the task is at fence {current}")]
    FutureFence { presented: u64, current: u64 },
    #[error("the task's fence cannot advance past u64::MAX")]
    FenceExhausted,
    #[error("the task already has a winner; no new attempt is granted")]
    TaskAlreadyAccepted { winner: Box<StageWinnerV3> },
    #[error("another invocation already won the task")]
    NotWinner { winner: Box<StageWinnerV3> },
    #[error("the task was closed ({0:?})")]
    TaskClosed(ClosureV3),
    #[error("the stage was closed ({0:?})")]
    StageClosed(ClosureV3),
    #[error("{missing} planned task(s) have no winner, e.g. {examples:?}")]
    StageIncomplete {
        missing: usize,
        examples: Vec<String>,
    },
    #[error("seal {key} is rejected: {reason}")]
    SealMismatch { key: String, reason: &'static str },
    #[error("the outcome of the write to {key} is unknown: another grant holds the record")]
    Unresolved { key: String },
    #[error("the coordinator instance id must be 1..=128 bytes")]
    InvalidInstanceId,
    #[error("{key} is still contended after the maximum compare-and-swap rounds")]
    Contention { key: String },
}

/// A granted attempt: dispatch it with [`AttemptGrant::identity`] and a fresh invocation id per
/// copy sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptGrant {
    pub execution_id: String,
    pub plan_digest: String,
    pub stage_id: String,
    pub task_id: String,
    pub fence: u64,
    pub grant_id: String,
    pub lease_expires_at_ms: u64,
}

impl AttemptGrant {
    pub fn identity(&self, invocation_id: impl Into<String>) -> TaskIdentityV3 {
        TaskIdentityV3 {
            execution_id: self.execution_id.clone(),
            plan_digest: self.plan_digest.clone(),
            stage_id: self.stage_id.clone(),
            task_id: self.task_id.clone(),
            fence: self.fence,
            invocation_id: invocation_id.into(),
        }
    }
}

/// The task's winner after [`Coordinator::accept`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Acceptance {
    pub winner: StageWinnerV3,
    /// False when this exact invocation had already been accepted (a duplicate delivery, a
    /// resolved lost acknowledgement, or a coordinator restart).
    pub newly_accepted: bool,
}

enum Step<T, R> {
    Done(R),
    Write(T, R),
}

/// What a CAS step knows about this call's earlier write whose outcome is unknown.
struct Pending<'p, T> {
    /// The record this call last tried to write after an ambiguous `put_if_match`. It stays set
    /// for the rest of the call, even across a retry that fails its precondition.
    write: Option<&'p T>,
    /// True when the record still has the ETag that write was conditioned on: it did not land.
    unchanged: bool,
}

fn cancellation_reason(reason: &str) -> &str {
    &reason[..reason.floor_char_boundary(MAX_REASON_BYTES_V3)]
}

// Keep small plans only. A full-sized stage plan can be 8 MiB. The key includes the
// coordinator root, execution and stage. The digest binds it to the registered run.
const REUSED_PLAN_BYTES: usize = 16 << 10;
struct RegisteredPlan {
    key: Box<str>,
    digest: Box<str>,
    bytes: Box<[u8]>,
}

/// The coordinator for executions under one output root.
pub struct Coordinator<'a, S: CommitStore + ?Sized> {
    store: &'a S,
    root: OutputRootV3,
    clock: &'a dyn Clock,
    inspector: &'a dyn PartInspector,
    options: CoordinatorOptions,
    seal_reads: usize,
    paired_io: bool,
    registered_plans: Option<OnceLock<Vec<RegisteredPlan>>>,
}

impl<'a, S: CommitStore + ?Sized> Coordinator<'a, S> {
    /// `inspector` reads parts' declared schema fingerprints during acceptance.
    pub fn new(
        store: &'a S,
        root: OutputRootV3,
        clock: &'a dyn Clock,
        inspector: &'a dyn PartInspector,
        options: CoordinatorOptions,
    ) -> Self {
        Self {
            store,
            root,
            clock,
            inspector,
            options,
            seal_reads: 1,
            paired_io: false,
            registered_plans: None,
        }
    }

    /// Opt in to reading independent task fences concurrently during seal and
    /// publication. Default one. Bound the window to four 16 KiB documents.
    /// Reads use the same store, retries and checks as a single task read.
    pub fn with_seal_reads(mut self, width: usize) -> Self {
        self.seal_reads = width.clamp(1, 4);
        self
    }

    /// Overlap independent metadata reads on grants and acceptance, and
    /// fetch adjacent parts together only if they share one part budget.
    /// Each operation has at most two requests in flight. No background work.
    pub fn with_paired_io(mut self, enabled: bool) -> Self {
        self.paired_io = enabled;
        self
    }

    /// For a coordinator dedicated to one reduction, retain canonical bytes of at most
    /// two create-only plans (16 KiB each) after successful paired registration.
    /// Requires the protocol's immutable stage plan keys. Only acceptance and building
    /// a new seal may reuse them. Recovery, publication and closure read from storage.
    /// Off by default. No execution, fence or stage outcome is retained.
    pub fn with_paired_plan_reuse(mut self, enabled: bool) -> Self {
        self.registered_plans = enabled.then(OnceLock::new);
        self
    }

    pub fn root(&self) -> &OutputRootV3 {
        &self.root
    }

    fn deadline_gate(&self, deadline_at_ms: u64) -> Result<(), CoordError> {
        let now_ms = self.clock.now_ms();
        if now_ms.saturating_add(self.options.clock_skew_ms) >= deadline_at_ms {
            return Err(CoordError::DeadlinePassed {
                deadline_at_ms,
                now_ms,
            });
        }
        Ok(())
    }

    async fn read_opt<T: Document>(&self, key: &str) -> Result<Option<(T, ETag)>, CoordError> {
        match get_retrying(self.store, key, T::MAX_BYTES, self.options.retries).await? {
            Some(object) => Ok(Some((doc::decode(key, &object.bytes)?, object.etag))),
            None => Ok(None),
        }
    }

    async fn read<T: Document>(
        &self,
        what: &'static str,
        key: &str,
    ) -> Result<(T, ETag), CoordError> {
        self.read_opt(key)
            .await?
            .ok_or_else(|| CoordError::Missing {
                what,
                key: key.into(),
            })
    }

    /// Creates an immutable document, or accepts an identical existing one; a different existing
    /// document is returned for the caller to judge.
    async fn create<T: Document>(
        &self,
        what: &'static str,
        key: &str,
        value: &T,
    ) -> Result<Result<Bytes, Option<Bytes>>, CoordError> {
        let bytes = doc::encode(key, value)?;
        match create_immutable(self.store, key, &bytes, T::MAX_BYTES, self.options.retries).await {
            Ok(()) => Ok(Ok(bytes)),
            Err(CreateError::Differs(existing)) => Ok(Err(existing.map(|e| e.bytes))),
            Err(CreateError::Vanished) => Err(CoordError::Missing {
                what,
                key: key.into(),
            }),
            Err(CreateError::Store(e)) => Err(e.into()),
        }
    }

    /// Reads, decides and compare-and-swaps `key` until `step` is done or its write lands.
    /// A snapshot read from this key earlier in this operation can seed the first CAS.
    /// Its ETag guards the write. Never return a decision from the snapshot alone.
    async fn update<T, R>(
        &self,
        what: &'static str,
        key: &str,
        mut snapshot: Option<(T, ETag)>,
        mut step: impl FnMut(T, Pending<'_, T>) -> Result<Step<T, R>, CoordError>,
    ) -> Result<R, CoordError>
    where
        T: Document,
    {
        let mut pending: Option<(T, ETag)> = None;
        let mut remaining = self.options.cas_rounds;
        while remaining > 0 {
            let optimistic = snapshot.is_some();
            let (current, etag) = match snapshot.take() {
                Some(record) => record,
                None => self.read::<T>(what, key).await?,
            };
            let context = Pending {
                write: pending.as_ref().map(|(write, _)| write),
                unchanged: pending.as_ref().is_some_and(|(_, e)| *e == etag),
            };
            match step(current, context) {
                // A concurrent winner may have landed during verification, even if the
                // deadline has since passed. Refresh before any non-write verdict.
                Ok(Step::Done(_)) | Err(_) if optimistic => continue,
                Err(e) => return Err(e),
                Ok(Step::Done(result)) => return Ok(result),
                Ok(Step::Write(next, result)) => {
                    remaining -= 1;
                    let bytes = doc::encode(key, &next)?;
                    match self.store.put_if_match(key, bytes, &etag).await {
                        Ok(PutIfMatch::Updated(_)) => return Ok(result),
                        // A failed retry does not settle an earlier ambiguous write of this
                        // call (it may have landed in between): keep it.
                        Ok(PutIfMatch::PreconditionFailed) => {}
                        Err(e) if e.is_ambiguous() => pending = Some((next, etag)),
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        Err(CoordError::Contention { key: key.into() })
    }

    /// Creates the execution record (`Running`, no stages), or returns the existing record of the
    /// same execution, plan and deadline.
    pub async fn start_execution(
        &self,
        execution_id: &str,
        plan_digest: &str,
        deadline_at_ms: u64,
    ) -> Result<ExecutionRecordV3, CoordError> {
        let record = ExecutionRecordV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: execution_id.into(),
            plan_digest: plan_digest.into(),
            deadline_at_ms,
            stages: Vec::new(),
            state: ExecutionStateV3::Running,
        };
        record.validate()?;
        let key = self.root.execution_record(execution_id)?.object_key;
        let conflict = || CoordError::Conflict {
            what: "execution record",
            key: key.clone(),
        };
        match self.create("execution record", &key, &record).await? {
            Ok(_) => Ok(record),
            Err(Some(existing)) => {
                let existing: ExecutionRecordV3 = doc::decode(&key, &existing)?;
                if existing.plan_digest == record.plan_digest
                    && existing.deadline_at_ms == record.deadline_at_ms
                {
                    Ok(existing)
                } else {
                    Err(conflict())
                }
            }
            Err(None) => Err(conflict()),
        }
    }

    pub async fn execution(&self, execution_id: &str) -> Result<ExecutionRecordV3, CoordError> {
        let key = self.root.execution_record(execution_id)?.object_key;
        Ok(self.read("execution record", &key).await?.0)
    }

    pub async fn stage_plan(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<StagePlanV3, CoordError> {
        let key = self.root.stage_plan(execution_id, stage_id)?.object_key;
        Ok(self.read("stage plan", &key).await?.0)
    }

    // Called only after a fresh execution read established stage membership.
    async fn running_plan(
        &self,
        execution: &ExecutionRecordV3,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<StagePlanV3, CoordError> {
        let key = self.root.stage_plan(execution_id, stage_id)?.object_key;
        if execution.state == ExecutionStateV3::Running && execution.execution_id == execution_id {
            if let Some(plan) = self
                .registered_plans
                .as_ref()
                .and_then(OnceLock::get)
                .and_then(|plans| {
                    plans.iter().find(|p| {
                        p.key.as_ref() == key && p.digest.as_ref() == execution.plan_digest
                    })
                })
            {
                return Ok(doc::decode(&key, &plan.bytes)?);
            }
        }
        Ok(self.read("stage plan", &key).await?.0)
    }

    pub async fn task_record(
        &self,
        execution_id: &str,
        stage_id: &str,
        task_id: &str,
    ) -> Result<TaskFenceRecordV3, CoordError> {
        let key = self
            .root
            .task_fence(execution_id, stage_id, task_id)?
            .object_key;
        Ok(self.read("task fence record", &key).await?.0)
    }

    /// The execution record (in any state), if `stage_id` is registered.
    async fn registered(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<(ExecutionRecordV3, ETag), CoordError> {
        let key = self.root.execution_record(execution_id)?.object_key;
        let (record, etag) = self
            .read::<ExecutionRecordV3>("execution record", &key)
            .await?;
        if !record.stages.iter().any(|s| s == stage_id) {
            return Err(CoordError::UnregisteredStage(stage_id.into()));
        }
        Ok((record, etag))
    }

    /// The execution record, if `stage_id` is registered and the execution is running.
    async fn running_with_stage(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<ExecutionRecordV3, CoordError> {
        let record = self.execution(execution_id).await?;
        if record.state.is_terminal() {
            return Err(CoordError::ExecutionTerminal(record.state));
        }
        if !record.stages.iter().any(|s| s == stage_id) {
            return Err(CoordError::UnregisteredStage(stage_id.into()));
        }
        Ok(record)
    }

    /// Registers a stage: the immutable plan, then the stage in the execution record (the
    /// linearization point, which closing sees), then one fence record (fence 0) per planned
    /// task. Idempotent.
    pub async fn register_stage(&self, plan: &StagePlanV3) -> Result<(), CoordError> {
        self.register_plans(&[plan]).await
    }

    /// Register two stages of the same execution before dispatching either.
    /// On a fresh execution, closing sees both stages in one CAS or neither.
    /// Replaying after a partial initialization preserves existing grants and
    /// winners and fills any missing task records.
    pub async fn register_stage_pair(
        &self,
        first: &StagePlanV3,
        second: &StagePlanV3,
    ) -> Result<(), CoordError> {
        if first.execution_id != second.execution_id
            || first.plan_digest != second.plan_digest
            || first.stage_id == second.stage_id
        {
            return Err(CoordError::Conflict {
                what: "paired stage identities",
                key: self.root.execution_record(&first.execution_id)?.object_key,
            });
        }
        self.register_plans(&[first, second]).await
    }

    async fn register_plans(&self, plans: &[&StagePlanV3]) -> Result<(), CoordError> {
        let first = plans[0];
        for plan in plans {
            self.validate_stage_keys(plan)?;
        }
        let execution_key = self.root.execution_record(&first.execution_id)?.object_key;
        let (execution, etag) = self
            .read::<ExecutionRecordV3>("execution record", &execution_key)
            .await?;
        if execution.state.is_terminal() {
            return Err(CoordError::ExecutionTerminal(execution.state));
        }
        if execution.plan_digest != first.plan_digest {
            return Err(CoordError::Conflict {
                what: "stage plan digest",
                key: execution_key,
            });
        }

        // Encode and persist one immutable plan at a time. Only the subsequent
        // execution CAS makes the plans visible to grant and closure operations.
        let reuse = self
            .registered_plans
            .as_ref()
            .filter(|slot| plans.len() == 2 && slot.get().is_none());
        let mut pending_plans = Vec::new();
        for &plan in plans {
            let key = self
                .root
                .stage_plan(&plan.execution_id, &plan.stage_id)?
                .object_key;
            let Ok(bytes) = self.create("stage plan", &key, plan).await? else {
                return Err(CoordError::Conflict {
                    what: "stage plan",
                    key,
                });
            };
            if reuse.is_some() && bytes.len() <= REUSED_PLAN_BYTES {
                // Copy the exact acknowledged bytes without pinning the encoder's spare
                // capacity. Each registration holds at most two bounded copies, moved
                // into the slot on success or dropped on any interruption.
                pending_plans.push(RegisteredPlan {
                    key: key.into_boxed_str(),
                    digest: plan.plan_digest.as_str().into(),
                    bytes: bytes.as_ref().into(),
                });
            }
        }
        let execution = self
            .update(
                "execution record",
                &execution_key,
                Some((execution, etag)),
                |current: ExecutionRecordV3, pending| {
                    if pending.write == Some(&current)
                        || plans
                            .iter()
                            .all(|plan| current.stages.contains(&plan.stage_id))
                    {
                        return Ok(Step::Done(current));
                    }
                    if current.state.is_terminal() {
                        return Err(CoordError::ExecutionTerminal(current.state));
                    }
                    let mut next = current;
                    for plan in plans {
                        if !next.stages.contains(&plan.stage_id) {
                            if next.stages.len() >= MAX_STAGES_V3 {
                                return Err(CoordError::TooManyStages);
                            }
                            next.stages.push(plan.stage_id.clone());
                        }
                    }
                    let result = next.clone();
                    Ok(Step::Write(next, result))
                },
            )
            .await?;

        // Only small, independent, create-only fence initializations overlap.
        // Keep the single-stage path serial, cap paired initialization at two
        // and report errors in plan order. No task dispatch occurs here.
        for &plan in plans {
            let mut creates = stream::iter(&plan.tasks)
                .map(|task| self.initialize_fence(plan, &task.task_id, execution.deadline_at_ms))
                .buffered(plans.len());
            while let Some(result) = creates.next().await {
                result?;
            }
        }
        let execution = self.execution(&first.execution_id).await?;
        if execution.state.is_terminal() {
            return Err(CoordError::ExecutionTerminal(execution.state));
        }
        if let Some(slot) = reuse {
            // A racing successful registration may already have filled this slot.
            let _ = slot.set(pending_plans);
        }
        Ok(())
    }

    async fn initialize_fence(
        &self,
        plan: &StagePlanV3,
        task_id: &str,
        deadline_at_ms: u64,
    ) -> Result<(), CoordError> {
        let record = TaskFenceRecordV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: plan.execution_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            stage_id: plan.stage_id.clone(),
            task_id: task_id.to_owned(),
            deadline_at_ms,
            fence: 0,
            grant_id: None,
            lease_expires_at_ms: 0,
            max_lease_expires_at_ms: 0,
            winner: None,
            closed: None,
        };
        let key = self
            .root
            .task_fence(&plan.execution_id, &plan.stage_id, task_id)?
            .object_key;
        match self.create("task fence record", &key, &record).await? {
            Ok(_) => {}
            // The record has moved on, or closing created it closed: it must be this task's.
            Err(Some(existing)) => {
                let existing: TaskFenceRecordV3 = doc::decode(&key, &existing)?;
                if !existing.is_for(
                    &plan.execution_id,
                    &plan.plan_digest,
                    &plan.stage_id,
                    task_id,
                ) || existing.deadline_at_ms != record.deadline_at_ms
                {
                    return Err(CoordError::Conflict {
                        what: "task fence record",
                        key,
                    });
                }
            }
            Err(None) => {
                return Err(CoordError::Conflict {
                    what: "task fence record",
                    key,
                })
            }
        }
        Ok(())
    }

    fn validate_stage_keys(&self, plan: &StagePlanV3) -> Result<(), CoordError> {
        plan.validate()?;
        let plan_root =
            OutputRootV3::parse(&plan.output_root).map_err(ValidationErrorV3::InvalidOutputRoot)?;
        if plan_root != self.root {
            return Err(CoordError::WrongRoot {
                plan: plan_root.url(),
                coordinator: self.root.url(),
            });
        }
        // Derive every key the stage can ever need (records, outcome, and the longest attempt
        // keys any valid invocation can have) before anything is written, so a registered stage
        // is always closable and writable.
        let (execution_id, stage_id) = (&plan.execution_id, &plan.stage_id);
        self.root.stage_plan(execution_id, stage_id)?;
        self.root.stage_seal(execution_id, stage_id)?;
        self.root.stage_prefix(execution_id, stage_id)?;
        let longest_invocation = "i".repeat(MAX_ID_BYTES_V3);
        let codec = plan.output.codec();
        for task in &plan.tasks {
            self.root
                .task_fence(execution_id, stage_id, &task.task_id)?;
            let id = TaskIdentityV3 {
                execution_id: execution_id.clone(),
                plan_digest: plan.plan_digest.clone(),
                stage_id: stage_id.clone(),
                task_id: task.task_id.clone(),
                fence: u64::MAX,
                invocation_id: longest_invocation.clone(),
            };
            self.root.attempt_prefix(&id)?;
            self.root.receipt(&id)?;
            self.root.manifest_page(&id, u32::MAX)?;
            self.root.part(&id, u32::MAX, u64::MAX, codec)?;
        }
        Ok(())
    }

    /// Grants the task's next fence and starts its lease. The record stores this call's unique
    /// grant id; after an ambiguous write the grant is claimed only if that exact id landed,
    /// otherwise the result is [`CoordError::Unresolved`].
    pub async fn begin_attempt(
        &self,
        execution_id: &str,
        stage_id: &str,
        task_id: &str,
    ) -> Result<AttemptGrant, CoordError> {
        if self.options.instance_id.is_empty()
            || self.options.instance_id.len() > MAX_INSTANCE_ID_BYTES
        {
            return Err(CoordError::InvalidInstanceId);
        }
        let key = self
            .root
            .task_fence(execution_id, stage_id, task_id)?
            .object_key;
        let running = self.running_with_stage(execution_id, stage_id);
        let (execution, snapshot) = if self.paired_io {
            // Only the execution check can authorize a grant. A missing snapshot
            // (e.g. concurrent registration) is retried by update. An old fence
            // can only seed an If-Match, never settle a decision.
            let (execution, fence) = futures::future::try_join(running, async {
                Ok(self.read_opt::<TaskFenceRecordV3>(&key).await)
            })
            .await?;
            (execution, fence?)
        } else {
            (running.await?, None)
        };
        let grant_id = format!(
            "{}:{}:{}",
            self.options.instance_id,
            self.clock.now_ms(),
            GRANT_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        );
        let grant = |r: &TaskFenceRecordV3| AttemptGrant {
            execution_id: r.execution_id.clone(),
            plan_digest: r.plan_digest.clone(),
            stage_id: r.stage_id.clone(),
            task_id: r.task_id.clone(),
            fence: r.fence,
            grant_id: r.grant_id.clone().unwrap_or_default(),
            lease_expires_at_ms: r.lease_expires_at_ms,
        };
        self.update(
            "task fence record",
            &key,
            snapshot,
            |current: TaskFenceRecordV3, pending| {
                // On every reread: a grant id belongs to this call alone, so finding it means one
                // of this call's writes landed (possibly late, after a retry failed).
                if current.grant_id.as_deref() == Some(&grant_id) {
                    return Ok(Step::Done(grant(&current)));
                }
                if pending.write.is_some() && !pending.unchanged {
                    // An ambiguous write of this call may have landed and been superseded.
                    return Err(CoordError::Unresolved { key: key.clone() });
                }
                if !current.is_for(execution_id, &execution.plan_digest, stage_id, task_id) {
                    return Err(CoordError::Conflict {
                        what: "task fence record",
                        key: key.clone(),
                    });
                }
                if let Some(winner) = current.winner {
                    return Err(CoordError::TaskAlreadyAccepted {
                        winner: Box::new(winner),
                    });
                }
                if let Some(closure) = current.closed {
                    return Err(CoordError::TaskClosed(closure));
                }
                self.deadline_gate(current.deadline_at_ms)?;
                let now = self.clock.now_ms();
                let mut next = current;
                next.fence = next
                    .fence
                    .checked_add(1)
                    .ok_or(CoordError::FenceExhausted)?;
                next.grant_id = Some(grant_id.clone());
                next.lease_expires_at_ms = now.saturating_add(self.options.lease_ms);
                next.max_lease_expires_at_ms =
                    next.max_lease_expires_at_ms.max(next.lease_expires_at_ms);
                let granted = grant(&next);
                Ok(Step::Write(next, granted))
            },
        )
        .await
    }

    /// Admission at the task record: `Ok(Some)` when `candidate` is already the winner,
    /// `Ok(None)` when it may still be accepted.
    fn admission(
        current: &TaskFenceRecordV3,
        identity: &TaskIdentityV3,
        candidate: &StageWinnerV3,
        key: &str,
    ) -> Result<Option<Acceptance>, CoordError> {
        if !current.is_for(
            &identity.execution_id,
            &identity.plan_digest,
            &identity.stage_id,
            &identity.task_id,
        ) {
            return Err(CoordError::Conflict {
                what: "task fence record",
                key: key.into(),
            });
        }
        if let Some(winner) = &current.winner {
            return if winner == candidate {
                Ok(Some(Acceptance {
                    winner: winner.clone(),
                    newly_accepted: false,
                }))
            } else {
                Err(CoordError::NotWinner {
                    winner: Box::new(winner.clone()),
                })
            };
        }
        if let Some(closure) = current.closed {
            return Err(CoordError::TaskClosed(closure));
        }
        if identity.fence < current.fence {
            return Err(CoordError::StaleFence {
                presented: identity.fence,
                current: current.fence,
            });
        }
        if identity.fence > current.fence {
            return Err(CoordError::FutureFence {
                presented: identity.fence,
                current: current.fence,
            });
        }
        Ok(None)
    }

    /// Accepts an invocation's receipt as the task's winner.
    ///
    /// Before the winner CAS, the whole attempt is verified with bounded reads: the receipt (at
    /// its derived key, with the reported size, SHA-256 and totals, the stage plan's output,
    /// schema, partitioning and caps, and the task's assigned output partition), every manifest
    /// page, and every part (derived key under this exact attempt prefix, size, SHA-256 and the
    /// schema fingerprint its bytes declare). The CAS then succeeds only at the current fence,
    /// with no winner, while the task is open and before the deadline; a supersession or close
    /// during verification makes it fail. Accepting the existing winner again is idempotent.
    pub async fn accept(
        &self,
        identity: &TaskIdentityV3,
        receipt_ref: &CompletionReceiptRefV3,
    ) -> Result<Acceptance, CoordError> {
        identity.validate()?;
        receipt_ref.validate()?;
        let receipt_key = self.root.receipt(identity)?.object_key;
        if receipt_ref.receipt.key != receipt_key {
            return Err(VerifyError::IdentityMismatch {
                what: "receipt",
                key: receipt_ref.receipt.key.clone(),
                reason: "not at the derived receipt key",
            }
            .into());
        }
        let (execution, _) = self
            .registered(&identity.execution_id, &identity.stage_id)
            .await?;
        let fence_key = self
            .root
            .task_fence(
                &identity.execution_id,
                &identity.stage_id,
                &identity.task_id,
            )?
            .object_key;
        let plan = self.running_plan(&execution, &identity.execution_id, &identity.stage_id);
        let fence = || self.read::<TaskFenceRecordV3>("task fence record", &fence_key);
        let (plan, prefetched) = if self.paired_io && execution.state.closure().is_none() {
            // A plan error has precedence. Do not issue a speculative fence
            // read for a closing execution, which must first settle the task.
            futures::future::try_join(plan, async { Ok(Some(fence().await)) }).await?
        } else {
            (plan.await?, None)
        };
        if identity.plan_digest != execution.plan_digest
            || plan.plan_digest != execution.plan_digest
        {
            return Err(VerifyError::IdentityMismatch {
                what: "receipt",
                key: receipt_key,
                reason: "plan digest differs from the execution's",
            }
            .into());
        }
        let assignment = plan
            .task(&identity.task_id)
            .ok_or_else(|| CoordError::UnplannedTask {
                stage_id: identity.stage_id.clone(),
                task_id: identity.task_id.clone(),
            })?
            .output_partition;
        let candidate = StageWinnerV3 {
            task_id: identity.task_id.clone(),
            fence: identity.fence,
            invocation_id: identity.invocation_id.clone(),
            receipt: receipt_ref.clone(),
        };

        if let Some(closure) = execution.state.closure() {
            // Closing or terminal: settle the task first (closing it if open), then classify the
            // settled record. No fence verdict: a request delivered now gets the same outcome
            // as any later identical one.
            return self
                .settled_task(&execution, identity, &candidate, &fence_key, closure)
                .await;
        }
        // Running: a preliminary verdict before the costly verification.
        let (record, etag) = match prefetched {
            Some(result) => result?,
            None => fence().await?,
        };
        if let Some(done) = Self::admission(&record, identity, &candidate, &fence_key)? {
            return Ok(done);
        }
        self.verify_attempt(identity, receipt_ref, &plan, assignment)
            .await?;
        // The checks are complete: re-read the execution state immediately before the winner
        // CAS. If closing has begun, this call became eligible only after the decision, so it
        // takes the settled outcome; if it is still running, it races the task's fence as
        // intended. The deadline is checked only after this, inside the CAS step.
        let (execution, _) = self
            .registered(&identity.execution_id, &identity.stage_id)
            .await?;
        if let Some(closure) = execution.state.closure() {
            return self
                .settled_task(&execution, identity, &candidate, &fence_key, closure)
                .await;
        }
        self.update(
            "task fence record",
            &fence_key,
            Some((record, etag)),
            |current: TaskFenceRecordV3, _| {
                if let Some(done) = Self::admission(&current, identity, &candidate, &fence_key)? {
                    return Ok(Step::Done(done));
                }
                // The commit point: the deadline is checked against the clock now.
                self.deadline_gate(current.deadline_at_ms)?;
                let mut next = current;
                next.winner = Some(candidate.clone());
                Ok(Step::Write(
                    next,
                    Acceptance {
                        winner: candidate.clone(),
                        newly_accepted: true,
                    },
                ))
            },
        )
        .await
    }

    /// Settles the task (closing it if still open) and classifies the settled record: the
    /// candidate's own frozen win, another invocation's win, or the closure.
    async fn settled_task(
        &self,
        execution: &ExecutionRecordV3,
        identity: &TaskIdentityV3,
        candidate: &StageWinnerV3,
        key: &str,
        closure: ClosureV3,
    ) -> Result<Acceptance, CoordError> {
        let record = self
            .close_task(execution, &identity.stage_id, &identity.task_id, closure)
            .await?;
        if !record.is_for(
            &identity.execution_id,
            &identity.plan_digest,
            &identity.stage_id,
            &identity.task_id,
        ) {
            return Err(CoordError::Conflict {
                what: "task fence record",
                key: key.into(),
            });
        }
        match (record.winner, record.closed) {
            (Some(winner), _) if winner == *candidate => Ok(Acceptance {
                winner,
                newly_accepted: false,
            }),
            (Some(winner), _) => Err(CoordError::NotWinner {
                winner: Box::new(winner),
            }),
            (None, Some(closure)) => Err(CoordError::TaskClosed(closure)),
            (None, None) => Err(CoordError::Contention { key: key.into() }),
        }
    }

    async fn verify_attempt(
        &self,
        identity: &TaskIdentityV3,
        receipt_ref: &CompletionReceiptRefV3,
        plan: &StagePlanV3,
        assignment: Option<u32>,
    ) -> Result<(), CoordError> {
        let retries = self.options.retries;
        let receipt: CompletionReceiptV3 =
            verify::fetch_doc(self.store, retries, "receipt", &receipt_ref.receipt).await?;
        verify::check_receipt(
            &receipt,
            &receipt_ref.receipt.key,
            &self.root,
            &Expected {
                identity,
                output: plan.output,
                schema_fingerprint: &plan.schema_fingerprint,
                partitioning: &plan.partitioning,
                output_partition: Some(assignment),
                totals: &receipt_ref.totals,
                limits: Some(&plan.limits),
            },
        )?;
        let budget = self.options.max_part_bytes.min(plan.limits.max_bytes);
        let mut walk = ManifestWalk::new(&receipt);
        while walk.has_next_page() {
            let (next, entries) = walk
                .next_page(self.store, retries, &receipt, &self.root)
                .await?;
            let read = |entry| {
                verify::read_part(
                    self.store,
                    retries,
                    entry,
                    budget,
                    self.inspector,
                    &plan.schema_fingerprint,
                )
            };
            for pair in entries.chunks(2) {
                match pair {
                    [first, second]
                        if self.paired_io
                            && first
                                .bytes
                                .checked_add(second.bytes)
                                .is_some_and(|n| n <= budget) =>
                    {
                        // Keep the two bounded GETs within one part's byte budget. Only the
                        // first may fail the join. Defer the second verdict and inspection
                        // so a fast later error cannot mask an earlier one.
                        let (_, later) = futures::future::try_join(read(first), async {
                            Ok(verify::fetch_part(self.store, retries, second, budget).await)
                        })
                        .await?;
                        verify::inspect_part(
                            second,
                            &later?,
                            self.inspector,
                            &plan.schema_fingerprint,
                        )?;
                    }
                    _ => {
                        for entry in pair {
                            read(entry).await?;
                        }
                    }
                }
            }
            walk = next;
        }
        walk.finish(&receipt, &receipt_ref.receipt.key)?;
        Ok(())
    }

    /// The seal of exactly the planned tasks' frozen winners, rebuilt from the stage plan and the
    /// task records.
    async fn expected_seal(
        &self,
        execution: &ExecutionRecordV3,
        stage_id: &str,
    ) -> Result<StageSealV3, CoordError> {
        let plan = self.stage_plan(&execution.execution_id, stage_id).await?;
        self.seal_from_plan(execution, stage_id, plan).await
    }

    async fn seal_from_plan(
        &self,
        execution: &ExecutionRecordV3,
        stage_id: &str,
        plan: StagePlanV3,
    ) -> Result<StageSealV3, CoordError> {
        let plan_key = self
            .root
            .stage_plan(&execution.execution_id, stage_id)?
            .object_key;
        let plan_root =
            OutputRootV3::parse(&plan.output_root).map_err(ValidationErrorV3::InvalidOutputRoot)?;
        if plan.plan_digest != execution.plan_digest || plan_root != self.root {
            return Err(CoordError::Conflict {
                what: "stage plan",
                key: plan_key,
            });
        }
        let mut winners = Vec::with_capacity(plan.tasks.len());
        let mut examples = Vec::new();
        let mut missing = 0;
        let mut totals = SealTotalsV3 {
            tasks: 0,
            parts: 0,
            rows: 0,
            bytes: 0,
        };
        let overflow = || ValidationErrorV3::InvalidSeal("totals overflow");
        // Each winner is immutable. Buffer reads, but fold records and errors
        // in plan order, just as for a serial rebuild. No detached work survives
        // cancellation or an early error. Commit checks still run after the fold.
        let mut records = stream::iter(&plan.tasks)
            .map(|task| self.task_record(&execution.execution_id, stage_id, &task.task_id))
            .buffered(self.seal_reads);
        for task in &plan.tasks {
            let record = records.next().await.expect("one read per planned task")?;
            if !record.is_for(
                &execution.execution_id,
                &execution.plan_digest,
                stage_id,
                &task.task_id,
            ) {
                let key = self
                    .root
                    .task_fence(&execution.execution_id, stage_id, &task.task_id)?
                    .object_key;
                return Err(CoordError::Conflict {
                    what: "task fence record",
                    key,
                });
            }
            match record.winner {
                Some(winner) => {
                    let t = &winner.receipt.totals;
                    totals.tasks += 1;
                    totals.parts = totals.parts.checked_add(t.parts).ok_or_else(overflow)?;
                    totals.rows = totals.rows.checked_add(t.rows).ok_or_else(overflow)?;
                    totals.bytes = totals.bytes.checked_add(t.bytes).ok_or_else(overflow)?;
                    winners.push(winner);
                }
                None => {
                    missing += 1;
                    if examples.len() < MISSING_TASKS_REPORTED {
                        examples.push(task.task_id.clone());
                    }
                }
            }
        }
        if missing > 0 {
            return Err(CoordError::StageIncomplete { missing, examples });
        }
        let seal = StageSealV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: plan.execution_id,
            plan_digest: plan.plan_digest,
            stage_id: plan.stage_id,
            output_root: plan.output_root,
            output: plan.output,
            schema_fingerprint: plan.schema_fingerprint,
            partitioning: plan.partitioning,
            winners,
            totals,
        };
        seal.validate()?;
        Ok(seal)
    }

    /// Judges an existing stage outcome: the expected seal is endorsed, a closure is
    /// [`CoordError::StageClosed`], anything else is [`CoordError::SealMismatch`].
    async fn judge_outcome(
        &self,
        execution: &ExecutionRecordV3,
        stage_id: &str,
        key: &str,
        existing: Option<&[u8]>,
    ) -> Result<ObjectRefV3, CoordError> {
        let Some(existing) = existing else {
            return Err(CoordError::SealMismatch {
                key: key.into(),
                reason: "an oversized object holds the seal key",
            });
        };
        if let Ok(closed) = doc::decode::<StageClosedV3>(key, existing) {
            return Err(CoordError::StageClosed(closed.closure));
        }
        let expected = self.expected_seal(execution, stage_id).await?;
        if doc::encode(key, &expected)?.as_ref() == existing {
            Ok(object_ref(key, existing))
        } else {
            Err(CoordError::SealMismatch {
                key: key.into(),
                reason: "differs from the seal of the stage plan's frozen winners",
            })
        }
    }

    /// Seals the stage once every planned task has a winner, or returns the existing seal if it
    /// is exactly the seal of the frozen winners.
    pub async fn seal_stage(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<ObjectRefV3, CoordError> {
        let key = self.root.stage_seal(execution_id, stage_id)?.object_key;
        let (execution, _) = self.registered(execution_id, stage_id).await?;
        match get_retrying(
            self.store,
            &key,
            StageSealV3::MAX_BYTES,
            self.options.retries,
        )
        .await
        {
            Ok(Some(existing)) => {
                return self
                    .judge_outcome(&execution, stage_id, &key, Some(&existing.bytes))
                    .await
            }
            Ok(None) => {}
            Err(StoreError::TooLarge { .. }) => {
                return self.judge_outcome(&execution, stage_id, &key, None).await
            }
            Err(e) => return Err(e.into()),
        }
        if let Some(closure) = execution.state.closure() {
            return self
                .settled_stage(&execution, stage_id, &key, closure)
                .await;
        }
        let plan = self
            .running_plan(&execution, execution_id, stage_id)
            .await?;
        let seal = self.seal_from_plan(&execution, stage_id, plan).await?;
        // The complete seal is rebuilt: re-read the execution state and handle any closure
        // first. If closing has begun, this call became eligible only after the decision, so it
        // takes the settled outcome (whatever the clock says now); if it is still running, it
        // races the closure tombstone.
        let (execution, _) = self.registered(execution_id, stage_id).await?;
        if let Some(closure) = execution.state.closure() {
            return self
                .settled_stage(&execution, stage_id, &key, closure)
                .await;
        }
        // Only the Running path is gated on the clock, immediately before the create (the
        // commit point).
        self.deadline_gate(execution.deadline_at_ms)?;
        match self.create("stage seal", &key, &seal).await? {
            Ok(bytes) => Ok(object_ref(key, &bytes)),
            Err(existing) => {
                self.judge_outcome(&execution, stage_id, &key, existing.as_deref())
                    .await
            }
        }
    }

    /// Closing or terminal: decides the undecided stage as closed (helping close), then reports
    /// the stage's one outcome, never "terminal" now and a landed seal later.
    async fn settled_stage(
        &self,
        execution: &ExecutionRecordV3,
        stage_id: &str,
        key: &str,
        closure: ClosureV3,
    ) -> Result<ObjectRefV3, CoordError> {
        match self.close_stage(execution, stage_id, closure).await? {
            Some(existing) => {
                self.judge_outcome(execution, stage_id, key, existing.as_deref())
                    .await
            }
            None => Err(CoordError::StageClosed(closure)),
        }
    }

    /// Publishes a sealed stage as the execution's result. The seal must verify (size, SHA-256)
    /// and equal the seal rebuilt from the stage plan and the frozen winners, under this root and
    /// the execution's plan digest; the commit is a CAS from `Running` before the deadline.
    pub async fn publish(
        &self,
        execution_id: &str,
        stage_id: &str,
        seal: &ObjectRefV3,
    ) -> Result<ExecutionRecordV3, CoordError> {
        seal.validate()?;
        let key = self.root.stage_seal(execution_id, stage_id)?.object_key;
        if seal.key != key {
            return Err(CoordError::SealMismatch {
                key,
                reason: "not at the derived seal key",
            });
        }
        // Classify one snapshot: a second read could see a concurrent identical publication and
        // misreport it as terminal.
        let (execution, etag) = self.registered(execution_id, stage_id).await?;
        match &execution.state {
            ExecutionStateV3::Published {
                stage_id: published_stage,
                seal: published_seal,
                ..
            } if published_stage == stage_id && published_seal == seal => {
                // Idempotent: this exact seal is already the result.
                return Ok(execution);
            }
            ExecutionStateV3::Running => {}
            other => return Err(CoordError::ExecutionTerminal(other.clone())),
        }
        let stored = verify::fetch(
            self.store,
            self.options.retries,
            "stage seal",
            seal,
            StageSealV3::MAX_BYTES,
        )
        .await?;
        let expected = self.expected_seal(&execution, stage_id).await?;
        // The same canonical-byte comparison as seal_stage: an equivalent document with other
        // bytes is not the seal.
        if doc::encode(&key, &expected)?.as_ref() != stored.as_ref() {
            return Err(CoordError::SealMismatch {
                key,
                reason: "differs from the seal of the stage plan's frozen winners",
            });
        }
        let record_key = self.root.execution_record(execution_id)?.object_key;
        let record = self
            .update(
                "execution record",
                &record_key,
                Some((execution, etag)),
                |current: ExecutionRecordV3, pending| {
                    if pending.write == Some(&current) {
                        return Ok(Step::Done(current));
                    }
                    match &current.state {
                        ExecutionStateV3::Running => {
                            // The commit point: the deadline is checked against the clock now.
                            self.deadline_gate(current.deadline_at_ms)?;
                            let mut next = current;
                            next.state = ExecutionStateV3::Published {
                                stage_id: stage_id.into(),
                                seal: seal.clone(),
                                at_ms: self.clock.now_ms(),
                            };
                            let result = next.clone();
                            Ok(Step::Write(next, result))
                        }
                        _ => Ok(Step::Done(current)),
                    }
                },
            )
            .await?;
        match &record.state {
            ExecutionStateV3::Published {
                stage_id: published_stage,
                seal: published_seal,
                ..
            } if published_stage == stage_id && published_seal == seal => Ok(record),
            _ => Err(CoordError::ExecutionTerminal(record.state)),
        }
    }

    /// An empty terminal record competes with start at the very same create-only key.
    pub(crate) async fn tombstone_unstarted(
        &self,
        execution_id: &str,
        reason: &str,
    ) -> Result<bool, CoordError> {
        let record = ExecutionRecordV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: execution_id.into(),
            // A cancelled admission has no plan or deadline. These are inert format placeholders.
            plan_digest: "0".repeat(64),
            deadline_at_ms: 1,
            stages: Vec::new(),
            state: ExecutionStateV3::Cancelled {
                reason: cancellation_reason(reason).into(),
                at_ms: self.clock.now_ms(),
                fenced: true,
            },
        };
        record.validate()?;
        let key = self.root.execution_record(execution_id)?.object_key;
        let bytes = doc::encode(&key, &record)?;
        Ok(matches!(
            self.store.put_if_absent(&key, bytes).await?,
            PutIfAbsent::Created
        ))
    }

    /// Cancels the execution. Returns once every open task is closed and every unsealed stage
    /// tombstoned; repeating it completes an interrupted cancellation.
    pub async fn cancel(
        &self,
        execution_id: &str,
        reason: &str,
    ) -> Result<ExecutionRecordV3, CoordError> {
        let reason = cancellation_reason(reason);
        self.close(execution_id, ClosureV3::Cancelled, |_, now| {
            Ok(ExecutionStateV3::Cancelled {
                reason: reason.into(),
                at_ms: now,
                fenced: false,
            })
        })
        .await
    }

    /// Cancels an execution, or completes fencing if an expiry already won the decision.
    pub async fn cancel_or_finish_expiry(
        &self,
        execution_id: &str,
        reason: &str,
    ) -> Result<ExecutionRecordV3, CoordError> {
        match self.cancel(execution_id, reason).await {
            Err(CoordError::ExecutionTerminal(ExecutionStateV3::DeadlineExceeded {
                fenced: false,
                ..
            })) => self.expire_deadline(execution_id).await,
            result => result,
        }
    }

    /// Records `DeadlineExceeded` once the deadline has passed and fences like [`Self::cancel`].
    pub async fn expire_deadline(
        &self,
        execution_id: &str,
    ) -> Result<ExecutionRecordV3, CoordError> {
        self.close(execution_id, ClosureV3::DeadlineExceeded, |record, now| {
            if now < record.deadline_at_ms {
                return Err(CoordError::DeadlineNotReached);
            }
            Ok(ExecutionStateV3::DeadlineExceeded {
                at_ms: now,
                fenced: false,
            })
        })
        .await
    }

    async fn close(
        &self,
        execution_id: &str,
        closure: ClosureV3,
        decide: impl Fn(&ExecutionRecordV3, u64) -> Result<ExecutionStateV3, CoordError>,
    ) -> Result<ExecutionRecordV3, CoordError> {
        let key = self.root.execution_record(execution_id)?.object_key;
        // Phase 1, the decision: Running -> closure (exactly one terminal state wins). From here
        // the execution is closing: nothing can be published.
        let record = self
            .update(
                "execution record",
                &key,
                None,
                |current: ExecutionRecordV3, pending| {
                    if pending.write == Some(&current) {
                        return Ok(Step::Done(current));
                    }
                    match current.state.closure() {
                        Some(c) if c == closure => return Ok(Step::Done(current)),
                        _ if current.state.is_terminal() => {
                            return Err(CoordError::ExecutionTerminal(current.state))
                        }
                        _ => {}
                    }
                    let state = decide(&current, self.clock.now_ms())?;
                    let mut next = current;
                    next.state = state;
                    let result = next.clone();
                    Ok(Step::Write(next, result))
                },
            )
            .await?;
        if record.state.is_closed() {
            return Ok(record);
        }
        // Phase 2, fencing: close every unwon task and decide every undecided stage. In-flight
        // accepts and seals may land until their object is fenced; after this, none can.
        for stage_id in &record.stages {
            self.fence_stage(&record, stage_id, closure).await?;
        }
        // Closed: mark the record fenced; nothing commits after this returns.
        self.update(
            "execution record",
            &key,
            None,
            |current: ExecutionRecordV3, pending| {
                if pending.write == Some(&current) || current.state.is_closed() {
                    return Ok(Step::Done(current));
                }
                let mut next = current;
                next.state = match next.state {
                    ExecutionStateV3::Cancelled { reason, at_ms, .. } => {
                        ExecutionStateV3::Cancelled {
                            reason,
                            at_ms,
                            fenced: true,
                        }
                    }
                    ExecutionStateV3::DeadlineExceeded { at_ms, .. } => {
                        ExecutionStateV3::DeadlineExceeded {
                            at_ms,
                            fenced: true,
                        }
                    }
                    other => return Err(CoordError::ExecutionTerminal(other)),
                };
                let result = next.clone();
                Ok(Step::Write(next, result))
            },
        )
        .await
    }

    async fn fence_stage(
        &self,
        execution: &ExecutionRecordV3,
        stage_id: &str,
        closure: ClosureV3,
    ) -> Result<(), CoordError> {
        let plan = self.stage_plan(&execution.execution_id, stage_id).await?;
        for task in &plan.tasks {
            self.close_task(execution, stage_id, &task.task_id, closure)
                .await?;
        }
        self.close_stage(execution, stage_id, closure).await?;
        Ok(())
    }

    /// Decides an open task as closed (a won or closed task is left as it is) and returns its
    /// record. A record registration has not created yet is created closed.
    async fn close_task(
        &self,
        execution: &ExecutionRecordV3,
        stage_id: &str,
        task_id: &str,
        closure: ClosureV3,
    ) -> Result<TaskFenceRecordV3, CoordError> {
        let execution_id = &execution.execution_id;
        let key = self
            .root
            .task_fence(execution_id, stage_id, task_id)?
            .object_key;
        for _ in 0..self.options.cas_rounds {
            if self.read_opt::<TaskFenceRecordV3>(&key).await?.is_none() {
                let record = TaskFenceRecordV3 {
                    contract_version: CONTRACT_VERSION_V3,
                    execution_id: execution_id.clone(),
                    plan_digest: execution.plan_digest.clone(),
                    stage_id: stage_id.into(),
                    task_id: task_id.into(),
                    deadline_at_ms: execution.deadline_at_ms,
                    fence: 0,
                    grant_id: None,
                    lease_expires_at_ms: 0,
                    max_lease_expires_at_ms: 0,
                    winner: None,
                    closed: Some(closure),
                };
                let bytes = doc::encode(&key, &record)?;
                match self.store.put_if_absent(&key, bytes).await {
                    Ok(PutIfAbsent::Created) => return Ok(record),
                    Ok(PutIfAbsent::AlreadyExists(_)) => continue,
                    Err(e) if e.is_ambiguous() => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            return self
                .update(
                    "task fence record",
                    &key,
                    None,
                    |current: TaskFenceRecordV3, pending| {
                        if pending.write == Some(&current)
                            || current.winner.is_some()
                            || current.closed.is_some()
                        {
                            return Ok(Step::Done(current));
                        }
                        let mut next = current;
                        next.closed = Some(closure);
                        let result = next.clone();
                        Ok(Step::Write(next, result))
                    },
                )
                .await;
        }
        Err(CoordError::Contention { key })
    }

    /// Decides an undecided stage as closed by creating its closure tombstone at the outcome key.
    /// Returns `None` when the tombstone landed (or an identical one existed), or the existing
    /// outcome's bytes (`Some(None)` if oversized) when the stage was decided otherwise first.
    async fn close_stage(
        &self,
        execution: &ExecutionRecordV3,
        stage_id: &str,
        closure: ClosureV3,
    ) -> Result<Option<Option<Bytes>>, CoordError> {
        let tombstone = StageClosedV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: execution.execution_id.clone(),
            plan_digest: execution.plan_digest.clone(),
            stage_id: stage_id.into(),
            closure,
        };
        let key = self
            .root
            .stage_seal(&execution.execution_id, stage_id)?
            .object_key;
        Ok(self.create("stage closure", &key, &tombstone).await?.err())
    }
}
