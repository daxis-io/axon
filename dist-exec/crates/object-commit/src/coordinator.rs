//! The coordinator side: execution, stage and task records, all kept in the store.
//!
//! The coordinator holds no state of its own beyond its configuration, so a restarted
//! coordinator (or a new instance) continues from the store alone. Every record is either
//! create-only and immutable (stage plan, stage seal) or advanced only by compare-and-swap on its
//! ETag (task fence records, the execution record):
//!
//! - [`Coordinator::begin_attempt`] bumps a task's fence and starts its lease. Attempts at older
//!   fences can no longer be accepted.
//! - [`Coordinator::accept`] verifies an invocation's receipt and freezes it as the task's
//!   winner, only at the current fence. Once frozen, a winner never changes and no new fence is
//!   granted, so a task has at most one accepted invocation.
//! - [`Coordinator::seal_stage`] writes the immutable seal once every planned task (including
//!   tasks that wrote nothing) has a winner.
//! - [`Coordinator::publish`], [`Coordinator::cancel`] and [`Coordinator::expire_deadline`] race
//!   on the one execution record; only a CAS from `Running` moves it, so exactly one terminal
//!   state wins, and nothing is accepted, sealed or published afterwards.
use axon_scan_task::v3::{
    CompletionReceiptRefV3, CompletionReceiptV3, ExecutionRecordV3, ExecutionStateV3, ObjectRefV3,
    OutputRootV3, SealTotalsV3, StagePlanV3, StageSealV3, StageWinnerV3, TaskFenceRecordV3,
    TaskIdentityV3, ValidationErrorV3, CONTRACT_VERSION_V3, MAX_REASON_BYTES_V3,
};

use crate::checksum::{object_ref, verifies};
use crate::clock::Clock;
use crate::doc::{self, Document, DocumentError};
use crate::store::{
    create_immutable, get_retrying, CommitStore, CreateError, PutIfMatch, StoreError,
};

/// Coordinator tuning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoordinatorOptions {
    /// How long a granted attempt may run.
    pub lease_ms: u64,
    /// Compare-and-swap rounds before [`CoordError::Contention`].
    pub cas_rounds: u32,
    /// Retries of an ambiguous read or create.
    pub retries: u32,
}

impl Default for CoordinatorOptions {
    fn default() -> Self {
        Self {
            lease_ms: 120_000,
            cas_rounds: 32,
            retries: 3,
        }
    }
}

/// How many missing tasks a [`CoordError::StageIncomplete`] names.
pub const MISSING_TASKS_REPORTED: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CoordError {
    #[error(transparent)]
    Invalid(#[from] ValidationErrorV3),
    #[error(transparent)]
    Document(#[from] DocumentError),
    #[error(transparent)]
    Store(#[from] StoreError),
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
    #[error("task {task_id} is not planned in stage {stage_id}")]
    UnplannedTask { stage_id: String, task_id: String },
    #[error("fence {presented} is stale; the task is at fence {current}")]
    StaleFence { presented: u64, current: u64 },
    #[error("fence {presented} was never granted; the task is at fence {current}")]
    FutureFence { presented: u64, current: u64 },
    #[error("the task already has a winner; no new attempt is granted")]
    TaskAlreadyAccepted { winner: Box<StageWinnerV3> },
    #[error("another invocation already won the task")]
    NotWinner { winner: Box<StageWinnerV3> },
    #[error("receipt {key} does not exist")]
    ReceiptMissing { key: String },
    #[error("receipt {key} is rejected: {reason}")]
    ReceiptMismatch { key: String, reason: &'static str },
    #[error("{missing} planned task(s) have no winner, e.g. {examples:?}")]
    StageIncomplete {
        missing: usize,
        examples: Vec<String>,
    },
    #[error("seal {key} is rejected: {reason}")]
    SealMismatch { key: String, reason: &'static str },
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

/// The coordinator for executions under one output root.
pub struct Coordinator<'a, S: CommitStore + ?Sized> {
    store: &'a S,
    root: OutputRootV3,
    clock: &'a dyn Clock,
    options: CoordinatorOptions,
}

impl<'a, S: CommitStore + ?Sized> Coordinator<'a, S> {
    pub fn new(
        store: &'a S,
        root: OutputRootV3,
        clock: &'a dyn Clock,
        options: CoordinatorOptions,
    ) -> Self {
        Self {
            store,
            root,
            clock,
            options,
        }
    }

    pub fn root(&self) -> &OutputRootV3 {
        &self.root
    }

    async fn read<T: Document>(
        &self,
        what: &'static str,
        key: &str,
    ) -> Result<(T, crate::ETag), CoordError> {
        match get_retrying(self.store, key, self.options.retries).await? {
            Some(object) => Ok((doc::decode(key, &object.bytes)?, object.etag)),
            None => Err(CoordError::Missing {
                what,
                key: key.into(),
            }),
        }
    }

    /// Creates an immutable document, or accepts an identical existing one.
    async fn create<T: Document>(
        &self,
        what: &'static str,
        key: &str,
        value: &T,
    ) -> Result<bytes::Bytes, CoordError> {
        let bytes = doc::encode(key, value)?;
        match create_immutable(self.store, key, &bytes, self.options.retries).await {
            Ok(()) => Ok(bytes),
            Err(CreateError::Differs(_)) => Err(CoordError::Conflict {
                what,
                key: key.into(),
            }),
            Err(CreateError::Vanished) => Err(CoordError::Missing {
                what,
                key: key.into(),
            }),
            Err(CreateError::Store(e)) => Err(e.into()),
        }
    }

    /// Reads, decides and compare-and-swaps `key` until `step` is done or its write lands.
    ///
    /// `step` sees the current record and the write this call last attempted whose outcome is
    /// unknown (an ambiguous `put_if_match`), so it can recognise its own landed write.
    async fn update<T, R>(
        &self,
        what: &'static str,
        key: &str,
        mut step: impl FnMut(T, Option<&T>) -> Result<Step<T, R>, CoordError>,
    ) -> Result<R, CoordError>
    where
        T: Document,
    {
        let mut pending: Option<T> = None;
        for _ in 0..self.options.cas_rounds {
            let (current, etag) = self.read::<T>(what, key).await?;
            match step(current, pending.as_ref())? {
                Step::Done(result) => return Ok(result),
                Step::Write(next, result) => {
                    let bytes = doc::encode(key, &next)?;
                    match self.store.put_if_match(key, bytes, &etag).await {
                        Ok(PutIfMatch::Updated(_)) => return Ok(result),
                        Ok(PutIfMatch::PreconditionFailed) => pending = None,
                        Err(e) if e.is_ambiguous() => pending = Some(next),
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        Err(CoordError::Contention { key: key.into() })
    }

    /// Creates the execution record (`Running`), or returns the existing record of the same
    /// execution and plan.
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
            state: ExecutionStateV3::Running,
        };
        record.validate()?;
        let key = self.root.execution_record(execution_id)?.object_key;
        let bytes = doc::encode(&key, &record)?;
        match create_immutable(self.store, &key, &bytes, self.options.retries).await {
            Ok(()) => Ok(record),
            Err(CreateError::Differs(existing)) => {
                let existing: ExecutionRecordV3 = doc::decode(&key, &existing.bytes)?;
                if existing.plan_digest == record.plan_digest
                    && existing.deadline_at_ms == record.deadline_at_ms
                {
                    Ok(existing)
                } else {
                    Err(CoordError::Conflict {
                        what: "execution record",
                        key,
                    })
                }
            }
            Err(CreateError::Vanished) => Err(CoordError::Missing {
                what: "execution record",
                key,
            }),
            Err(CreateError::Store(e)) => Err(e.into()),
        }
    }

    pub async fn execution(&self, execution_id: &str) -> Result<ExecutionRecordV3, CoordError> {
        let key = self.root.execution_record(execution_id)?.object_key;
        Ok(self.read("execution record", &key).await?.0)
    }

    async fn running(&self, execution_id: &str) -> Result<ExecutionRecordV3, CoordError> {
        let record = self.execution(execution_id).await?;
        if record.state.is_terminal() {
            return Err(CoordError::ExecutionTerminal(record.state));
        }
        Ok(record)
    }

    /// Registers a stage: one fence record (fence 0) per planned task, then the immutable plan.
    /// Idempotent; a stage plan exists only once all its task records do.
    pub async fn register_stage(&self, plan: &StagePlanV3) -> Result<(), CoordError> {
        plan.validate()?;
        let plan_root =
            OutputRootV3::parse(&plan.output_root).map_err(ValidationErrorV3::InvalidOutputRoot)?;
        if plan_root != self.root {
            return Err(CoordError::WrongRoot {
                plan: plan_root.url(),
                coordinator: self.root.url(),
            });
        }
        let execution = self.running(&plan.execution_id).await?;
        if execution.plan_digest != plan.plan_digest {
            return Err(CoordError::Conflict {
                what: "stage plan digest",
                key: self.root.execution_record(&plan.execution_id)?.object_key,
            });
        }
        for task_id in &plan.tasks {
            let record = TaskFenceRecordV3 {
                contract_version: CONTRACT_VERSION_V3,
                execution_id: plan.execution_id.clone(),
                plan_digest: plan.plan_digest.clone(),
                stage_id: plan.stage_id.clone(),
                task_id: task_id.clone(),
                fence: 0,
                lease_expires_at_ms: 0,
                winner: None,
            };
            let key = self
                .root
                .task_fence(&plan.execution_id, &plan.stage_id, task_id)?
                .object_key;
            let bytes = doc::encode(&key, &record)?;
            match create_immutable(self.store, &key, &bytes, self.options.retries).await {
                Ok(()) => {}
                // An existing record has moved on (or is identical); it must be the same task.
                Err(CreateError::Differs(existing)) => {
                    let existing: TaskFenceRecordV3 = doc::decode(&key, &existing.bytes)?;
                    if existing.plan_digest != record.plan_digest {
                        return Err(CoordError::Conflict {
                            what: "task fence record",
                            key,
                        });
                    }
                }
                Err(CreateError::Vanished) => {
                    return Err(CoordError::Missing {
                        what: "task fence record",
                        key,
                    })
                }
                Err(CreateError::Store(e)) => return Err(e.into()),
            }
        }
        let key = self
            .root
            .stage_plan(&plan.execution_id, &plan.stage_id)?
            .object_key;
        self.create("stage plan", &key, plan).await?;
        Ok(())
    }

    pub async fn stage_plan(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<StagePlanV3, CoordError> {
        let key = self.root.stage_plan(execution_id, stage_id)?.object_key;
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

    /// Grants the task's next fence and starts its lease.
    pub async fn begin_attempt(
        &self,
        execution_id: &str,
        stage_id: &str,
        task_id: &str,
    ) -> Result<AttemptGrant, CoordError> {
        self.running(execution_id).await?;
        let key = self
            .root
            .task_fence(execution_id, stage_id, task_id)?
            .object_key;
        let lease_expires_at_ms = self.clock.now_ms().saturating_add(self.options.lease_ms);
        let grant = |r: &TaskFenceRecordV3| AttemptGrant {
            execution_id: r.execution_id.clone(),
            plan_digest: r.plan_digest.clone(),
            stage_id: r.stage_id.clone(),
            task_id: r.task_id.clone(),
            fence: r.fence,
            lease_expires_at_ms: r.lease_expires_at_ms,
        };
        self.update(
            "task fence record",
            &key,
            |current: TaskFenceRecordV3, pending| {
                if pending == Some(&current) {
                    // Our ambiguous write landed.
                    return Ok(Step::Done(grant(&current)));
                }
                if let Some(winner) = current.winner {
                    return Err(CoordError::TaskAlreadyAccepted {
                        winner: Box::new(winner),
                    });
                }
                let mut next = current;
                next.fence += 1;
                next.lease_expires_at_ms = lease_expires_at_ms;
                let granted = grant(&next);
                Ok(Step::Write(next, granted))
            },
        )
        .await
    }

    /// Accepts an invocation's receipt as the task's winner.
    ///
    /// The receipt must be at its derived key, match the reported size and checksum, carry the
    /// identity and the stage plan's output, schema and partitioning, and the execution must be
    /// running. The CAS then succeeds only at the task's current fence and only while it has no
    /// winner; accepting the existing winner again is idempotent.
    pub async fn accept(
        &self,
        identity: &TaskIdentityV3,
        receipt_ref: &CompletionReceiptRefV3,
    ) -> Result<Acceptance, CoordError> {
        identity.validate()?;
        receipt_ref.validate()?;
        let key = self.root.receipt(identity)?.object_key;
        let mismatch = |reason| CoordError::ReceiptMismatch {
            key: key.clone(),
            reason,
        };
        if receipt_ref.receipt.key != key {
            return Err(mismatch("not at the derived receipt key"));
        }
        let plan = self
            .stage_plan(&identity.execution_id, &identity.stage_id)
            .await?;
        if !plan.tasks.contains(&identity.task_id) {
            return Err(CoordError::UnplannedTask {
                stage_id: identity.stage_id.clone(),
                task_id: identity.task_id.clone(),
            });
        }
        let stored = get_retrying(self.store, &key, self.options.retries)
            .await?
            .ok_or_else(|| CoordError::ReceiptMissing { key: key.clone() })?;
        if !verifies(&stored.bytes, &receipt_ref.receipt) {
            return Err(mismatch(
                "size or checksum differs from the reported receipt",
            ));
        }
        let receipt: CompletionReceiptV3 = doc::decode(&key, &stored.bytes)?;
        if receipt.identity != *identity {
            return Err(mismatch("identity differs"));
        }
        if identity.plan_digest != plan.plan_digest {
            return Err(mismatch("plan digest differs from the stage plan"));
        }
        if receipt.output != plan.output
            || receipt.schema_fingerprint != plan.schema_fingerprint
            || receipt.partitioning != plan.partitioning
        {
            return Err(mismatch(
                "output, schema or partitioning differs from the stage plan",
            ));
        }
        if receipt.totals != receipt_ref.totals {
            return Err(mismatch("totals differ from the reported receipt"));
        }
        receipt.validate_keys(&self.root)?;
        self.running(&identity.execution_id).await?;
        let candidate = StageWinnerV3 {
            task_id: identity.task_id.clone(),
            fence: identity.fence,
            invocation_id: identity.invocation_id.clone(),
            receipt: receipt_ref.clone(),
        };
        let fence_key = self
            .root
            .task_fence(
                &identity.execution_id,
                &identity.stage_id,
                &identity.task_id,
            )?
            .object_key;
        self.update(
            "task fence record",
            &fence_key,
            |current: TaskFenceRecordV3, _| {
                if let Some(winner) = &current.winner {
                    return if *winner == candidate {
                        Ok(Step::Done(Acceptance {
                            winner: winner.clone(),
                            newly_accepted: false,
                        }))
                    } else {
                        Err(CoordError::NotWinner {
                            winner: Box::new(winner.clone()),
                        })
                    };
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

    /// Seals the stage once every planned task has a winner, or returns the existing seal.
    pub async fn seal_stage(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<ObjectRefV3, CoordError> {
        let key = self.root.stage_seal(execution_id, stage_id)?.object_key;
        if let Some(existing) = get_retrying(self.store, &key, self.options.retries).await? {
            doc::decode::<StageSealV3>(&key, &existing.bytes)?;
            return Ok(object_ref(key, &existing.bytes));
        }
        self.running(execution_id).await?;
        let plan = self.stage_plan(execution_id, stage_id).await?;
        let mut winners = Vec::with_capacity(plan.tasks.len());
        let mut missing = Vec::new();
        let mut missing_count = 0;
        let mut totals = SealTotalsV3 {
            tasks: 0,
            parts: 0,
            rows: 0,
            bytes: 0,
        };
        for task_id in &plan.tasks {
            let record = self.task_record(execution_id, stage_id, task_id).await?;
            match record.winner {
                Some(winner) => {
                    let t = &winner.receipt.totals;
                    totals.tasks += 1;
                    totals.parts = totals.parts.saturating_add(t.parts);
                    totals.rows = totals.rows.saturating_add(t.rows);
                    totals.bytes = totals.bytes.saturating_add(t.bytes);
                    winners.push(winner);
                }
                None => {
                    missing_count += 1;
                    if missing.len() < MISSING_TASKS_REPORTED {
                        missing.push(task_id.clone());
                    }
                }
            }
        }
        if missing_count > 0 {
            return Err(CoordError::StageIncomplete {
                missing: missing_count,
                examples: missing,
            });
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
        let bytes = self.create("stage seal", &key, &seal).await?;
        Ok(object_ref(key, &bytes))
    }

    /// Publishes a sealed stage as the execution's result, if the execution is still running
    /// and its deadline has not passed. After the deadline this records `DeadlineExceeded`
    /// instead and fails.
    pub async fn publish(
        &self,
        execution_id: &str,
        stage_id: &str,
        seal: &ObjectRefV3,
    ) -> Result<ExecutionRecordV3, CoordError> {
        seal.validate()?;
        let key = self.root.stage_seal(execution_id, stage_id)?.object_key;
        let reject = |reason| CoordError::SealMismatch {
            key: key.clone(),
            reason,
        };
        if seal.key != key {
            return Err(reject("not at the derived seal key"));
        }
        let stored = get_retrying(self.store, &key, self.options.retries)
            .await?
            .ok_or_else(|| reject("missing"))?;
        if !verifies(&stored.bytes, seal) {
            return Err(reject("size or checksum differs"));
        }
        let sealed: StageSealV3 = doc::decode(&key, &stored.bytes)?;
        if sealed.execution_id != execution_id || sealed.stage_id != stage_id {
            return Err(reject("identity differs"));
        }
        let now = self.clock.now_ms();
        let record_key = self.root.execution_record(execution_id)?.object_key;
        let published = ExecutionStateV3::Published {
            stage_id: stage_id.into(),
            seal: seal.clone(),
            at_ms: now,
        };
        let record = self
            .update(
                "execution record",
                &record_key,
                |current: ExecutionRecordV3, pending| {
                    if pending == Some(&current) {
                        // Our ambiguous write (publication or deadline) landed.
                        return Ok(Step::Done(current));
                    }
                    match &current.state {
                        ExecutionStateV3::Running => {
                            let mut next = current;
                            next.state = if now >= next.deadline_at_ms {
                                ExecutionStateV3::DeadlineExceeded { at_ms: now }
                            } else {
                                published.clone()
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

    /// Cancels a running execution; cancelling a cancelled execution is idempotent.
    pub async fn cancel(
        &self,
        execution_id: &str,
        reason: &str,
    ) -> Result<ExecutionRecordV3, CoordError> {
        let reason: String = if reason.len() > MAX_REASON_BYTES_V3 {
            let mut end = MAX_REASON_BYTES_V3;
            while !reason.is_char_boundary(end) {
                end -= 1;
            }
            reason[..end].into()
        } else {
            reason.into()
        };
        let now = self.clock.now_ms();
        self.terminal(
            execution_id,
            |state| match state {
                ExecutionStateV3::Running => Some(ExecutionStateV3::Cancelled {
                    reason: reason.clone(),
                    at_ms: now,
                }),
                _ => None,
            },
            |state| matches!(state, ExecutionStateV3::Cancelled { .. }),
        )
        .await
    }

    /// Records `DeadlineExceeded` once the deadline has passed; idempotent.
    pub async fn expire_deadline(
        &self,
        execution_id: &str,
    ) -> Result<ExecutionRecordV3, CoordError> {
        let now = self.clock.now_ms();
        let record = self.execution(execution_id).await?;
        if !record.state.is_terminal() && now < record.deadline_at_ms {
            return Err(CoordError::DeadlineNotReached);
        }
        self.terminal(
            execution_id,
            |state| match state {
                ExecutionStateV3::Running => {
                    Some(ExecutionStateV3::DeadlineExceeded { at_ms: now })
                }
                _ => None,
            },
            |state| matches!(state, ExecutionStateV3::DeadlineExceeded { .. }),
        )
        .await
    }

    /// Moves the execution record from `Running` to `transition(Running)`. Succeeds when the
    /// record ends in a state `is_ours` accepts; any other terminal state is
    /// [`CoordError::ExecutionTerminal`].
    async fn terminal(
        &self,
        execution_id: &str,
        transition: impl Fn(&ExecutionStateV3) -> Option<ExecutionStateV3>,
        is_ours: impl Fn(&ExecutionStateV3) -> bool,
    ) -> Result<ExecutionRecordV3, CoordError> {
        let key = self.root.execution_record(execution_id)?.object_key;
        let record = self
            .update(
                "execution record",
                &key,
                |current: ExecutionRecordV3, pending| {
                    if pending == Some(&current) {
                        return Ok(Step::Done(current));
                    }
                    match transition(&current.state) {
                        Some(state) => {
                            let mut next = current;
                            next.state = state;
                            let result = next.clone();
                            Ok(Step::Write(next, result))
                        }
                        None => Ok(Step::Done(current)),
                    }
                },
            )
            .await?;
        if is_ours(&record.state) {
            Ok(record)
        } else {
            Err(CoordError::ExecutionTerminal(record.state))
        }
    }
}
