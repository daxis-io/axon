//! The harness's **only** use of `axon-object-commit`'s coordinator: one small adapter over the
//! commit protocol (execution record, stage registration, fence grants, acceptance, seal,
//! publication, cancellation). The export driver speaks only this adapter's types, so a change
//! to the protocol's API changes this file.
use axon_object_commit::{
    AttemptWriter, CommitStore, CoordError, Coordinator, CoordinatorOptions, WriterOptions,
};
use sha2::{Digest, Sha256};

use super::ExportError;
use axon_scan_task::v3::{
    CompletionReceiptRefV3, ExecutionRecordV3, ExecutionStateV3, ObjectRefV3, OutputRootV3,
    SealTotalsV3, SinkSpecV3, StagePlanV3, StageSealV3, TaskIdentityV3, MAX_STAGE_OUTCOME_BYTES_V3,
};

/// Wall-clock milliseconds since the Unix epoch, for leases and the execution deadline.
pub(crate) fn now_ms() -> u64 {
    use axon_object_commit::Clock as _;
    axon_object_commit::clock::SystemClock.now_ms()
}

/// The outcome of offering one invocation's receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Offer {
    /// This invocation is the task's winner (`newly` false for a repeated delivery).
    Accepted {
        newly: bool,
        totals: axon_scan_task::v3::ManifestTotalsV3,
    },
    /// Another invocation already won, or the fence is stale: this copy is never visible.
    Lost(String),
}

/// A failed read of a just-persisted seal, with the kind a consumer's read of it would give.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SealedReadError {
    pub(crate) kind: axon_scan_task::LeafErrorKindV1,
    pub(crate) message: String,
}

pub(crate) struct Commit<'a> {
    inner: Coordinator<'a, dyn CommitStore + 'a>,
    /// This run's owner token: the coordinator instance id, unique among live coordinators.
    owner: String,
}

fn message(e: CoordError) -> String {
    e.to_string()
}

impl<'a> Commit<'a> {
    /// Acceptance verifies every part (size, SHA-256 and, through `inspector`, the schema
    /// fingerprint its Parquet footer declares) before it freezes a winner.
    pub(crate) fn new(
        store: &'a (dyn CommitStore + 'a),
        root: OutputRootV3,
        clock: &'a dyn axon_object_commit::Clock,
        inspector: &'a dyn axon_object_commit::PartInspector,
        lease_ms: u64,
    ) -> Self {
        // Unique among live coordinators on any host: every fence grant is identified by it.
        let owner = axon_object_commit::native::random_instance_id();
        let mut options = CoordinatorOptions::new(owner.clone());
        options.lease_ms = lease_ms;
        Self {
            inner: Coordinator::new(store, root, clock, inspector, options),
            owner,
        }
    }

    pub(crate) fn with_reduction_io(mut self, width: usize, paired: bool) -> Self {
        self.inner = self
            .inner
            .with_seal_reads(width)
            .with_paired_io(paired)
            .with_paired_plan_reuse(paired);
        self
    }

    /// The plan digest this run commits under: the plan's digest bound to this run's owner
    /// token, `SHA-256("axon-export-run-v1\n" || plan digest || "\n" || owner)`. The execution
    /// record persists it, so a record carrying it can only have been created by this run: no
    /// other caller (an identical concurrent run included) can produce it.
    pub(crate) fn run_digest(&self, plan_digest: &str) -> String {
        let mut hash = Sha256::new();
        hash.update(b"axon-export-run-v1\n");
        hash.update(plan_digest.as_bytes());
        hash.update(b"\n");
        hash.update(self.owner.as_bytes());
        hash.finalize().iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Starts the execution and confirms that **this run created it**. `plan.plan_digest` must
    /// be [`Self::run_digest`]: the stored record carries it, and only this run can produce it,
    /// so a `Running` record with it was created by this run (an ambiguous create is reconciled
    /// by reading the record back). Any other record under the id belongs to another caller:
    /// that is [`ExportError::Conflict`], and the caller must never cancel it. A start whose
    /// outcome cannot be read back is a commit error; the record, if it landed, carries this
    /// run's digest and nobody else can ever publish under it.
    pub(crate) async fn start_owned(
        &self,
        plan: &StagePlanV3,
        deadline_at_ms: u64,
    ) -> Result<(), ExportError> {
        let record = match self
            .inner
            .start_execution(&plan.execution_id, &plan.plan_digest, deadline_at_ms)
            .await
        {
            Ok(record) => record,
            Err(CoordError::Store(e)) if e.is_ambiguous() => self
                .inner
                .execution(&plan.execution_id)
                .await
                .map_err(|read| {
                    ExportError::Commit(format!("unresolved start ({e}); reading it back: {read}"))
                })?,
            Err(CoordError::Conflict { .. }) => {
                return Err(ExportError::Conflict(format!(
                    "execution {} already exists for another run",
                    plan.execution_id
                )))
            }
            Err(e) => return Err(ExportError::Commit(message(e))),
        };
        if record.plan_digest == plan.plan_digest
            && record.deadline_at_ms == deadline_at_ms
            && record.state == ExecutionStateV3::Running
        {
            Ok(())
        } else {
            Err(ExportError::Conflict(format!(
                "execution {} already exists for another run ({:?})",
                plan.execution_id, record.state
            )))
        }
    }

    /// Registers the stage of an execution this caller owns.
    pub(crate) async fn register(&self, plan: &StagePlanV3) -> Result<(), String> {
        self.inner.register_stage(plan).await.map_err(message)
    }

    pub(crate) async fn register_pair(
        &self,
        first: &StagePlanV3,
        second: &StagePlanV3,
    ) -> Result<(), String> {
        self.inner
            .register_stage_pair(first, second)
            .await
            .map_err(message)
    }

    /// Grants the task's next attempt fence, or `None` once the task already has a winner.
    pub(crate) async fn begin(
        &self,
        execution_id: &str,
        stage_id: &str,
        task_id: &str,
    ) -> Result<Option<u64>, String> {
        match self
            .inner
            .begin_attempt(execution_id, stage_id, task_id)
            .await
        {
            Ok(grant) => Ok(Some(grant.fence)),
            Err(CoordError::TaskAlreadyAccepted { .. }) => Ok(None),
            Err(e) => Err(message(e)),
        }
    }

    pub(crate) async fn offer(
        &self,
        identity: &TaskIdentityV3,
        receipt: &CompletionReceiptRefV3,
    ) -> Result<Offer, String> {
        match self.inner.accept(identity, receipt).await {
            Ok(acceptance) => Ok(Offer::Accepted {
                newly: acceptance.newly_accepted,
                totals: acceptance.winner.receipt.totals,
            }),
            Err(
                e @ (CoordError::NotWinner { .. }
                | CoordError::StaleFence { .. }
                | CoordError::TaskAlreadyAccepted { .. }
                | CoordError::TaskClosed(_)),
            ) => Ok(Offer::Lost(e.to_string())),
            Err(e) => Err(message(e)),
        }
    }

    /// Seals the stage once every planned task has a winner.
    pub(crate) async fn seal(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<ObjectRefV3, String> {
        self.inner
            .seal_stage(execution_id, stage_id)
            .await
            .map_err(message)
    }

    /// Publishes the sealed stage and settles the outcome for the run that created it. This
    /// exact result is success. A different publication or a fully fenced closure establishes
    /// failure. If the outcome remains unresolved, try to close the execution and reconcile any
    /// failed write against its record before returning [`ExportError::OutcomeUnknown`].
    pub(crate) async fn publish(
        &self,
        execution_id: &str,
        stage_id: &str,
        seal: &ObjectRefV3,
    ) -> Result<(), ExportError> {
        let ours = |state: &ExecutionStateV3| {
            matches!(
                state,
                ExecutionStateV3::Published { stage_id: s, seal: x, .. }
                    if s == stage_id && x == seal
            )
        };
        let error = match self.inner.publish(execution_id, stage_id, seal).await {
            Ok(_) => return Ok(()),
            Err(CoordError::ExecutionTerminal(state)) if ours(&state) => return Ok(()),
            Err(CoordError::ExecutionTerminal(state)) if state.is_settled() => {
                return Err(ExportError::Commit(format!(
                    "publishing refused: the execution is {state:?}"
                )))
            }
            Err(e) => message(e),
        };
        let not_published = |state: &ExecutionStateV3| {
            ExportError::Commit(format!(
                "publishing failed ({error}); the execution is {state:?}"
            ))
        };
        match self.inner.execution(execution_id).await {
            Ok(record) if ours(&record.state) => return Ok(()),
            Ok(record) if record.state.is_settled() => return Err(not_published(&record.state)),
            _ => {}
        }
        // Publication may still win before cancellation decides the record.
        let cancel = match self
            .inner
            .cancel_or_finish_expiry(execution_id, &format!("publishing failed: {error}"))
            .await
        {
            Ok(record) => return Err(not_published(&record.state)),
            Err(CoordError::ExecutionTerminal(state)) if ours(&state) => return Ok(()),
            Err(CoordError::ExecutionTerminal(state)) if state.is_settled() => {
                return Err(not_published(&state))
            }
            Err(e) => message(e),
        };
        // Reconcile an unresolved closure with one last read.
        match self.inner.execution(execution_id).await {
            Ok(record) if ours(&record.state) => Ok(()),
            Ok(record) if record.state.is_settled() => Err(not_published(&record.state)),
            last => Err(ExportError::OutcomeUnknown(format!(
                "execution {execution_id}: publishing failed ({error}), cancelling failed \
                 ({cancel}), and the record reads {}",
                match last {
                    Ok(record) => format!("{:?}", record.state),
                    Err(e) => format!("unreadable ({e})"),
                }
            ))),
        }
    }

    /// The closed state an execution's record establishes, as an [`Interrupt`]: `Cancelled`
    /// (carrying the durable reason) or
    /// `DeadlineExceeded` (at `deadline_at_ms`, this run's deadline). Any other state is not a
    /// closure this run can report.
    ///
    /// [`Interrupt`]: crate::control::Interrupt
    fn closed_state(
        state: &ExecutionStateV3,
        deadline_at_ms: u64,
    ) -> Result<crate::control::Interrupt, String> {
        use crate::control::Interrupt;
        match state {
            ExecutionStateV3::Cancelled {
                reason,
                fenced: true,
                ..
            } => Ok(Interrupt::Cancelled(reason.clone())),
            ExecutionStateV3::DeadlineExceeded { fenced: true, .. } => {
                Ok(Interrupt::DeadlineExceeded { deadline_at_ms })
            }
            other => Err(format!("the execution is {other:?}")),
        }
    }

    /// The state a closure call established or observed (`Err` when the call failed).
    fn settled(result: Result<ExecutionRecordV3, CoordError>) -> Result<ExecutionStateV3, String> {
        match result {
            Ok(record) => Ok(record.state),
            Err(CoordError::ExecutionTerminal(state)) if state.is_settled() => Ok(state),
            Err(e) => Err(message(e)),
        }
    }

    /// Maps a closure attempt to the durable closed state: the state the call returned, or, when
    /// the call failed, the record read back. `Err` only when no closed state is established
    /// (the closure is genuinely unresolved).
    async fn durable_closure(
        &self,
        execution_id: &str,
        attempt: Result<ExecutionStateV3, String>,
        deadline_at_ms: u64,
    ) -> Result<crate::control::Interrupt, String> {
        let state = match attempt {
            Ok(state) => state,
            Err(failure) => match self.inner.execution(execution_id).await {
                Ok(record) => {
                    return Self::closed_state(&record.state, deadline_at_ms)
                        .map_err(|state| format!("{failure}; {state}"))
                }
                Err(e) => {
                    return Err(format!(
                        "{failure}; the execution record cannot be read: {}",
                        message(e)
                    ))
                }
            },
        };
        Self::closed_state(&state, deadline_at_ms)
    }

    /// Cancels an execution this run created and returns the closed state its record
    /// establishes (`Cancelled`, or `DeadlineExceeded` when the deadline closed it first); `Err`
    /// when no closure is established (the caller must not claim one).
    pub(crate) async fn cancel_confirmed(
        &self,
        execution_id: &str,
        reason: &str,
        deadline_at_ms: u64,
    ) -> Result<crate::control::Interrupt, String> {
        let attempt = Self::settled(
            self.inner
                .cancel_or_finish_expiry(execution_id, reason)
                .await,
        );
        self.durable_closure(execution_id, attempt, deadline_at_ms)
            .await
    }

    /// Closes an execution this run created whose work was interrupted
    /// ([`crate::control::RunControl`] or the deadline), so nothing of it can be published: a
    /// cancellation is `Cancelled` with its reason; the deadline is the protocol's
    /// `DeadlineExceeded` (`expire_deadline`), or a cancellation when the store's record says the
    /// deadline is not reached yet (clock skew) or the expiry cannot be recorded.
    ///
    /// Returns the closed state the **durable record** establishes, whatever the interrupt was:
    /// a run cancelled while its deadline fired concurrently stays `Cancelled` if the record says
    /// so, and the other way round. Returns `Err` if completed fencing cannot be confirmed.
    pub(crate) async fn close_interrupted(
        &self,
        execution_id: &str,
        interrupt: &crate::control::Interrupt,
        deadline_at_ms: u64,
    ) -> Result<crate::control::Interrupt, String> {
        use crate::control::Interrupt;
        let attempt = match interrupt {
            Interrupt::Cancelled(reason) => Self::settled(
                self.inner
                    .cancel_or_finish_expiry(execution_id, reason)
                    .await,
            ),
            Interrupt::DeadlineExceeded { deadline_at_ms } => {
                // `DeadlineExceeded` is recorded only once the deadline itself has passed.
                crate::control::deadline_reached(*deadline_at_ms).await;
                let expired = Self::settled(self.inner.expire_deadline(execution_id).await);
                match expired {
                    Ok(state) => Ok(state),
                    Err(first) => Self::settled(
                        self.inner
                            .cancel_or_finish_expiry(
                                execution_id,
                                &format!("deadline exceeded (expiry not recorded: {first})"),
                            )
                            .await,
                    ),
                }
            }
        };
        self.durable_closure(execution_id, attempt, deadline_at_ms)
            .await
    }

    /// Completes a known-empty task as its executor would: an empty receipt (no parts, no
    /// pages) written create-only through the commit protocol's writer under `authorized`.
    pub(crate) async fn write_empty_receipt(
        &self,
        store: &(dyn CommitStore + '_),
        identity: TaskIdentityV3,
        sink: &SinkSpecV3,
        authorized: &OutputRootV3,
    ) -> Result<CompletionReceiptRefV3, String> {
        AttemptWriter::for_sink(store, identity, sink, authorized, WriterOptions::default())
            .map_err(|e| e.to_string())?
            .finish()
            .await
            .map_err(|e| e.to_string())
    }

    /// The sealed totals and winner count, read back (bounded by the reference's size) and
    /// verified (size, SHA-256, document validation) **before** publication: the export's
    /// totals come from what is frozen, not from what this coordinator happened to observe.
    pub(crate) async fn sealed_totals(
        &self,
        store: &(dyn CommitStore + '_),
        seal: &ObjectRefV3,
    ) -> Result<(SealTotalsV3, u64), String> {
        self.sealed_totals_typed(store, seal)
            .await
            .map_err(|e| e.message)
    }

    /// Overlap two independent seal reads only when their combined declared
    /// size fits a single seal's existing byte ceiling. Each GET remains bounded
    /// by its reference. Keep the first stage's error precedence.
    pub(crate) async fn reduction_totals(
        &self,
        store: &(dyn CommitStore + '_),
        partial: &ObjectRefV3,
        final_stage: &ObjectRefV3,
        parallel: bool,
    ) -> Result<[(SealTotalsV3, u64); 2], String> {
        let first = self.sealed_totals(store, partial);
        let second = self.sealed_totals(store, final_stage);
        if parallel && partial.bytes.saturating_add(final_stage.bytes) <= MAX_STAGE_OUTCOME_BYTES_V3
        {
            let (a, b) = futures::future::join(first, second).await;
            Ok([a?, b?])
        } else {
            Ok([first.await?, second.await?])
        }
    }

    /// [`Self::sealed_totals`] with the failure's kind kept: a seal over its ceiling is a cap
    /// (`LimitExceeded`); a missing seal, a size or SHA-256 mismatch (a stored seal longer than
    /// its reference included, which the store refuses before delivering its body, as the
    /// shared consumer classifies it) or an invalid document is `Corrupt`; a failed store read
    /// is `Io`.
    pub(crate) async fn sealed_totals_typed(
        &self,
        store: &(dyn CommitStore + '_),
        seal: &ObjectRefV3,
    ) -> Result<(SealTotalsV3, u64), SealedReadError> {
        use axon_scan_task::LeafErrorKindV1 as Kind;
        let fail = |kind: Kind, e: String| SealedReadError {
            kind,
            message: format!("reading the sealed totals: {e}"),
        };
        if seal.bytes > MAX_STAGE_OUTCOME_BYTES_V3 {
            return Err(fail(
                Kind::LimitExceeded,
                format!("seal {} is over its ceiling", seal.key),
            ));
        }
        let stored = store
            .get(&seal.key, seal.bytes)
            .await
            .map_err(|e| match e {
                axon_object_commit::StoreError::TooLarge { size, .. } => fail(
                    Kind::Corrupt,
                    format!(
                        "seal {} holds {size} bytes, its reference {}",
                        seal.key, seal.bytes
                    ),
                ),
                other => fail(Kind::Io, other.to_string()),
            })?
            .ok_or_else(|| fail(Kind::Corrupt, format!("seal {} is missing", seal.key)))?;
        if !axon_object_commit::checksum::verifies(&stored.bytes, seal) {
            return Err(fail(
                Kind::Corrupt,
                format!("seal {} fails its size or SHA-256", seal.key),
            ));
        }
        let corrupt = |e: String| fail(Kind::Corrupt, e);
        let text = std::str::from_utf8(&stored.bytes).map_err(|e| corrupt(e.to_string()))?;
        let seal = StageSealV3::from_json(text).map_err(|e| corrupt(e.to_string()))?;
        seal.validate().map_err(|e| corrupt(e.to_string()))?;
        Ok((seal.totals, seal.winners.len() as u64))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axon_scan_task::v3::{
        OutputKindV3, PartitioningSpecV3, PlannedTaskV3, SinkLimitsV3, CONTRACT_VERSION_V3,
    };

    use super::*;

    fn plan(digest: String) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: "twins".into(),
            plan_digest: digest,
            stage_id: "export".into(),
            output_root: "s3://exports/twins/".into(),
            output: OutputKindV3::ParquetExport,
            schema_fingerprint: "f".repeat(64),
            partitioning: PartitioningSpecV3::single(),
            limits: SinkLimitsV3 {
                max_parts: 1,
                max_open_partitions: 1,
                max_bytes: 1,
            },
            tasks: vec![PlannedTaskV3 {
                task_id: "t".into(),
                output_partition: None,
            }],
        }
    }

    #[tokio::test]
    async fn reduction_totals_share_one_seal_byte_budget_and_keep_error_order() {
        use axon_object_commit::{checksum::object_ref, Fault, FaultRule, FaultyStore, Op};
        let clock = axon_object_commit::ManualClock::new(1);
        let inspector = axon_scan_leaf::export::ParquetPartInspector;
        let root = OutputRootV3::parse("s3://exports/twins/").unwrap();
        for (parallel, second_bytes, gets) in [
            (false, 1, 1),
            (true, 1, 2),
            (true, MAX_STAGE_OUTCOME_BYTES_V3 - 1, 2),
            (true, MAX_STAGE_OUTCOME_BYTES_V3, 1),
            (true, u64::MAX, 1),
        ] {
            let store = FaultyStore::new(axon_object_commit::MemoryCommitStore::new(Arc::new(
                axon_object_commit::ManualClock::new(1),
            )))
            .with_rule(FaultRule::new(Op::Get, "partial", Fault::Delay(1)));
            let stages = Commit::new(&store, root.clone(), &clock, &inspector, 60_000);
            let first = object_ref("partial", b"a");
            let mut second = object_ref("final", b"b");
            second.bytes = second_bytes;
            let mut call = Box::pin(stages.reduction_totals(&store, &first, &second, parallel));
            // Both seals are missing. The final GET can finish before the
            // paused partial GET only when both fit, but its error cannot win.
            assert!(futures::poll!(call.as_mut()).is_pending());
            assert_eq!(store.log().len(), gets);
            assert!(call.await.unwrap_err().contains("partial is missing"));
            assert_eq!(store.log().len(), gets);
        }
    }

    /// Two runs of the identical plan with the identical deadline: only the run that created
    /// the execution owns it; the other gets a conflict and never touches it.
    #[tokio::test]
    async fn identical_starts_leave_the_execution_to_its_creator() {
        let clock = axon_object_commit::ManualClock::new(1);
        let store = axon_object_commit::MemoryCommitStore::new(Arc::new(
            axon_object_commit::ManualClock::new(1),
        ));
        let inspector = axon_scan_leaf::export::ParquetPartInspector;
        let root = OutputRootV3::parse("s3://exports/twins/").unwrap();
        let creator = Commit::new(&store, root.clone(), &clock, &inspector, 60_000);
        let observer = Commit::new(&store, root, &clock, &inspector, 60_000);
        let digest = "a".repeat(64);
        let deadline = 1_000_000;
        assert_ne!(creator.run_digest(&digest), observer.run_digest(&digest));
        let theirs = plan(creator.run_digest(&digest));
        creator.start_owned(&theirs, deadline).await.unwrap();
        let error = observer
            .start_owned(&plan(observer.run_digest(&digest)), deadline)
            .await
            .unwrap_err();
        assert!(matches!(error, ExportError::Conflict(_)), "{error}");
        assert_eq!(
            creator.inner.execution("twins").await.unwrap().state,
            ExecutionStateV3::Running
        );
        // The creator's repeated start (an ambiguous create read back) is still its own, and
        // only it settles the execution.
        creator.start_owned(&theirs, deadline).await.unwrap();
        creator
            .cancel_confirmed("twins", "creator failed", deadline)
            .await
            .unwrap();
        assert!(matches!(
            creator.inner.execution("twins").await.unwrap().state,
            ExecutionStateV3::Cancelled { .. }
        ));
    }
}
