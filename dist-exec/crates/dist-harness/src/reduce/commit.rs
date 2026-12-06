//! The two-stage driver's **only** use of `axon-object-commit`'s coordinator: one small adapter
//! over the commit protocol (execution record, registration of both stages, fence grants,
//! acceptance, per-stage seals, publication of the final stage, cancellation). It mirrors the
//! export's adapter (`export/commit.rs`: ownership-confirmed start, totals verified before
//! publication, publication reconciled against the record) but registers and seals two stages,
//! so the export's adapter stays untouched.
use axon_object_commit::{
    AttemptWriter, CommitStore, CoordError, Coordinator, CoordinatorOptions, WriterOptions,
};
use axon_scan_task::v3::{
    CompletionReceiptRefV3, ExecutionRecordV3, ExecutionStateV3, ManifestTotalsV3, ObjectRefV3,
    OutputRootV3, SealTotalsV3, SinkSpecV3, StagePlanV3, StageSealV3, TaskIdentityV3,
    MAX_STAGE_OUTCOME_BYTES_V3,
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
        totals: ManifestTotalsV3,
    },
    /// Another invocation already won, or the fence is stale: this copy is never visible.
    Lost,
}

pub(crate) struct Stages<'a> {
    inner: Coordinator<'a, dyn CommitStore + 'a>,
}

fn message(e: CoordError) -> String {
    e.to_string()
}

impl<'a> Stages<'a> {
    /// Acceptance verifies every part (size, SHA-256 and, through `inspector`, the schema
    /// fingerprint and row count the part declares) before it freezes a winner.
    pub(crate) fn new(
        store: &'a (dyn CommitStore + 'a),
        root: OutputRootV3,
        clock: &'a dyn axon_object_commit::Clock,
        inspector: &'a dyn axon_object_commit::PartInspector,
        lease_ms: u64,
    ) -> Self {
        let mut options = CoordinatorOptions::new(axon_object_commit::native::random_instance_id());
        options.lease_ms = lease_ms;
        Self {
            inner: Coordinator::new(store, root, clock, inspector, options),
        }
    }

    /// Starts the execution and confirms that **this caller owns it**: the stored record is
    /// `Running` with this plan digest and deadline (an ambiguous start is reconciled against the
    /// stored record). Any other outcome is an error the caller must not answer by cancelling:
    /// the execution is not this caller's.
    pub(crate) async fn start_owned(
        &self,
        execution_id: &str,
        plan_digest: &str,
        deadline_at_ms: u64,
    ) -> Result<(), String> {
        let record = match self
            .inner
            .start_execution(execution_id, plan_digest, deadline_at_ms)
            .await
        {
            Ok(record) => record,
            Err(CoordError::Store(e)) if e.is_ambiguous() => self
                .inner
                .execution(execution_id)
                .await
                .map_err(|read| format!("unresolved start ({e}); reading it back: {read}"))?,
            Err(e) => {
                return Err(format!(
                    "execution {execution_id} is not this caller's: {}",
                    message(e)
                ))
            }
        };
        if record.plan_digest == plan_digest
            && record.deadline_at_ms == deadline_at_ms
            && record.state == ExecutionStateV3::Running
        {
            Ok(())
        } else {
            Err(format!(
                "execution {execution_id} is not this caller's (digest {}, deadline {}, {:?})",
                record.plan_digest, record.deadline_at_ms, record.state
            ))
        }
    }

    /// Registers a stage of an execution this caller owns, before any of its attempts.
    pub(crate) async fn register(&self, plan: &StagePlanV3) -> Result<(), String> {
        self.inner.register_stage(plan).await.map_err(message)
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
                CoordError::NotWinner { .. }
                | CoordError::StaleFence { .. }
                | CoordError::TaskAlreadyAccepted { .. }
                | CoordError::TaskClosed(_),
            ) => Ok(Offer::Lost),
            Err(e) => Err(message(e)),
        }
    }

    /// Seals a stage once every planned task has a winner.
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

    /// Publishes a sealed stage as the execution's result. A failed or ambiguous publish is
    /// reconciled against the execution record: if it reads `Published` with this stage and
    /// seal, the result is visible and this succeeds.
    pub(crate) async fn publish(
        &self,
        execution_id: &str,
        stage_id: &str,
        seal: &ObjectRefV3,
    ) -> Result<(), String> {
        let error = match self.inner.publish(execution_id, stage_id, seal).await {
            Ok(_) => return Ok(()),
            Err(e) => message(e),
        };
        match self.inner.execution(execution_id).await {
            Ok(ExecutionRecordV3 {
                state:
                    ExecutionStateV3::Published {
                        stage_id: published,
                        seal: published_seal,
                        ..
                    },
                ..
            }) if published == stage_id && published_seal == *seal => Ok(()),
            _ => Err(error),
        }
    }

    /// Cancels the execution so nothing of it can be published.
    pub(crate) async fn cancel(&self, execution_id: &str, reason: &str) -> Result<(), String> {
        match self.inner.cancel(execution_id, reason).await {
            Ok(_) | Err(CoordError::ExecutionTerminal(ExecutionStateV3::Cancelled { .. })) => {
                Ok(())
            }
            Err(e) => Err(message(e)),
        }
    }

    /// Completes a known-empty task as its executor would: an empty receipt (no parts) written
    /// create-only through the commit protocol's writer under `authorized`.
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

    /// A sealed stage's totals and winner count, read back (bounded by the reference's size) and
    /// verified (size, SHA-256, document validation).
    pub(crate) async fn sealed_totals(
        &self,
        store: &(dyn CommitStore + '_),
        seal: &ObjectRefV3,
    ) -> Result<(SealTotalsV3, u64), String> {
        if seal.bytes > MAX_STAGE_OUTCOME_BYTES_V3 {
            return Err(format!("seal {} is over its ceiling", seal.key));
        }
        let stored = store
            .get(&seal.key, seal.bytes)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("seal {} is missing", seal.key))?;
        if !axon_object_commit::checksum::verifies(&stored.bytes, seal) {
            return Err(format!("seal {} fails its size or SHA-256", seal.key));
        }
        let text = std::str::from_utf8(&stored.bytes).map_err(|e| e.to_string())?;
        let seal = StageSealV3::from_json(text).map_err(|e| e.to_string())?;
        seal.validate().map_err(|e| e.to_string())?;
        Ok((seal.totals, seal.winners.len() as u64))
    }
}
