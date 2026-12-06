//! The harness's **only** use of `axon-object-commit`'s coordinator: one small adapter over the
//! commit protocol (execution record, stage registration, fence grants, acceptance, seal,
//! publication, cancellation). The export driver speaks only this adapter's types, so a change
//! to the protocol's API changes this file.
use axon_object_commit::{CommitStore, CoordError, Coordinator, CoordinatorOptions};
use axon_scan_task::v3::{
    CompletionReceiptRefV3, ExecutionStateV3, ObjectRefV3, OutputRootV3, StagePlanV3,
    TaskIdentityV3,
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

pub(crate) struct Commit<'a> {
    inner: Coordinator<'a, dyn CommitStore + 'a>,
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
        // Unique among live coordinators: every fence grant is identified by it.
        let instance_id = format!("harness-{}-{}", std::process::id(), now_ms());
        Self {
            inner: Coordinator::new(
                store,
                root,
                clock,
                inspector,
                CoordinatorOptions {
                    lease_ms,
                    instance_id,
                    ..CoordinatorOptions::default()
                },
            ),
        }
    }

    pub(crate) async fn start(
        &self,
        plan: &StagePlanV3,
        deadline_at_ms: u64,
    ) -> Result<(), String> {
        self.inner
            .start_execution(&plan.execution_id, &plan.plan_digest, deadline_at_ms)
            .await
            .map_err(message)?;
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
                e @ (CoordError::NotWinner { .. }
                | CoordError::StaleFence { .. }
                | CoordError::TaskAlreadyAccepted { .. }
                | CoordError::TaskClosed(_)),
            ) => Ok(Offer::Lost(e.to_string())),
            Err(e) => Err(message(e)),
        }
    }

    /// Seals the stage (every planned task has a winner) and publishes it as the result.
    pub(crate) async fn seal_and_publish(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<ObjectRefV3, String> {
        let seal = self
            .inner
            .seal_stage(execution_id, stage_id)
            .await
            .map_err(message)?;
        self.inner
            .publish(execution_id, stage_id, &seal)
            .await
            .map_err(message)?;
        Ok(seal)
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
}
