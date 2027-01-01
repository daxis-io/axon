//! Operator-only recovery for the local fixture when the coordinator died during reduction.
//! The supervisor owns invocation authorization, process death and independent worker drain.
use super::{LocalWorker, Result, MISMATCH};
use axon_front_door::run::execution_root;
use axon_object_commit::{
    clock::SystemClock,
    doc::{self, Document},
    native::random_instance_id,
    Clock, CommitStore, Coordinator, CoordinatorOptions, PartInspector,
};
use axon_scan_coordinator::{EMPTY_TASK_ID, FINAL_STAGE_ID, PARTIAL_STAGE_ID};
use axon_scan_task::v3::{
    validate_digest, ExecutionRecordV3, ExecutionStateV3, OutputKindV3, OutputRootV3, PartCodecV3,
    StageClosedV3, StageSealV3,
};
use serde_json::{json, Value};
use std::time::Duration;

struct NoReadback;

impl PartInspector for NoReadback {
    fn schema_fingerprint(&self, _: PartCodecV3, _: &[u8]) -> std::result::Result<String, String> {
        Err("fixture expiry cannot accept or consume data".into())
    }
}

pub(super) async fn run(path: &str, sha: &str, id: &str) -> Result<()> {
    let attempt = async {
        let (authorized, store) = LocalWorker::load(path, sha)?.output()?;
        expire(store.as_ref(), &authorized, &SystemClock, sha, id).await
    };
    // Store errors can contain private local configuration. Only confirmed closures go to stdout.
    let Ok(Ok(proof)) = tokio::time::timeout(Duration::from_secs(10), attempt).await else {
        return Err("fixture expiry not confirmed".into());
    };
    println!("{proof}");
    Ok(())
}

async fn outcome<T: Document>(store: &dyn CommitStore, key: &str) -> Result<T> {
    let object = store.get(key, T::MAX_BYTES).await?.ok_or(MISMATCH)?;
    Ok(doc::decode(key, &object.bytes)?)
}

// A partial seal is create-only. Check it against the registered plan and frozen winners
// without calling seal_stage (which could create evidence if the stage wasn't sealed).
async fn verify_work(
    store: &dyn CommitStore,
    coordinator: &Coordinator<'_, dyn CommitStore + '_>,
    record: &ExecutionRecordV3,
) -> Result<()> {
    let id = &record.execution_id;
    let root = coordinator.root();
    let key = root.stage_seal(id, PARTIAL_STAGE_ID)?.object_key;
    let seal: StageSealV3 = outcome(store, &key).await?;
    if seal.execution_id != *id
        || seal.plan_digest != record.plan_digest
        || seal.stage_id != PARTIAL_STAGE_ID
        || seal.output_root != root.url()
        || seal.output != OutputKindV3::AggregateStateExchange
        || seal.totals.parts == 0
    {
        return Err(MISMATCH.into());
    }

    let mut reducer_granted = false;
    for (stage, output) in [
        (PARTIAL_STAGE_ID, OutputKindV3::AggregateStateExchange),
        (FINAL_STAGE_ID, OutputKindV3::ParquetExport),
    ] {
        let plan = coordinator.stage_plan(id, stage).await?;
        if plan.execution_id != *id
            || plan.stage_id != stage
            || plan.plan_digest != record.plan_digest
            || plan.output_root != root.url()
            || plan.output != output
            || plan.partitioning != seal.partitioning
            || (stage == PARTIAL_STAGE_ID
                && (plan.schema_fingerprint != seal.schema_fingerprint
                    || plan.tasks.len() != seal.winners.len()))
        {
            return Err(MISMATCH.into());
        }
        for (i, task) in plan.tasks.iter().enumerate() {
            let fence = coordinator.task_record(id, stage, &task.task_id).await?;
            if !fence.is_for(id, &record.plan_digest, stage, &task.task_id)
                || fence.deadline_at_ms != record.deadline_at_ms
            {
                return Err(MISMATCH.into());
            }
            if stage == PARTIAL_STAGE_ID {
                if task.task_id == EMPTY_TASK_ID || fence.winner.as_ref() != seal.winners.get(i) {
                    return Err(MISMATCH.into());
                }
            } else {
                if fence.winner.is_some()
                    || (record.state.is_closed() && fence.closed != record.state.closure())
                {
                    return Err(MISMATCH.into());
                }
                reducer_granted |= fence.fence > 0;
            }
        }
    }
    if !reducer_granted {
        return Err(MISMATCH.into());
    }
    Ok(())
}

async fn expire(
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    sha: &str,
    id: &str,
) -> Result<Value> {
    validate_digest("execution_id", id)?;
    let root = execution_root(authorized, id)?;
    let c = Coordinator::new(
        store,
        root,
        clock,
        &NoReadback,
        CoordinatorOptions::new(random_instance_id()),
    );
    let before = c.execution(id).await?;
    if before.execution_id != id
        || before.stages != [PARTIAL_STAGE_ID, FINAL_STAGE_ID]
        || before.deadline_at_ms > clock.now_ms()
        || matches!(before.state, ExecutionStateV3::Published { .. })
    {
        return Err(MISMATCH.into());
    }
    verify_work(store, &c, &before).await?;
    // Never start an execution, dispatch work, or initiate cancellation of a running owner.
    let closed = match &before.state {
        ExecutionStateV3::Cancelled { reason, .. } => c.cancel(id, reason).await?,
        _ => c.expire_deadline(id).await?,
    };
    let status = match closed.state {
        ExecutionStateV3::DeadlineExceeded {
            fenced: true,
            at_ms,
        } if at_ms >= before.deadline_at_ms => "deadline_exceeded",
        ExecutionStateV3::Cancelled { fenced: true, .. } => "cancelled",
        _ => return Err(MISMATCH.into()),
    };
    if closed.execution_id != id
        || closed.plan_digest != before.plan_digest
        || closed.deadline_at_ms != before.deadline_at_ms
        || closed.stages != before.stages
        || c.execution(id).await? != closed
    {
        return Err(MISMATCH.into());
    }
    let key = c.root().stage_seal(id, FINAL_STAGE_ID)?.object_key;
    let tombstone: StageClosedV3 = outcome(store, &key).await?;
    if tombstone.execution_id != id
        || tombstone.plan_digest != closed.plan_digest
        || tombstone.stage_id != FINAL_STAGE_ID
        || Some(tombstone.closure) != closed.state.closure()
    {
        return Err(MISMATCH.into());
    }
    verify_work(store, &c, &closed).await?;
    Ok(json!({
        "version": 1, "catalog_sha256": sha, "execution_id": id, "plan_digest": closed.plan_digest,
        "deadline_at_ms": closed.deadline_at_ms, "outcome": status, "fenced": true
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_object_commit::{AttemptWriter, ManualClock, MemoryCommitStore};
    use axon_scan_task::v3::{
        PartitioningSpecV3, PlannedTaskV3, SinkLimitsV3, SinkSpecV3, StagePlanV3,
    };
    use std::sync::Arc;

    const DEADLINE: u64 = 1_700_000_010_000;
    struct Inspector;
    impl PartInspector for Inspector {
        fn schema_fingerprint(
            &self,
            _: PartCodecV3,
            _: &[u8],
        ) -> std::result::Result<String, String> {
            Ok("c".repeat(64))
        }
    }

    struct Fixture {
        authorized: OutputRootV3,
        clock: Arc<ManualClock>,
        store: MemoryCommitStore,
        id: String,
    }

    impl Fixture {
        fn new() -> Self {
            let clock = Arc::new(ManualClock::new(DEADLINE - 10_000));
            Self {
                authorized: OutputRootV3::parse("s3://exchange/revenue/").unwrap(),
                store: MemoryCommitStore::new(clock.clone()),
                clock,
                id: "a".repeat(64),
            }
        }

        fn coordinator(&self) -> Coordinator<'_, MemoryCommitStore> {
            Coordinator::new(
                &self.store,
                execution_root(&self.authorized, &self.id).unwrap(),
                &*self.clock,
                &Inspector,
                CoordinatorOptions::new("owner"),
            )
        }

        async fn recover(&self) -> Result<Value> {
            expire(
                &self.store,
                &self.authorized,
                &*self.clock,
                &"d".repeat(64),
                &self.id,
            )
            .await
        }

        async fn scan(&self) {
            let c = self.coordinator();
            let plan = StagePlanV3 {
                contract_version: 3,
                execution_id: self.id.clone(),
                plan_digest: "b".repeat(64),
                stage_id: PARTIAL_STAGE_ID.into(),
                output_root: c.root().url(),
                output: OutputKindV3::AggregateStateExchange,
                schema_fingerprint: "c".repeat(64),
                partitioning: PartitioningSpecV3::single(),
                limits: SinkLimitsV3 {
                    max_parts: 1,
                    max_open_partitions: 1,
                    max_bytes: 1024,
                },
                tasks: vec![PlannedTaskV3 {
                    task_id: "scan".into(),
                    output_partition: None,
                }],
            };
            c.start_execution(&self.id, &plan.plan_digest, DEADLINE)
                .await
                .unwrap();
            c.register_stage(&plan).await.unwrap();
            c.register_stage(&StagePlanV3 {
                stage_id: FINAL_STAGE_ID.into(),
                output: OutputKindV3::ParquetExport,
                tasks: vec![PlannedTaskV3 {
                    task_id: "reduce".into(),
                    output_partition: Some(0),
                }],
                ..plan.clone()
            })
            .await
            .unwrap();
            let identity = c
                .begin_attempt(&self.id, PARTIAL_STAGE_ID, "scan")
                .await
                .unwrap()
                .identity("leaf");
            let sink = SinkSpecV3 {
                output: plan.output,
                output_root: plan.output_root,
                partitioning: plan.partitioning,
                schema_fingerprint: plan.schema_fingerprint,
                part_target_bytes: 1024,
                limits: plan.limits,
            };
            let mut writer = AttemptWriter::for_sink(
                &self.store,
                identity.clone(),
                &sink,
                c.root(),
                Default::default(),
            )
            .unwrap();
            writer.write_part(0, None, 1, "data".into()).await.unwrap();
            c.accept(&identity, &writer.finish().await.unwrap())
                .await
                .unwrap();
            c.seal_stage(&self.id, PARTIAL_STAGE_ID).await.unwrap();
        }

        async fn interrupted(&self) {
            self.scan().await;
            self.coordinator()
                .begin_attempt(&self.id, FINAL_STAGE_ID, "reduce")
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn no_creation_or_early_expiry_and_no_proof_before_reduction() {
        let f = Fixture::new();
        assert!(f.recover().await.is_err());
        assert!(f.store.keys().is_empty());
        f.scan().await;
        f.clock.set(DEADLINE);
        assert!(f.recover().await.is_err());
        assert_eq!(
            f.coordinator().execution(&f.id).await.unwrap().state,
            ExecutionStateV3::Running
        );
    }

    #[tokio::test]
    async fn deadline_proof_is_repeatable_and_requires_the_final_fence() {
        let f = Fixture::new();
        f.interrupted().await;
        let c = f.coordinator();
        assert!(f.recover().await.is_err());
        assert_eq!(
            c.execution(&f.id).await.unwrap().state,
            ExecutionStateV3::Running
        );
        f.clock.set(DEADLINE);
        let expected = json!({
            "version":1, "catalog_sha256":"d".repeat(64), "execution_id":f.id, "plan_digest":"b".repeat(64),
            "deadline_at_ms":DEADLINE, "outcome":"deadline_exceeded", "fenced":true
        });
        assert_eq!(f.recover().await.unwrap(), expected);
        assert_eq!(f.recover().await.unwrap(), expected);
        assert!(c
            .begin_attempt(&f.id, FINAL_STAGE_ID, "reduce")
            .await
            .is_err());
        let key = c
            .root()
            .stage_seal(&f.id, FINAL_STAGE_ID)
            .unwrap()
            .object_key;
        f.store.overwrite(&key, "invalid".into());
        assert!(f.recover().await.is_err());
    }

    #[tokio::test]
    async fn reject_wrong_identity_or_published_and_resume_interrupted_cancellation() {
        let f = Fixture::new();
        f.interrupted().await;
        let c = f.coordinator();
        let key = c.root().execution_record(&f.id).unwrap().object_key;
        let seal = c.seal_stage(&f.id, PARTIAL_STAGE_ID).await.unwrap();
        let mut record = c.execution(&f.id).await.unwrap();
        f.clock.set(DEADLINE);
        record.execution_id = "e".repeat(64);
        f.store.overwrite(&key, doc::encode(&key, &record).unwrap());
        assert!(f.recover().await.is_err());
        record.execution_id = f.id.clone();
        record.state = ExecutionStateV3::Published {
            stage_id: PARTIAL_STAGE_ID.into(),
            seal,
            at_ms: DEADLINE - 1,
        };
        f.store.overwrite(&key, doc::encode(&key, &record).unwrap());
        assert!(f.recover().await.is_err());
        assert_eq!(c.execution(&f.id).await.unwrap(), record);
        record.state = ExecutionStateV3::Cancelled {
            reason: "stop".into(),
            at_ms: DEADLINE - 1,
            fenced: false,
        };
        f.store.overwrite(&key, doc::encode(&key, &record).unwrap());
        assert_eq!(f.recover().await.unwrap()["outcome"], "cancelled");
        assert!(c.execution(&f.id).await.unwrap().state.is_closed());
    }
}
