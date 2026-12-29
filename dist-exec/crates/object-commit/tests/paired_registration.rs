//! A reduction registers both plans before dispatch. Its single execution CAS
//! determines which task fences a concurrent closer must settle.
mod support;

use axon_object_commit::conformance::PLAN;
use axon_object_commit::{CoordError, Fault, FaultRule, FaultyStore, Op};
use axon_scan_task::v3::{ClosureV3, MAX_STAGES_V3};
use futures::executor::block_on;
use support::*;

#[test]
fn a_fresh_pair_needs_one_execution_cas_and_two_execution_reads() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let counted = FaultyStore::new(&store);
        let c = coord(&counted, &root, &clock, "owner");
        c.start_execution("e", PLAN, DEADLINE).await.unwrap();
        let partial = plan(&root, "e", "partial", &[("a", None), ("b", None)]);
        let last = plan(&root, "e", "final", &[("a", None)]);
        c.register_stage_pair(&partial, &last).await.unwrap();
        let log = counted.log();
        let count = |op| {
            log.iter()
                .filter(|r| r.op == op && r.key.ends_with("_execution.json"))
                .count()
        };
        assert_eq!(count(Op::Get), 2);
        assert_eq!(count(Op::PutIfMatch), 1);
        assert_eq!(c.execution("e").await.unwrap().stages, ["partial", "final"]);
        for (stage, task) in [("partial", "a"), ("partial", "b"), ("final", "a")] {
            let record = c.task_record("e", stage, task).await.unwrap();
            assert_eq!(record.fence, 0);
            assert_eq!(record.deadline_at_ms, DEADLINE);
        }
    });
}

#[test]
fn a_restart_fills_missing_fences_without_resetting_a_winner() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let partial = plan(&root, "e", "partial", &[("a", None)]);
        let last = plan(&root, "e", "final", &[("b", None)]);
        let faults = FaultyStore::new(&store)
            .with_rule(FaultRule::new(
                Op::PutIfMatch,
                "_execution.json",
                Fault::FailAfter,
            ))
            .with_rule(
                FaultRule::new(Op::PutIfAbsent, "/b/_fence.json", Fault::FailBefore).times(10),
            );
        let c = coord(&faults, &root, &clock, "owner");
        c.start_execution("e", PLAN, DEADLINE).await.unwrap();
        assert!(matches!(
            c.register_stage_pair(&partial, &last).await,
            Err(CoordError::Store(_))
        ));
        let peer = coord(&store, &root, &clock, "peer");
        assert_eq!(
            peer.execution("e").await.unwrap().stages,
            ["partial", "final"]
        );
        assert!(matches!(
            peer.task_record("e", "final", "b").await,
            Err(CoordError::Missing { .. })
        ));
        let id = peer
            .begin_attempt("e", "partial", "a")
            .await
            .unwrap()
            .identity("inv");
        let receipt = write(&store, &root, &id, &[(0, "a", "x")]).await;
        let accepted = peer.accept(&id, &receipt).await.unwrap();
        peer.register_stage_pair(&partial, &last).await.unwrap();
        assert_eq!(
            peer.task_record("e", "partial", "a").await.unwrap().winner,
            Some(accepted.winner)
        );
        assert_eq!(peer.task_record("e", "final", "b").await.unwrap().fence, 0);
        assert_eq!(
            peer.execution("e").await.unwrap().stages,
            ["partial", "final"]
        );
    });
}

#[test]
fn closing_during_bounded_initialization_fences_both_stages() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let partial = plan(
            &root,
            "e",
            "partial",
            &[("a", None), ("b", None), ("c", None)],
        );
        let last = plan(&root, "e", "final", &[("d", None)]);
        let paused = Pause::new(&store, "put_if_absent", "/a/_fence.json", 0);
        let owner = coord(&paused, &root, &clock, "owner");
        owner.start_execution("e", PLAN, DEADLINE).await.unwrap();
        let mut registering = Box::pin(owner.register_stage_pair(&partial, &last));
        assert!(futures::poll!(registering.as_mut()).is_pending());
        assert!(paused.gate.is_reached());
        let closer = coord(&store, &root, &clock, "closer");
        // Only the second initialization may pass the paused first one.
        assert_eq!(
            closer.task_record("e", "partial", "b").await.unwrap().fence,
            0
        );
        assert!(matches!(
            closer.task_record("e", "partial", "c").await,
            Err(CoordError::Missing { .. })
        ));
        let closed = closer.cancel("e", "stop").await.unwrap();
        assert_eq!(closed.stages, ["partial", "final"]);
        assert!(closed.state.is_closed());
        paused.gate.release();
        assert!(matches!(
            registering.await,
            Err(CoordError::ExecutionTerminal(_))
        ));
        for p in [&partial, &last] {
            for task in &p.tasks {
                let record = closer
                    .task_record("e", &p.stage_id, &task.task_id)
                    .await
                    .unwrap();
                assert_eq!(record.closed, Some(ClosureV3::Cancelled));
            }
        }
    });
}

#[test]
fn invalid_second_plan_cannot_leave_the_first_registered() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let c = coord(&store, &root, &clock, "owner");
        c.start_execution("e", PLAN, DEADLINE).await.unwrap();
        let first = plan(&root, "e", "partial", &[("a", None)]);
        let last = plan(&root, "e", "final", &[("b", None)]);
        let mut wrong_digest = last.clone();
        wrong_digest.plan_digest = "9".repeat(64);
        let mut wrong_id = last.clone();
        wrong_id.execution_id = "another".into();
        let mut bad_task = last.clone();
        bad_task.tasks[0].task_id.clear();
        for invalid in [&first, &wrong_digest, &wrong_id, &bad_task] {
            assert!(c.register_stage_pair(&first, invalid).await.is_err());
        }
        assert!(c.execution("e").await.unwrap().stages.is_empty());
        assert!(matches!(
            c.stage_plan("e", "partial").await,
            Err(CoordError::Missing { .. })
        ));
        let conflict = plan(&root, "e", "final", &[("other", None)]);
        c.register_stage(&conflict).await.unwrap();
        assert!(matches!(
            c.register_stage_pair(&first, &last).await,
            Err(CoordError::Conflict {
                what: "stage plan",
                ..
            })
        ));
        assert_eq!(c.execution("e").await.unwrap().stages, ["final"]);
    });
}

#[test]
fn the_capacity_limit_counts_only_missing_stages_and_never_adds_half_a_pair() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let c = coord(&store, &root, &clock, "owner");
        c.start_execution("e", PLAN, DEADLINE).await.unwrap();
        for i in 0..MAX_STAGES_V3 - 1 {
            c.register_stage(&plan(&root, "e", &format!("stage{i}"), &[("a", None)]))
                .await
                .unwrap();
        }
        let partial = plan(&root, "e", "partial", &[("a", None)]);
        let last = plan(&root, "e", "final", &[("a", None)]);
        let before = c.execution("e").await.unwrap();
        assert_eq!(
            c.register_stage_pair(&partial, &last).await,
            Err(CoordError::TooManyStages)
        );
        assert_eq!(before, c.execution("e").await.unwrap());
        let existing = plan(&root, "e", "stage0", &[("a", None)]);
        c.register_stage_pair(&existing, &last).await.unwrap();
        c.register_stage_pair(&existing, &last).await.unwrap();
        let after = c.execution("e").await.unwrap();
        assert_eq!(after.stages.len(), MAX_STAGES_V3);
        assert_eq!(after.stages.last().unwrap(), "final");
    });
}

#[test]
fn only_acceptance_and_new_seals_reuse_registered_plans() {
    block_on(async {
        for enabled in [false, true] {
            let (clock, store) = mem();
            let root = root();
            let counted = FaultyStore::new(&store);
            let c = coord(&counted, &root, &clock, "owner").with_paired_io(true);
            let c = if enabled {
                c.with_paired_plan_reuse(true)
            } else {
                c
            };
            let gets = |suffix: &str| {
                counted
                    .log()
                    .iter()
                    .filter(|r| r.op == Op::Get && r.key.ends_with(suffix))
                    .count()
            };
            c.start_execution("e", PLAN, DEADLINE).await.unwrap();
            let partial = plan(&root, "e", "partial", &[("t", None)]);
            let last = plan(&root, "e", "final", &[("t", None)]);
            c.register_stage_pair(&partial, &last).await.unwrap();
            for stage in ["partial", "final"] {
                let id = c
                    .begin_attempt("e", stage, "t")
                    .await
                    .unwrap()
                    .identity("inv");
                let receipt = write(&store, &root, &id, &[(0, "a", "x")]).await;
                c.accept(&id, &receipt).await.unwrap();
                let seal = c.seal_stage("e", stage).await.unwrap();
                if stage == "final" {
                    assert_eq!(gets("_stage.json"), if enabled { 0 } else { 4 });
                    // Replaying an existing seal and publishing both rebuild
                    // independently from the persisted plan and task records.
                    assert_eq!(c.seal_stage("e", stage).await.unwrap(), seal);
                    let before = gets("_stage.json");
                    c.publish("e", stage, &seal).await.unwrap();
                    assert_eq!(before, if enabled { 1 } else { 5 });
                    assert_eq!(gets("_stage.json"), before + 1);
                    assert_eq!(gets("/final/t/_fence.json"), 5);
                }
            }
        }
    });
}

#[test]
fn plan_reuse_is_scoped_to_one_execution_and_never_serves_closure() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let counted = FaultyStore::new(&store);
        let c = coord(&counted, &root, &clock, "owner").with_paired_plan_reuse(true);
        let reads = || {
            counted
                .log()
                .iter()
                .filter(|r| r.op == Op::Get && r.key.ends_with("_stage.json"))
                .count()
        };
        for (execution, task) in [("first", "a"), ("next", "b")] {
            c.start_execution(execution, PLAN, DEADLINE).await.unwrap();
            let partial = plan(&root, execution, "partial", &[(task, None)]);
            let last = plan(&root, execution, "final", &[(task, None)]);
            c.register_stage_pair(&partial, &last).await.unwrap();
            let id = c
                .begin_attempt(execution, "partial", task)
                .await
                .unwrap()
                .identity("inv");
            let receipt = write(&store, &root, &id, &[(0, "a", "x")]).await;
            c.accept(&id, &receipt).await.unwrap();
            // Identical root, plan digest and stage IDs, different executions.
            assert_eq!(reads(), usize::from(execution == "next"));
        }
        let before = reads();
        c.stage_plan("first", "partial").await.unwrap();
        assert_eq!(reads(), before + 1);
        assert!(c.cancel("first", "stop").await.unwrap().state.is_closed());
        assert_eq!(reads(), before + 3);
    });
}

#[test]
fn a_failed_pair_does_not_cache_even_its_initialized_stage() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let counted = FaultyStore::new(&store).with_rule(
            FaultRule::new(Op::PutIfAbsent, "/b/_fence.json", Fault::FailBefore).times(10),
        );
        let c = coord(&counted, &root, &clock, "owner").with_paired_plan_reuse(true);
        c.start_execution("e", PLAN, DEADLINE).await.unwrap();
        let partial = plan(&root, "e", "partial", &[("a", None)]);
        let last = plan(&root, "e", "final", &[("b", None)]);
        assert!(matches!(
            c.register_stage_pair(&partial, &last).await,
            Err(CoordError::Store(_))
        ));
        // The first stage is registered, but its copy must have been discarded.
        let id = c
            .begin_attempt("e", "partial", "a")
            .await
            .unwrap()
            .identity("inv");
        let receipt = write(&store, &root, &id, &[(0, "a", "x")]).await;
        c.accept(&id, &receipt).await.unwrap();
        assert!(counted
            .log()
            .iter()
            .any(|r| r.op == Op::Get && r.key.ends_with("/partial/_stage.json")));
    });
}

#[test]
fn large_plans_fall_back_independently_of_small_plans() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let counted = FaultyStore::new(&store);
        let c = coord(&counted, &root, &clock, "owner").with_paired_plan_reuse(true);
        c.start_execution("e", PLAN, DEADLINE).await.unwrap();
        let partial = plan(&root, "e", "partial", &[("t", None)]);
        let mut last = plan(&root, "e", "final", &[("t", None)]);
        for i in 0..128 {
            let mut task = last.tasks[0].clone();
            task.task_id = format!("t{i:0127}");
            last.tasks.push(task);
        }
        assert!(serde_json::to_vec(&last).unwrap().len() > 16 << 10);
        c.register_stage_pair(&partial, &last).await.unwrap();
        for stage in ["partial", "final"] {
            let id = c
                .begin_attempt("e", stage, "t")
                .await
                .unwrap()
                .identity("inv");
            let receipt = write(&store, &root, &id, &[(0, "a", "x")]).await;
            c.accept(&id, &receipt).await.unwrap();
        }
        let reads: Vec<_> = counted
            .log()
            .into_iter()
            .filter(|r| r.op == Op::Get && r.key.ends_with("_stage.json"))
            .collect();
        assert_eq!(reads.len(), 1);
        assert!(reads[0].key.ends_with("/final/_stage.json"));
    });
}
