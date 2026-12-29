//! Ordered, bounded fence reads while sealing and publishing.
mod support;

use axon_object_commit::{
    CommitStore, CoordError, FaultyStore, ManualClock, MemoryCommitStore, Op,
};
use axon_scan_task::v3::ExecutionStateV3;
use futures::executor::block_on;
use support::*;

const TASKS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

async fn completed_tasks(store: &MemoryCommitStore, clock: &ManualClock) {
    let root = root();
    setup(store, &root, clock, "e", &TASKS.map(|t| (t, None))).await;
    let c = coord(store, &root, clock, "setup");
    for name in TASKS.into_iter().rev() {
        let id = c.begin_attempt("e", "s", name).await.unwrap().identity("i");
        let receipt = write(store, &root, &id, &[(0, "a", name)]).await;
        c.accept(&id, &receipt).await.unwrap();
    }
}

#[test]
fn later_fences_can_finish_first_within_the_window_and_the_seal_is_byte_identical() {
    block_on(async {
        let (clock, store) = mem();
        completed_tasks(&store, &clock).await;
        let root = root();
        let serial = coord(&store, &root, &clock, "serial");
        let seal = serial.seal_stage("e", "s").await.unwrap();
        for (width, ahead) in [(0, 0), (1, 0), (2, 1), (4, 3), (usize::MAX, 3)] {
            let counted = FaultyStore::new(&store);
            let paused = Pause::new(&counted, "get", "/a/_fence.json", 0);
            let c = coord(&paused, &root, &clock, "parallel").with_seal_reads(width);
            let reads = || {
                counted
                    .log()
                    .iter()
                    .filter(|r| r.op == Op::Get && r.key.ends_with("/_fence.json"))
                    .count()
            };
            let mut rebuilding = Box::pin(c.seal_stage("e", "s"));
            assert!(futures::poll!(rebuilding.as_mut()).is_pending());
            assert!(paused.gate.is_reached());
            assert_eq!(reads(), ahead);
            paused.gate.release();
            assert_eq!(rebuilding.await.unwrap(), seal);
            assert_eq!(reads(), TASKS.len());
        }
        let c = coord(&store, &root, &clock, "publisher").with_seal_reads(4);
        let published = c.publish("e", "s", &seal).await.unwrap();
        assert!(
            matches!(published.state, ExecutionStateV3::Published { seal: seen, .. } if seen == seal)
        );
    });
}

#[test]
fn earliest_error_in_plan_order_wins_even_if_it_is_last_to_arrive() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        setup(&store, &root, &clock, "e", &TASKS.map(|t| (t, None))).await;
        let first = root.task_fence("e", "s", "a").unwrap().object_key;
        let second = root.task_fence("e", "s", "b").unwrap().object_key;
        store.delete(&first).await.unwrap();
        store.delete(&second).await.unwrap();
        let paused = Pause::new(&store, "get", "/a/_fence.json", 0);
        let c = coord(&paused, &root, &clock, "parallel").with_seal_reads(4);
        let mut sealing = Box::pin(c.seal_stage("e", "s"));
        assert!(futures::poll!(sealing.as_mut()).is_pending());
        paused.gate.release();
        assert!(matches!(sealing.await, Err(CoordError::Missing{key,..}) if key == first));
        assert!(store
            .get(&root.stage_seal("e", "s").unwrap().object_key, 1024)
            .await
            .unwrap()
            .is_none());
    });
}

#[test]
fn dropping_a_waiting_seal_does_not_commit_and_cancellation_wins_during_publication() {
    block_on(async {
        let (clock, store) = mem();
        completed_tasks(&store, &clock).await;
        let root = root();
        let owner = coord(&store, &root, &clock, "owner");
        let paused = Pause::new(&store, "get", "/a/_fence.json", 0);
        let c = coord(&paused, &root, &clock, "parallel").with_seal_reads(4);
        let mut sealing = Box::pin(c.seal_stage("e", "s"));
        assert!(futures::poll!(sealing.as_mut()).is_pending());
        drop(sealing);
        paused.gate.release();
        assert!(store
            .get(&root.stage_seal("e", "s").unwrap().object_key, 1024)
            .await
            .unwrap()
            .is_none());
        let seal = c.seal_stage("e", "s").await.unwrap();
        let paused = Pause::new(&store, "get", "/a/_fence.json", 0);
        let c = coord(&paused, &root, &clock, "publisher").with_seal_reads(4);
        let mut publishing = Box::pin(c.publish("e", "s", &seal));
        assert!(futures::poll!(publishing.as_mut()).is_pending());
        owner.cancel("e", "cancel").await.unwrap();
        paused.gate.release();
        assert!(matches!(
            publishing.await,
            Err(CoordError::ExecutionTerminal(
                ExecutionStateV3::Cancelled { .. }
            ))
        ));
        assert!(matches!(
            owner.execution("e").await.unwrap().state,
            ExecutionStateV3::Cancelled { .. }
        ));
    });
}
