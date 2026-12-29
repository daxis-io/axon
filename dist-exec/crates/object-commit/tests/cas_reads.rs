//! Same-operation snapshots may only authorize an If-Match write, never a stale decision.
mod support;

use axon_object_commit::conformance::PLAN;
use axon_object_commit::{CoordError, Fault, FaultRule, FaultyStore, Op};
use futures::executor::block_on;
use support::*;

#[test]
fn two_stages_remove_five_gets_and_still_verify_the_published_seal_independently() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let counted = FaultyStore::new(&store);
        let c = coord(&counted, &root, &clock, "a");
        c.start_execution("e", PLAN, DEADLINE).await.unwrap();
        for stage in ["scan", "reduce"] {
            c.register_stage(&plan(&root, "e", stage, &[("t", None)]))
                .await
                .unwrap();
            let id = c
                .begin_attempt("e", stage, "t")
                .await
                .unwrap()
                .identity("inv");
            let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
            c.accept(&id, &r).await.unwrap();
            let seal = c.seal_stage("e", stage).await.unwrap();
            if stage == "reduce" {
                c.publish("e", stage, &seal).await.unwrap();
            }
        }
        let log = counted.log();
        let count = |op, suffix: &str| {
            log.iter()
                .filter(|r| r.op == op && r.key.ends_with(suffix))
                .count()
        };
        // Excludes external consumers. Before reuse this required 18 execution and 9 fence GETs.
        assert_eq!(
            (
                count(Op::Get, "_execution.json"),
                count(Op::Get, "_fence.json")
            ),
            (15, 7)
        );
        assert_eq!(count(Op::PutIfMatch, ""), 7);
        assert_eq!(count(Op::Get, "/reduce/_stage.json"), 3); // accept, seal, publish
        assert_eq!(count(Op::Get, "/reduce/_seal.json"), 2); // seal, publish
        assert_eq!(count(Op::Get, "/reduce/t/_fence.json"), 4); // grant, accept, seal, publish
    });
}

#[test]
fn registering_different_stages_refreshes_after_conflict_and_lost_ack() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        let b = coord(&store, &root, &clock, "b");
        b.start_execution("e", PLAN, DEADLINE).await.unwrap();
        // A's first If-Match sees B's new ETag. Its second lands but loses the response.
        let lost = FaultyStore::new(&store)
            .with_rule(FaultRule::new(Op::PutIfMatch, "_execution.json", Fault::FailAfter).skip(1));
        let paused = Pause::new(&lost, "put_if_absent", "_stage.json", 0);
        let a = coord(&paused, &root, &clock, "a");
        let stage = plan(&root, "e", "first", &[("t", None)]);
        let mut registering = Box::pin(a.register_stage(&stage));
        assert!(futures::poll!(registering.as_mut()).is_pending());
        assert!(paused.gate.is_reached());
        b.register_stage(&plan(&root, "e", "other", &[("t", None)]))
            .await
            .unwrap();
        paused.gate.release();
        registering.await.unwrap();
        assert_eq!(b.execution("e").await.unwrap().stages, ["other", "first"]);
        assert_eq!(
            lost.log().iter().filter(|r| r.op == Op::PutIfMatch).count(),
            2
        );
    });
}

#[test]
fn supersession_during_verification_rejects_the_stale_winner() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let b = coord(&store, &root, &clock, "b");
        let id = b
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        let paused = Pause::new(&store, "get", "_receipt.json", 0);
        let a = coord(&paused, &root, &clock, "a");
        let mut accepting = Box::pin(a.accept(&id, &r));
        assert!(futures::poll!(accepting.as_mut()).is_pending());
        assert!(paused.gate.is_reached());
        b.begin_attempt("e", "s", "t").await.unwrap();
        paused.gate.release();
        assert_eq!(
            accepting.await,
            Err(CoordError::StaleFence {
                presented: 1,
                current: 2
            })
        );
        let record = b.task_record("e", "s", "t").await.unwrap();
        assert_eq!(record.fence, 2);
        assert!(record.winner.is_none());
    });
}

#[test]
fn late_replay_refreshes_an_already_accepted_winner() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let b = coord(&store, &root, &clock, "b");
        let id = b
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        let accept_pause = Pause::new(&store, "get", "_receipt.json", 0);
        let a = coord(&accept_pause, &root, &clock, "a");
        let mut accepting = Box::pin(a.accept(&id, &r));
        assert!(futures::poll!(accepting.as_mut()).is_pending());
        assert!(accept_pause.gate.is_reached());
        let winner = b.accept(&id, &r).await.unwrap();
        assert!(winner.newly_accepted);
        clock.set(DEADLINE + 1);
        accept_pause.gate.release();
        let replay = accepting.await.unwrap();
        assert!(!replay.newly_accepted);
        assert_eq!(replay.winner, winner.winner);
    });
}

#[test]
fn late_replay_refreshes_an_already_decided_publication() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let b = coord(&store, &root, &clock, "b");
        let id = b
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        b.accept(&id, &r).await.unwrap();
        let seal = b.seal_stage("e", "s").await.unwrap();
        let publish_pause = Pause::new(&store, "get", "/t/_fence.json", 0);
        let a = coord(&publish_pause, &root, &clock, "a");
        let mut publishing = Box::pin(a.publish("e", "s", &seal));
        assert!(futures::poll!(publishing.as_mut()).is_pending());
        assert!(publish_pause.gate.is_reached());
        let published = b.publish("e", "s", &seal).await.unwrap();
        clock.set(DEADLINE + 1);
        publish_pause.gate.release();
        assert_eq!(publishing.await.unwrap(), published);
    });
}

#[test]
fn paired_grant_cannot_overwrite_a_newer_fence() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let counted = FaultyStore::new(&store);
        let paused = Pause::new(&counted, "get", "_execution.json", 0);
        let a = coord(&paused, &root, &clock, "a").with_paired_io(true);
        let b = coord(&store, &root, &clock, "b");
        let mut grant = Box::pin(a.begin_attempt("e", "s", "t"));
        assert!(futures::poll!(grant.as_mut()).is_pending());
        assert!(paused.gate.is_reached());
        let reads = || {
            counted
                .log()
                .iter()
                .filter(|r| r.op == Op::Get && r.key.ends_with("_fence.json"))
                .count()
        };
        assert_eq!(reads(), 1);
        assert_eq!(b.begin_attempt("e", "s", "t").await.unwrap().fence, 1);
        paused.gate.release();
        assert_eq!(grant.await.unwrap().fence, 2);
        assert_eq!(reads(), 2);
        assert_eq!(b.task_record("e", "s", "t").await.unwrap().fence, 2);
    });
}

#[test]
fn closing_during_paired_acceptance_still_fences_the_task() {
    block_on(async {
        let (clock, store) = mem();
        let root = root();
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let b = coord(&store, &root, &clock, "b");
        let id = b.begin_attempt("e", "s", "t").await.unwrap().identity("i");
        let receipt = write(&store, &root, &id, &[(0, "a", "x")]).await;
        let counted = FaultyStore::new(&store);
        let paused = Pause::new(&counted, "get", "_stage.json", 0);
        let a = coord(&paused, &root, &clock, "a").with_paired_io(true);
        let mut accept = Box::pin(a.accept(&id, &receipt));
        assert!(futures::poll!(accept.as_mut()).is_pending());
        assert!(paused.gate.is_reached());
        assert!(counted
            .log()
            .iter()
            .any(|r| r.op == Op::Get && r.key.ends_with("_fence.json")));
        b.cancel("e", "stop").await.unwrap();
        paused.gate.release();
        assert!(matches!(accept.await, Err(CoordError::TaskClosed(_))));
        assert!(b.task_record("e", "s", "t").await.unwrap().winner.is_none());
    });
}
