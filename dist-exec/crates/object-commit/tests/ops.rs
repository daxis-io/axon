//! The STOP record (set, replace, read, clear, fail-closed reads) and the counting store.
mod support;
use std::sync::Arc;

use axon_object_commit::{
    clear_stop, fence_running, is_control_key, mark_running, read_stop, running_marker_key,
    set_stop, stop_record_key, unmark_running, CommitStore, Coordinator, CoordinatorOptions,
    CountingStore, ManualClock, MarkerError, MemoryCommitStore, OpCounts, RunningMarkerV1,
    SplitStore, StopFencedStore, StopRecordV1,
};
use axon_scan_task::v3::{ExecutionStateV3, OutputRootV3};
use bytes::Bytes;

fn store() -> MemoryCommitStore {
    MemoryCommitStore::new(Arc::new(ManualClock::new(1)))
}

#[tokio::test]
async fn the_stop_record_is_set_replaced_read_and_cleared_under_the_reserved_ops_segment() {
    let store = store();
    let root = OutputRootV3::parse("s3://exports/q/").unwrap();
    assert_eq!(stop_record_key(&root), "q/_ops/stop.json");
    assert_eq!(read_stop(&store, &root).await.unwrap(), None);
    let first = StopRecordV1::new("ops-oncall", "spend spike", 10);
    store
        .put_if_absent(
            &stop_record_key(&root),
            Bytes::from_static(
                br#"{"version":1,"stopped_by":"ops-oncall","reason":"spend spike","at_ms":10}"#,
            ),
        )
        .await
        .unwrap();
    assert!(!first.is_current_install(&store, &root).await.unwrap());
    assert_eq!(read_stop(&store, &root).await.unwrap(), Some(first));
    let second = StopRecordV1::new("ops-oncall", "still investigating", 20);
    set_stop(&store, &root, &second).await.unwrap();
    assert_eq!(read_stop(&store, &root).await.unwrap(), Some(second));
    clear_stop(&store, &root).await.unwrap();
    assert_eq!(read_stop(&store, &root).await.unwrap(), None);
    // Clearing twice is fine; a bucket root keys the record at the bucket's top.
    clear_stop(&store, &root).await.unwrap();
    let bucket = OutputRootV3::parse("r2://exports/").unwrap();
    assert_eq!(stop_record_key(&bucket), "_ops/stop.json");
}

#[tokio::test]
async fn an_unreadable_or_invalid_stop_record_fails_closed() {
    let store = store();
    let root = OutputRootV3::parse("s3://exports/q/").unwrap();
    let key = stop_record_key(&root);
    for body in [
        Bytes::from_static(b"\xff\xfe not utf-8"),
        Bytes::from_static(b"{\"version\":2,\"stopped_by\":\"x\",\"reason\":\"\",\"at_ms\":0}"),
        Bytes::from_static(b"{\"version\":1,\"stopped_by\":\"\",\"reason\":\"\",\"at_ms\":0}"),
        Bytes::from_static(
            br#"{"version":1,"stopped_by":"x","reason":"","at_ms":0,"unexpected":true}"#,
        ),
        Bytes::from_static(
            br#"{"version":1,"stopped_by":"x","reason":"","at_ms":0,"generation":"invalid"}"#,
        ),
        Bytes::from(vec![b' '; 8192]),
    ] {
        store.delete(&key).await.unwrap();
        store.put_if_absent(&key, body).await.unwrap();
        let record = read_stop(&store, &root)
            .await
            .unwrap()
            .expect("counts as stopped");
        assert_eq!(record.stopped_by, "unknown");
        assert!(
            record.reason.starts_with("unreadable stop record"),
            "{record:?}"
        );
    }
    // A record without an owner is refused when set.
    let error = set_stop(&store, &root, &StopRecordV1::new(" ", "no owner", 1))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("owner"), "{error}");
}

#[tokio::test]
async fn stop_acknowledges_only_the_installation_that_started_the_sweep() {
    use support::{Pause, T0};

    let clock = ManualClock::new(T0);
    let root = OutputRootV3::parse("s3://exports/q/").unwrap();
    for recreate in [false, true] {
        let store = store();
        let marker = marker(&root, "query");
        mark_running(&store, &root, &marker).await.unwrap();
        let stop = StopRecordV1::new_install("ops", "stop", T0);
        set_stop(&store, &root, &stop).await.unwrap();

        let key = running_marker_key(&root, &marker.execution_id);
        let paused = Pause::new(&store, "get", &key, 0);
        let mut sweep = Box::pin(fence_running(&paused, &root, &clock, "stop"));
        assert!(futures::poll!(&mut sweep).is_pending());
        assert!(paused.gate.is_reached());
        if recreate {
            clear_stop(&store, &root).await.unwrap();
            let replacement = StopRecordV1::new_install("ops", "stop", T0);
            set_stop(&store, &root, &replacement).await.unwrap();
        }
        paused.gate.release();

        let report = sweep.await.unwrap();
        assert!(report.is_complete());
        assert_eq!(report.tombstoned, ["query"]);
        assert_eq!(
            stop.is_current_install(&store, &root).await.unwrap(),
            !recreate
        );
    }
}

#[tokio::test]
async fn the_counting_store_counts_every_operation_and_byte() {
    let counts = Arc::new(OpCounts::default());
    let store = CountingStore::new(store(), counts.clone());
    store
        .put_if_absent("a", Bytes::from_static(b"hello"))
        .await
        .unwrap();
    let got = store.get("a", 64).await.unwrap().unwrap();
    store.get("missing", 64).await.unwrap();
    store
        .put_if_match("a", Bytes::from_static(b"hi"), &got.etag)
        .await
        .unwrap();
    store.list("").await.unwrap();
    store.delete("a").await.unwrap();
    let snapshot = counts.snapshot();
    assert_eq!(
        (snapshot.get, snapshot.put, snapshot.list, snapshot.delete),
        (2, 2, 1, 1)
    );
    assert_eq!((snapshot.bytes_read, snapshot.bytes_written), (5, 7));
    assert_eq!(snapshot.put_rejected, 0);
    let later = counts.snapshot();
    assert_eq!(later.since(&snapshot), Default::default());
    assert_eq!(snapshot.plus(&snapshot).put, 4);
}

#[tokio::test]
async fn a_split_store_keeps_control_records_apart_from_data() {
    let data = Arc::new(store());
    let control = Arc::new(store());
    let split = SplitStore::new(data.clone(), control.clone());
    let root = OutputRootV3::parse("s3://bench/run/").unwrap();
    for (key, is_control) in [
        ("run/x/q1/_control/q1/_execution.json", true),
        ("run/_ops/stop.json", true),
        ("run/x/q1/q1/export/t0/00000000000000000001/f1-i1/_receipt.json", false),
        ("run/x/q1/q1/export/t0/00000000000000000001/f1-i1/_manifest/0000000000.json", false),
        ("run/x/q1/q1/export/t0/00000000000000000001/f1-i1/0000000000/00000000000000000000.parquet", false),
        ("run/_controlled/x", false),
    ] {
        assert_eq!(is_control_key(key), is_control, "{key}");
        split.put_if_absent(key, Bytes::from_static(b"x")).await.unwrap();
        assert_eq!(control.get(key, 8).await.unwrap().is_some(), is_control, "{key}");
        assert_eq!(data.get(key, 8).await.unwrap().is_some(), !is_control, "{key}");
        assert!(split.get(key, 8).await.unwrap().is_some());
    }
    // The STOP record lands in the control store.
    split.delete("run/_ops/stop.json").await.unwrap();
    set_stop(&split, &root, &StopRecordV1::new("ops", "split", 1))
        .await
        .unwrap();
    assert!(control
        .get("run/_ops/stop.json", 4096)
        .await
        .unwrap()
        .is_some());
    assert!(read_stop(&split, &root).await.unwrap().is_some());
    // Listings: control prefixes list control only; others list both.
    assert_eq!(split.list("run/x/q1/_control/").await.unwrap().len(), 1);
    assert_eq!(split.list("run/").await.unwrap().len(), 6);
    assert!(split.backend().starts_with("split("));
}

#[tokio::test]
async fn a_refused_conditional_write_is_an_attempt_but_never_stored_bytes() {
    let counts = Arc::new(OpCounts::default());
    let store = CountingStore::new(store(), counts.clone());
    store
        .put_if_absent("a", Bytes::from_static(b"hello"))
        .await
        .unwrap();
    // Already there: refused, nothing stored.
    store
        .put_if_absent("a", Bytes::from_static(b"a much longer body"))
        .await
        .unwrap();
    let got = store.get("a", 64).await.unwrap().unwrap();
    store
        .put_if_match("a", Bytes::from_static(b"hey"), &got.etag)
        .await
        .unwrap();
    // A stale tag: refused.
    store
        .put_if_match("a", Bytes::from_static(b"stale write"), &got.etag)
        .await
        .unwrap();
    let snapshot = counts.snapshot();
    assert_eq!(snapshot.put, 4, "every attempt");
    assert_eq!(snapshot.put_rejected, 2);
    assert_eq!(snapshot.bytes_written, 5 + 3, "only what was stored");
}

fn marker(root: &OutputRootV3, id: &str) -> RunningMarkerV1 {
    owned_marker(root, id, &format!("owner-of-{id}"))
}

fn owned_marker(root: &OutputRootV3, id: &str, owner: &str) -> RunningMarkerV1 {
    RunningMarkerV1 {
        version: 1,
        execution_id: id.into(),
        execution_root: format!("{}x/{id}/", root.url()),
        owner: owner.into(),
        at_ms: 1,
    }
}

#[tokio::test]
async fn running_marker_storage_matches_the_shared_workerd_golden() {
    let mut golden = include_str!("support/running-marker-v1.txt").lines();
    let bucket = "r2://axon-dist-bench-exchange/";
    let marker_key = golden.next().unwrap().strip_prefix(bucket).unwrap();
    let slot_key = golden.next().unwrap().strip_prefix(bucket).unwrap();
    let body = golden.next().unwrap();
    let root = OutputRootV3::parse("r2://axon-dist-bench-exchange/bench/").unwrap();
    let id = "c".repeat(64);
    let owner = format!("r{}", "a".repeat(32));
    let marker = RunningMarkerV1 {
        at_ms: 123,
        ..owned_marker(&root, &id, &owner)
    };
    let store = store();
    mark_running(&store, &root, &marker).await.unwrap();
    let stored_marker = store.get(marker_key, 4096).await.unwrap().unwrap();
    assert_eq!(stored_marker.bytes.as_ref(), body.as_bytes());
    let slot = store.get(slot_key, 4096).await.unwrap().unwrap();
    assert_eq!(slot.bytes.as_ref(), owner.as_bytes());

    assert!(unmark_running(&store, &root, &id, &owner).await.unwrap());
    assert!(store.get(marker_key, 4096).await.unwrap().is_none());
    let released = store.get(slot_key, 4096).await.unwrap().unwrap();
    assert_eq!(
        released.bytes.as_ref(),
        format!("released:{owner}").as_bytes()
    );
}

#[tokio::test]
async fn nominal_stop_fence_counts_the_w2_thirty_task_shape() {
    use axon_scan_task::v3::{OutputKindV3, PartitionSchemeV3};

    let counts = Arc::new(OpCounts::default());
    let store = CountingStore::new(store(), counts.clone());
    let clock = ManualClock::new(1);
    let root = OutputRootV3::parse("r2://exports/bench/").unwrap();
    let running = marker(&root, "w2");
    let execution = OutputRootV3::parse(&running.execution_root).unwrap();
    let coordinator = support::coord(&store, &execution, &clock, "coordinator");
    coordinator
        .start_execution("w2", axon_object_commit::conformance::PLAN, 660_000)
        .await
        .unwrap();
    let task_ids: Vec<_> = (0..30).map(|i| format!("task-{i:02}")).collect();
    let tasks: Vec<_> = task_ids.iter().map(|id| (id.as_str(), None)).collect();
    let mut plan = support::plan(&execution, "w2", "export", &tasks);
    plan.output = OutputKindV3::ParquetExport;
    plan.partitioning.scheme = PartitionSchemeV3::Single;
    coordinator.register_stage(&plan).await.unwrap();
    mark_running(&store, &root, &running).await.unwrap();

    let before = counts.snapshot();
    assert!(read_stop(&store, &root).await.unwrap().is_none());
    let stop = StopRecordV1::new("ops", "nominal full cancellation", 2);
    set_stop(&store, &root, &stop).await.unwrap();
    let report = fence_running(&store, &root, &clock, &stop.describe())
        .await
        .unwrap();
    assert_eq!(report.cancelled, ["w2"]);
    assert!(report.is_complete());
    assert_eq!(read_stop(&store, &root).await.unwrap(), Some(stop));
    let spent = counts.snapshot().since(&before);
    assert_eq!(
        (
            spent.get,
            spent.put,
            spent.list,
            spent.delete,
            spent.put_rejected
        ),
        (7 + 2 * 30, 4 + 30, 1, 0, 0)
    );
}

#[tokio::test]
async fn the_stop_fence_cancels_every_marked_running_execution_by_cas() {
    let store = store();
    let clock = axon_object_commit::clock::SystemClock;
    let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
    let far = 4_000_000_000_000;
    let start = |id: &'static str| {
        let store = &store;
        let root = &root;
        let clock = &clock;
        async move {
            mark_running(store, root, &marker(root, id)).await.unwrap();
            let exec_root = OutputRootV3::parse(&format!("{}x/{id}/", root.url())).unwrap();
            Coordinator::new(
                store,
                exec_root,
                clock,
                &axon_object_commit::conformance::LineInspector,
                CoordinatorOptions::new("coordinator"),
            )
            .start_execution(id, axon_object_commit::conformance::PLAN, far)
            .await
            .unwrap();
        }
    };
    start("q1").await;
    start("q2").await;
    // A published result must remain unchanged and must not count as newly fenced.
    let q2_root = OutputRootV3::parse(&format!("{}x/q2/", root.url())).unwrap();
    let q2 = Coordinator::new(
        &store,
        q2_root.clone(),
        &clock,
        &axon_object_commit::conformance::LineInspector,
        CoordinatorOptions::new("coordinator"),
    );
    q2.register_stage(&support::plan(&q2_root, "q2", "s", &[("t", None)]))
        .await
        .unwrap();
    let id = q2
        .begin_attempt("q2", "s", "t")
        .await
        .unwrap()
        .identity("inv");
    let receipt = support::write(&store, &q2_root, &id, &[(0, "a", "x")]).await;
    q2.accept(&id, &receipt).await.unwrap();
    let seal = q2.seal_stage("q2", "s").await.unwrap();
    let published = q2.publish("q2", "s", &seal).await.unwrap();
    // q3 is marked but its record does not exist yet.
    mark_running(&store, &root, &marker(&root, "q3"))
        .await
        .unwrap();
    // A marker naming a root outside the authorized one is never acted on.
    let mut outside = marker(&root, "q4");
    outside.execution_root = "s3://elsewhere/x/q4/".into();
    mark_running(&store, &root, &outside).await.unwrap();

    set_stop(&store, &root, &StopRecordV1::new("ops", "spend spike", 2))
        .await
        .unwrap();
    let report = fence_running(&store, &root, &clock, "stopped: spend spike")
        .await
        .unwrap();
    assert_eq!(report.cancelled, vec!["q1".to_string()]);
    assert_eq!(report.terminal, vec!["q2".to_string()]);
    assert_eq!(q2.execution("q2").await.unwrap(), published);
    assert_eq!(report.tombstoned, vec!["q3".to_string()]);
    assert_eq!(report.failed.len(), 1, "{report:?}");
    assert!(!report.is_complete());
    // q1's record is closed: its publication CAS (Running -> Published) can never succeed.
    let q1_root = OutputRootV3::parse(&format!("{}x/q1/", root.url())).unwrap();
    let q1 = Coordinator::new(
        &store,
        q1_root,
        &clock,
        &axon_object_commit::conformance::LineInspector,
        CoordinatorOptions::new("coordinator"),
    );
    let record = q1.execution("q1").await.unwrap();
    assert!(
        matches!(
            record.state,
            axon_scan_task::v3::ExecutionStateV3::Cancelled { ref reason, .. }
                if reason == "stopped: spend spike"
        ),
        "{record:?}"
    );
    // The fence never removes a marker (only its owner does): every one stays listed.
    for id in ["q1", "q2", "q3", "q4"] {
        assert!(store
            .get(
                &format!("{}~owner-of-{id}", running_marker_key(&root, id)),
                4096
            )
            .await
            .unwrap()
            .is_some());
    }
    // A second fence reports the same executions again (q1 is now terminal).
    let again = fence_running(&store, &root, &clock, "stopped: spend spike")
        .await
        .unwrap();
    assert_eq!(again.terminal, ["q1", "q2", "q3"]);
    assert!(again.tombstoned.is_empty());
}

#[tokio::test]
async fn stop_fences_an_admitted_start_on_either_side_of_the_create_race() {
    use axon_object_commit::CoordError;
    use support::{coord, mem, Pause, DEADLINE};
    for stop_creates_first in [true, false] {
        let (clock, store) = mem();
        let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
        let marker = marker(&root, "q");
        let exec_root = OutputRootV3::parse(&marker.execution_root).unwrap();
        let key = exec_root.execution_record("q").unwrap().object_key;
        let c = coord(&store, &exec_root, &clock, "query");
        mark_running(&store, &root, &marker).await.unwrap();
        assert_eq!(read_stop(&store, &root).await.unwrap(), None);
        let paused = Pause::new(&store, "put_if_absent", &key, 0);
        let p = coord(&paused, &exec_root, &clock, "query");
        let plan = axon_object_commit::conformance::PLAN;
        let stop = StopRecordV1::new("ops", "stop", 2);

        if stop_creates_first {
            let (start, report) = futures::join!(p.start_execution("q", plan, DEADLINE), async {
                paused.gate.reached().await;
                set_stop(&store, &root, &stop).await.unwrap();
                let report = fence_running(&store, &root, clock.as_ref(), "stop")
                    .await
                    .unwrap();
                clear_stop(&store, &root).await.unwrap();
                paused.gate.release();
                report
            });
            assert!(report.is_complete());
            assert_eq!(report.tombstoned, ["q"]);
            assert!(matches!(start, Err(CoordError::Conflict { .. })));
        } else {
            set_stop(&store, &root, &stop).await.unwrap();
            let mut sweep = Box::pin(fence_running(&paused, &root, clock.as_ref(), "stop"));
            assert!(futures::poll!(&mut sweep).is_pending());
            assert!(paused.gate.is_reached());
            assert_eq!(
                c.start_execution("q", plan, DEADLINE).await.unwrap().state,
                ExecutionStateV3::Running
            );
            paused.gate.release();
            let report = sweep.await.unwrap();
            assert!(report.is_complete());
            assert_eq!(report.cancelled, ["q"]);
            assert!(report.tombstoned.is_empty());
            clear_stop(&store, &root).await.unwrap();
        }
        assert!(c.execution("q").await.unwrap().state.is_closed());
        assert!(
            !matches!(c.start_execution("q", plan, DEADLINE).await, Ok(r) if r.state == ExecutionStateV3::Running)
        );
        assert_eq!(read_stop(&store, &root).await.unwrap(), None);
        // A new execution ID after resume, or the same ID in a different root, is independent.
        assert_eq!(
            c.start_execution("fresh", plan, DEADLINE)
                .await
                .unwrap()
                .state,
            ExecutionStateV3::Running
        );
        let other_root = OutputRootV3::parse("s3://exports/other/x/q/").unwrap();
        let independent = coord(&store, &other_root, &clock, "independent");
        assert_eq!(
            independent
                .start_execution("q", plan, DEADLINE)
                .await
                .unwrap()
                .state,
            ExecutionStateV3::Running
        );
    }
}

#[tokio::test]
async fn stop_requires_completed_fencing_for_interrupted_closures() {
    use axon_object_commit::faults::{Fault, FaultRule, FaultyStore, Op};
    use support::{coord, mem, DEADLINE};

    for expires in [false, true] {
        let (clock, store) = mem();
        let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
        let marker = marker(&root, "q");
        let execution_root = OutputRootV3::parse(&marker.execution_root).unwrap();
        mark_running(&store, &root, &marker).await.unwrap();
        let broken = FaultyStore::new(&store).with_rule(
            FaultRule::new(Op::PutIfMatch, "_execution.json", Fault::FailBefore)
                .skip(1)
                .times(u32::MAX),
        );
        let c = coord(&broken, &execution_root, &clock, "query");
        c.start_execution("q", axon_object_commit::conformance::PLAN, DEADLINE)
            .await
            .unwrap();
        clock.set(DEADLINE);
        let close = if expires {
            c.expire_deadline("q").await
        } else {
            c.cancel("q", "query cancelled").await
        };
        assert!(close.is_err());
        let closing = c.execution("q").await.unwrap().state;
        assert!(closing.is_closing(), "{closing:?}");

        set_stop(&store, &root, &StopRecordV1::new("ops", "stop", DEADLINE))
            .await
            .unwrap();
        let report = fence_running(&broken, &root, clock.as_ref(), "stop")
            .await
            .unwrap();
        assert!(!report.is_complete(), "{report:?}");
        assert_eq!(report.failed[0].0, "q");
        assert!(report.terminal.is_empty() && report.cancelled.is_empty());

        let retry = fence_running(&store, &root, clock.as_ref(), "stop")
            .await
            .unwrap();
        assert!(retry.is_complete(), "{retry:?}");
        let closed = c.execution("q").await.unwrap().state;
        assert!(closed.is_closed(), "{closed:?}");
        assert_eq!(closed.closure(), closing.closure());
    }
}

#[tokio::test]
async fn only_confirmed_tombstones_count_toward_stop_coverage() {
    use axon_object_commit::faults::{Fault, FaultRule, FaultyStore, Op};
    let clock = ManualClock::new(2);
    let inner = store();
    let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
    mark_running(&inner, &root, &marker(&root, "q"))
        .await
        .unwrap();
    set_stop(&inner, &root, &StopRecordV1::new("ops", "now", 2))
        .await
        .unwrap();
    let store = FaultyStore::new(&inner).with_rule(FaultRule::new(
        Op::PutIfAbsent,
        "_execution.json",
        Fault::FailBefore,
    ));
    let report = fence_running(&store, &root, &clock, "stop").await.unwrap();
    assert!(!report.is_complete());
    assert_eq!(report.failed[0].0, "q");
    assert!(read_stop(&inner, &root).await.unwrap().is_some());
    store.add_rule(FaultRule::new(
        Op::PutIfAbsent,
        "_execution.json",
        Fault::FailAfter,
    ));
    let retry = fence_running(&store, &root, &clock, "stop").await.unwrap();
    assert!(retry.is_complete());
    assert_eq!(retry.terminal, ["q"]);
}

#[tokio::test]
async fn a_marker_failure_says_whether_a_claim_was_sent() {
    use axon_object_commit::{Fault, FaultRule, FaultyStore, Op};
    let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
    let marker = owned_marker(&root, "q1", "token-a");
    let fail = |op, key: &str| FaultRule::new(op, key, Fault::FailBefore);
    let early = FaultyStore::new(Arc::new(store())).with_rule(fail(Op::Get, "running/q1"));
    assert!(matches!(
        mark_running(&early, &root, &marker).await,
        Err(MarkerError::Unclaimed(_))
    ));
    let sent = FaultyStore::new(Arc::new(store()))
        .with_rule(fail(Op::PutIfAbsent, "owners/q1"))
        .with_rule(fail(Op::Get, "owners/q1"));
    assert!(matches!(
        mark_running(&sent, &root, &marker).await,
        Err(MarkerError::Store(_))
    ));
    // The slot is empty now, but the claim could still land.
    assert!(!unmark_running(&sent, &root, "q1", "token-a").await.unwrap());
}

#[tokio::test]
async fn a_marker_belongs_to_one_owner_and_only_its_owner_removes_it() {
    let store = store();
    let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
    let winner = owned_marker(&root, "q1", "token-a");
    mark_running(&store, &root, &winner).await.unwrap();
    // The same owner again (a retried, ambiguous attempt): success.
    mark_running(&store, &root, &winner).await.unwrap();
    // Another owner for the same execution id: a conflict, never success.
    let loser = owned_marker(&root, "q1", "token-b");
    assert!(matches!(
        mark_running(&store, &root, &loser).await,
        Err(MarkerError::Conflict(id)) if id == "q1"
    ));
    // The loser can never remove the winner's marker.
    assert!(!unmark_running(&store, &root, "q1", "token-b")
        .await
        .unwrap());
    let key = format!("{}~token-a", running_marker_key(&root, "q1"));
    assert!(store.get(&key, 4096).await.unwrap().is_some());
    // The owner can.
    assert!(unmark_running(&store, &root, "q1", "token-a")
        .await
        .unwrap());
    assert!(store.get(&key, 4096).await.unwrap().is_none());
    assert!(!unmark_running(&store, &root, "q1", "token-a")
        .await
        .unwrap());
    let other = owned_marker(&root, "q1", "token-c");
    let (b, c) = futures::join!(
        mark_running(&store, &root, &loser),
        mark_running(&store, &root, &other)
    );
    assert_ne!(b.is_ok(), c.is_ok());
    let successor = if b.is_ok() { &loser } else { &other };
    // Replay the exact backend DELETE issued by A after its successor acquired the slot.
    store.delete(&key).await.unwrap();
    assert!(store
        .get(
            &format!("{}~{}", running_marker_key(&root, "q1"), successor.owner),
            4096
        )
        .await
        .unwrap()
        .is_some());
    set_stop(&store, &root, &StopRecordV1::new("ops", "now", 2))
        .await
        .unwrap();
    let report = fence_running(
        &store,
        &root,
        &axon_object_commit::clock::SystemClock,
        "stopped",
    )
    .await
    .unwrap();
    assert_eq!(report.tombstoned, ["q1"]);
}

/// A store whose writes never complete.
#[derive(Default)]
struct Hanging {
    dispatched: Option<tokio::sync::mpsc::UnboundedSender<(String, Bytes)>>,
}

impl CommitStore for Hanging {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
        if let Some(sender) = &self.dispatched {
            sender.send((key.into(), bytes)).unwrap();
        }
        Box::pin(std::future::pending())
    }
    fn get<'a>(
        &'a self,
        _key: &'a str,
        _max: u64,
    ) -> axon_object_commit::StoreFuture<'a, Option<axon_object_commit::StoredObject>> {
        Box::pin(std::future::pending())
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        _bytes: Bytes,
        _etag: &'a axon_object_commit::ETag,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfMatch> {
        Box::pin(async move {
            Err(axon_object_commit::StoreError::Ambiguous {
                op: "put_if_match",
                key: key.into(),
                message: "the acknowledgement was lost".into(),
            })
        })
    }
    fn delete<'a>(&'a self, _key: &'a str) -> axon_object_commit::StoreFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn list<'a>(
        &'a self,
        _prefix: &'a str,
    ) -> axon_object_commit::StoreFuture<'a, Vec<axon_object_commit::ListedObject>> {
        Box::pin(async { Ok(vec![]) })
    }
    fn backend(&self) -> String {
        "hanging".into()
    }
}

#[tokio::test]
async fn attempts_count_at_dispatch_and_unknown_outcomes_count_as_possibly_stored() {
    let counts = Arc::new(OpCounts::default());
    let store = CountingStore::new(Hanging::default(), counts.clone());
    // A write dropped in flight (its caller gave up): an attempt, outcome unknown.
    let dropped = tokio::time::timeout(
        std::time::Duration::from_millis(20),
        store.put_if_absent("a", Bytes::from_static(b"hello")),
    )
    .await;
    assert!(dropped.is_err());
    let got = tokio::time::timeout(std::time::Duration::from_millis(20), store.get("a", 8)).await;
    assert!(got.is_err());
    // An ambiguous error (sent, ack lost): unknown too, not a rejection.
    let etag = axon_object_commit::ETag::new("e");
    assert!(store
        .put_if_match("a", Bytes::from_static(b"hey"), &etag)
        .await
        .unwrap_err()
        .is_ambiguous());
    let snapshot = counts.snapshot();
    assert_eq!((snapshot.put, snapshot.get), (2, 1), "counted at dispatch");
    assert_eq!(snapshot.put_ambiguous, 2);
    assert_eq!(snapshot.bytes_ambiguous, 5 + 3);
    assert_eq!((snapshot.put_rejected, snapshot.bytes_written), (0, 0));
}

#[tokio::test]
async fn task_writes_read_the_configured_stop_root_and_leave_output_task_scoped() {
    let data = store();
    let control_data = store();
    let control = axon_object_commit::faults::FaultyStore::new(&control_data);
    let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
    let task_root = OutputRootV3::parse("s3://exports/bench/x/q/").unwrap();
    assert_ne!(stop_record_key(&root), stop_record_key(&task_root));
    let check_stop = || -> axon_object_commit::StoreFuture<'_, bool> {
        Box::pin(async { Ok(read_stop(&control, &root).await?.is_some()) })
    };
    let fenced = StopFencedStore {
        data: &data,
        check_stop,
    };
    fenced
        .put_if_absent("bench/x/q/part-0", Bytes::from_static(b"a"))
        .await
        .unwrap();
    set_stop(&control, &root, &StopRecordV1::new("ops", "now", 2))
        .await
        .unwrap();
    let refused = fenced
        .put_if_absent("bench/x/q/part-1", Bytes::from_static(b"b"))
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("stopped"), "{refused}");
    let got = data.get("bench/x/q/part-0", 8).await.unwrap().unwrap();
    assert!(fenced
        .put_if_match("bench/x/q/part-0", Bytes::from_static(b"c"), &got.etag)
        .await
        .is_err());
    assert!(data.get("bench/x/q/part-1", 8).await.unwrap().is_none());
    fenced.delete("bench/x/q/part-0").await.unwrap();
    let keys: Vec<_> = control
        .log()
        .into_iter()
        .filter(|op| op.op == axon_object_commit::faults::Op::Get)
        .map(|op| op.key)
        .collect();
    assert_eq!(keys, vec![stop_record_key(&root); 3]);
    // An unreadable record refuses too.
    clear_stop(&control, &root).await.unwrap();
    control
        .put_if_absent(&stop_record_key(&root), Bytes::from_static(b"not json"))
        .await
        .unwrap();
    assert!(fenced
        .put_if_absent("bench/x/q/part-2", Bytes::from_static(b"d"))
        .await
        .is_err());
}

#[tokio::test]
async fn range_reads_count_at_dispatch_even_if_dropped() {
    use futures::FutureExt;
    let counts = axon_object_commit::OpCounts::default();
    assert!(counts
        .count_range_get(futures::future::pending::<Result<Vec<u8>, ()>>())
        .now_or_never()
        .is_none());
    assert_eq!(counts.snapshot().get, 1);
    counts
        .count_range_get(async { Ok::<_, ()>([0; 7]) })
        .await
        .unwrap();
    assert!(counts
        .count_range_get(async { Err::<Vec<u8>, _>(()) })
        .await
        .is_err());
    let s = counts.snapshot();
    assert_eq!((s.get, s.bytes_read), (3, 7));
}

#[tokio::test]
async fn a_dispatched_write_can_land_after_timeout_and_stop_acknowledgement() {
    let store = store();
    let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
    let marker = marker(&root, "late");
    mark_running(&store, &root, &marker).await.unwrap();
    let clock = axon_object_commit::clock::SystemClock;
    let coordinator = Coordinator::new(
        &store,
        OutputRootV3::parse(&marker.execution_root).unwrap(),
        &clock,
        &axon_object_commit::conformance::LineInspector,
        CoordinatorOptions::new("test"),
    );
    coordinator
        .start_execution(
            "late",
            axon_object_commit::conformance::PLAN,
            4_000_000_000_000,
        )
        .await
        .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let data = Hanging {
        dispatched: Some(tx),
    };
    let check_stop = || -> axon_object_commit::StoreFuture<'_, bool> {
        Box::pin(async { Ok(read_stop(&store, &root).await?.is_some()) })
    };
    let fenced = StopFencedStore {
        data: &data,
        check_stop,
    };
    let part = "bench/x/late/part";
    assert!(tokio::time::timeout(
        std::time::Duration::from_millis(5),
        fenced.put_if_absent(part, Bytes::from_static(b"part"))
    )
    .await
    .is_err());
    let (key, bytes) = rx.try_recv().unwrap();
    set_stop(&store, &root, &StopRecordV1::new("ops", "now", 2))
        .await
        .unwrap();
    let ack = fence_running(&store, &root, &clock, "stopped")
        .await
        .unwrap();
    assert!(ack.is_complete());
    assert_eq!(ack.cancelled, ["late"]);
    // Provider processes the received request independently of the timed-out caller.
    store.put_if_absent(&key, bytes).await.unwrap();
    assert!(store.get(part, 8).await.unwrap().is_some());
    assert!(fenced
        .put_if_absent("bench/x/late/next", Bytes::new())
        .await
        .is_err());
    assert!(matches!(
        coordinator.execution("late").await.unwrap().state,
        axon_scan_task::v3::ExecutionStateV3::Cancelled { .. }
    ));
}
