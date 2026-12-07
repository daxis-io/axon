//! The STOP record (set, replace, read, clear, fail-closed reads) and the counting store.
use std::sync::Arc;

use axon_object_commit::{
    clear_stop, fence_running, is_control_key, mark_running, read_stop, running_marker_key,
    set_stop, stop_record_key, unmark_running, CommitStore, Coordinator, CoordinatorOptions,
    CountingStore, ManualClock, MarkerError, MemoryCommitStore, OpCounts, RunningMarkerV1,
    SplitStore, StopFencedStore, StopRecordV1,
};
use axon_scan_task::v3::OutputRootV3;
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
    set_stop(&store, &root, &first).await.unwrap();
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
    // q2 already settled (cancelled by its own run).
    let q2_root = OutputRootV3::parse(&format!("{}x/q2/", root.url())).unwrap();
    let q2 = Coordinator::new(
        &store,
        q2_root,
        &clock,
        &axon_object_commit::conformance::LineInspector,
        CoordinatorOptions::new("coordinator"),
    );
    q2.cancel("q2", "client cancel").await.unwrap();
    // q3 is marked but its record does not exist yet: its coordinator reads the STOP at its
    // publication gate.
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
    assert_eq!(report.not_started, vec!["q3".to_string()]);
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
            .get(&running_marker_key(&root, id), 4096)
            .await
            .unwrap()
            .is_some());
    }
    // A second fence reports the same executions again (q1 is now terminal).
    let again = fence_running(&store, &root, &clock, "stopped: spend spike")
        .await
        .unwrap();
    assert_eq!(again.terminal, vec!["q1".to_string(), "q2".to_string()]);
    assert_eq!(again.not_started, vec!["q3".to_string()]);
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
    let key = running_marker_key(&root, "q1");
    assert!(store.get(&key, 4096).await.unwrap().is_some());
    // The owner can.
    assert!(unmark_running(&store, &root, "q1", "token-a")
        .await
        .unwrap());
    assert!(store.get(&key, 4096).await.unwrap().is_none());
    assert!(!unmark_running(&store, &root, "q1", "token-a")
        .await
        .unwrap());
}

/// A store whose writes never complete.
struct Hanging;

impl CommitStore for Hanging {
    fn put_if_absent<'a>(
        &'a self,
        _key: &'a str,
        _bytes: Bytes,
    ) -> axon_object_commit::StoreFuture<'a, axon_object_commit::PutIfAbsent> {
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
    let store = CountingStore::new(Hanging, counts.clone());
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
async fn a_stop_fenced_store_reads_stop_before_every_write_and_lets_cleanup_pass() {
    let data = store();
    let control = store();
    let root = OutputRootV3::parse("s3://exports/bench/").unwrap();
    let fenced = StopFencedStore {
        data: &data,
        control: &control,
        root: root.clone(),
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
