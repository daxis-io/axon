//! The STOP record (set, replace, read, clear, fail-closed reads) and the counting store.
use std::sync::Arc;

use axon_object_commit::{
    clear_stop, is_control_key, read_stop, set_stop, stop_record_key, CommitStore, CountingStore,
    ManualClock, MemoryCommitStore, OpCounts, SplitStore, StopRecordV1,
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
