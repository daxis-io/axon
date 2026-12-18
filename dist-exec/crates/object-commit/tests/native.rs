//! The protocol suite against `object_store` backends (feature `native`).
//!
//! `InMemory` supports both conditional writes, so every scenario runs. `LocalFileSystem`
//! supports `PutMode::Create` but not `PutMode::Update`: the probe must report compare-and-swap
//! as unsupported (fail closed), the writer scenarios must pass, and the coordinator scenarios are
//! skipped with that reason.
use std::sync::Arc;

use axon_object_commit::clock::{Clock, SystemClock};
use axon_object_commit::conformance::{self, Env, Status};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::probe::{probe, Outcome};
use axon_object_commit::StoreError;
use axon_object_commit::{CommitStore, ETag, ManualClock, PutIfMatch};
use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::ObjectStoreExt;

#[tokio::test]
async fn native_count_admission_and_stop_use_the_shared_decoded_keys() {
    let objects = Arc::new(InMemory::new());
    let store = ObjectStoreCommitStore::new(objects.clone());
    let owner = "a".repeat(64);
    let execution = "b".repeat(64);
    for row in include_str!("../../scan-leaf-worker/tests/stop-roots.tsv").lines() {
        let [_, expected_stop, canonical] = row.split('\t').collect::<Vec<_>>()[..] else {
            continue;
        };
        let root = OutputRootV3::parse(canonical).unwrap();
        let expected_prefix = expected_stop.strip_suffix("_ops/stop.json").unwrap();
        let relative = format!("_ops/count-admission-v1/{owner}/{execution}");
        for (key, expected) in [
            (
                axon_object_commit::stop_record_key(&root),
                expected_stop.to_string(),
            ),
            (
                format!("{}{relative}", root.object_prefix()),
                format!("{expected_prefix}{relative}"),
            ),
        ] {
            let address = Path::parse(&expected).unwrap();
            assert_eq!(address.as_ref(), expected);
            let payload = Bytes::copy_from_slice(canonical.as_bytes());
            store.put_if_absent(&key, payload.clone()).await.unwrap();
            assert_eq!(
                objects.get(&address).await.unwrap().bytes().await.unwrap(),
                payload
            );
            store.delete(&key).await.unwrap();
        }
    }
}

async fn suite(store: &ObjectStoreCommitStore, cas: bool) -> Vec<conformance::Outcome> {
    let clock = ManualClock::new(SystemClock.now_ms());
    let env = Env {
        store,
        root: OutputRootV3::parse("s3://exchange/axon/").unwrap(),
        clock: &clock,
        cas,
    };
    let outcomes = conformance::run_all(&env).await;
    println!("{}:\n{}", store.backend(), conformance::render(&outcomes));
    outcomes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn object_store_in_memory_runs_the_whole_suite() {
    let store = ObjectStoreCommitStore::new(Arc::new(InMemory::new()));
    let report = probe(&store, "probe/", 8).await;
    println!("{}", report.render());
    assert!(report.supports_protocol(), "{}", report.render());
    let outcomes = suite(&store, true).await;
    assert_eq!(outcomes.len(), 11);
    assert!(outcomes.iter().all(|o| o.status == Status::Passed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_filesystem_is_create_only_and_the_coordinator_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let store = ObjectStoreCommitStore::new(Arc::new(
        LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
    ));
    let report = probe(&store, "probe/", 8).await;
    println!("{}", report.render());
    assert!(report.create_only(), "{}", report.render());
    assert!(!report.compare_and_swap());
    for check in &report.checks {
        match check.name {
            "if_match_wrong_etag"
            | "if_match_current_etag"
            | "if_match_stale_etag"
            | "if_match_missing_object"
            | "if_match_race" => {
                assert!(
                    matches!(check.outcome, Outcome::Unsupported(_)),
                    "{check:?}"
                )
            }
            _ => assert_eq!(check.outcome, Outcome::Honoured, "{check:?}"),
        }
    }
    // put_if_match is a typed refusal, never an unconditional write.
    let error = store
        .put_if_match("k", Bytes::from_static(b"x"), &ETag::new("\"e\""))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            StoreError::Unsupported {
                op: "put_if_match",
                ..
            }
        ),
        "{error}"
    );
    assert!(store.get("k", 1 << 20).await.unwrap().is_none());
    let outcomes = suite(&store, false).await;
    let passed = outcomes
        .iter()
        .filter(|o| o.status == Status::Passed)
        .count();
    let skipped = outcomes
        .iter()
        .filter(|o| matches!(&o.status, Status::Skipped(why) if why.contains("put_if_match")))
        .count();
    assert_eq!(
        (passed, skipped),
        (2, 9),
        "{}",
        conformance::render(&outcomes)
    );
}

#[tokio::test]
async fn in_memory_compare_and_swap_maps_to_put_mode_update() {
    let store = ObjectStoreCommitStore::new(Arc::new(InMemory::new()));
    store
        .put_if_absent("a/b", Bytes::from_static(b"1"))
        .await
        .unwrap();
    let current = store.get("a/b", 1 << 20).await.unwrap().unwrap().etag;
    let PutIfMatch::Updated(next) = store
        .put_if_match("a/b", Bytes::from_static(b"2"), &current)
        .await
        .unwrap()
    else {
        panic!("CAS failed")
    };
    assert_ne!(next, current);
    assert_eq!(
        store
            .put_if_match("a/b", Bytes::from_static(b"3"), &current)
            .await
            .unwrap(),
        PutIfMatch::PreconditionFailed
    );
    assert_eq!(
        store
            .put_if_match("a/missing", Bytes::from_static(b"3"), &current)
            .await
            .unwrap(),
        PutIfMatch::PreconditionFailed
    );
    let listed = store.list("a/").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert!(listed[0].last_modified_ms > 1_600_000_000_000);
    assert!(matches!(
        store.get("a/b", 0).await,
        Err(StoreError::TooLarge { size: 1, .. })
    ));
    store.delete("a/b").await.unwrap();
    store.delete("a/b").await.unwrap();
}

#[test]
fn random_instance_ids_are_128_bit_and_distinct() {
    let a = axon_object_commit::native::random_instance_id();
    let b = axon_object_commit::native::random_instance_id();
    assert_eq!(a.len(), 32);
    assert!(a.bytes().all(|c| c.is_ascii_hexdigit()));
    assert_ne!(a, b);
}
