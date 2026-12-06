//! The protocol suite against the in-memory store, plus store-level checks.
use std::sync::Arc;

use axon_object_commit::conformance::{self, Env, Status};
use axon_object_commit::probe::probe;
use axon_object_commit::{
    CommitStore, Fault, FaultRule, FaultyStore, ManualClock, MemoryCommitStore, Op, PutIfAbsent,
    PutIfMatch,
};
use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;
use futures::executor::block_on;

const T0: u64 = 1_700_000_000_000;

fn assert_all_pass(outcomes: &[conformance::Outcome]) {
    let report = conformance::render(outcomes);
    println!("{report}");
    assert!(
        outcomes.iter().all(|o| o.status == Status::Passed),
        "{report}"
    );
    assert_eq!(outcomes.len(), 11);
}

fn suite<S: CommitStore + ?Sized>(store: &S, clock: &ManualClock) -> Vec<conformance::Outcome> {
    let env = Env {
        store,
        root: OutputRootV3::parse("r2://exchange/axon/").unwrap(),
        clock,
        cas: true,
    };
    block_on(conformance::run_all(&env))
}

#[test]
fn protocol_suite_passes_on_the_memory_store() {
    let clock = Arc::new(ManualClock::new(T0));
    let store = MemoryCommitStore::new(clock.clone());
    assert_all_pass(&suite(&store, &clock));
}

#[test]
fn protocol_suite_passes_with_latency_on_every_operation() {
    // Two yields per operation: `join`ed scenarios interleave at store-operation granularity.
    let clock = Arc::new(ManualClock::new(T0));
    let store = FaultyStore::new(MemoryCommitStore::new(clock.clone())).with_yields(2);
    assert_all_pass(&suite(&store, &clock));
}

#[test]
fn protocol_suite_passes_on_tokio_with_real_concurrency() {
    let clock = Arc::new(ManualClock::new(T0));
    let store = Arc::new(FaultyStore::new(MemoryCommitStore::new(clock.clone())).with_yields(1));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    let outcomes = runtime.block_on(async {
        let env = Env {
            store: &*store,
            root: OutputRootV3::parse("r2://exchange/").unwrap(),
            clock: &clock,
            cas: true,
        };
        conformance::run_all(&env).await
    });
    assert_all_pass(&outcomes);
}

#[test]
fn the_memory_store_honours_every_conditional_semantic() {
    let clock = Arc::new(ManualClock::new(T0));
    let store = MemoryCommitStore::new(clock);
    let report = block_on(probe(&store, "probe/", 8));
    println!("{}", report.render());
    assert!(report.supports_protocol(), "{}", report.render());
    assert!(report.create_only() && report.compare_and_swap());
    assert!(store.keys().is_empty(), "the probe cleans up");
}

#[test]
fn fault_rules_fire_as_configured() {
    let clock = Arc::new(ManualClock::new(T0));
    let store = FaultyStore::new(MemoryCommitStore::new(clock))
        .with_rule(FaultRule::new(Op::PutIfAbsent, "a", Fault::FailBefore))
        .with_rule(
            FaultRule::new(Op::PutIfAbsent, "b", Fault::FailAfter)
                .skip(1)
                .times(2),
        );
    block_on(async {
        // FailBefore: nothing written.
        assert!(store
            .put_if_absent("a", Bytes::from_static(b"1"))
            .await
            .unwrap_err()
            .is_ambiguous());
        assert!(store.get("a", 1 << 20).await.unwrap().is_none());
        assert_eq!(
            store
                .put_if_absent("a", Bytes::from_static(b"1"))
                .await
                .unwrap(),
            PutIfAbsent::Created
        );
        // FailAfter: written, acknowledgement lost.
        assert_eq!(
            store
                .put_if_absent("b1", Bytes::from_static(b"x"))
                .await
                .unwrap(),
            PutIfAbsent::Created
        );
        assert!(store
            .put_if_absent("b2", Bytes::from_static(b"y"))
            .await
            .unwrap_err()
            .is_ambiguous());
        assert_eq!(
            store
                .get("b2", 1 << 20)
                .await
                .unwrap()
                .unwrap()
                .bytes
                .as_ref(),
            b"y"
        );
        assert!(store
            .put_if_absent("b3", Bytes::from_static(b"z"))
            .await
            .unwrap_err()
            .is_ambiguous());
        assert_eq!(
            store
                .put_if_absent("b4", Bytes::from_static(b"w"))
                .await
                .unwrap(),
            PutIfAbsent::Created
        );
    });
    assert_eq!(store.faults_fired(), 3);
}

#[test]
fn etags_change_on_every_write_and_cas_needs_the_current_one() {
    let clock = Arc::new(ManualClock::new(T0));
    let store = MemoryCommitStore::new(clock.clone());
    block_on(async {
        store
            .put_if_absent("k", Bytes::from_static(b"same"))
            .await
            .unwrap();
        let first = store.get("k", 1 << 20).await.unwrap().unwrap().etag;
        let PutIfMatch::Updated(second) = store
            .put_if_match("k", Bytes::from_static(b"same"), &first)
            .await
            .unwrap()
        else {
            panic!("CAS with the current ETag failed")
        };
        assert_ne!(first, second, "identical bytes still get a new version");
        assert_eq!(
            store
                .put_if_match("k", Bytes::from_static(b"x"), &first)
                .await
                .unwrap(),
            PutIfMatch::PreconditionFailed
        );
        clock.advance(5);
        store
            .put_if_absent("dir/a", Bytes::from_static(b"1"))
            .await
            .unwrap();
        let listed = store.list("dir/").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].last_modified_ms, T0 + 5);
        assert!(matches!(
            store.get("dir/a", 0).await,
            Err(axon_object_commit::StoreError::TooLarge { size: 1, .. })
        ));
        assert!(store.list("di/").await.unwrap().is_empty());
    });
}
