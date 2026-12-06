//! The two-phase close contract and the round-2 review findings, as deterministic barrier
//! tests. Each pauses operations at their actual store calls (the close's first CAS, the
//! tombstone write, the accept's winner CAS, the seal's create) and asserts the documented
//! contract:
//!
//! - the terminal decision (publish vs cancel vs deadline) is one execution-record CAS;
//! - while closing (`fenced: false`), an in-flight accept or seal may still land, but nothing can
//!   be published, and every later accept/seal call returns the stage's or task's decided
//!   outcome (helping to close it), never `ExecutionTerminal` followed by a success;
//! - once close returns `Ok` (`fenced: true`), nothing more commits.
mod support;

use axon_object_commit::checksum::object_ref;
use axon_object_commit::faults::yield_now;
use axon_object_commit::*;
use axon_scan_task::v3::*;
use bytes::Bytes;
use futures::executor::block_on;
use futures::future::join;
use support::*;

fn is_closing(state: &ExecutionStateV3) -> bool {
    matches!(
        state,
        ExecutionStateV3::Cancelled { fenced: false, .. }
            | ExecutionStateV3::DeadlineExceeded { fenced: false, .. }
    )
}

async fn settle() {
    for _ in 0..200 {
        yield_now().await;
    }
}

/// Stage `s` with task `t` accepted, so it is ready to seal.
async fn ready_to_seal(store: &MemoryCommitStore, root: &OutputRootV3, clock: &ManualClock) {
    setup(store, root, clock, "e", &[("t", None)]).await;
    let c = coord(store, root, clock, "ready");
    let id = c
        .begin_attempt("e", "s", "t")
        .await
        .unwrap()
        .identity("inv");
    let r = write(store, root, &id, &[(0, "a", "x")]).await;
    c.accept(&id, &r).await.unwrap();
}

#[test]
fn seals_agree_while_closing_when_the_fresh_call_decides_first() {
    // A paused seal (past its checks) and a cancel paused before its tombstone; a fresh seal
    // during closing decides the stage as closed, and the paused seal then agrees.
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        ready_to_seal(&store, &root, &clock).await;
        let pa = Pause::new(&store, "put_if_absent", "_seal.json", 0);
        let pc = Pause::new(&store, "put_if_absent", "_seal.json", 0);
        let (a, (c, b)) = join(coord(&pa, &root, &clock, "a").seal_stage("e", "s"), async {
            pa.gate.reached().await;
            join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                pc.gate.reached().await;
                let fresh = coord(&store, &root, &clock, "b");
                assert!(is_closing(&fresh.execution("e").await.unwrap().state));
                let b = fresh.seal_stage("e", "s").await;
                pa.gate.release();
                settle().await;
                pc.gate.release();
                b
            })
            .await
        })
        .await;
        assert!(
            matches!(b, Err(CoordError::StageClosed(ClosureV3::Cancelled))),
            "fresh: {b:?}"
        );
        assert!(
            matches!(a, Err(CoordError::StageClosed(ClosureV3::Cancelled))),
            "paused: {a:?}"
        );
        let c = c.unwrap();
        assert!(matches!(
            c.state,
            ExecutionStateV3::Cancelled { fenced: true, .. }
        ));
        let checker = coord(&store, &root, &clock, "check");
        assert!(matches!(
            checker.seal_stage("e", "s").await,
            Err(CoordError::StageClosed(ClosureV3::Cancelled))
        ));
    });
}

#[test]
fn seals_agree_while_closing_when_the_paused_seal_lands_first() {
    // The paused seal passed its checks before the close decision and lands during closing
    // (allowed); every later seal call returns that same seal, and it can never be published.
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        ready_to_seal(&store, &root, &clock).await;
        let pa = Pause::new(&store, "put_if_absent", "_seal.json", 0);
        let pc = Pause::new(&store, "put_if_absent", "_seal.json", 0);
        let (a, (c, (b, published))) =
            join(coord(&pa, &root, &clock, "a").seal_stage("e", "s"), async {
                pa.gate.reached().await;
                join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                    pc.gate.reached().await;
                    pa.gate.release();
                    settle().await;
                    let fresh = coord(&store, &root, &clock, "b");
                    let b = fresh.seal_stage("e", "s").await;
                    let published = match &b {
                        Ok(seal) => Some(fresh.publish("e", "s", seal).await),
                        Err(_) => None,
                    };
                    pc.gate.release();
                    (b, published)
                })
                .await
            })
            .await;
        let a = a.expect("the in-flight seal lands during closing");
        assert_eq!(
            b,
            Ok(a.clone()),
            "a later seal returns the existing outcome"
        );
        assert!(
            matches!(published, Some(Err(CoordError::ExecutionTerminal(_)))),
            "{published:?}"
        );
        assert!(matches!(
            c.unwrap().state,
            ExecutionStateV3::Cancelled { fenced: true, .. }
        ));
        assert!(coord(&store, &root, &clock, "check")
            .publish("e", "s", &a)
            .await
            .is_err());
    });
}

#[test]
fn an_accept_landing_between_the_close_decision_and_task_close() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None), ("u", None)]).await;
        let c0 = coord(&store, &root, &clock, "setup2");
        let gt = c0.begin_attempt("e", "s", "t").await.unwrap();
        let (ta, tb) = (gt.identity("inv-a"), gt.identity("inv-b"));
        let ra = write(&store, &root, &ta, &[(0, "a", "a")]).await;
        let rb = write(&store, &root, &tb, &[(0, "a", "b")]).await;
        let u = c0
            .begin_attempt("e", "s", "u")
            .await
            .unwrap()
            .identity("inv");
        let ru = write(&store, &root, &u, &[(1, "a", "u")]).await;
        // A pauses at its actual winner CAS; the cancel pauses after its decision CAS, at its
        // first read of t's fence record.
        let pa = Pause::new(&store, "put_if_match", "/t/_fence.json", 0);
        let pc = Pause::new(&store, "get", "/t/_fence.json", 0);
        let (a, (c, observed)) = join(coord(&pa, &root, &clock, "a").accept(&ta, &ra), async {
            pa.gate.reached().await;
            join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                pc.gate.reached().await;
                let fresh = coord(&store, &root, &clock, "b");
                assert!(is_closing(&fresh.execution("e").await.unwrap().state));
                pa.gate.release();
                settle().await;
                let other = fresh.accept(&tb, &rb).await;
                let open = fresh.accept(&u, &ru).await;
                let sealed = fresh.seal_stage("e", "s").await;
                pc.gate.release();
                (other, open, sealed)
            })
            .await
        })
        .await;
        let (other, open, sealed) = observed;
        let a = a.expect("an accept past its checks may land while closing");
        assert!(a.newly_accepted);
        assert!(
            matches!(other, Err(CoordError::NotWinner { .. })),
            "{other:?}"
        );
        assert!(
            matches!(open, Err(CoordError::TaskClosed(ClosureV3::Cancelled))),
            "{open:?}"
        );
        assert!(
            matches!(sealed, Err(CoordError::StageClosed(ClosureV3::Cancelled))),
            "{sealed:?}"
        );
        let c = c.unwrap();
        assert!(matches!(
            c.state,
            ExecutionStateV3::Cancelled { fenced: true, .. }
        ));
        let checker = coord(&store, &root, &clock, "check");
        assert!(checker
            .task_record("e", "s", "t")
            .await
            .unwrap()
            .winner
            .is_some());
        assert!(checker
            .task_record("e", "s", "u")
            .await
            .unwrap()
            .closed
            .is_some());
        // The landed winner can never lead to publication.
        assert!(checker.seal_stage("e", "s").await.is_err());
    });
}

#[test]
fn expiry_is_observable_while_closing_and_a_retry_completes_it() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c0 = coord(&store, &root, &clock, "setup2");
        let t = c0
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let rt = write(&store, &root, &t, &[(0, "a", "x")]).await;
        clock.set(DEADLINE);
        // Expiry pauses after its decision CAS, at its read of the stage plan.
        let px = Pause::new(&store, "get", "_stage.json", 0);
        let (x, (state, accepted, sealed)) =
            join(coord(&px, &root, &clock, "x").expire_deadline("e"), async {
                px.gate.reached().await;
                let fresh = coord(&store, &root, &clock, "b");
                let state = fresh.execution("e").await.unwrap().state;
                let accepted = fresh.accept(&t, &rt).await;
                let sealed = fresh.seal_stage("e", "s").await;
                px.gate.release();
                (state, accepted, sealed)
            })
            .await;
        assert!(
            matches!(
                state,
                ExecutionStateV3::DeadlineExceeded { fenced: false, .. }
            ),
            "{state:?}"
        );
        assert!(
            matches!(
                accepted,
                Err(CoordError::TaskClosed(ClosureV3::DeadlineExceeded))
            ),
            "{accepted:?}"
        );
        assert!(
            matches!(
                sealed,
                Err(CoordError::StageClosed(ClosureV3::DeadlineExceeded))
            ),
            "{sealed:?}"
        );
        assert!(matches!(
            x.unwrap().state,
            ExecutionStateV3::DeadlineExceeded { fenced: true, .. }
        ));
    });
    // An interrupted close stays observable as closing; repeating it completes it.
    let (clock, store) = mem();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        clock.set(DEADLINE);
        let broken = FaultyStore::new(&store)
            .with_rule(FaultRule::new(Op::Get, "_stage.json", Fault::FailBefore).times(100));
        let first = coord(&broken, &root, &clock, "x")
            .expire_deadline("e")
            .await;
        assert!(first.is_err(), "{first:?}");
        let c = coord(&store, &root, &clock, "y");
        assert!(is_closing(&c.execution("e").await.unwrap().state));
        let done = c.expire_deadline("e").await.unwrap();
        assert!(matches!(
            done.state,
            ExecutionStateV3::DeadlineExceeded { fenced: true, .. }
        ));
        assert!(c.task_record("e", "s", "t").await.unwrap().closed.is_some());
    });
}

#[test]
fn a_late_ambiguous_grant_spends_exactly_one_fence() {
    // The first fence CAS is reported ambiguous and lands between the retry's read and the
    // retry's CAS; the retry then fails its precondition. The call must claim the fence its own
    // first write took, not advance again.
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let late = LateFirstCas::new(&store, "/t/_fence.json");
        let grant = coord(&late, &root, &clock, "a")
            .begin_attempt("e", "s", "t")
            .await
            .unwrap();
        assert!(late.landed.load(std::sync::atomic::Ordering::SeqCst));
        let record = coord(&store, &root, &clock, "c")
            .task_record("e", "s", "t")
            .await
            .unwrap();
        assert_eq!(grant.fence, 1, "{grant:?}");
        assert_eq!(record.fence, 1, "two fences spent: {record:?}");
        assert_eq!(record.grant_id.as_deref(), Some(grant.grant_id.as_str()));
    });
}

#[test]
fn a_late_grant_superseded_before_the_reread_is_unresolved() {
    // As above, but another coordinator grants the next fence after the late write lands and
    // before this call rereads. The call must not spend a further fence of its own: its first
    // write may have landed (it did), so the outcome is Unresolved.
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let late = LateFirstCas::new(&store, "/t/_fence.json");
        // The call's third read of the record is the reread after its retry failed.
        let paused = Pause::new(&late, "get", "/t/_fence.json", 2);
        let (a, b) = join(
            coord(&paused, &root, &clock, "a").begin_attempt("e", "s", "t"),
            async {
                paused.gate.reached().await;
                let b = coord(&store, &root, &clock, "b")
                    .begin_attempt("e", "s", "t")
                    .await;
                paused.gate.release();
                b
            },
        )
        .await;
        assert!(late.landed.load(std::sync::atomic::Ordering::SeqCst));
        let b = b.unwrap();
        assert_eq!(b.fence, 2);
        assert!(matches!(a, Err(CoordError::Unresolved { .. })), "{a:?}");
        let record = coord(&store, &root, &clock, "c")
            .task_record("e", "s", "t")
            .await
            .unwrap();
        assert_eq!(
            record.fence, 2,
            "the ambiguous call spent another fence: {record:?}"
        );
    });
}

#[test]
fn an_over_long_derived_key_leaves_the_stage_unregistered() {
    let (clock, store) = mem();
    let root = OutputRootV3::parse(&format!("r2://exchange/{}/", "r".repeat(950))).unwrap();
    block_on(async {
        let c = coord(&store, &root, &clock, "a");
        c.start_execution("e", axon_object_commit::conformance::PLAN, DEADLINE)
            .await
            .unwrap();
        let task = "t".repeat(MAX_ID_BYTES_V3);
        let registered = c
            .register_stage(&plan(&root, "e", "s", &[(&task, None)]))
            .await;
        assert!(registered.is_err(), "{registered:?}");
        let execution = c.execution("e").await.unwrap();
        assert!(execution.stages.is_empty(), "registered: {execution:?}");
        let plan_key = root.stage_plan("e", "s").unwrap().object_key;
        assert!(store.peek(&plan_key).is_none(), "the plan was written");
        let closed = c.cancel("e", "user").await;
        assert!(
            matches!(
                closed.as_ref().map(|r| &r.state),
                Ok(ExecutionStateV3::Cancelled { fenced: true, .. })
            ),
            "the execution must stay closable: {closed:?}"
        );
    });
}

#[test]
fn publish_compares_canonical_seal_bytes() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        ready_to_seal(&store, &root, &clock).await;
        let c = coord(&store, &root, &clock, "a");
        let winner = c.task_record("e", "s", "t").await.unwrap().winner.unwrap();
        let p = plan(&root, "e", "s", &[("t", None)]);
        let t = winner.receipt.totals;
        let seal = StageSealV3 {
            contract_version: 3,
            execution_id: "e".into(),
            plan_digest: axon_object_commit::conformance::PLAN.into(),
            stage_id: "s".into(),
            output_root: p.output_root,
            output: p.output,
            schema_fingerprint: p.schema_fingerprint,
            partitioning: p.partitioning,
            winners: vec![winner],
            totals: SealTotalsV3 {
                tasks: 1,
                parts: t.parts,
                rows: t.rows,
                bytes: t.bytes,
            },
        };
        // The right seal, but not the canonical bytes: a trailing newline.
        let mut bytes = serde_json::to_vec(&seal).unwrap();
        bytes.push(b'\n');
        let bytes = Bytes::from(bytes);
        let key = root.stage_seal("e", "s").unwrap().object_key;
        store.put_if_absent(&key, bytes.clone()).await.unwrap();
        let reference = object_ref(key, &bytes);
        assert!(matches!(
            c.seal_stage("e", "s").await,
            Err(CoordError::SealMismatch { .. })
        ));
        let published = c.publish("e", "s", &reference).await;
        assert!(
            matches!(published, Err(CoordError::SealMismatch { .. })),
            "{published:?}"
        );
        assert_eq!(
            c.execution("e").await.unwrap().state,
            ExecutionStateV3::Running
        );
    });
}
