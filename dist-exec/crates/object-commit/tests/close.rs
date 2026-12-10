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

// Round 3: a call whose checks complete only after the terminal decision takes the settled
// outcome path; a request delivered during closing is classified by the settled record.

#[test]
fn a_superseded_receipt_delivered_during_closing_gets_the_settled_outcome() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c0 = coord(&store, &root, &clock, "setup2");
        let id1 = c0
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv-a");
        let r1 = write(&store, &root, &id1, &[(0, "a", "f1")]).await;
        let id2 = c0
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv-b");
        let r2 = write(&store, &root, &id2, &[(0, "a", "f2")]).await;
        // The fence-2 accept passed its checks and waits at its winner CAS; the cancel has
        // decided and waits before fencing t.
        let pa = Pause::new(&store, "put_if_match", "/t/_fence.json", 0);
        let pc = Pause::new(&store, "get", "/t/_fence.json", 0);
        let (a, (c, (first, again))) =
            join(coord(&pa, &root, &clock, "a").accept(&id2, &r2), async {
                pa.gate.reached().await;
                join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                    pc.gate.reached().await;
                    let fresh = coord(&store, &root, &clock, "b");
                    let first = fresh.accept(&id1, &r1).await;
                    pa.gate.release();
                    settle().await;
                    let again = fresh.accept(&id1, &r1).await;
                    pc.gate.release();
                    (first, again)
                })
                .await
            })
            .await;
        assert!(
            matches!(first, Err(CoordError::TaskClosed(ClosureV3::Cancelled))),
            "a request during closing gets the settled outcome, not a fence verdict: {first:?}"
        );
        assert!(
            matches!(a, Err(CoordError::TaskClosed(ClosureV3::Cancelled))),
            "the in-flight accept lost to the settled outcome: {a:?}"
        );
        assert_eq!(
            first, again,
            "the identical request must get the same outcome"
        );
        assert!(matches!(
            c.unwrap().state,
            ExecutionStateV3::Cancelled { fenced: true, .. }
        ));
        let record = coord(&store, &root, &clock, "check")
            .task_record("e", "s", "t")
            .await
            .unwrap();
        assert!(
            record.winner.is_none() && record.closed.is_some(),
            "{record:?}"
        );
    });
}

#[test]
fn a_superseded_receipt_after_another_stage_publishes_gets_the_settled_outcome() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        let c = coord(&store, &root, &clock, "a");
        c.start_execution("e", axon_object_commit::conformance::PLAN, DEADLINE)
            .await
            .unwrap();
        c.register_stage(&plan(&root, "e", "s", &[("t", None)]))
            .await
            .unwrap();
        c.register_stage(&plan(&root, "e", "s2", &[("u", None)]))
            .await
            .unwrap();
        let mut u1 = c
            .begin_attempt("e", "s2", "u")
            .await
            .unwrap()
            .identity("inv-a");
        u1.stage_id = "s2".into();
        let ru1 = write(&store, &root, &u1, &[(0, "a", "u1")]).await;
        c.begin_attempt("e", "s2", "u").await.unwrap();
        let t = c
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let rt = write(&store, &root, &t, &[(0, "a", "t")]).await;
        c.accept(&t, &rt).await.unwrap();
        let seal = c.seal_stage("e", "s").await.unwrap();
        c.publish("e", "s", &seal).await.unwrap();
        let first = c.accept(&u1, &ru1).await;
        let again = c.accept(&u1, &ru1).await;
        assert!(
            matches!(
                first,
                Err(CoordError::TaskClosed(ClosureV3::ExecutionPublished))
            ),
            "{first:?}"
        );
        assert_eq!(first, again);
        assert!(c
            .task_record("e", "s2", "u")
            .await
            .unwrap()
            .closed
            .is_some());
    });
}

#[test]
fn a_seal_that_becomes_complete_only_after_the_decision_is_not_created() {
    // The last task's accept waits at its winner CAS; the seal has read Running and waits before
    // gathering winners; the cancel decides and waits before fencing. The accept lands (it passed
    // its checks first), but the seal only became eligible after the decision: no seal.
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None), ("u", None)]).await;
        let c0 = coord(&store, &root, &clock, "setup2");
        let t = c0
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let rt = write(&store, &root, &t, &[(0, "a", "t")]).await;
        c0.accept(&t, &rt).await.unwrap();
        let u = c0
            .begin_attempt("e", "s", "u")
            .await
            .unwrap()
            .identity("inv");
        let ru = write(&store, &root, &u, &[(1, "a", "u")]).await;
        let pa = Pause::new(&store, "put_if_match", "/u/_fence.json", 0);
        let ps = Pause::new(&store, "get", "_stage.json", 0);
        let pc = Pause::new(&store, "get", "_stage.json", 0);
        let (a, (s, c)) = join(coord(&pa, &root, &clock, "a").accept(&u, &ru), async {
            pa.gate.reached().await;
            join(coord(&ps, &root, &clock, "s").seal_stage("e", "s"), async {
                ps.gate.reached().await;
                let (c, ()) = join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                    pc.gate.reached().await;
                    pa.gate.release();
                    settle().await;
                    ps.gate.release();
                    settle().await;
                    pc.gate.release();
                })
                .await;
                c
            })
            .await
        })
        .await;
        assert!(
            a.is_ok(),
            "the accept passed its checks before the decision: {a:?}"
        );
        assert!(
            matches!(s, Err(CoordError::StageClosed(ClosureV3::Cancelled))),
            "a seal eligible only after the decision must not be created: {s:?}"
        );
        assert!(matches!(
            c.unwrap().state,
            ExecutionStateV3::Cancelled { fenced: true, .. }
        ));
        let key = root.stage_seal("e", "s").unwrap().object_key;
        let outcome = store.peek(&key).unwrap();
        assert!(
            StageClosedV3::from_json(std::str::from_utf8(&outcome).unwrap()).is_ok(),
            "the outcome must be the closure tombstone"
        );
    });
}

#[test]
fn an_accept_whose_checks_end_after_the_decision_does_not_land() {
    // The accept read Running and is verifying the attempt when the cancel decides.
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
        let rt = write(&store, &root, &t, &[(0, "a", "t")]).await;
        let pa = Pause::new(&store, "get", "_receipt.json", 0);
        let pc = Pause::new(&store, "get", "_stage.json", 0);
        let (a, c) = join(coord(&pa, &root, &clock, "a").accept(&t, &rt), async {
            pa.gate.reached().await;
            let (c, ()) = join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                pc.gate.reached().await;
                pa.gate.release();
                settle().await;
                pc.gate.release();
            })
            .await;
            c
        })
        .await;
        assert!(
            matches!(a, Err(CoordError::TaskClosed(ClosureV3::Cancelled))),
            "an accept still verifying at the decision must take the settled outcome: {a:?}"
        );
        assert!(c.is_ok());
        let record = coord(&store, &root, &clock, "check")
            .task_record("e", "s", "t")
            .await
            .unwrap();
        assert!(
            record.winner.is_none() && record.closed.is_some(),
            "{record:?}"
        );
    });
}

#[test]
fn concurrent_identical_publishes_both_succeed() {
    // One publish is paused at its second read of the execution record while an identical one
    // completes; the first must still report success for the exact same seal.
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c = coord(&store, &root, &clock, "a");
        let t = c
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let rt = write(&store, &root, &t, &[(0, "a", "t")]).await;
        c.accept(&t, &rt).await.unwrap();
        let seal = c.seal_stage("e", "s").await.unwrap();
        let paused = Pause::new(&store, "get", "_execution.json", 1);
        let (first, second) = join(
            coord(&paused, &root, &clock, "p1").publish("e", "s", &seal),
            async {
                paused.gate.reached().await;
                let second = c.publish("e", "s", &seal).await;
                paused.gate.release();
                second
            },
        )
        .await;
        assert!(second.is_ok(), "{second:?}");
        assert!(
            first.is_ok(),
            "an identical concurrent publish failed: {first:?}"
        );
    });
}

#[test]
fn published_results_are_read_only_through_the_execution_record() {
    let (clock, store) = mem();
    let root = root();
    let plan_digest = axon_object_commit::conformance::PLAN;
    let fingerprint = axon_object_commit::conformance::schema("a");
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c = coord(&store, &root, &clock, "a");
        let t = c
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let rt = write(&store, &root, &t, &[(0, "a", "row")]).await;
        c.accept(&t, &rt).await.unwrap();
        let seal = c.seal_stage("e", "s").await.unwrap();
        let open =
            || SealedInput::open_published(&store, &root, "e", plan_digest, &fingerprint, 0, &root);
        // Sealed but not published: not a result.
        assert!(matches!(open().await, Err(VerifyError::NotPublished(_))));
        c.publish("e", "s", &seal).await.unwrap();
        let reader = open().await.unwrap();
        assert_eq!(reader.seal().stage_id, "s");
        let part = reader.parts().next().await.unwrap().unwrap();
        let bytes = reader
            .read_part(&part, &axon_object_commit::conformance::LineInspector)
            .await
            .unwrap();
        assert_eq!(axon_object_commit::conformance::payload(&bytes), "row");
        assert!(matches!(
            SealedInput::open_published(&store, &root, "e", plan_digest, &"0".repeat(64), 0, &root)
                .await,
            Err(VerifyError::SchemaMismatch { .. })
        ));
        // Published results also open with configured options (a larger part budget).
        let wide = SealedInput::open_published_with(
            &store,
            &root,
            "e",
            plan_digest,
            &fingerprint,
            0,
            &root,
            ConsumerOptions {
                max_part_bytes: 1 << 30,
                retries: 1,
            },
        )
        .await
        .unwrap();
        assert_eq!(wide.seal(), reader.seal());
    });
}

#[test]
fn a_stage_sealed_while_closing_is_never_a_published_result() {
    // The seal passed its checks before the decision and lands while the cancel is closing (it
    // waits before its tombstone write). The durable seal exists, but it is not a result.
    let (clock, store) = mem();
    let root = root();
    let plan_digest = axon_object_commit::conformance::PLAN;
    let fingerprint = axon_object_commit::conformance::schema("a");
    block_on(async {
        ready_to_seal(&store, &root, &clock).await;
        let ps = Pause::new(&store, "put_if_absent", "_seal.json", 0);
        let pc = Pause::new(&store, "put_if_absent", "_seal.json", 0);
        let (sealed, c) = join(coord(&ps, &root, &clock, "s").seal_stage("e", "s"), async {
            ps.gate.reached().await;
            let (c, ()) = join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                pc.gate.reached().await;
                ps.gate.release();
                settle().await;
                pc.gate.release();
            })
            .await;
            c
        })
        .await;
        let seal = sealed.expect("the seal passed its checks before the decision");
        assert!(matches!(
            c.unwrap().state,
            ExecutionStateV3::Cancelled { fenced: true, .. }
        ));
        let stored = store.peek(&seal.key).unwrap();
        assert!(StageSealV3::from_json(std::str::from_utf8(&stored).unwrap()).is_ok());
        let result =
            SealedInput::open_published(&store, &root, "e", plan_digest, &fingerprint, 0, &root)
                .await;
        assert!(
            matches!(result, Err(VerifyError::NotPublished(_))),
            "{:?}",
            result.err()
        );
    });
}

#[test]
fn a_seal_rebuilt_after_cancel_and_past_the_deadline_settles_as_closed() {
    // The seal read Running and is rebuilding; the cancel decides (before the deadline) and waits
    // before fencing; then the clock passes the deadline. The seal must take the settled outcome,
    // not report the deadline and leave the stage undecided.
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        ready_to_seal(&store, &root, &clock).await;
        let ps = Pause::new(&store, "get", "_stage.json", 0);
        let pc = Pause::new(&store, "get", "_stage.json", 0);
        let (sealed, c) = join(coord(&ps, &root, &clock, "s").seal_stage("e", "s"), async {
            ps.gate.reached().await;
            let (c, ()) = join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                pc.gate.reached().await;
                clock.set(DEADLINE + 1);
                ps.gate.release();
                settle().await;
                pc.gate.release();
            })
            .await;
            c
        })
        .await;
        assert!(
            matches!(sealed, Err(CoordError::StageClosed(ClosureV3::Cancelled))),
            "{sealed:?}"
        );
        assert!(matches!(
            c.unwrap().state,
            ExecutionStateV3::Cancelled { fenced: true, .. }
        ));
        let key = root.stage_seal("e", "s").unwrap().object_key;
        let outcome = store.peek(&key).expect("the stage outcome is durable");
        assert_eq!(
            StageClosedV3::from_json(std::str::from_utf8(&outcome).unwrap())
                .unwrap()
                .closure,
            ClosureV3::Cancelled
        );
        let again = coord(&store, &root, &clock, "b").seal_stage("e", "s").await;
        assert_eq!(again, sealed, "an identical retry gets the same outcome");
    });
}

#[test]
fn an_accept_verified_after_cancel_and_past_the_deadline_settles_as_closed() {
    // The accept analogue (audited: accept re-reads the execution before its CAS step, where
    // the deadline is checked).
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
        let rt = write(&store, &root, &t, &[(0, "a", "t")]).await;
        let pa = Pause::new(&store, "get", "_receipt.json", 0);
        let pc = Pause::new(&store, "get", "_stage.json", 0);
        let (a, c) = join(coord(&pa, &root, &clock, "a").accept(&t, &rt), async {
            pa.gate.reached().await;
            let (c, ()) = join(coord(&pc, &root, &clock, "c").cancel("e", "user"), async {
                pc.gate.reached().await;
                clock.set(DEADLINE + 1);
                pa.gate.release();
                settle().await;
                pc.gate.release();
            })
            .await;
            c
        })
        .await;
        assert!(
            matches!(a, Err(CoordError::TaskClosed(ClosureV3::Cancelled))),
            "{a:?}"
        );
        assert!(c.is_ok());
        let record = coord(&store, &root, &clock, "check")
            .task_record("e", "s", "t")
            .await
            .unwrap();
        assert_eq!(record.closed, Some(ClosureV3::Cancelled));
        assert!(record.winner.is_none());
    });
}
