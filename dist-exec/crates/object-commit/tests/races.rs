//! Deterministic barrier tests for the races found in review of `ec254cc`. Each pauses one
//! operation at a precise store call, runs the competing operation to completion, then releases
//! the paused one. Every test here failed on `ec254cc`.
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use axon_object_commit::conformance::{part_bytes, schema, LineInspector, PLAN};
use axon_object_commit::faults::yield_now;
use axon_object_commit::*;
use axon_scan_task::v3::*;
use axon_scan_task::KeyHashV2;
use bytes::Bytes;
use futures::executor::block_on;
use futures::future::join;

const T0: u64 = 1_700_000_000_000;
const DEADLINE: u64 = T0 + 3_600_000;

#[derive(Default)]
struct Gate {
    reached: AtomicBool,
    released: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl Gate {
    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        if let Some(w) = self.waker.lock().unwrap().take() {
            w.wake();
        }
    }

    async fn reached(&self) {
        while !self.reached.load(Ordering::SeqCst) {
            yield_now().await;
        }
    }
}

struct Wait(Arc<Gate>);

impl Future for Wait {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0.released.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }
        *self.0.waker.lock().unwrap() = Some(cx.waker().clone());
        if self.0.released.load(Ordering::SeqCst) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// Pauses the `skip`-th matching call of `op` on keys containing `key` until released, and
/// records the size of every object a `get` returned.
struct Pause<S> {
    inner: S,
    op: &'static str,
    key: String,
    skip: usize,
    seen: AtomicUsize,
    gate: Arc<Gate>,
    returned: Mutex<Vec<usize>>,
}

impl<S> Pause<S> {
    fn new(inner: S, op: &'static str, key: &str, skip: usize) -> Self {
        Self {
            inner,
            op,
            key: key.into(),
            skip,
            seen: AtomicUsize::new(0),
            gate: Arc::default(),
            returned: Mutex::default(),
        }
    }

    async fn maybe_pause(&self, op: &'static str, key: &str) {
        if op == self.op
            && key.contains(&self.key)
            && self.seen.fetch_add(1, Ordering::SeqCst) == self.skip
        {
            self.gate.reached.store(true, Ordering::SeqCst);
            Wait(self.gate.clone()).await;
        }
    }
}

impl<S: CommitStore> CommitStore for Pause<S> {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            self.maybe_pause("put_if_absent", key).await;
            self.inner.put_if_absent(key, bytes).await
        })
    }
    fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            self.maybe_pause("get", key).await;
            let result = self.inner.get(key, max).await;
            if let Ok(Some(o)) = &result {
                self.returned.lock().unwrap().push(o.bytes.len());
            }
            result
        })
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            self.maybe_pause("put_if_match", key).await;
            self.inner.put_if_match(key, bytes, etag).await
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "pause".into()
    }
}

fn root() -> OutputRootV3 {
    OutputRootV3::parse("r2://exchange/axon/").unwrap()
}

fn partitioning() -> PartitioningSpecV3 {
    PartitioningSpecV3 {
        version: 1,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["k".into()],
            num_partitions: 4,
        },
    }
}

fn limits() -> SinkLimitsV3 {
    SinkLimitsV3 {
        max_parts: 64,
        max_open_partitions: 4,
        max_bytes: 1 << 26,
    }
}

fn sink(root: &OutputRootV3) -> SinkSpecV3 {
    SinkSpecV3 {
        output: OutputKindV3::ArrowIpcExchange,
        output_root: root.url(),
        partitioning: partitioning(),
        schema_fingerprint: schema("a"),
        part_target_bytes: 1 << 20,
        limits: limits(),
    }
}

fn plan(
    root: &OutputRootV3,
    exec: &str,
    stage: &str,
    tasks: &[(&str, Option<u32>)],
) -> StagePlanV3 {
    StagePlanV3 {
        contract_version: 3,
        execution_id: exec.into(),
        plan_digest: PLAN.into(),
        stage_id: stage.into(),
        output_root: root.url(),
        output: OutputKindV3::ArrowIpcExchange,
        schema_fingerprint: schema("a"),
        partitioning: partitioning(),
        limits: limits(),
        tasks: tasks
            .iter()
            .map(|(t, p)| PlannedTaskV3 {
                task_id: t.to_string(),
                output_partition: *p,
            })
            .collect(),
    }
}

fn coord<'a, S: CommitStore + ?Sized>(
    s: &'a S,
    root: &OutputRootV3,
    clock: &'a ManualClock,
    instance: &str,
) -> Coordinator<'a, S> {
    Coordinator::new(
        s,
        root.clone(),
        clock,
        &LineInspector,
        CoordinatorOptions {
            instance_id: instance.into(),
            ..CoordinatorOptions::default()
        },
    )
}

async fn write<S: CommitStore + ?Sized>(
    s: &S,
    root: &OutputRootV3,
    id: &TaskIdentityV3,
    parts: &[(u32, &str, &str)],
) -> CompletionReceiptRefV3 {
    let mut w = AttemptWriter::for_sink(
        s,
        id.clone(),
        &sink(root),
        root,
        WriterOptions {
            page_entries: 1,
            retries: 3,
        },
    )
    .unwrap();
    for (p, schema_name, text) in parts {
        w.write_part(*p, None, 1, part_bytes(&schema(schema_name), text))
            .await
            .unwrap();
    }
    w.finish().await.unwrap()
}

async fn setup<S: CommitStore + ?Sized>(
    s: &S,
    root: &OutputRootV3,
    clock: &ManualClock,
    exec: &str,
    tasks: &[(&str, Option<u32>)],
) {
    let c = coord(s, root, clock, "setup");
    c.start_execution(exec, PLAN, DEADLINE).await.unwrap();
    c.register_stage(&plan(root, exec, "s", tasks))
        .await
        .unwrap();
}

fn mem() -> (Arc<ManualClock>, MemoryCommitStore) {
    let clock = Arc::new(ManualClock::new(T0));
    let store = MemoryCommitStore::new(clock.clone());
    (clock, store)
}

fn ident(task: &str, fence: u64, inv: &str) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: "e".into(),
        plan_digest: PLAN.into(),
        stage_id: "s".into(),
        task_id: task.into(),
        fence,
        invocation_id: inv.into(),
    }
}

#[test]
fn paused_accept_loses_to_cancel() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c = coord(&store, &root, &clock, "a");
        let id = c
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        let paused = Pause::new(&store, "put_if_match", "/t/_fence.json", 0);
        let pc = coord(&paused, &root, &clock, "b");
        let (accepted, cancelled) = join(pc.accept(&id, &r), async {
            paused.gate.reached().await;
            let out = c.cancel("e", "user").await;
            paused.gate.release();
            out
        })
        .await;
        assert!(cancelled.is_ok(), "{cancelled:?}");
        let record = c.task_record("e", "s", "t").await.unwrap();
        assert!(
            matches!(accepted, Err(CoordError::TaskClosed(ClosureV3::Cancelled))),
            "{accepted:?}"
        );
        assert!(
            record.winner.is_none() && record.closed.is_some(),
            "{record:?}"
        );
    });
}

#[test]
fn paused_seal_loses_to_cancel() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c = coord(&store, &root, &clock, "a");
        let id = c
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        c.accept(&id, &r).await.unwrap();
        let paused = Pause::new(&store, "put_if_absent", "_seal.json", 0);
        let pc = coord(&paused, &root, &clock, "b");
        let (sealed, cancelled) = join(pc.seal_stage("e", "s"), async {
            paused.gate.reached().await;
            let out = c.cancel("e", "user").await;
            paused.gate.release();
            out
        })
        .await;
        assert!(cancelled.is_ok(), "{cancelled:?}");
        assert!(
            matches!(sealed, Err(CoordError::StageClosed(ClosureV3::Cancelled))),
            "{sealed:?}"
        );
    });
}

#[test]
fn publish_paused_before_its_commit_cannot_cross_the_deadline() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c = coord(&store, &root, &clock, "a");
        let id = c
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        c.accept(&id, &r).await.unwrap();
        let seal = c.seal_stage("e", "s").await.unwrap();
        // The second read of the execution record is the commit's own read.
        let paused = Pause::new(&store, "get", "_execution.json", 1);
        let pc = coord(&paused, &root, &clock, "b");
        let (published, ()) = join(pc.publish("e", "s", &seal), async {
            paused.gate.reached().await;
            clock.set(DEADLINE + 1);
            paused.gate.release();
        })
        .await;
        let state = c.execution("e").await.unwrap().state;
        assert!(
            matches!(published, Err(CoordError::DeadlinePassed { .. })),
            "{published:?}"
        );
        assert_eq!(state, ExecutionStateV3::Running);
    });
}

#[test]
fn accept_paused_in_verification_cannot_cross_the_deadline() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c = coord(&store, &root, &clock, "a");
        let id = c
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        let paused = Pause::new(&store, "get", "_receipt.json", 0);
        let pc = coord(&paused, &root, &clock, "b");
        let (accepted, ()) = join(pc.accept(&id, &r), async {
            paused.gate.reached().await;
            clock.set(DEADLINE + 1);
            paused.gate.release();
        })
        .await;
        assert!(
            matches!(accepted, Err(CoordError::DeadlinePassed { .. })),
            "{accepted:?}"
        );
        assert!(c.task_record("e", "s", "t").await.unwrap().winner.is_none());
    });
}

#[test]
fn same_tick_fence_grants_are_distinct() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        // A's CAS fails before landing (ambiguous); B grants in the same tick; A re-reads.
        let faulty = FaultyStore::new(&store).with_rule(FaultRule::new(
            Op::PutIfMatch,
            "/t/_fence.json",
            Fault::FailBefore,
        ));
        let paused = Pause::new(&faulty, "get", "/t/_fence.json", 1);
        let a = coord(&paused, &root, &clock, "a");
        let b = coord(&store, &root, &clock, "b");
        let (ga, gb) = join(a.begin_attempt("e", "s", "t"), async {
            paused.gate.reached().await;
            let g = b.begin_attempt("e", "s", "t").await;
            paused.gate.release();
            g
        })
        .await;
        let gb = gb.unwrap();
        assert!(
            matches!(ga, Err(CoordError::Unresolved { .. })),
            "A must not claim B's grant: {ga:?} vs {gb:?}"
        );
        let record = b.task_record("e", "s", "t").await.unwrap();
        assert_eq!(record.grant_id.as_deref(), Some(gb.grant_id.as_str()));
    });
}

#[test]
fn an_ambiguous_grant_that_landed_is_claimed_once() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let faulty = FaultyStore::new(&store).with_rule(FaultRule::new(
            Op::PutIfMatch,
            "/t/_fence.json",
            Fault::FailAfter,
        ));
        let g = coord(&faulty, &root, &clock, "a")
            .begin_attempt("e", "s", "t")
            .await
            .unwrap();
        assert_eq!(g.fence, 1);
        let record = coord(&store, &root, &clock, "c")
            .task_record("e", "s", "t")
            .await
            .unwrap();
        assert_eq!((record.fence, record.grant_id), (1, Some(g.grant_id)));
    });
}

#[test]
fn fence_exhaustion_is_an_error_not_a_panic() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let key = root.task_fence("e", "s", "t").unwrap().object_key;
        let mut v: serde_json::Value = serde_json::from_slice(&store.peek(&key).unwrap()).unwrap();
        v["fence"] = serde_json::json!(u64::MAX);
        v["grant_id"] = serde_json::json!("g");
        v["lease_expires_at_ms"] = serde_json::json!(1);
        v["max_lease_expires_at_ms"] = serde_json::json!(1);
        store.overwrite(&key, Bytes::from(v.to_string()));
        let c = coord(&store, &root, &clock, "a");
        let r = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
            c.begin_attempt("e", "s", "t"),
        ))
        .await;
        assert!(
            matches!(r, Ok(Err(CoordError::FenceExhausted))),
            "fence overflow panicked or succeeded"
        );
    });
}

#[test]
fn gc_never_touches_a_nested_roots_execution() {
    let (clock, store) = mem();
    let root = root();
    let nested = OutputRootV3::parse("r2://exchange/axon/e1/s/ghost/").unwrap();
    block_on(async {
        setup(&store, &root, &clock, "e1", &[("t", None)]).await;
        // A second execution whose root lies inside e1's stage prefix, fully published.
        let e2 = "00000000000000000001";
        let c2 = coord(&store, &nested, &clock, "nested");
        c2.start_execution(e2, PLAN, DEADLINE).await.unwrap();
        c2.register_stage(&plan(&nested, e2, "s", &[("t", None)]))
            .await
            .unwrap();
        let mut id = c2
            .begin_attempt(e2, "s", "t")
            .await
            .unwrap()
            .identity("inv");
        id.execution_id = e2.into();
        let r = write(&store, &nested, &id, &[(0, "a", "nested")]).await;
        c2.accept(&id, &r).await.unwrap();
        let seal = c2.seal_stage(e2, "s").await.unwrap();
        c2.publish(e2, "s", &seal).await.unwrap();
        let before: Vec<String> = store
            .keys()
            .into_iter()
            .filter(|k| k.starts_with("axon/e1/s/ghost/"))
            .collect();
        assert!(before.len() > 4, "{before:?}");
        let far = ManualClock::new(T0 + 1_000 * 3_600_000);
        let report = sweep_stage(
            &store,
            &root,
            &far,
            "e1",
            "s",
            GcOptions {
                max_clock_skew_ms: 0,
                dry_run: false,
            },
        )
        .await
        .unwrap();
        let after: Vec<String> = store
            .keys()
            .into_iter()
            .filter(|k| k.starts_with("axon/e1/s/ghost/"))
            .collect();
        assert_eq!(
            before, after,
            "GC deleted another execution's objects: {report:?}"
        );
        assert!(
            report.deleted.is_empty() && report.foreign == before.len(),
            "{report:?}"
        );
    });
}

async fn sealed<S: CommitStore + ?Sized>(
    s: &S,
    root: &OutputRootV3,
    clock: &ManualClock,
    parts: &[(u32, &str, &str)],
) -> ObjectRefV3 {
    setup(s, root, clock, "e", &[("t", None)]).await;
    let c = coord(s, root, clock, "a");
    let id = c
        .begin_attempt("e", "s", "t")
        .await
        .unwrap()
        .identity("inv");
    let r = write(s, root, &id, parts).await;
    c.accept(&id, &r).await.unwrap();
    c.seal_stage("e", "s").await.unwrap()
}

fn input(root: &OutputRootV3, partition: u32, seal: &ObjectRefV3) -> SealedInputRefV3 {
    SealedInputRefV3 {
        port: 0,
        input_root: root.url(),
        stage_id: "s".into(),
        partition,
        schema_fingerprint: schema("a"),
        seal: seal.clone(),
    }
}

#[test]
fn a_part_handle_from_another_partition_is_refused() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        let seal = sealed(&store, &root, &clock, &[(0, "a", "p0"), (1, "a", "p1")]).await;
        let p0 = SealedInput::open(&store, &input(&root, 0, &seal), "e", PLAN, &root)
            .await
            .unwrap();
        let p1 = SealedInput::open(&store, &input(&root, 1, &seal), "e", PLAN, &root)
            .await
            .unwrap();
        let part = p0.parts().next().await.unwrap().unwrap();
        let foreign = p1.read_part(&part, &LineInspector).await;
        assert!(
            matches!(foreign, Err(VerifyError::ForeignPart { .. })),
            "{foreign:?}"
        );
        assert!(p0.read_part(&part, &LineInspector).await.is_ok());
    });
}

#[test]
fn a_cursor_error_is_sticky() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        let seal = sealed(&store, &root, &clock, &[(0, "a", "p0"), (0, "a", "p1")]).await;
        let receipt = root.receipt(&ident("t", 1, "inv")).unwrap().object_key;
        let saved = store.peek(&receipt).unwrap();
        store.delete(&receipt).await.unwrap();
        let reader = SealedInput::open(&store, &input(&root, 0, &seal), "e", PLAN, &root)
            .await
            .unwrap();
        let mut cursor = reader.parts();
        let first = cursor.next().await;
        store.put_if_absent(&receipt, saved).await.unwrap();
        let again = cursor.next().await;
        assert!(
            matches!(
                first,
                Err(VerifyError::Missing {
                    what: "receipt",
                    ..
                })
            ),
            "{first:?}"
        );
        assert_eq!(
            first, again,
            "after a missing receipt the cursor reported {again:?}"
        );
    });
}

#[test]
fn a_dropped_next_does_not_skip_a_receipt() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        let seal = sealed(&store, &root, &clock, &[(0, "a", "p0")]).await;
        let paused = Pause::new(&store, "get", "_receipt.json", 0);
        let reader = SealedInput::open(&paused, &input(&root, 0, &seal), "e", PLAN, &root)
            .await
            .unwrap();
        let mut cursor = reader.parts();
        {
            let mut next = Box::pin(cursor.next());
            let waker = futures::task::noop_waker();
            let mut cx = Context::from_waker(&waker);
            for _ in 0..100 {
                if paused.gate.reached.load(Ordering::SeqCst) {
                    break;
                }
                assert!(next.as_mut().poll(&mut cx).is_pending());
            }
            assert!(paused.gate.reached.load(Ordering::SeqCst));
        } // dropped mid-read
        paused.gate.release();
        let part = cursor.next().await.unwrap();
        assert!(part.is_some(), "the dropped call skipped the only receipt");
        assert!(cursor.next().await.unwrap().is_none());
    });
}

#[test]
fn accept_verifies_every_part_before_freezing() {
    for case in [
        "wrong-schema",
        "corrupt-part",
        "missing-page",
        "missing-part",
    ] {
        let (clock, store) = mem();
        let root = root();
        let (result, record) = block_on(async {
            setup(&store, &root, &clock, "e", &[("t", None)]).await;
            let c = coord(&store, &root, &clock, "a");
            let id = c
                .begin_attempt("e", "s", "t")
                .await
                .unwrap()
                .identity("inv");
            let schema_name = if case == "wrong-schema" { "b" } else { "a" };
            let r = write(
                &store,
                &root,
                &id,
                &[(0, schema_name, "x0"), (0, "a", "x1")],
            )
            .await;
            let part1 = root
                .part(&id, 0, 1, PartCodecV3::ArrowIpcStream)
                .unwrap()
                .object_key;
            match case {
                "corrupt-part" => store.overwrite(&part1, part_bytes(&schema("a"), "X1")),
                "missing-page" => store
                    .delete(&root.manifest_page(&id, 0).unwrap().object_key)
                    .await
                    .unwrap(),
                "missing-part" => store.delete(&part1).await.unwrap(),
                _ => {}
            }
            let result = c.accept(&id, &r).await;
            (result, c.task_record("e", "s", "t").await.unwrap())
        });
        assert!(
            matches!(result, Err(CoordError::Rejected(_))),
            "{case}: {result:?}"
        );
        assert!(record.winner.is_none(), "{case}: a winner was frozen");
    }
}

#[test]
fn accept_binds_the_plans_assignment_and_caps() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(
            &store,
            &root,
            &clock,
            "e",
            &[("p3", Some(3)), ("big", None)],
        )
        .await;
        let c = coord(&store, &root, &clock, "a");
        // An unassigned writer writes partition 2 for a task assigned partition 3.
        let id = c
            .begin_attempt("e", "s", "p3")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(2, "a", "x")]).await;
        let wrong = c.accept(&id, &r).await;
        assert!(matches!(wrong, Err(CoordError::Rejected(_))), "{wrong:?}");
        // The assigned writer is accepted.
        let id = c
            .begin_attempt("e", "s", "p3")
            .await
            .unwrap()
            .identity("inv");
        let mut w = AttemptWriter::for_sink(
            &store,
            id.clone(),
            &sink(&root),
            &root,
            WriterOptions::default(),
        )
        .unwrap()
        .assigned(3)
        .unwrap();
        w.write_part(3, None, 1, part_bytes(&schema("a"), "x"))
            .await
            .unwrap();
        let r = w.finish().await.unwrap();
        c.accept(&id, &r).await.unwrap();
        // A writer with larger caps than the plan's is refused at acceptance.
        let id = c
            .begin_attempt("e", "s", "big")
            .await
            .unwrap()
            .identity("inv");
        let mut big = sink(&root);
        big.limits.max_parts = 1_000;
        let mut w =
            AttemptWriter::for_sink(&store, id.clone(), &big, &root, WriterOptions::default())
                .unwrap();
        for i in 0..65 {
            w.write_part(0, None, 1, part_bytes(&schema("a"), &i.to_string()))
                .await
                .unwrap();
        }
        let r = w.finish().await.unwrap();
        let over = c.accept(&id, &r).await;
        assert!(matches!(over, Err(CoordError::Rejected(_))), "{over:?}");
    });
}

#[test]
fn run_partition_writers_stay_in_their_assigned_partition() {
    let (_clock, store) = mem();
    let root = root();
    let task = TaskEnvelopeV3 {
        contract_version: 3,
        identity: TaskIdentityV3 {
            execution_id: "e".into(),
            plan_digest: PLAN.into(),
            stage_id: "reduce".into(),
            task_id: "p3".into(),
            fence: 1,
            invocation_id: "inv".into(),
        },
        deadline_at_ms: T0 + 1,
        task: TaskKindV3::RunPartition {
            operator: OperatorSpecV3::Noop,
            inputs: vec![SealedInputRefV3 {
                port: 0,
                input_root: root.url(),
                stage_id: "s".into(),
                partition: 3,
                schema_fingerprint: schema("a"),
                seal: ObjectRefV3 {
                    key: root.stage_seal("e", "s").unwrap().object_key,
                    bytes: 1,
                    checksum: checksum::checksum(b"x"),
                },
            }],
            output_partition: Some(3),
            sink: sink(&root),
        },
    };
    block_on(async {
        let mut w = AttemptWriter::new(&store, &task, &root, WriterOptions::default()).unwrap();
        let wrong = w
            .write_part(2, None, 1, part_bytes(&schema("a"), "x"))
            .await;
        assert!(
            matches!(
                wrong,
                Err(WriteError::OutsideAssignment {
                    partition: 2,
                    assigned: 3
                })
            ),
            "{wrong:?}"
        );
        let mut w = AttemptWriter::new(&store, &task, &root, WriterOptions::default()).unwrap();
        w.write_part(3, None, 1, part_bytes(&schema("a"), "x"))
            .await
            .unwrap();
        let r = w.finish().await.unwrap();
        let receipt = store.peek(&r.receipt.key).unwrap();
        let receipt =
            CompletionReceiptV3::from_json(std::str::from_utf8(&receipt).unwrap()).unwrap();
        assert_eq!(receipt.output_partition, Some(3));
    });
}

#[test]
fn a_recovered_seal_must_match_the_frozen_winners() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        setup(&store, &root, &clock, "e", &[("t", None)]).await;
        let c = coord(&store, &root, &clock, "a");
        let id = c
            .begin_attempt("e", "s", "t")
            .await
            .unwrap()
            .identity("inv");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        c.accept(&id, &r).await.unwrap();
        // A structurally valid seal naming another invocation, planted before sealing.
        let mut bogus_winner = c.task_record("e", "s", "t").await.unwrap().winner.unwrap();
        bogus_winner.invocation_id = "forged".into();
        let p = plan(&root, "e", "s", &[("t", None)]);
        let t = bogus_winner.receipt.totals;
        let bogus = StageSealV3 {
            contract_version: 3,
            execution_id: "e".into(),
            plan_digest: PLAN.into(),
            stage_id: "s".into(),
            output_root: p.output_root,
            output: p.output,
            schema_fingerprint: p.schema_fingerprint,
            partitioning: p.partitioning,
            winners: vec![bogus_winner],
            totals: SealTotalsV3 {
                tasks: 1,
                parts: t.parts,
                rows: t.rows,
                bytes: t.bytes,
            },
        };
        let key = root.stage_seal("e", "s").unwrap().object_key;
        let bytes = Bytes::from(serde_json::to_vec(&bogus).unwrap());
        store.put_if_absent(&key, bytes.clone()).await.unwrap();
        let sealed = c.seal_stage("e", "s").await;
        assert!(
            matches!(sealed, Err(CoordError::SealMismatch { .. })),
            "endorsed a seal that is not the frozen winners: {sealed:?}"
        );
        let published = c
            .publish("e", "s", &checksum::object_ref(key, &bytes))
            .await;
        assert!(
            matches!(published, Err(CoordError::SealMismatch { .. })),
            "{published:?}"
        );
    });
}

#[test]
fn reads_are_bounded_before_buffering() {
    let (clock, store) = mem();
    let root = root();
    block_on(async {
        let seal = sealed(&store, &root, &clock, &[(0, "a", "small")]).await;
        let key = root
            .part(&ident("t", 1, "inv"), 0, 0, PartCodecV3::ArrowIpcStream)
            .unwrap()
            .object_key;
        store.overwrite(&key, Bytes::from(vec![b'x'; 8 << 20]));
        let counting = Pause::new(&store, "none", "", usize::MAX);
        let reader = SealedInput::open(&counting, &input(&root, 0, &seal), "e", PLAN, &root)
            .await
            .unwrap();
        let mut cursor = reader.parts();
        let part = cursor.next().await.unwrap().unwrap();
        let read = reader.read_part(&part, &LineInspector).await;
        assert!(
            matches!(read, Err(VerifyError::SizeMismatch { what: "part", .. })),
            "{read:?}"
        );
        let largest = counting
            .returned
            .lock()
            .unwrap()
            .iter()
            .copied()
            .max()
            .unwrap();
        assert!(
            largest < 1 << 20,
            "the store returned {largest} bytes for a part declared {} bytes",
            part.entry().bytes
        );
        // A part declaring more than the read budget is refused before any read.
        let tight = SealedInput::open_with(
            &store,
            &input(&root, 0, &seal),
            "e",
            PLAN,
            &root,
            ConsumerOptions {
                max_part_bytes: 4,
                retries: 0,
            },
        )
        .await
        .unwrap();
        let part = tight.parts().next().await.unwrap().unwrap();
        assert!(matches!(
            tight.read_part(&part, &LineInspector).await,
            Err(VerifyError::TooLarge { what: "part", .. })
        ));
        // A seal reference declaring more than the seal ceiling is refused before any read.
        let mut huge = input(&root, 0, &seal);
        huge.seal.bytes = MAX_STAGE_OUTCOME_BYTES_V3 + 1;
        assert!(matches!(
            SealedInput::open(&store, &huge, "e", PLAN, &root).await,
            Err(VerifyError::TooLarge {
                what: "stage seal",
                ..
            })
        ));
    });
}

#[test]
fn colon_identifiers_run_end_to_end() {
    let (clock, store) = mem();
    let root = OutputRootV3::parse("r2://exchange/").unwrap();
    block_on(async {
        let c = coord(&store, &root, &clock, "a");
        c.start_execution("job:1", PLAN, DEADLINE).await.unwrap();
        let mut p = plan(&root, "job:1", "s3:x", &[("file:t", None)]);
        p.execution_id = "job:1".into();
        c.register_stage(&p).await.unwrap();
        let id = c
            .begin_attempt("job:1", "s3:x", "file:t")
            .await
            .unwrap()
            .identity("inv:1");
        let r = write(&store, &root, &id, &[(0, "a", "x")]).await;
        c.accept(&id, &r).await.unwrap();
        let seal = c.seal_stage("job:1", "s3:x").await.unwrap();
        c.publish("job:1", "s3:x", &seal).await.unwrap();
    });
}
