//! Shared helpers for the barrier tests: a store that pauses one operation at a precise store
//! call until released, a store whose first CAS lands late, and small builders.
#![allow(dead_code)]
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

pub const T0: u64 = 1_700_000_000_000;
pub const DEADLINE: u64 = T0 + 3_600_000;

#[derive(Default)]
pub struct Gate {
    pub reached: AtomicBool,
    released: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl Gate {
    pub fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        if let Some(w) = self.waker.lock().unwrap().take() {
            w.wake();
        }
    }

    pub async fn reached(&self) {
        while !self.reached.load(Ordering::SeqCst) {
            yield_now().await;
        }
    }

    pub fn is_reached(&self) -> bool {
        self.reached.load(Ordering::SeqCst)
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
pub struct Pause<S> {
    inner: S,
    op: &'static str,
    key: String,
    skip: usize,
    seen: AtomicUsize,
    pub gate: Arc<Gate>,
    pub returned: Mutex<Vec<usize>>,
}

impl<S> Pause<S> {
    pub fn new(inner: S, op: &'static str, key: &str, skip: usize) -> Self {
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

/// The first `put_if_match` on a key containing `key` is held back and reported ambiguous; it
/// lands just before the next `put_if_match` on that key (which then sees the new version).
pub struct LateFirstCas<S> {
    inner: S,
    key: String,
    held: Mutex<Option<(String, Bytes, ETag)>>,
    used: AtomicBool,
    pub landed: AtomicBool,
}

impl<S> LateFirstCas<S> {
    pub fn new(inner: S, key: &str) -> Self {
        Self {
            inner,
            key: key.into(),
            held: Mutex::default(),
            used: AtomicBool::new(false),
            landed: AtomicBool::new(false),
        }
    }
}

impl<S: CommitStore> CommitStore for LateFirstCas<S> {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        self.inner.put_if_absent(key, bytes)
    }
    fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
        self.inner.get(key, max)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            if key.contains(&self.key) && !self.used.swap(true, Ordering::SeqCst) {
                *self.held.lock().unwrap() = Some((key.into(), bytes, etag.clone()));
                return Err(StoreError::Ambiguous {
                    op: "put_if_match",
                    key: key.into(),
                    message: "held back; lands later".into(),
                });
            }
            let held = self.held.lock().unwrap().take();
            if let Some((k, b, e)) = held {
                let landed = self.inner.put_if_match(&k, b, &e).await?;
                self.landed
                    .store(matches!(landed, PutIfMatch::Updated(_)), Ordering::SeqCst);
            }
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
        "late-first-cas".into()
    }
}

pub fn root() -> OutputRootV3 {
    OutputRootV3::parse("r2://exchange/axon/").unwrap()
}

pub fn partitioning() -> PartitioningSpecV3 {
    PartitioningSpecV3 {
        version: 1,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["k".into()],
            num_partitions: 4,
        },
    }
}

pub fn limits() -> SinkLimitsV3 {
    SinkLimitsV3 {
        max_parts: 64,
        max_open_partitions: 4,
        max_bytes: 1 << 26,
    }
}

pub fn sink(root: &OutputRootV3) -> SinkSpecV3 {
    SinkSpecV3 {
        output: OutputKindV3::ArrowIpcExchange,
        output_root: root.url(),
        partitioning: partitioning(),
        schema_fingerprint: schema("a"),
        part_target_bytes: 1 << 20,
        limits: limits(),
    }
}

pub fn plan(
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

pub fn options(instance: &str) -> CoordinatorOptions {
    CoordinatorOptions::new(instance)
}

pub fn coord<'a, S: CommitStore + ?Sized>(
    s: &'a S,
    root: &OutputRootV3,
    clock: &'a ManualClock,
    instance: &str,
) -> Coordinator<'a, S> {
    Coordinator::new(s, root.clone(), clock, &LineInspector, options(instance))
}

pub async fn write<S: CommitStore + ?Sized>(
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

pub async fn setup<S: CommitStore + ?Sized>(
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

pub fn mem() -> (Arc<ManualClock>, MemoryCommitStore) {
    let clock = Arc::new(ManualClock::new(T0));
    let store = MemoryCommitStore::new(clock.clone());
    (clock, store)
}

pub fn ident(task: &str, fence: u64, inv: &str) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: "e".into(),
        plan_digest: PLAN.into(),
        stage_id: "s".into(),
        task_id: task.into(),
        fence,
        invocation_id: inv.into(),
    }
}

pub fn input(root: &OutputRootV3, partition: u32, seal: &ObjectRefV3) -> SealedInputRefV3 {
    SealedInputRefV3 {
        port: 0,
        input_root: root.url(),
        stage_id: "s".into(),
        partition,
        schema_fingerprint: schema("a"),
        seal: seal.clone(),
    }
}
