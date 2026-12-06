//! Exactly-once under random interleavings and random faults (in-memory store).
//!
//! Each seed builds a stage of 1–3 tasks. Every task runs 1–3 attempts with 1–3 concurrent
//! invocations each (writing 0–4 parts, sometimes delivering the result twice). While those are
//! in flight, a superseder grants newer fences, a garbage collector sweeps with every lease
//! already expired, a publisher seals and publishes, and a terminator may cancel or expire the
//! deadline. Every store operation is a yield point and a seeded scheduler picks which actor runs
//! next, so each seed is one reproducible interleaving; the store also injects random lost
//! acknowledgements and failed requests. A recorder under the fault layer logs every write that
//! landed, in commit order. After the run the invariants are checked against that history and the
//! store alone, then again after a final garbage collection.
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Context;

use axon_object_commit::conformance::{part_bytes, payload, schema, LineInspector, PLAN};
use axon_object_commit::faults::yield_now;
use axon_object_commit::{
    sweep_stage, AttemptWriter, CommitStore, CoordError, Coordinator, CoordinatorOptions, ETag,
    Fault, FaultyStore, GcOptions, ListedObject, ManualClock, MemoryCommitStore, Op, PutIfAbsent,
    PutIfMatch, SealedInput, StoreFuture, StoredObject, WriterOptions,
};
use axon_scan_task::v3::{
    ExecutionRecordV3, ExecutionStateV3, ObjectRefV3, OutputKindV3, OutputRootV3,
    PartitionSchemeV3, PartitioningSpecV3, PlannedTaskV3, SealedInputRefV3, SinkLimitsV3,
    SinkSpecV3, StagePlanV3, StageSealV3, StageWinnerV3, TaskFenceRecordV3, TaskIdentityV3,
    CONTRACT_VERSION_V3, PARTITIONING_VERSION_V3,
};
use axon_scan_task::KeyHashV2;
use bytes::Bytes;
use futures::executor::block_on;
use futures::future::join_all;

const SEEDS: u64 = 400;
const PARTITIONS: u32 = 3;
const T0: u64 = 1_700_000_000_000;
const EXEC: &str = "prop";
const STAGE: &str = "scan";

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
    fn fork(&mut self) -> Rng {
        Rng::new(self.next())
    }
}

/// Logs every write that landed, in commit order.
struct Recorder {
    inner: Arc<MemoryCommitStore>,
    writes: Mutex<Vec<(String, Bytes)>>,
}

impl CommitStore for Recorder {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            let result = self.inner.put_if_absent(key, bytes.clone()).await;
            if let Ok(PutIfAbsent::Created) = result {
                self.writes.lock().unwrap().push((key.into(), bytes));
            }
            result
        })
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
            let result = self.inner.put_if_match(key, bytes.clone(), etag).await;
            if let Ok(PutIfMatch::Updated(_)) = result {
                self.writes.lock().unwrap().push((key.into(), bytes));
            }
            result
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "recorder".into()
    }
}

type Actor<'a> = Pin<Box<dyn Future<Output = ()> + 'a>>;

/// Polls a randomly chosen unfinished actor until all finish. Every pending actor has woken
/// itself (store operations are yield points), so any actor may be polled.
fn run_interleaved(seed: u64, mut actors: Vec<Actor<'_>>) {
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut rng = Rng::new(seed ^ 0x5EED);
    let mut steps = 0u64;
    while !actors.is_empty() {
        let i = rng.below(actors.len() as u64) as usize;
        if actors[i].as_mut().poll(&mut cx).is_ready() {
            drop(actors.swap_remove(i));
        }
        steps += 1;
        assert!(steps < 20_000_000, "seed {seed}: no progress");
    }
}

/// One part as written: (partition, task, sequence, payload).
type Written = (u32, String, u64, String);

#[derive(Default)]
struct Observed {
    /// Parts each invocation finished writing, keyed `task/fence/invocation`.
    finished: BTreeMap<String, Vec<Written>>,
    /// Every winner an `accept` call returned.
    accepted: Vec<StageWinnerV3>,
    /// Successful terminal calls: "publish", "cancel" or "expire".
    terminal_ok: BTreeSet<&'static str>,
    /// Every key garbage collection deleted while the run was in flight.
    gc_deleted: Vec<String>,
    superseded: u64,
}

struct World<'a> {
    store: &'a FaultyStore<Arc<Recorder>>,
    root: OutputRootV3,
    clock: &'a ManualClock,
    gc_clock: &'a ManualClock,
    sink: SinkSpecV3,
    observed: RefCell<Observed>,
}

fn options(instance: &str) -> CoordinatorOptions {
    CoordinatorOptions {
        lease_ms: 60_000,
        cas_rounds: 64,
        retries: 3,
        instance_id: instance.into(),
        clock_skew_ms: 1_000,
        max_part_bytes: 1 << 20,
    }
}

impl World<'_> {
    fn coordinator(&self, instance: &str) -> Coordinator<'_, FaultyStore<Arc<Recorder>>> {
        Coordinator::new(
            self.store,
            self.root.clone(),
            self.clock,
            &LineInspector,
            options(instance),
        )
    }
}

fn key(id: &TaskIdentityV3) -> String {
    format!("{}/{}/{}", id.task_id, id.fence, id.invocation_id)
}

async fn invocation(
    world: &World<'_>,
    id: TaskIdentityV3,
    parts: Vec<(u32, String)>,
    deliveries: u32,
) {
    let fingerprint = schema("a");
    let Ok(mut writer) = AttemptWriter::for_sink(
        world.store,
        id.clone(),
        &world.sink,
        &world.root,
        WriterOptions {
            page_entries: 2,
            retries: 3,
        },
    ) else {
        panic!("writer refused a valid sink")
    };
    let mut written = Vec::new();
    for (partition, text) in &parts {
        match writer
            .write_part(*partition, None, 1, part_bytes(&fingerprint, text))
            .await
        {
            Ok(entry) => {
                written.push((*partition, id.task_id.clone(), entry.sequence, text.clone()))
            }
            Err(_) => return,
        }
    }
    let Ok(receipt) = writer.finish().await else {
        return;
    };
    world
        .observed
        .borrow_mut()
        .finished
        .insert(key(&id), written);
    let c = world.coordinator(&format!("acceptor-{}", key(&id)));
    for _ in 0..deliveries {
        if let Ok(acceptance) = c.accept(&id, &receipt).await {
            world.observed.borrow_mut().accepted.push(acceptance.winner);
        }
    }
}

async fn task_actor(world: &World<'_>, task: String, mut rng: Rng) {
    let c = world.coordinator(&format!("dispatcher-{task}"));
    for _ in 0..=rng.below(3) {
        let Ok(grant) = c.begin_attempt(EXEC, STAGE, &task).await else {
            return;
        };
        let invocations = (0..=rng.below(3))
            .map(|i| {
                let parts = (0..rng.below(5))
                    .map(|seq| {
                        let partition = rng.below(u64::from(PARTITIONS)) as u32;
                        (partition, format!("{task}/f{}/i{i}/{seq}", grant.fence))
                    })
                    .collect();
                let deliveries = 1 + u32::from(rng.chance(30));
                invocation(world, grant.identity(format!("inv-{i}")), parts, deliveries)
            })
            .collect::<Vec<_>>();
        join_all(invocations).await;
        if rng.chance(50) {
            return;
        }
    }
}

/// Grants newer fences while invocations of older ones are writing or being accepted.
async fn superseder(world: &World<'_>, tasks: Vec<String>, mut rng: Rng) {
    let c = world.coordinator("superseder");
    for _ in 0..rng.below(4) {
        for _ in 0..rng.below(40) {
            yield_now().await;
        }
        let task = &tasks[rng.below(tasks.len() as u64) as usize];
        if c.begin_attempt(EXEC, STAGE, task).await.is_ok() {
            world.observed.borrow_mut().superseded += 1;
        }
    }
}

/// Sweeps with every lease already expired, while callbacks are in flight.
async fn collector(world: &World<'_>, mut rng: Rng) {
    for _ in 0..rng.below(4) {
        for _ in 0..rng.below(60) {
            yield_now().await;
        }
        let options = GcOptions {
            max_clock_skew_ms: 1_000,
            dry_run: false,
        };
        if let Ok(report) = sweep_stage(
            world.store,
            &world.root,
            world.gc_clock,
            EXEC,
            STAGE,
            options,
        )
        .await
        {
            world
                .observed
                .borrow_mut()
                .gc_deleted
                .extend(report.deleted);
        }
    }
}

async fn publisher(world: &World<'_>) {
    let c = world.coordinator("publisher");
    for _ in 0..400 {
        yield_now().await;
        match c.seal_stage(EXEC, STAGE).await {
            Ok(seal) => {
                if c.publish(EXEC, STAGE, &seal).await.is_ok() {
                    world.observed.borrow_mut().terminal_ok.insert("publish");
                }
                return;
            }
            Err(CoordError::StageIncomplete { .. } | CoordError::Store(_)) => continue,
            Err(_) => return,
        }
    }
}

async fn terminator(world: &World<'_>, mut rng: Rng, deadline: u64) {
    for _ in 0..rng.below(60) {
        yield_now().await;
    }
    let c = world.coordinator("terminator");
    let won = match rng.below(3) {
        0 => c.cancel(EXEC, "chaos").await.is_ok().then_some("cancel"),
        1 => {
            world.clock.set(deadline);
            c.expire_deadline(EXEC).await.is_ok().then_some("expire")
        }
        _ => None,
    };
    if let Some(kind) = won {
        world.observed.borrow_mut().terminal_ok.insert(kind);
    }
}

#[derive(Default, Debug)]
struct Stats {
    published: u64,
    cancelled: u64,
    expired: u64,
    running: u64,
    sealed: u64,
    contested_tasks: u64,
    superseded: u64,
    faults: u64,
    gc_deleted_in_flight: u64,
    gc_deleted_after: u64,
    commits_after_fencing_checked: u64,
}

fn run_seed(seed: u64, stats: &mut Stats) {
    let mut rng = Rng::new(seed);
    let clock = Arc::new(ManualClock::new(T0));
    let gc_clock = ManualClock::new(T0 + 24 * 3_600_000);
    let memory = Arc::new(MemoryCommitStore::new(clock.clone()));
    let recorder = Arc::new(Recorder {
        inner: memory.clone(),
        writes: Mutex::default(),
    });
    let fault_rng = Mutex::new(rng.fork());
    let store = FaultyStore::new(recorder.clone())
        .with_yields(1)
        .with_injector(Box::new(move |op, _key| {
            let mut r = fault_rng.lock().unwrap();
            let percent = match op {
                Op::PutIfAbsent | Op::PutIfMatch => 6,
                Op::Get => 2,
                Op::Delete | Op::List => 0,
            };
            if r.chance(percent) {
                Some(if r.chance(50) {
                    Fault::FailAfter
                } else {
                    Fault::FailBefore
                })
            } else {
                None
            }
        }));
    let root = OutputRootV3::parse("r2://exchange/prop/").unwrap();
    let partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["k".into()],
            num_partitions: PARTITIONS,
        },
    };
    let limits = SinkLimitsV3 {
        max_parts: 16,
        max_open_partitions: 4,
        max_bytes: 1 << 20,
    };
    let tasks: Vec<String> = (0..=rng.below(3)).map(|i| format!("t{i}")).collect();
    let deadline = T0 + 3_600_000;
    // Setup runs on the store directly, without faults.
    let setup = Coordinator::new(
        &*recorder,
        root.clone(),
        &*clock,
        &LineInspector,
        options("setup"),
    );
    block_on(async {
        setup.start_execution(EXEC, PLAN, deadline).await.unwrap();
        setup
            .register_stage(&StagePlanV3 {
                contract_version: CONTRACT_VERSION_V3,
                execution_id: EXEC.into(),
                plan_digest: PLAN.into(),
                stage_id: STAGE.into(),
                output_root: root.url(),
                output: OutputKindV3::ArrowIpcExchange,
                schema_fingerprint: schema("a"),
                partitioning: partitioning.clone(),
                limits: limits.clone(),
                tasks: tasks
                    .iter()
                    .map(|t| PlannedTaskV3 {
                        task_id: t.clone(),
                        output_partition: None,
                    })
                    .collect(),
            })
            .await
            .unwrap();
    });
    let world = World {
        store: &store,
        root: root.clone(),
        clock: &clock,
        gc_clock: &gc_clock,
        sink: SinkSpecV3 {
            output: OutputKindV3::ArrowIpcExchange,
            output_root: root.url(),
            partitioning,
            schema_fingerprint: schema("a"),
            part_target_bytes: 1 << 20,
            limits,
        },
        observed: RefCell::new(Observed::default()),
    };
    let mut actors: Vec<Actor<'_>> = tasks
        .iter()
        .map(|t| Box::pin(task_actor(&world, t.clone(), rng.fork())) as Actor<'_>)
        .collect();
    actors.push(Box::pin(superseder(&world, tasks.clone(), rng.fork())));
    actors.push(Box::pin(collector(&world, rng.fork())));
    actors.push(Box::pin(publisher(&world)));
    actors.push(Box::pin(terminator(&world, rng.fork(), deadline)));
    run_interleaved(seed, actors);
    stats.faults += store.faults_fired() as u64;
    let observed = world.observed.into_inner();
    stats.superseded += observed.superseded;
    stats.gc_deleted_in_flight += observed.gc_deleted.len() as u64;
    let writes = std::mem::take(&mut *recorder.writes.lock().unwrap());
    let checker = Checker {
        seed,
        memory: &memory,
        root: &root,
        clock: &clock,
        gc_clock: &gc_clock,
        tasks: &tasks,
        observed: &observed,
        writes: &writes,
    };
    checker.check(stats);
}

struct Checker<'a> {
    seed: u64,
    memory: &'a Arc<MemoryCommitStore>,
    root: &'a OutputRootV3,
    clock: &'a ManualClock,
    gc_clock: &'a ManualClock,
    tasks: &'a [String],
    observed: &'a Observed,
    writes: &'a [(String, Bytes)],
}

impl Checker<'_> {
    fn check(&self, stats: &mut Stats) {
        let seed = self.seed;
        let c = Coordinator::new(
            &**self.memory,
            self.root.clone(),
            self.clock,
            &LineInspector,
            options("checker"),
        );
        block_on(async {
            // 1. Every accept that succeeded for a task returned the task's one frozen winner,
            //    which finished writing at the record's fence.
            let mut winners = BTreeMap::new();
            for task in self.tasks {
                let record = c.task_record(EXEC, STAGE, task).await.unwrap();
                let returned: Vec<_> = self
                    .observed
                    .accepted
                    .iter()
                    .filter(|w| &w.task_id == task)
                    .collect();
                if let Some(first) = returned.first() {
                    assert!(
                        returned.iter().all(|w| w == first),
                        "seed {seed}: two winners for {task}"
                    );
                    assert_eq!(record.winner.as_ref(), Some(*first), "seed {seed}: {task}");
                }
                let prefix = format!("{task}/");
                if self
                    .observed
                    .finished
                    .keys()
                    .filter(|k| k.starts_with(&prefix))
                    .count()
                    > 1
                {
                    stats.contested_tasks += 1;
                }
                if let Some(w) = record.winner {
                    assert_eq!(w.fence, record.fence, "seed {seed}");
                    assert!(record.closed.is_none(), "seed {seed}: won and closed");
                    let finished = format!("{task}/{}/{}", w.fence, w.invocation_id);
                    assert!(
                        self.observed.finished.contains_key(&finished),
                        "seed {seed}: {finished}"
                    );
                    winners.insert(task.clone(), w);
                }
            }
            // 2. At most one kind of terminal call succeeded, and it is the final state.
            let execution = c.execution(EXEC).await.unwrap();
            assert!(
                self.observed.terminal_ok.len() <= 1,
                "seed {seed}: {:?}",
                self.observed.terminal_ok
            );
            let kind = match &execution.state {
                ExecutionStateV3::Running => {
                    stats.running += 1;
                    None
                }
                ExecutionStateV3::Published { .. } => {
                    stats.published += 1;
                    Some("publish")
                }
                ExecutionStateV3::Cancelled { .. } => {
                    stats.cancelled += 1;
                    Some("cancel")
                }
                ExecutionStateV3::DeadlineExceeded { .. } => {
                    stats.expired += 1;
                    Some("expire")
                }
            };
            if let (Some(ok), Some(kind)) = (self.observed.terminal_ok.iter().next(), kind) {
                assert_eq!(*ok, kind, "seed {seed}");
            }
            // 3. Commit history: once closing committed `fenced`, no winner, seal or publication
            //    committed afterwards.
            self.check_history(&mut *stats);
            // 3b. Fencing completeness: once closed, every task is won or closed and the stage
            //     outcome is decided.
            if execution.state.is_closed() {
                for task in self.tasks {
                    let record = c.task_record(EXEC, STAGE, task).await.unwrap();
                    assert!(
                        record.winner.is_some() || record.closed.is_some(),
                        "seed {seed}: {task} left open after closing: {record:?}"
                    );
                }
                let outcome = self.root.stage_seal(EXEC, STAGE).unwrap().object_key;
                assert!(
                    self.memory.peek(&outcome).is_some(),
                    "seed {seed}: the stage is undecided after closing"
                );
            }
            // 4. Garbage collection in flight never deleted a winner's object.
            for w in winners.values() {
                let prefix = self.root.attempt_prefix(&identity(w)).unwrap();
                assert!(
                    !self
                        .observed
                        .gc_deleted
                        .iter()
                        .any(|k| k.starts_with(&prefix)),
                    "seed {seed}: GC deleted a winner's object under {prefix}"
                );
            }
            // 5. A seal names exactly every planned task's frozen winner and reads back as
            //    exactly the winners' (partition, task, sequence, payload); publication implies
            //    a seal.
            let seal_key = self.root.stage_seal(EXEC, STAGE).unwrap().object_key;
            let seal_bytes = self.memory.peek(&seal_key);
            if matches!(execution.state, ExecutionStateV3::Published { .. }) {
                assert!(
                    seal_bytes.is_some(),
                    "seed {seed}: published without a seal"
                );
            }
            let Some(seal_bytes) = seal_bytes else {
                return;
            };
            if StageSealV3::from_json(std::str::from_utf8(&seal_bytes).unwrap()).is_err() {
                assert!(
                    execution.state.closure().is_some(),
                    "seed {seed}: a closure tombstone while not closed"
                );
                return;
            }
            stats.sealed += 1;
            assert_eq!(
                winners.len(),
                self.tasks.len(),
                "seed {seed}: sealed with a task unaccepted"
            );
            let seal = axon_object_commit::checksum::object_ref(seal_key, &seal_bytes);
            let mut expected: Vec<Written> = winners
                .values()
                .flat_map(|w| {
                    self.observed.finished
                        [&format!("{}/{}/{}", w.task_id, w.fence, w.invocation_id)]
                        .clone()
                })
                .collect();
            expected.sort();
            assert_eq!(self.read(&seal, &winners).await, expected, "seed {seed}");
            // 6. A final collection deletes only losers and superseded attempts.
            let report = sweep_stage(
                &**self.memory,
                self.root,
                self.gc_clock,
                EXEC,
                STAGE,
                GcOptions {
                    max_clock_skew_ms: 1_000,
                    dry_run: false,
                },
            )
            .await
            .unwrap();
            stats.gc_deleted_after += report.deleted.len() as u64;
            assert_eq!(
                report.pending, 0,
                "seed {seed}: a sealed stage has pending attempts"
            );
            assert_eq!(
                self.read(&seal, &winners).await,
                expected,
                "seed {seed}: GC broke a winner"
            );
        });
    }

    fn check_history(&self, stats: &mut Stats) {
        let seed = self.seed;
        let execution_key = self.root.execution_record(EXEC).unwrap().object_key;
        let seal_key = self.root.stage_seal(EXEC, STAGE).unwrap().object_key;
        let state = |bytes: &Bytes| {
            ExecutionRecordV3::from_json(std::str::from_utf8(bytes).unwrap())
                .unwrap()
                .state
        };
        // Monotone task records: fences never decrease, a grant id is never reused for another
        // fence, and a winner or a closure, once written, never changes or disappears.
        let mut last: BTreeMap<&str, TaskFenceRecordV3> = BTreeMap::new();
        // Every grant id ever seen per task, with the one fence it granted (catches A, B, A).
        let mut grants: BTreeMap<&str, BTreeMap<String, u64>> = BTreeMap::new();
        for (k, b) in self.writes {
            if !k.ends_with("/_fence.json") {
                continue;
            }
            let record = TaskFenceRecordV3::from_json(std::str::from_utf8(b).unwrap()).unwrap();
            if let Some(grant) = &record.grant_id {
                let fence = *grants
                    .entry(k.as_str())
                    .or_default()
                    .entry(grant.clone())
                    .or_insert(record.fence);
                assert_eq!(
                    fence, record.fence,
                    "seed {seed}: grant {grant} reused at another fence on {k}"
                );
            }
            if let Some(previous) = last.get(k.as_str()) {
                assert!(
                    record.fence >= previous.fence,
                    "seed {seed}: fence went back on {k}"
                );
                if record.fence == previous.fence {
                    assert_eq!(record.grant_id, previous.grant_id, "seed {seed}: {k}");
                } else {
                    assert_ne!(
                        record.grant_id, previous.grant_id,
                        "seed {seed}: reused grant"
                    );
                }
                if previous.winner.is_some() {
                    assert_eq!(
                        record.winner, previous.winner,
                        "seed {seed}: winner changed"
                    );
                }
                if previous.closed.is_some() {
                    assert_eq!(
                        record.closed, previous.closed,
                        "seed {seed}: closure changed"
                    );
                }
            }
            last.insert(k, record);
        }
        let Some(fenced_at) = self.writes.iter().position(|(k, b)| {
            k == &execution_key
                && matches!(
                    state(b),
                    ExecutionStateV3::Cancelled { fenced: true, .. }
                        | ExecutionStateV3::DeadlineExceeded { fenced: true, .. }
                )
        }) else {
            return;
        };
        for (k, b) in &self.writes[fenced_at + 1..] {
            stats.commits_after_fencing_checked += 1;
            let text = std::str::from_utf8(b).unwrap_or_default();
            if k.ends_with("/_fence.json") {
                let record = TaskFenceRecordV3::from_json(text).unwrap();
                assert!(
                    record.winner.is_none(),
                    "seed {seed}: a winner committed after closing fenced: {k}"
                );
            }
            assert!(
                !(k == &seal_key && StageSealV3::from_json(text).is_ok()),
                "seed {seed}: a seal committed after closing fenced"
            );
            assert!(
                !(k == &execution_key && matches!(state(b), ExecutionStateV3::Published { .. })),
                "seed {seed}: a publication committed after closing fenced"
            );
        }
    }

    async fn read(
        &self,
        seal: &ObjectRefV3,
        winners: &BTreeMap<String, StageWinnerV3>,
    ) -> Vec<Written> {
        let seed = self.seed;
        let mut all = Vec::new();
        for partition in 0..PARTITIONS {
            let input = SealedInputRefV3 {
                port: 0,
                input_root: self.root.url(),
                stage_id: STAGE.into(),
                partition,
                schema_fingerprint: schema("a"),
                seal: seal.clone(),
            };
            let reader = SealedInput::open(&**self.memory, &input, EXEC, PLAN, self.root)
                .await
                .unwrap();
            let sealed: Vec<_> = reader
                .seal()
                .winners
                .iter()
                .map(|w| w.task_id.clone())
                .collect();
            assert_eq!(sealed, self.tasks, "seed {seed}");
            for w in &reader.seal().winners {
                assert_eq!(Some(w), winners.get(&w.task_id), "seed {seed}");
            }
            let mut cursor = reader.parts();
            while let Some(part) = cursor.next().await.unwrap() {
                // Every part a reader yields is in the partition it asked for.
                assert_eq!(
                    part.entry().partition,
                    partition,
                    "seed {seed}: a reader of partition {partition} got another partition"
                );
                let bytes = reader.read_part(&part, &LineInspector).await.unwrap();
                all.push((
                    partition,
                    part.task_id().to_string(),
                    part.entry().sequence,
                    payload(&bytes),
                ));
            }
        }
        all.sort();
        all
    }
}

fn identity(w: &StageWinnerV3) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: EXEC.into(),
        plan_digest: PLAN.into(),
        stage_id: STAGE.into(),
        task_id: w.task_id.clone(),
        fence: w.fence,
        invocation_id: w.invocation_id.clone(),
    }
}

#[test]
fn exactly_once_under_random_interleavings_supersession_gc_and_faults() {
    let mut stats = Stats::default();
    for seed in 0..SEEDS {
        run_seed(seed, &mut stats);
    }
    println!("{stats:?}");
    // The seeds must actually exercise the interesting paths.
    assert!(stats.published > 20, "{stats:?}");
    assert!(stats.cancelled > 20, "{stats:?}");
    assert!(stats.expired > 20, "{stats:?}");
    assert!(stats.contested_tasks > 50, "{stats:?}");
    assert!(stats.superseded > 50, "{stats:?}");
    assert!(stats.faults > 200, "{stats:?}");
    assert!(stats.gc_deleted_in_flight > 20, "{stats:?}");
}
