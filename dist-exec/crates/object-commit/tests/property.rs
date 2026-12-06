//! Exactly-once under random interleavings and random faults (in-memory store).
//!
//! Each seed builds a stage of 1–3 tasks. Every task runs 1–3 attempts with 1–3 concurrent
//! invocations each (writing 0–4 parts, sometimes delivering the result twice), while a
//! publisher seals and publishes and a terminator may cancel or expire the deadline. Every store
//! operation is a yield point, and a seeded scheduler picks which actor runs next, so each seed is
//! one reproducible interleaving; the store also injects random lost acknowledgements and failed
//! requests. After the run, the invariants are checked against the store alone, then again after
//! garbage collection.
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Context;

use axon_object_commit::conformance::{part_bytes, payload, schema, LineInspector, PLAN};
use axon_object_commit::faults::yield_now;
use axon_object_commit::{
    sweep_stage, AttemptWriter, CoordError, Coordinator, CoordinatorOptions, Fault, FaultyStore,
    GcOptions, ManualClock, MemoryCommitStore, Op, SealedInput, WriterOptions,
};
use axon_scan_task::v3::{
    ExecutionStateV3, OutputKindV3, OutputRootV3, PartitionSchemeV3, PartitioningSpecV3,
    SealedInputRefV3, SinkLimitsV3, SinkSpecV3, StagePlanV3, StageWinnerV3, TaskIdentityV3,
    CONTRACT_VERSION_V3, PARTITIONING_VERSION_V3,
};
use axon_scan_task::KeyHashV2;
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
}

type Actor<'a> = Pin<Box<dyn Future<Output = ()> + 'a>>;

/// Polls a randomly chosen unfinished actor until all finish. Every pending actor has woken
/// itself (store operations are yield points), so any actor may be polled.
fn run_interleaved(seed: u64, mut actors: Vec<Actor<'_>>) -> u64 {
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut rng = Rng::new(seed ^ 0x5EED);
    let mut steps = 0;
    while !actors.is_empty() {
        let i = rng.below(actors.len() as u64) as usize;
        if actors[i].as_mut().poll(&mut cx).is_ready() {
            drop(actors.swap_remove(i));
        }
        steps += 1;
        assert!(steps < 10_000_000, "seed {seed}: no progress");
    }
    steps
}

#[derive(Default)]
struct Observed {
    /// Parts each invocation finished writing, by identity.
    finished: BTreeMap<String, (TaskIdentityV3, Vec<String>)>,
    /// Every winner an `accept` call returned.
    accepted: Vec<StageWinnerV3>,
    /// Successful terminal calls: "publish", "cancel" or "expire".
    terminal_ok: BTreeSet<&'static str>,
    accept_calls: usize,
}

struct World<'a> {
    store: &'a FaultyStore<Arc<MemoryCommitStore>>,
    root: OutputRootV3,
    clock: &'a ManualClock,
    sink: SinkSpecV3,
    observed: RefCell<Observed>,
}

impl World<'_> {
    fn coordinator(&self) -> Coordinator<'_, FaultyStore<Arc<MemoryCommitStore>>> {
        Coordinator::new(
            self.store,
            self.root.clone(),
            self.clock,
            CoordinatorOptions {
                lease_ms: 60_000,
                cas_rounds: 64,
                retries: 3,
            },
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
    for (partition, text) in &parts {
        if writer
            .write_part(*partition, None, 1, part_bytes(&fingerprint, text))
            .await
            .is_err()
        {
            return;
        }
    }
    let Ok(receipt) = writer.finish().await else {
        return;
    };
    world.observed.borrow_mut().finished.insert(
        key(&id),
        (id.clone(), parts.into_iter().map(|(_, t)| t).collect()),
    );
    let c = world.coordinator();
    for _ in 0..deliveries {
        world.observed.borrow_mut().accept_calls += 1;
        if let Ok(acceptance) = c.accept(&id, &receipt).await {
            world.observed.borrow_mut().accepted.push(acceptance.winner);
        }
    }
}

async fn task_actor(world: &World<'_>, task: String, mut rng: Rng) {
    let c = world.coordinator();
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

async fn publisher(world: &World<'_>) {
    let c = world.coordinator();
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
    let c = world.coordinator();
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
    faults: u64,
    gc_deleted: u64,
}

fn run_seed(seed: u64, stats: &mut Stats) {
    let mut rng = Rng::new(seed);
    let clock = Arc::new(ManualClock::new(T0));
    let memory = Arc::new(MemoryCommitStore::new(clock.clone()));
    let mut fault_rng = rng.clone();
    fault_rng.next();
    let fault_rng = Mutex::new(fault_rng);
    let store = FaultyStore::new(memory.clone())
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
    let tasks: Vec<String> = (0..=rng.below(3)).map(|i| format!("t{i}")).collect();
    let deadline = T0 + 3_600_000;
    // Setup runs on the store directly, without faults.
    let setup = Coordinator::new(
        &*memory,
        root.clone(),
        &*clock,
        CoordinatorOptions::default(),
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
                tasks: tasks.clone(),
            })
            .await
            .unwrap();
    });
    let world = World {
        store: &store,
        root: root.clone(),
        clock: &clock,
        sink: SinkSpecV3 {
            output: OutputKindV3::ArrowIpcExchange,
            output_root: root.url(),
            partitioning,
            schema_fingerprint: schema("a"),
            part_target_bytes: 1 << 20,
            limits: SinkLimitsV3 {
                max_parts: 16,
                max_open_partitions: 4,
                max_bytes: 1 << 20,
            },
        },
        observed: RefCell::new(Observed::default()),
    };
    let mut actors: Vec<Actor<'_>> = tasks
        .iter()
        .map(|t| {
            let mut r = rng.clone();
            for _ in 0..t.len() + 3 {
                r.next();
            }
            rng.next();
            Box::pin(task_actor(&world, t.clone(), r)) as Actor<'_>
        })
        .collect();
    actors.push(Box::pin(publisher(&world)));
    actors.push(Box::pin(terminator(&world, rng.clone(), deadline)));
    run_interleaved(seed, actors);
    stats.faults += store.faults_fired() as u64;
    check_invariants(
        seed,
        &memory,
        &root,
        &clock,
        &tasks,
        &world.observed.borrow(),
        stats,
    );
}

fn check_invariants(
    seed: u64,
    memory: &Arc<MemoryCommitStore>,
    root: &OutputRootV3,
    clock: &ManualClock,
    tasks: &[String],
    observed: &Observed,
    stats: &mut Stats,
) {
    let c = Coordinator::new(
        &**memory,
        root.clone(),
        clock,
        CoordinatorOptions::default(),
    );
    block_on(async {
        // 1. Every accept that succeeded for a task returned the task's one frozen winner.
        let mut winners = BTreeMap::new();
        for task in tasks {
            let record = c.task_record(EXEC, STAGE, task).await.unwrap();
            let returned: Vec<_> = observed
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
            let contenders = observed
                .finished
                .values()
                .filter(|(id, _)| &id.task_id == task)
                .count();
            if contenders > 1 {
                stats.contested_tasks += 1;
            }
            if let Some(w) = record.winner {
                // 2. A winner is an invocation that finished writing, at the record's fence.
                assert_eq!(w.fence, record.fence, "seed {seed}");
                let finished = format!("{task}/{}/{}", w.fence, w.invocation_id);
                assert!(
                    observed.finished.contains_key(&finished),
                    "seed {seed}: {finished}"
                );
                winners.insert(task.clone(), w);
            }
        }
        // 3. At most one kind of terminal call succeeded, and it is the final state.
        let execution = c.execution(EXEC).await.unwrap();
        assert!(
            observed.terminal_ok.len() <= 1,
            "seed {seed}: {:?}",
            observed.terminal_ok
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
        if let (Some(ok), Some(kind)) = (observed.terminal_ok.iter().next(), kind) {
            assert_eq!(*ok, kind, "seed {seed}");
        }
        // 4. A seal names exactly the frozen winners, every planned task, and reads back as
        //    exactly the winners' parts; publication implies a seal.
        let seal_key = root.stage_seal(EXEC, STAGE).unwrap().object_key;
        let seal_bytes = memory.peek(&seal_key);
        if matches!(execution.state, ExecutionStateV3::Published { .. }) {
            assert!(
                seal_bytes.is_some(),
                "seed {seed}: published without a seal"
            );
        }
        let Some(seal_bytes) = seal_bytes else {
            return;
        };
        stats.sealed += 1;
        assert_eq!(
            winners.len(),
            tasks.len(),
            "seed {seed}: sealed with a task unaccepted"
        );
        let seal = axon_object_commit::checksum::object_ref(seal_key, &seal_bytes);
        let expected: Vec<String> = {
            let mut all: Vec<String> = winners
                .values()
                .flat_map(|w| {
                    observed.finished[&format!("{}/{}/{}", w.task_id, w.fence, w.invocation_id)]
                        .1
                        .clone()
                })
                .collect();
            all.sort();
            all
        };
        let winners = &winners;
        let read = |seal: axon_scan_task::v3::ObjectRefV3| async move {
            let mut all = Vec::new();
            for partition in 0..PARTITIONS {
                let input = SealedInputRefV3 {
                    port: 0,
                    input_root: root.url(),
                    stage_id: STAGE.into(),
                    partition,
                    schema_fingerprint: schema("a"),
                    seal: seal.clone(),
                };
                let reader = SealedInput::open(&**memory, &input, EXEC, PLAN, root)
                    .await
                    .unwrap();
                let sealed: Vec<_> = reader
                    .seal()
                    .winners
                    .iter()
                    .map(|w| w.task_id.clone())
                    .collect();
                assert_eq!(sealed, tasks, "seed {seed}");
                for w in &reader.seal().winners {
                    assert_eq!(Some(w), winners.get(&w.task_id), "seed {seed}");
                }
                let mut cursor = reader.parts();
                while let Some(part) = cursor.next().await.unwrap() {
                    let bytes = reader.read_part(&part, &LineInspector).await.unwrap();
                    all.push(payload(&bytes));
                }
            }
            all.sort();
            all
        };
        assert_eq!(read(seal.clone()).await, expected, "seed {seed}");
        // 5. GC far in the future deletes only losers and superseded attempts.
        clock.set(T0 + 100 * 3_600_000);
        let report = sweep_stage(
            &**memory,
            root,
            clock,
            EXEC,
            STAGE,
            GcOptions {
                lease_ms: 60_000,
                grace_ms: 60_000,
                dry_run: false,
            },
        )
        .await
        .unwrap();
        stats.gc_deleted += report.deleted.len() as u64;
        assert_eq!(
            report.pending, 0,
            "seed {seed}: sealed stage has pending attempts"
        );
        assert_eq!(read(seal).await, expected, "seed {seed}: GC broke a winner");
    });
}

#[test]
fn exactly_once_under_random_interleavings_and_faults() {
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
    assert!(stats.faults > 200, "{stats:?}");
    assert!(stats.gc_deleted > 50, "{stats:?}");
}
