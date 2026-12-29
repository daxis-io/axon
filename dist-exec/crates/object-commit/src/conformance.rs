//! The protocol scenario suite (feature `conformance`), run unchanged against every backend:
//! the in-memory store, `object_store` (`InMemory`, `LocalFileSystem`) and local R2 through the
//! Worker bridge. Faults are injected with [`FaultyStore`] over whatever store is under test.
//!
//! Scenarios that need compare-and-swap (`put_if_match`) are skipped, with the reason, when
//! [`Env::cas`] is false; the writer scenarios need only create-only puts.
use axon_scan_task::v3::{
    CompletionReceiptRefV3, ExecutionStateV3, ObjectRefV3, OutputKindV3, OutputRootV3, PartCodecV3,
    PartitionSchemeV3, PartitioningSpecV3, PlannedTaskV3, SealedInputRefV3, SinkLimitsV3,
    SinkSpecV3, StagePlanV3, TaskIdentityV3, CONTRACT_VERSION_V3, PARTITIONING_VERSION_V3,
};
use axon_scan_task::KeyHashV2;
use bytes::Bytes;
use futures::future::join;

use crate::checksum::sha256_hex;
use crate::clock::{Clock, ManualClock};
use crate::consumer::{ConsumeError, PartInspector, SealedInput};
use crate::coordinator::{CoordError, Coordinator, CoordinatorOptions};
use crate::faults::{Fault, FaultRule, FaultyStore, Op};
use crate::gc::{sweep_stage, GcOptions};
use crate::store::{CommitStore, PutIfAbsent};
use crate::verify::VerifyError;
use crate::writer::{AttemptWriter, WriteError, WriterOptions};

/// The plan digest every scenario uses.
pub const PLAN: &str = "5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e";
/// The coordinator lease scenarios use.
pub const LEASE_MS: u64 = 60_000;
/// Hash partitions of the scenario stages.
pub const PARTITIONS: u32 = 4;
/// The read limit scenarios use to fetch objects they tamper with.
const READ_ALL: u64 = 1 << 30;

/// Where and how to run the suite.
pub struct Env<'a, S: CommitStore + ?Sized> {
    pub store: &'a S,
    /// A root unique to this run (scenarios add execution ids below it).
    pub root: OutputRootV3,
    /// The coordinator's clock (leases and deadlines); garbage collection runs on a clock in
    /// the same time base.
    pub clock: &'a ManualClock,
    /// Whether the backend supports `put_if_match`.
    pub cas: bool,
}

/// How a scenario ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Passed,
    Failed(String),
    Skipped(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub name: &'static str,
    pub status: Status,
}

type Scenario = Result<(), String>;

macro_rules! ensure {
    ($cond:expr, $($fmt:tt)+) => {
        if !$cond {
            return Err(format!("{}:{}: {}", file!(), line!(), format!($($fmt)+)));
        }
    };
}

fn fail<E: std::fmt::Debug>(context: &str) -> impl FnOnce(E) -> String + '_ {
    move |e| format!("{context}: {e:?}")
}

/// SHA-256 of a schema name: the fingerprints scenarios use.
pub fn schema(name: &str) -> String {
    sha256_hex(name.as_bytes())
}

/// A scenario part: the schema fingerprint on the first line, then the payload.
pub fn part_bytes(schema_fingerprint: &str, payload: &str) -> Bytes {
    Bytes::from(format!("{schema_fingerprint}\n{payload}"))
}

/// The payload of a scenario part.
pub fn payload(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    text.split_once('\n')
        .map_or(String::new(), |(_, p)| p.to_string())
}

/// Reads the scenario part format's declared schema fingerprint.
pub struct LineInspector;

impl PartInspector for LineInspector {
    fn schema_fingerprint(&self, _codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
        text.split_once('\n')
            .map(|(fingerprint, _)| fingerprint.to_string())
            .ok_or_else(|| "no schema line".to_string())
    }
}

/// An inspector that declares every part has one fingerprint (verification bypassed).
struct Lenient(String);

impl PartInspector for Lenient {
    fn schema_fingerprint(&self, _codec: PartCodecV3, _bytes: &[u8]) -> Result<String, String> {
        Ok(self.0.clone())
    }
}

/// A clock offset from another (to age objects for garbage collection).
pub struct Shifted<'c> {
    pub base: &'c dyn Clock,
    pub by_ms: u64,
}

impl Clock for Shifted<'_> {
    fn now_ms(&self) -> u64 {
        self.base.now_ms().saturating_add(self.by_ms)
    }
}

/// A tampering case: what, key, original bytes, corrupted bytes, the expected error.
type Tamper = (
    &'static str,
    String,
    Bytes,
    Bytes,
    fn(&ConsumeError) -> bool,
);

/// A part to write: (partition, payload).
type Part<'p> = (u32, &'p str);

impl<'a, S: CommitStore + ?Sized> Env<'a, S> {
    fn coordinator(&self) -> Coordinator<'_, S> {
        self.coordinator_on(self.store)
    }

    fn coordinator_on<'b, T: CommitStore + ?Sized>(&'b self, store: &'b T) -> Coordinator<'b, T> {
        self.coordinator_with(store, &LineInspector)
    }

    fn coordinator_with<'b, T: CommitStore + ?Sized>(
        &'b self,
        store: &'b T,
        inspector: &'b dyn PartInspector,
    ) -> Coordinator<'b, T> {
        Coordinator::new(
            store,
            self.root.clone(),
            self.clock,
            inspector,
            CoordinatorOptions {
                lease_ms: LEASE_MS,
                ..CoordinatorOptions::new("conformance")
            },
        )
    }

    fn partitioning(&self) -> PartitioningSpecV3 {
        PartitioningSpecV3 {
            version: PARTITIONING_VERSION_V3,
            scheme: PartitionSchemeV3::Hash {
                hash: KeyHashV2::AxonKeyHashV1,
                columns: vec!["k".into()],
                num_partitions: PARTITIONS,
            },
        }
    }

    fn sink(&self, schema_fingerprint: &str) -> SinkSpecV3 {
        SinkSpecV3 {
            output: OutputKindV3::ArrowIpcExchange,
            output_root: self.root.url(),
            partitioning: self.partitioning(),
            schema_fingerprint: schema_fingerprint.into(),
            part_target_bytes: 1 << 20,
            limits: SinkLimitsV3 {
                max_parts: 64,
                max_open_partitions: 4,
                max_bytes: 1 << 24,
            },
        }
    }

    fn plan(&self, execution_id: &str, stage_id: &str, tasks: &[&str]) -> StagePlanV3 {
        StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: execution_id.into(),
            plan_digest: PLAN.into(),
            stage_id: stage_id.into(),
            output_root: self.root.url(),
            output: OutputKindV3::ArrowIpcExchange,
            schema_fingerprint: schema("a"),
            partitioning: self.partitioning(),
            limits: self.sink(&schema("a")).limits,
            tasks: tasks
                .iter()
                .map(|t| PlannedTaskV3 {
                    task_id: t.to_string(),
                    output_partition: None,
                })
                .collect(),
        }
    }

    /// Starts an execution (deadline one hour out) and registers its stages.
    async fn setup(&self, execution_id: &str, stages: &[(&str, &[&str])]) -> Scenario {
        let c = self.coordinator();
        c.start_execution(execution_id, PLAN, self.clock.now_ms() + 3_600_000)
            .await
            .map_err(fail("start_execution"))?;
        for (stage, tasks) in stages {
            c.register_stage(&self.plan(execution_id, stage, tasks))
                .await
                .map_err(fail("register_stage"))?;
        }
        Ok(())
    }

    fn input(&self, stage_id: &str, partition: u32, seal: &ObjectRefV3) -> SealedInputRefV3 {
        SealedInputRefV3 {
            port: 0,
            input_root: self.root.url(),
            stage_id: stage_id.into(),
            partition,
            schema_fingerprint: schema("a"),
            seal: seal.clone(),
        }
    }

    /// Every part of one partition as (task, sequence, payload), sorted, read through the seal.
    async fn read_partition(
        &self,
        execution_id: &str,
        input: &SealedInputRefV3,
    ) -> Result<Vec<(String, u64, String)>, ConsumeError> {
        let reader = SealedInput::open(self.store, input, execution_id, PLAN, &self.root).await?;
        let mut cursor = reader.parts();
        let mut out = Vec::new();
        while let Some(part) = cursor.next().await? {
            let bytes = reader.read_part(&part, &LineInspector).await?;
            out.push((
                part.task_id().to_string(),
                part.entry().sequence,
                payload(&bytes),
            ));
        }
        out.sort();
        Ok(out)
    }
}

/// Writes one invocation's parts (schema `schema_name`) and its receipt.
async fn write_on<T: CommitStore + ?Sized, S: CommitStore + ?Sized>(
    store: &T,
    env: &Env<'_, S>,
    identity: &TaskIdentityV3,
    parts: &[Part<'_>],
    page_entries: usize,
    schema_name: &str,
) -> Result<CompletionReceiptRefV3, WriteError> {
    let fingerprint = schema(schema_name);
    let mut writer = AttemptWriter::for_sink(
        store,
        identity.clone(),
        &env.sink(&fingerprint),
        &env.root,
        WriterOptions {
            page_entries,
            retries: 3,
        },
    )?;
    for (partition, text) in parts {
        writer
            .write_part(*partition, None, 1, part_bytes(&fingerprint, text))
            .await?;
    }
    writer.finish().await
}

async fn write<S: CommitStore + ?Sized>(
    env: &Env<'_, S>,
    identity: &TaskIdentityV3,
    parts: &[Part<'_>],
    page_entries: usize,
) -> Result<CompletionReceiptRefV3, WriteError> {
    write_on(env.store, env, identity, parts, page_entries, "a").await
}

/// Replaces an object's bytes with create-only operations (delete, then create).
async fn replace<S: CommitStore + ?Sized>(store: &S, key: &str, bytes: Bytes) -> Scenario {
    store.delete(key).await.map_err(fail("delete"))?;
    match store.put_if_absent(key, bytes).await {
        Ok(PutIfAbsent::Created) => Ok(()),
        other => Err(format!("replace {key}: {other:?}")),
    }
}

fn expect<T: std::fmt::Debug, E: std::fmt::Debug>(
    what: &str,
    result: Result<T, E>,
    matches: impl FnOnce(&E) -> bool,
) -> Scenario {
    match result {
        Err(e) if matches(&e) => Ok(()),
        other => Err(format!("{what}: unexpected {other:?}")),
    }
}

/// Runs every scenario in order.
pub async fn run_all<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Vec<Outcome> {
    let mut outcomes = Vec::new();
    macro_rules! run {
        ($name:literal, $cas:expr, $f:expr) => {
            let status = if $cas && !env.cas {
                Status::Skipped(format!(
                    "{} has no put_if_match: the coordinator fails closed (StoreError::Unsupported)",
                    env.store.backend()
                ))
            } else {
                match $f.await {
                    Ok(()) => Status::Passed,
                    Err(e) => Status::Failed(e),
                }
            };
            outcomes.push(Outcome {
                name: $name,
                status,
            });
        };
    }
    run!(
        "writer_create_only_lost_acks_and_duplicates",
        false,
        writer_create_only(env)
    );
    run!("writer_limits_and_authorization", false, writer_limits(env));
    run!("happy_path_paged_and_empty_tasks", true, happy_path(env));
    run!(
        "concurrent_resends_exactly_once",
        true,
        concurrent_resends(env)
    );
    run!("dropped_acks_everywhere", true, dropped_acks(env));
    run!("stale_and_future_fences_rejected", true, stale_fences(env));
    run!(
        "coordinator_restart_from_store_only",
        true,
        coordinator_restart(env)
    );
    run!("cancel_publish_deadline_races", true, terminal_races(env));
    run!(
        "corrupt_and_mismatched_inputs_rejected",
        true,
        corrupt_inputs(env)
    );
    run!(
        "empty_stages_seal_incomplete_stages_do_not",
        true,
        empty_stages(env)
    );
    run!("gc_never_deletes_winners", true, gc_protects_winners(env));
    outcomes
}

/// Renders outcomes one per line.
pub fn render(outcomes: &[Outcome]) -> String {
    outcomes
        .iter()
        .map(|o| match &o.status {
            Status::Passed => format!("  pass  {}\n", o.name),
            Status::Skipped(why) => format!("  skip  {} ({why})\n", o.name),
            Status::Failed(why) => format!("  FAIL  {}: {why}\n", o.name),
        })
        .collect()
}

fn identity(execution_id: &str, stage: &str, task: &str, fence: u64, inv: &str) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: execution_id.into(),
        plan_digest: PLAN.into(),
        stage_id: stage.into(),
        task_id: task.into(),
        fence,
        invocation_id: inv.into(),
    }
}

/// Create-only parts, pages and receipt; lost acknowledgements and duplicate writers converge on
/// the same objects; conflicting duplicates fail without overwriting.
pub async fn writer_create_only<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "w-create";
    let id = identity(exec, "s", "t", 1, "inv-a");
    let faulty = FaultyStore::new(env.store)
        .with_rule(FaultRule::new(
            Op::PutIfAbsent,
            "/0000000000/00000000000000000000",
            Fault::FailAfter,
        ))
        .with_rule(FaultRule::new(
            Op::PutIfAbsent,
            "/0000000001/",
            Fault::FailBefore,
        ))
        .with_rule(FaultRule::new(
            Op::PutIfAbsent,
            "/_manifest/",
            Fault::FailAfter,
        ))
        .with_rule(FaultRule::new(
            Op::PutIfAbsent,
            "_receipt.json",
            Fault::FailAfter,
        ));
    let parts = [(0, "p0"), (1, "p1"), (0, "p2")];
    let receipt = write_on(&faulty, env, &id, &parts, 2, "a")
        .await
        .map_err(fail("write through faults"))?;
    ensure!(
        faulty.faults_fired() == 4,
        "fired {}",
        faulty.faults_fired()
    );
    ensure!(
        receipt.totals.parts == 3 && receipt.totals.pages == 2,
        "{receipt:?}"
    );
    let prefix = env.root.attempt_prefix(&id).map_err(fail("prefix"))?;
    let mut keys: Vec<String> = env
        .store
        .list(&prefix)
        .await
        .map_err(fail("list"))?
        .into_iter()
        .map(|o| o.key)
        .collect();
    keys.sort();
    let mut expected: Vec<String> = [
        env.root.part(&id, 0, 0, PartCodecV3::ArrowIpcStream),
        env.root.part(&id, 1, 1, PartCodecV3::ArrowIpcStream),
        env.root.part(&id, 0, 2, PartCodecV3::ArrowIpcStream),
        env.root.manifest_page(&id, 0),
        env.root.manifest_page(&id, 1),
        env.root.receipt(&id),
    ]
    .into_iter()
    .map(|r| r.map(|r| r.object_key))
    .collect::<Result<_, _>>()
    .map_err(fail("keys"))?;
    expected.sort();
    ensure!(keys == expected, "objects {keys:?}, expected {expected:?}");
    // An identical duplicate (a resend with a reused invocation id) converges on the same receipt.
    let again = write(env, &id, &parts, 2)
        .await
        .map_err(fail("duplicate"))?;
    ensure!(
        again == receipt,
        "duplicate receipt {again:?} != {receipt:?}"
    );
    // A different duplicate never overwrites: the first differing part conflicts.
    expect(
        "conflicting part",
        write(env, &id, &[(0, "p0"), (1, "CHANGED")], 2).await,
        |e| matches!(e, WriteError::Conflict { what: "part", .. }),
    )?;
    // Same parts, different manifest (fewer parts): the receipt conflicts.
    let mut shorter = id.clone();
    shorter.invocation_id = "inv-b".into();
    write(env, &shorter, &parts, 2)
        .await
        .map_err(fail("inv-b"))?;
    expect(
        "conflicting receipt",
        write(env, &shorter, &parts[..2], 2).await,
        |e| {
            matches!(
                e,
                WriteError::ReceiptConflict {
                    reason: "the same invocation with a different manifest",
                    ..
                }
            )
        },
    )?;
    let stored = env
        .store
        .get(
            &env.root.receipt(&id).map_err(fail("key"))?.object_key,
            READ_ALL,
        )
        .await
        .map_err(fail("get receipt"))?
        .ok_or("receipt missing")?;
    ensure!(
        crate::checksum::verifies(&stored.bytes, &receipt.receipt),
        "the receipt changed"
    );
    Ok(())
}

/// Sink caps, part validity and root authorization are enforced before writing.
pub async fn writer_limits<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let id = identity("w-limits", "s", "t", 1, "inv-a");
    let fingerprint = schema("a");
    let mut sink = env.sink(&fingerprint);
    sink.limits.max_parts = 2;
    sink.limits.max_bytes = 200;
    sink.part_target_bytes = 100;
    let opts = WriterOptions::default();
    let mut w = AttemptWriter::for_sink(env.store, id.clone(), &sink, &env.root, opts)
        .map_err(fail("writer"))?;
    expect(
        "empty part",
        w.write_part(0, None, 0, Bytes::new()).await,
        |e| matches!(e, WriteError::EmptyPart),
    )?;
    expect(
        "poisoned",
        w.write_part(0, None, 1, part_bytes(&fingerprint, "x"))
            .await,
        |e| matches!(e, WriteError::Poisoned),
    )?;
    let mut w = AttemptWriter::for_sink(env.store, id.clone(), &sink, &env.root, opts)
        .map_err(fail("writer"))?;
    expect(
        "partition",
        w.write_part(PARTITIONS, None, 1, part_bytes(&fingerprint, "x"))
            .await,
        |e| matches!(e, WriteError::Invalid(_)),
    )?;
    let mut id2 = id.clone();
    id2.invocation_id = "inv-b".into();
    let mut w =
        AttemptWriter::for_sink(env.store, id2, &sink, &env.root, opts).map_err(fail("writer"))?;
    w.write_part(0, None, 1, part_bytes(&fingerprint, "x"))
        .await
        .map_err(fail("part 1"))?;
    w.write_part(1, None, 1, part_bytes(&fingerprint, "y"))
        .await
        .map_err(fail("part 2"))?;
    expect(
        "max_parts",
        w.write_part(2, None, 1, part_bytes(&fingerprint, "z"))
            .await,
        |e| matches!(e, WriteError::LimitExceeded("max_parts")),
    )?;
    let mut id3 = id.clone();
    id3.invocation_id = "inv-c".into();
    let mut w =
        AttemptWriter::for_sink(env.store, id3, &sink, &env.root, opts).map_err(fail("writer"))?;
    expect(
        "max_bytes",
        w.write_part(0, None, 1, Bytes::from(vec![b'x'; 201])).await,
        |e| matches!(e, WriteError::LimitExceeded("max_bytes")),
    )?;
    // A sink root outside the authorized root is refused before anything is written.
    let narrower =
        OutputRootV3::parse(&format!("{}elsewhere/", env.root.url())).map_err(fail("root"))?;
    expect(
        "unauthorized",
        AttemptWriter::for_sink(env.store, id.clone(), &sink, &narrower, opts).map(|_| ()),
        |e| matches!(e, WriteError::Invalid(_)),
    )?;
    expect(
        "page_entries",
        AttemptWriter::for_sink(
            env.store,
            id.clone(),
            &sink,
            &env.root,
            WriterOptions {
                page_entries: 0,
                retries: 0,
            },
        )
        .map(|_| ()),
        |e| matches!(e, WriteError::InvalidOptions(0)),
    )?;
    // A writer assigned one output partition writes nothing else.
    let mut id4 = id.clone();
    id4.invocation_id = "inv-d".into();
    let mut w = AttemptWriter::for_sink(env.store, id4, &sink, &env.root, opts)
        .and_then(|w| w.assigned(1))
        .map_err(fail("assigned writer"))?;
    expect(
        "outside assignment",
        w.write_part(2, None, 1, part_bytes(&fingerprint, "x"))
            .await,
        |e| {
            matches!(
                e,
                WriteError::OutsideAssignment {
                    partition: 2,
                    assigned: 1
                }
            )
        },
    )?;
    expect(
        "assignment out of range",
        AttemptWriter::for_sink(env.store, id, &sink, &env.root, opts)
            .and_then(|w| w.assigned(PARTITIONS))
            .map(|_| ()),
        |e| matches!(e, WriteError::Invalid(_)),
    )?;
    Ok(())
}

/// Three tasks (multi-page, single part, empty) are accepted, sealed, read and published.
pub async fn happy_path<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "happy";
    env.setup(exec, &[("scan", &["t0", "t1", "t2"])]).await?;
    let c = env.coordinator();
    let mut receipts = Vec::new();
    let work: [&[Part<'_>]; 3] = [
        &[(0, "a0"), (1, "a1"), (0, "a2"), (2, "a3"), (0, "a4")],
        &[(0, "b0")],
        &[],
    ];
    for (i, parts) in work.iter().enumerate() {
        let task = format!("t{i}");
        let grant = c
            .begin_attempt(exec, "scan", &task)
            .await
            .map_err(fail("begin"))?;
        ensure!(grant.fence == 1, "fence {}", grant.fence);
        let id = grant.identity("inv-1");
        let receipt = write(env, &id, parts, 2).await.map_err(fail("write"))?;
        let accepted = c.accept(&id, &receipt).await.map_err(fail("accept"))?;
        ensure!(accepted.newly_accepted, "not newly accepted");
        receipts.push(receipt);
    }
    ensure!(receipts[0].totals.pages == 3, "{:?}", receipts[0].totals);
    ensure!(
        receipts[2].totals.parts == 0 && receipts[2].receipt.bytes > 0,
        "empty receipt"
    );
    let seal = c.seal_stage(exec, "scan").await.map_err(fail("seal"))?;
    ensure!(
        c.seal_stage(exec, "scan").await.map_err(fail("reseal"))? == seal,
        "reseal differs"
    );
    let p0 = env
        .read_partition(exec, &env.input("scan", 0, &seal))
        .await
        .map_err(fail("read p0"))?;
    let expected: Vec<(String, u64, String)> = vec![
        ("t0".into(), 0, "a0".into()),
        ("t0".into(), 2, "a2".into()),
        ("t0".into(), 4, "a4".into()),
        ("t1".into(), 0, "b0".into()),
    ];
    ensure!(p0 == expected, "partition 0: {p0:?}");
    let p3 = env
        .read_partition(exec, &env.input("scan", 3, &seal))
        .await
        .map_err(fail("read p3"))?;
    ensure!(p3.is_empty(), "partition 3: {p3:?}");
    let published = c
        .publish(exec, "scan", &seal)
        .await
        .map_err(fail("publish"))?;
    ensure!(
        matches!(published.state, ExecutionStateV3::Published { .. }),
        "{published:?}"
    );
    ensure!(
        c.publish(exec, "scan", &seal)
            .await
            .map_err(fail("republish"))?
            == published,
        "republish differs"
    );
    ensure!(
        c.execution(exec).await.map_err(fail("read"))? == published,
        "record differs"
    );
    Ok(())
}

/// Two invocations of one attempt race; exactly one is accepted and only its parts are visible.
pub async fn concurrent_resends<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "resend";
    env.setup(exec, &[("scan", &["t"])]).await?;
    let c = env.coordinator();
    let grant = c
        .begin_attempt(exec, "scan", "t")
        .await
        .map_err(fail("begin"))?;
    let (a, b) = (grant.identity("inv-a"), grant.identity("inv-b"));
    let (ra, rb) = join(
        write(env, &a, &[(0, "from-a"), (1, "from-a-1")], 1),
        write(env, &b, &[(0, "from-b")], 1),
    )
    .await;
    let (ra, rb) = (ra.map_err(fail("write a"))?, rb.map_err(fail("write b"))?);
    let (xa, xb) = join(c.accept(&a, &ra), c.accept(&b, &rb)).await;
    let (winner, loser, loser_receipt) = match (&xa, &xb) {
        (Ok(w), Err(CoordError::NotWinner { winner })) if w.winner == **winner => (&a, &b, &rb),
        (Err(CoordError::NotWinner { winner }), Ok(w)) if w.winner == **winner => (&b, &a, &ra),
        other => return Err(format!("not exactly one winner: {other:?}")),
    };
    let again = c
        .accept(winner, if winner == &a { &ra } else { &rb })
        .await
        .map_err(fail("re-accept winner"))?;
    ensure!(!again.newly_accepted, "re-accept was new");
    expect(
        "re-accept loser",
        c.accept(loser, loser_receipt).await,
        |e| matches!(e, CoordError::NotWinner { .. }),
    )?;
    expect(
        "begin after winner",
        c.begin_attempt(exec, "scan", "t").await,
        |e| matches!(e, CoordError::TaskAlreadyAccepted { .. }),
    )?;
    let seal = c.seal_stage(exec, "scan").await.map_err(fail("seal"))?;
    let rows = env
        .read_partition(exec, &env.input("scan", 0, &seal))
        .await
        .map_err(fail("read"))?;
    let tag = if winner == &a { "from-a" } else { "from-b" };
    ensure!(
        rows.len() == 1 && rows[0].2 == tag,
        "visible {rows:?}, winner {}",
        winner.invocation_id
    );
    Ok(())
}

/// Lost acknowledgements on parts, pages, receipts, fence CAS, seal and publication all resolve
/// to exactly one copy of every object and the intended state.
pub async fn dropped_acks<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "acks";
    env.setup(exec, &[("scan", &["t"])]).await?;
    let faulty = FaultyStore::new(env.store)
        .with_rule(FaultRule::new(
            Op::PutIfAbsent,
            "/0000000000/00000000000000000000",
            Fault::FailAfter,
        ))
        .with_rule(FaultRule::new(Op::PutIfAbsent, "/0000000002/", Fault::FailBefore).times(2))
        .with_rule(FaultRule::new(Op::PutIfAbsent, "/_manifest/", Fault::FailAfter).times(2))
        .with_rule(FaultRule::new(
            Op::PutIfAbsent,
            "_receipt.json",
            Fault::FailAfter,
        ))
        .with_rule(FaultRule::new(Op::PutIfMatch, "/t/_fence.json", Fault::FailAfter).times(2))
        .with_rule(FaultRule::new(
            Op::PutIfAbsent,
            "_seal.json",
            Fault::FailAfter,
        ))
        .with_rule(FaultRule::new(
            Op::PutIfMatch,
            "_execution.json",
            Fault::FailAfter,
        ));
    let c = env.coordinator_on(&faulty);
    let grant = c
        .begin_attempt(exec, "scan", "t")
        .await
        .map_err(fail("begin"))?;
    ensure!(
        grant.fence == 1,
        "a lost ACK must not double-bump the fence: {}",
        grant.fence
    );
    let id = grant.identity("inv-1");
    let receipt = write_on(
        &faulty,
        env,
        &id,
        &[(0, "x0"), (1, "x1"), (2, "x2")],
        2,
        "a",
    )
    .await
    .map_err(fail("write"))?;
    let accepted = c.accept(&id, &receipt).await.map_err(fail("accept"))?;
    ensure!(accepted.winner.invocation_id == "inv-1", "{accepted:?}");
    let seal = c.seal_stage(exec, "scan").await.map_err(fail("seal"))?;
    let published = c
        .publish(exec, "scan", &seal)
        .await
        .map_err(fail("publish"))?;
    ensure!(
        matches!(published.state, ExecutionStateV3::Published { .. }),
        "{published:?}"
    );
    ensure!(
        faulty.faults_fired() == 10,
        "fired {} faults",
        faulty.faults_fired()
    );
    let record = env
        .coordinator()
        .task_record(exec, "scan", "t")
        .await
        .map_err(fail("record"))?;
    ensure!(record.fence == 1 && record.winner.is_some(), "{record:?}");
    let prefix = env.root.attempt_prefix(&id).map_err(fail("prefix"))?;
    let listed = env.store.list(&prefix).await.map_err(fail("list"))?;
    ensure!(
        listed.len() == 6,
        "{} objects under the attempt",
        listed.len()
    );
    let mut all = Vec::new();
    for p in 0..PARTITIONS {
        all.extend(
            env.read_partition(exec, &env.input("scan", p, &seal))
                .await
                .map_err(fail("read"))?,
        );
    }
    ensure!(all.len() == 3, "{all:?}");
    Ok(())
}

/// An attempt superseded by a newer fence is never accepted; a fence never granted is refused.
pub async fn stale_fences<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "fences";
    env.setup(exec, &[("scan", &["t", "u"])]).await?;
    let c = env.coordinator();
    let first = c
        .begin_attempt(exec, "scan", "t")
        .await
        .map_err(fail("begin 1"))?;
    let old = first.identity("inv-old");
    let second = c
        .begin_attempt(exec, "scan", "t")
        .await
        .map_err(fail("begin 2"))?;
    ensure!(second.fence == 2, "fence {}", second.fence);
    let new = second.identity("inv-new");
    let r_old = write(env, &old, &[(0, "old")], 4)
        .await
        .map_err(fail("write old"))?;
    expect("stale before winner", c.accept(&old, &r_old).await, |e| {
        matches!(
            e,
            CoordError::StaleFence {
                presented: 1,
                current: 2
            }
        )
    })?;
    let r_new = write(env, &new, &[(0, "new")], 4)
        .await
        .map_err(fail("write new"))?;
    c.accept(&new, &r_new).await.map_err(fail("accept new"))?;
    expect("stale after winner", c.accept(&old, &r_old).await, |e| {
        matches!(e, CoordError::NotWinner { .. })
    })?;
    // Task u is at fence 1; a receipt for fence 2 was never granted.
    let u1 = c
        .begin_attempt(exec, "scan", "u")
        .await
        .map_err(fail("begin u"))?;
    let mut forged = u1.identity("inv-forged");
    forged.fence = 2;
    let r_forged = write(env, &forged, &[(0, "forged")], 4)
        .await
        .map_err(fail("write forged"))?;
    expect("future fence", c.accept(&forged, &r_forged).await, |e| {
        matches!(
            e,
            CoordError::FutureFence {
                presented: 2,
                current: 1
            }
        )
    })?;
    let u = u1.identity("inv-u");
    let r_u = write(env, &u, &[], 4).await.map_err(fail("write u"))?;
    c.accept(&u, &r_u).await.map_err(fail("accept u"))?;
    // A receipt for an unplanned task is refused.
    let ghost = identity(exec, "scan", "ghost", 1, "inv-g");
    let r_ghost = write(env, &ghost, &[(0, "ghost")], 4)
        .await
        .map_err(fail("write ghost"))?;
    expect("unplanned", c.accept(&ghost, &r_ghost).await, |e| {
        matches!(e, CoordError::UnplannedTask { .. })
    })?;
    let seal = c.seal_stage(exec, "scan").await.map_err(fail("seal"))?;
    let rows = env
        .read_partition(exec, &env.input("scan", 0, &seal))
        .await
        .map_err(fail("read"))?;
    ensure!(
        rows == vec![("t".to_string(), 0, "new".to_string())],
        "{rows:?}"
    );
    Ok(())
}

/// A coordinator that crashes mid-acceptance is replaced by fresh instances that rebuild
/// everything from the store: acceptance, sealing and publication are idempotent.
pub async fn coordinator_restart<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "restart";
    env.setup(exec, &[("scan", &["t0", "t1"])]).await?;
    // Lose the winner CAS acknowledgement and prevent read-back until restart.
    // Anchor the crash to the writes (grant, then winner), independent of GET count.
    let mut swaps = 0;
    let crashing = FaultyStore::new(env.store).with_injector(Box::new(move |op, key| {
        if !key.ends_with("/t1/_fence.json") {
            return None;
        }
        match op {
            Op::PutIfMatch => {
                swaps += 1;
                (swaps == 2).then_some(Fault::FailAfter)
            }
            Op::Get if swaps >= 2 => Some(Fault::FailBefore),
            _ => None,
        }
    }));
    let a = env.coordinator_on(&crashing);
    let mut receipts = Vec::new();
    for task in ["t0", "t1"] {
        let grant = a
            .begin_attempt(exec, "scan", task)
            .await
            .map_err(fail("begin"))?;
        let id = grant.identity("inv-1");
        let receipt = write(env, &id, &[(0, task)], 4)
            .await
            .map_err(fail("write"))?;
        receipts.push((id, receipt));
    }
    a.accept(&receipts[0].0, &receipts[0].1)
        .await
        .map_err(fail("accept t0"))?;
    let crashed = a.accept(&receipts[1].0, &receipts[1].1).await;
    ensure!(
        matches!(crashed, Err(CoordError::Store(ref e)) if e.is_ambiguous()),
        "expected the crash, got {crashed:?}"
    );
    drop(a);
    let b = env.coordinator();
    ensure!(
        b.task_record(exec, "scan", "t1")
            .await
            .map_err(fail("record"))?
            .winner
            .is_some(),
        "the landed CAS is visible"
    );
    for (id, receipt) in &receipts {
        let again = b.accept(id, receipt).await.map_err(fail("re-accept"))?;
        ensure!(!again.newly_accepted, "{again:?}");
    }
    let record = b.execution(exec).await.map_err(fail("execution"))?;
    // The deadline is part of the record: restarting with another deadline conflicts.
    expect(
        "restart with another deadline",
        b.start_execution(exec, PLAN, record.deadline_at_ms + 1)
            .await,
        |e| matches!(e, CoordError::Conflict { .. }),
    )?;
    ensure!(
        b.start_execution(exec, PLAN, record.deadline_at_ms)
            .await
            .map_err(fail("restart"))?
            == record,
        "start_execution is not idempotent"
    );
    b.register_stage(&env.plan(exec, "scan", &["t0", "t1"]))
        .await
        .map_err(fail("re-register"))?;
    expect(
        "begin after winner",
        b.begin_attempt(exec, "scan", "t0").await,
        |e| matches!(e, CoordError::TaskAlreadyAccepted { .. }),
    )?;
    let seal = b.seal_stage(exec, "scan").await.map_err(fail("seal"))?;
    let c = env.coordinator();
    ensure!(
        c.seal_stage(exec, "scan").await.map_err(fail("reseal"))? == seal,
        "seal differs"
    );
    let published = c
        .publish(exec, "scan", &seal)
        .await
        .map_err(fail("publish"))?;
    ensure!(
        b.publish(exec, "scan", &seal)
            .await
            .map_err(fail("republish"))?
            == published,
        "publish is not idempotent"
    );
    let rows = env
        .read_partition(exec, &env.input("scan", 0, &seal))
        .await
        .map_err(fail("read"))?;
    ensure!(rows.len() == 2, "{rows:?}");
    Ok(())
}

async fn sealed_single<S: CommitStore + ?Sized>(
    env: &Env<'_, S>,
    exec: &str,
    stages: &[(&str, &[&str])],
) -> Result<ObjectRefV3, String> {
    env.setup(exec, stages).await?;
    let c = env.coordinator();
    let grant = c
        .begin_attempt(exec, "scan", "t")
        .await
        .map_err(fail("begin"))?;
    let id = grant.identity("inv-1");
    let receipt = write(env, &id, &[(0, "row")], 4)
        .await
        .map_err(fail("write"))?;
    c.accept(&id, &receipt).await.map_err(fail("accept"))?;
    c.seal_stage(exec, "scan").await.map_err(fail("seal"))
}

/// Publication, cancellation and the deadline race on one record: exactly one wins, and nothing
/// is accepted, sealed or published afterwards.
pub async fn terminal_races<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let c = env.coordinator();
    // Publish vs cancel before the deadline, with a late writer in a second stage.
    let exec = "race-1";
    let seal = sealed_single(env, exec, &[("scan", &["t"]), ("late", &["l"])]).await?;
    let late = c
        .begin_attempt(exec, "late", "l")
        .await
        .map_err(fail("begin late"))?;
    expect("expire early", c.expire_deadline(exec).await, |e| {
        matches!(e, CoordError::DeadlineNotReached)
    })?;
    let (published, cancelled) = join(c.publish(exec, "scan", &seal), c.cancel(exec, "user")).await;
    ensure!(
        published.is_ok() != cancelled.is_ok(),
        "publish {published:?}, cancel {cancelled:?}"
    );
    let state = c.execution(exec).await.map_err(fail("read"))?.state;
    ensure!(
        matches!(
            (&state, published.is_ok()),
            (ExecutionStateV3::Published { .. }, true)
                | (ExecutionStateV3::Cancelled { .. }, false)
        ),
        "{state:?}"
    );
    let late_id = late.identity("inv-late");
    let late_receipt = write(env, &late_id, &[(0, "late")], 4)
        .await
        .map_err(fail("late write"))?;
    expect(
        "late accept",
        c.accept(&late_id, &late_receipt).await,
        // After the terminal decision the task gets its decided outcome: closed.
        |e| matches!(e, CoordError::TaskClosed(_)),
    )?;
    expect("late seal", c.seal_stage(exec, "late").await, |e| {
        matches!(
            e,
            CoordError::ExecutionTerminal(_) | CoordError::StageClosed(_)
        )
    })?;
    expect(
        "begin after terminal",
        c.begin_attempt(exec, "late", "l").await,
        |e| matches!(e, CoordError::ExecutionTerminal(_)),
    )?;
    // After the deadline: cancel and expiry race; publication cannot win.
    let exec = "race-2";
    let seal = sealed_single(env, exec, &[("scan", &["t"])]).await?;
    env.clock.advance(3_600_000);
    let ((published, cancelled), expired) = join(
        join(c.publish(exec, "scan", &seal), c.cancel(exec, "user")),
        c.expire_deadline(exec),
    )
    .await;
    ensure!(
        published.is_err(),
        "published after the deadline: {published:?}"
    );
    ensure!(
        cancelled.is_ok() != expired.is_ok(),
        "cancel {cancelled:?}, expire {expired:?}"
    );
    let state = c.execution(exec).await.map_err(fail("read"))?.state;
    ensure!(
        matches!(
            (&state, cancelled.is_ok()),
            (ExecutionStateV3::Cancelled { .. }, true)
                | (ExecutionStateV3::DeadlineExceeded { .. }, false)
        ),
        "{state:?}"
    );
    ensure!(
        c.expire_deadline(exec).await.is_ok() == expired.is_ok(),
        "expire not idempotent"
    );
    // Two publishers and a canceller before the deadline: one kind wins.
    let exec = "race-3";
    let seal = sealed_single(env, exec, &[("scan", &["t"])]).await?;
    let ((p1, p2), cancelled) = join(
        join(
            c.publish(exec, "scan", &seal),
            c.publish(exec, "scan", &seal),
        ),
        c.cancel(exec, "user"),
    )
    .await;
    ensure!(
        (p1.is_ok() && p2.is_ok() && cancelled.is_err())
            || (p1.is_err() && p2.is_err() && cancelled.is_ok()),
        "p1 {p1:?}, p2 {p2:?}, cancel {cancelled:?}"
    );
    Ok(())
}

/// Corrupt or mismatched seals, receipts, pages, parts and schemas are typed errors.
pub async fn corrupt_inputs<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "corrupt";
    env.setup(exec, &[("scan", &["t"]), ("other", &["o"])])
        .await?;
    let c = env.coordinator();
    let grant = c
        .begin_attempt(exec, "scan", "t")
        .await
        .map_err(fail("begin"))?;
    let id = grant.identity("inv-1");
    let receipt = write(env, &id, &[(0, "r0"), (0, "r1")], 1)
        .await
        .map_err(fail("write"))?;
    c.accept(&id, &receipt).await.map_err(fail("accept"))?;
    let seal = c.seal_stage(exec, "scan").await.map_err(fail("seal"))?;
    let good = env.input("scan", 0, &seal);
    ensure!(
        env.read_partition(exec, &good)
            .await
            .map_err(fail("baseline"))?
            .len()
            == 2,
        "baseline"
    );

    // The reference itself.
    let mut bad = good.clone();
    bad.seal.checksum = crate::checksum::checksum(b"other");
    expect("seal checksum", env.read_partition(exec, &bad).await, |e| {
        matches!(
            e,
            ConsumeError::ChecksumMismatch {
                what: "stage seal",
                ..
            }
        )
    })?;
    let mut bad = good.clone();
    bad.seal.bytes += 1;
    expect("seal size", env.read_partition(exec, &bad).await, |e| {
        matches!(
            e,
            ConsumeError::SizeMismatch {
                what: "stage seal",
                ..
            }
        )
    })?;
    let mut bad = good.clone();
    bad.schema_fingerprint = schema("b");
    expect("seal schema", env.read_partition(exec, &bad).await, |e| {
        matches!(
            e,
            ConsumeError::SchemaMismatch {
                what: "stage seal",
                ..
            }
        )
    })?;
    expect(
        "plan digest",
        SealedInput::open(env.store, &good, exec, &schema("plan-b"), &env.root)
            .await
            .map(|_| ()),
        |e| matches!(e, ConsumeError::IdentityMismatch { .. }),
    )?;
    let narrower = OutputRootV3::parse(&format!("{}x/", env.root.url())).map_err(fail("root"))?;
    expect(
        "unauthorized",
        SealedInput::open(env.store, &good, exec, PLAN, &narrower)
            .await
            .map(|_| ()),
        |e| matches!(e, ConsumeError::Unauthorized { .. }),
    )?;
    let mut bad = good.clone();
    bad.partition = PARTITIONS;
    expect("partition", env.read_partition(exec, &bad).await, |e| {
        matches!(e, ConsumeError::Invalid(_))
    })?;

    // Stored objects, each tampered with and then restored.
    let receipt_key = receipt.receipt.key.clone();
    let page_key = env
        .root
        .manifest_page(&id, 0)
        .map_err(fail("key"))?
        .object_key;
    let part_key = env
        .root
        .part(&id, 0, 1, PartCodecV3::ArrowIpcStream)
        .map_err(fail("key"))?
        .object_key;
    let fingerprint = schema("a");
    let original_part = part_bytes(&fingerprint, "r1");
    let cases: Vec<Tamper> = vec![
        (
            "receipt tampered",
            receipt_key.clone(),
            env.store
                .get(&receipt_key, READ_ALL)
                .await
                .map_err(fail("get"))?
                .ok_or("receipt")?
                .bytes,
            Bytes::from_static(b"{}"),
            |e| {
                matches!(
                    e,
                    ConsumeError::SizeMismatch {
                        what: "receipt",
                        ..
                    }
                )
            },
        ),
        (
            "page tampered",
            page_key.clone(),
            env.store
                .get(&page_key, READ_ALL)
                .await
                .map_err(fail("get"))?
                .ok_or("page")?
                .bytes,
            {
                let mut b = env
                    .store
                    .get(&page_key, READ_ALL)
                    .await
                    .map_err(fail("get"))?
                    .ok_or("page")?
                    .bytes
                    .to_vec();
                let last = b.len() - 2;
                b[last] ^= 1;
                Bytes::from(b)
            },
            |e| {
                matches!(
                    e,
                    ConsumeError::ChecksumMismatch {
                        what: "manifest page",
                        ..
                    }
                )
            },
        ),
        (
            "part flipped",
            part_key.clone(),
            original_part.clone(),
            part_bytes(&fingerprint, "R1"),
            |e| matches!(e, ConsumeError::ChecksumMismatch { what: "part", .. }),
        ),
        (
            "part truncated",
            part_key.clone(),
            original_part.clone(),
            part_bytes(&fingerprint, "r"),
            |e| matches!(e, ConsumeError::SizeMismatch { what: "part", .. }),
        ),
        (
            "part grown",
            part_key.clone(),
            original_part.clone(),
            Bytes::from(vec![b'x'; 1 << 16]),
            |e| matches!(e, ConsumeError::SizeMismatch { what: "part", .. }),
        ),
    ];
    for (what, key, original, corrupted, check) in cases {
        replace(env.store, &key, corrupted).await?;
        let result = env.read_partition(exec, &good).await;
        replace(env.store, &key, original).await?;
        expect(what, result, check)?;
    }
    env.store.delete(&part_key).await.map_err(fail("delete"))?;
    let result = env.read_partition(exec, &good).await;
    replace(env.store, &part_key, original_part).await?;
    expect("part missing", result, |e| {
        matches!(e, ConsumeError::Missing { what: "part", .. })
    })?;
    ensure!(
        env.read_partition(exec, &good)
            .await
            .map_err(fail("restored"))?
            .len()
            == 2,
        "restore"
    );

    // A part whose bytes declare another schema, inside a valid receipt.
    let og = c
        .begin_attempt(exec, "other", "o")
        .await
        .map_err(fail("begin o"))?;
    let oid = og.identity("inv-1");
    let mut writer = AttemptWriter::for_sink(
        env.store,
        oid.clone(),
        &env.sink(&fingerprint),
        &env.root,
        WriterOptions::default(),
    )
    .map_err(fail("writer"))?;
    writer
        .write_part(0, None, 1, part_bytes(&schema("b"), "wrong-schema"))
        .await
        .map_err(fail("part"))?;
    let oreceipt = writer.finish().await.map_err(fail("finish"))?;
    // Acceptance reads every part and refuses the winner before freezing it.
    expect(
        "accept wrong schema",
        c.accept(&oid, &oreceipt).await,
        |e| {
            matches!(
                e,
                CoordError::Rejected(VerifyError::SchemaMismatch { what: "part", .. })
            )
        },
    )?;
    ensure!(
        c.task_record(exec, "other", "o")
            .await
            .map_err(fail("record"))?
            .winner
            .is_none(),
        "a winner was frozen"
    );
    // A consumer still checks schemas itself: accept through a coordinator whose inspector is
    // wrong (verification bypassed), and the consumer's own inspector refuses the part.
    let lenient = Lenient(fingerprint.clone());
    env.coordinator_with(env.store, &lenient)
        .accept(&oid, &oreceipt)
        .await
        .map_err(fail("lenient accept"))?;
    let oseal = c.seal_stage(exec, "other").await.map_err(fail("seal o"))?;
    expect(
        "part schema",
        env.read_partition(exec, &env.input("other", 0, &oseal))
            .await,
        |e| matches!(e, ConsumeError::SchemaMismatch { what: "part", .. }),
    )?;

    // The coordinator refuses receipts that do not match what was reported or planned.
    let exec2 = "corrupt-accept";
    env.setup(exec2, &[("scan", &["t"])]).await?;
    let g = c
        .begin_attempt(exec2, "scan", "t")
        .await
        .map_err(fail("begin"))?;
    let id = g.identity("inv-1");
    let r = write(env, &id, &[(0, "x")], 4)
        .await
        .map_err(fail("write"))?;
    let mut wrong = r.clone();
    wrong.receipt.checksum = crate::checksum::checksum(b"nope");
    expect("receipt checksum", c.accept(&id, &wrong).await, |e| {
        matches!(e, CoordError::Rejected(_))
    })?;
    let mut wrong = r.clone();
    wrong.totals.rows += 1;
    expect("receipt totals", c.accept(&id, &wrong).await, |e| {
        matches!(e, CoordError::Rejected(_))
    })?;
    let id_b = g.identity("inv-b");
    let rb = write_on(env.store, env, &id_b, &[(0, "x")], 4, "b")
        .await
        .map_err(fail("write b"))?;
    expect("receipt schema", c.accept(&id_b, &rb).await, |e| {
        matches!(e, CoordError::Rejected(_))
    })?;
    let id_c = g.identity("inv-c");
    expect(
        "receipt missing",
        c.accept(&id_c, &{
            let mut m = r.clone();
            m.receipt.key = env.root.receipt(&id_c).map_err(fail("key"))?.object_key;
            m
        })
        .await,
        |e| {
            matches!(
                e,
                CoordError::Rejected(VerifyError::Missing {
                    what: "receipt",
                    ..
                })
            )
        },
    )?;
    c.accept(&id, &r).await.map_err(fail("accept good"))?;
    Ok(())
}

/// Stages whose tasks all wrote nothing seal; a stage with an unaccepted task does not.
pub async fn empty_stages<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "empty";
    env.setup(
        exec,
        &[("scan", &["e0", "e1", "e2"]), ("partial", &["x", "y"])],
    )
    .await?;
    let c = env.coordinator();
    for task in ["e0", "e1", "e2"] {
        let id = c
            .begin_attempt(exec, "scan", task)
            .await
            .map_err(fail("begin"))?
            .identity("inv-1");
        let r = write(env, &id, &[], 4).await.map_err(fail("write"))?;
        c.accept(&id, &r).await.map_err(fail("accept"))?;
    }
    let seal = c.seal_stage(exec, "scan").await.map_err(fail("seal"))?;
    let reader = SealedInput::open(
        env.store,
        &env.input("scan", 0, &seal),
        exec,
        PLAN,
        &env.root,
    )
    .await
    .map_err(fail("open"))?;
    ensure!(
        reader.seal().totals.tasks == 3 && reader.seal().totals.parts == 0,
        "{:?}",
        reader.seal().totals
    );
    ensure!(
        reader.parts().next().await.map_err(fail("next"))?.is_none(),
        "parts in an empty stage"
    );
    let x = c
        .begin_attempt(exec, "partial", "x")
        .await
        .map_err(fail("begin x"))?
        .identity("inv-1");
    let rx = write(env, &x, &[(1, "x")], 4)
        .await
        .map_err(fail("write x"))?;
    c.accept(&x, &rx).await.map_err(fail("accept x"))?;
    expect(
        "incomplete",
        c.seal_stage(exec, "partial").await,
        |e| matches!(e, CoordError::StageIncomplete { missing: 1, examples } if examples == &["y".to_string()]),
    )?;
    let y = c
        .begin_attempt(exec, "partial", "y")
        .await
        .map_err(fail("begin y"))?
        .identity("inv-1");
    let ry = write(env, &y, &[], 4).await.map_err(fail("write y"))?;
    c.accept(&y, &ry).await.map_err(fail("accept y"))?;
    c.seal_stage(exec, "partial")
        .await
        .map_err(fail("seal partial"))?;
    let published = c
        .publish(exec, "scan", &seal)
        .await
        .map_err(fail("publish"))?;
    ensure!(
        matches!(published.state, ExecutionStateV3::Published { .. }),
        "{published:?}"
    );
    Ok(())
}

/// GC deletes losers and superseded fences once the task's latest lease (plus the skew
/// allowance) has expired; it keeps winners, records, seals, attempts that may still win,
/// unplanned tasks' objects and anything non-canonical, and a dry run deletes nothing.
pub async fn gc_protects_winners<S: CommitStore + ?Sized>(env: &Env<'_, S>) -> Scenario {
    let exec = "gc";
    env.setup(exec, &[("scan", &["w", "s", "p"])]).await?;
    let c = env.coordinator();
    // w: winner inv-a and loser inv-b at fence 1.
    let gw = c
        .begin_attempt(exec, "scan", "w")
        .await
        .map_err(fail("begin w"))?;
    let (wa, wb) = (gw.identity("inv-a"), gw.identity("inv-b"));
    let rwa = write(env, &wa, &[(0, "wa0"), (1, "wa1")], 1)
        .await
        .map_err(fail("write wa"))?;
    write(env, &wb, &[(0, "wb0"), (1, "wb1")], 1)
        .await
        .map_err(fail("write wb"))?;
    c.accept(&wa, &rwa).await.map_err(fail("accept wa"))?;
    // s: fence 1 superseded by fence 2, which wins.
    let s1 = c
        .begin_attempt(exec, "scan", "s")
        .await
        .map_err(fail("begin s1"))?
        .identity("inv-a");
    write(env, &s1, &[(2, "s1")], 4)
        .await
        .map_err(fail("write s1"))?;
    let s2 = c
        .begin_attempt(exec, "scan", "s")
        .await
        .map_err(fail("begin s2"))?
        .identity("inv-b");
    let rs2 = write(env, &s2, &[(2, "s2")], 4)
        .await
        .map_err(fail("write s2"))?;
    c.accept(&s2, &rs2).await.map_err(fail("accept s2"))?;
    // p: current fence, still running (a part, no receipt).
    let gp = c
        .begin_attempt(exec, "scan", "p")
        .await
        .map_err(fail("begin p"))?;
    let pid = gp.identity("inv-a");
    let fingerprint = schema("a");
    let mut pw = AttemptWriter::for_sink(
        env.store,
        pid.clone(),
        &env.sink(&fingerprint),
        &env.root,
        WriterOptions::default(),
    )
    .map_err(fail("writer p"))?;
    pw.write_part(3, None, 1, part_bytes(&fingerprint, "p0"))
        .await
        .map_err(fail("part p"))?;
    // Not ours: an unplanned task's attempt and a stray object under a planned task.
    let ghost = identity(exec, "scan", "ghost", 1, "inv-g");
    write(env, &ghost, &[(0, "ghost")], 4)
        .await
        .map_err(fail("write ghost"))?;
    let stray = format!(
        "{}stray.bin",
        env.root.attempt_prefix(&wb).map_err(fail("prefix"))?
    );
    env.store
        .put_if_absent(&stray, Bytes::from_static(b"stray"))
        .await
        .map_err(fail("stray"))?;

    let prefix = |id: &TaskIdentityV3| env.root.attempt_prefix(id).map_err(fail("prefix"));
    let collectable = [prefix(&wb)?, prefix(&s1)?];
    let stage_prefix = env
        .root
        .stage_prefix(exec, "scan")
        .map_err(fail("stage prefix"))?;
    let before = env.store.list(&stage_prefix).await.map_err(fail("list"))?;
    let expected: Vec<String> = {
        let mut keys: Vec<String> = before
            .iter()
            .map(|o| o.key.clone())
            .filter(|k| collectable.iter().any(|p| k.starts_with(p.as_str())) && *k != stray)
            .collect();
        keys.sort();
        keys
    };
    // w/inv-b: 2 parts, 2 pages, receipt; s fence 1: 1 part, 1 page, receipt.
    ensure!(
        expected.len() == 5 + 3,
        "{} collectable objects",
        expected.len()
    );
    let options = GcOptions {
        max_clock_skew_ms: 1_000,
        dry_run: false,
    };
    // Within the lease nothing is deleted.
    let leased = sweep_stage(env.store, &env.root, env.clock, exec, "scan", options)
        .await
        .map_err(fail("leased sweep"))?;
    ensure!(
        leased.deleted.is_empty() && leased.leased == expected.len(),
        "{leased:?}"
    );
    let later = Shifted {
        base: env.clock,
        by_ms: LEASE_MS + 2_000,
    };
    let dry = sweep_stage(
        env.store,
        &env.root,
        &later,
        exec,
        "scan",
        GcOptions {
            dry_run: true,
            ..options
        },
    )
    .await
    .map_err(fail("dry sweep"))?;
    ensure!(dry.dry_run && dry.deleted == expected, "dry run {dry:?}");
    ensure!(
        env.store
            .list(&stage_prefix)
            .await
            .map_err(fail("list"))?
            .len()
            == before.len(),
        "a dry run deleted objects"
    );
    let swept = sweep_stage(env.store, &env.root, &later, exec, "scan", options)
        .await
        .map_err(fail("sweep"))?;
    ensure!(swept.deleted == expected, "swept {swept:?}");
    ensure!(
        swept.pending == 1 && swept.foreign == 4,
        "pending p0; foreign ghost x3 and the stray: {swept:?}"
    );
    let after = env.store.list(&stage_prefix).await.map_err(fail("list"))?;
    ensure!(
        after.len() == before.len() - expected.len(),
        "{} left",
        after.len()
    );
    for kept in [prefix(&wa)?, prefix(&s2)?, prefix(&ghost)?] {
        ensure!(
            before
                .iter()
                .filter(|o| o.key.starts_with(kept.as_str()))
                .count()
                == after
                    .iter()
                    .filter(|o| o.key.starts_with(kept.as_str()))
                    .count(),
            "objects under {kept} were deleted"
        );
    }
    ensure!(
        after.iter().any(|o| o.key == stray),
        "a non-canonical object was deleted"
    );
    // The running attempt finishes, wins, and the stage seals and reads in full.
    let rp = pw.finish().await.map_err(fail("finish p"))?;
    c.accept(&pid, &rp).await.map_err(fail("accept p"))?;
    let seal = c.seal_stage(exec, "scan").await.map_err(fail("seal"))?;
    let again = sweep_stage(env.store, &env.root, &later, exec, "scan", options)
        .await
        .map_err(fail("sweep sealed"))?;
    ensure!(again.deleted.is_empty() && again.pending == 0, "{again:?}");
    let mut rows = Vec::new();
    for partition in 0..PARTITIONS {
        rows.extend(
            env.read_partition(exec, &env.input("scan", partition, &seal))
                .await
                .map_err(fail("read"))?,
        );
    }
    rows.sort();
    let payloads: Vec<&str> = rows.iter().map(|r| r.2.as_str()).collect();
    ensure!(payloads == ["p0", "s2", "wa0", "wa1"], "{payloads:?}");
    // A stage the execution never registered is not swept at all.
    let unplanned = identity(exec, "unplanned", "t", 1, "inv-1");
    write(env, &unplanned, &[(0, "x")], 4)
        .await
        .map_err(fail("write unplanned"))?;
    expect(
        "unregistered stage",
        sweep_stage(env.store, &env.root, &later, exec, "unplanned", options).await,
        |e| matches!(e, crate::gc::GcError::NotOwned(_)),
    )?;
    Ok(())
}
