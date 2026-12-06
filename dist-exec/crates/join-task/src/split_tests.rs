//! Probe-split part identities: for every split count 2..=16, the sub-tasks' probe readers read
//! exactly the partition's probe parts between them, each once (by key, not by totals), over a
//! sealed exchange of several winners with multi-page manifests, a losing attempt whose parts
//! must never be read, and parts of other partitions interleaved; a retried sub-task reads the
//! same parts again.
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{
    AttemptWriter, CommitStore, Coordinator, CoordinatorOptions, WriterOptions,
};
use axon_scan_leaf::export::row_exchange::encode_part;
use axon_scan_leaf::export::{exchange_schema, RowExchangePartInspector};
use axon_scan_task::v3::*;

use super::*;
use crate::test_common::{keys, spec, PARTITION, PLAN, ROOT};

const EXECUTION: &str = "split-ids";

/// Seals a `probe` row exchange stage: three winners (`t0`, `t1`, `t2`), each writing 13 parts
/// (two of partition 0, eleven of [`PARTITION`]) under manifest pages of three entries (five
/// pages each); `t1`'s first attempt writes parts too but loses to its second. Returns the store,
/// the seal and the keys of every part of the losing attempt.
async fn sealed_probe(
    side: &RowExchangeSpecV3,
) -> (Arc<dyn CommitStore>, ObjectRefV3, BTreeSet<String>) {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let root = OutputRootV3::parse(ROOT).unwrap();
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = RowExchangePartInspector;
    let coordinator = Coordinator::new(
        store.as_ref(),
        root.clone(),
        &clock,
        &inspector,
        CoordinatorOptions::new("split-ids"),
    );
    let limits = SinkLimitsV3 {
        max_parts: 1000,
        max_open_partitions: 8,
        max_bytes: 1 << 30,
    };
    let sink = SinkSpecV3 {
        output: OutputKindV3::RowExchange,
        output_root: ROOT.into(),
        partitioning: side.partitioning(),
        schema_fingerprint: side.fingerprint(),
        part_target_bytes: 1 << 20,
        limits: limits.clone(),
    };
    coordinator
        .start_execution(EXECUTION, PLAN, u64::MAX / 4)
        .await
        .unwrap();
    coordinator
        .register_stage(&StagePlanV3 {
            contract_version: CONTRACT_VERSION_V3,
            execution_id: EXECUTION.into(),
            plan_digest: PLAN.into(),
            stage_id: "probe".into(),
            output_root: ROOT.into(),
            output: OutputKindV3::RowExchange,
            schema_fingerprint: side.fingerprint(),
            partitioning: side.partitioning(),
            limits,
            tasks: (0..3)
                .map(|t| PlannedTaskV3 {
                    task_id: format!("t{t}"),
                    output_partition: None,
                })
                .collect(),
        })
        .await
        .unwrap();
    let write = |task: String, fence: u64, invocation: &'static str| {
        let store = store.clone();
        let sink = sink.clone();
        let root = root.clone();
        async move {
            let identity = TaskIdentityV3 {
                execution_id: EXECUTION.into(),
                plan_digest: PLAN.into(),
                stage_id: "probe".into(),
                task_id: task,
                fence,
                invocation_id: invocation.into(),
            };
            let mut writer = AttemptWriter::for_sink(
                store.as_ref(),
                identity.clone(),
                &sink,
                &root,
                WriterOptions {
                    page_entries: 3,
                    retries: 3,
                },
            )
            .unwrap();
            let mut keys_written = BTreeSet::new();
            for j in 0..13u32 {
                let partition = if j % 5 == 4 { 0 } else { PARTITION };
                let values: Vec<i64> = keys(partition, 2 + j as usize % 3, 1);
                let batch = RecordBatch::try_new(
                    exchange_schema(side),
                    vec![Arc::new(Int64Array::from(values))],
                )
                .unwrap();
                let rows = batch.num_rows() as u64;
                let bytes = encode_part(side, partition, &[batch]).unwrap();
                let entry = writer
                    .write_part(partition, None, rows, bytes)
                    .await
                    .unwrap();
                keys_written.insert(entry.key);
            }
            (identity, writer.finish().await.unwrap(), keys_written)
        }
    };
    let mut losing = BTreeSet::new();
    for t in 0..3 {
        let task = format!("t{t}");
        let mut fence = coordinator
            .begin_attempt(EXECUTION, "probe", &task)
            .await
            .unwrap()
            .fence;
        if t == 1 {
            // A first attempt writes its parts, then loses to a second attempt (a retry).
            let (_, _, keys_written) = write(task.clone(), fence, "lost").await;
            losing = keys_written;
            fence = coordinator
                .begin_attempt(EXECUTION, "probe", &task)
                .await
                .unwrap()
                .fence;
        }
        let (identity, receipt, _) = write(task, fence, "won").await;
        coordinator.accept(&identity, &receipt).await.unwrap();
    }
    let seal = coordinator.seal_stage(EXECUTION, "probe").await.unwrap();
    (store, seal, losing)
}

#[tokio::test]
async fn probe_splits_read_every_part_of_the_partition_exactly_once_by_key() {
    let side = spec(&[("k", RowTypeV3::Int64)], "k");
    let (store, seal, losing) = sealed_probe(&side).await;
    assert_eq!(losing.len(), 13);
    let root = OutputRootV3::parse(ROOT).unwrap();
    let reference = SealedInputRefV3 {
        port: 1,
        input_root: ROOT.into(),
        stage_id: "probe".into(),
        partition: PARTITION,
        schema_fingerprint: side.fingerprint(),
        seal: seal.clone(),
    };
    let envelope = TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: EXECUTION.into(),
            plan_digest: PLAN.into(),
            stage_id: "join".into(),
            task_id: "join-00002".into(),
            fence: 1,
            invocation_id: "i".into(),
        },
        deadline_at_ms: u64::MAX / 4,
        task: TaskKindV3::RunPartition {
            operator: OperatorSpecV3::Noop,
            inputs: vec![reference.clone()],
            output_partition: None,
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: ROOT.into(),
                partitioning: PartitioningSpecV3::single(),
                schema_fingerprint: "0".repeat(64),
                part_target_bytes: 1 << 20,
                limits: SinkLimitsV3 {
                    max_parts: 1,
                    max_open_partitions: 1,
                    max_bytes: 1 << 20,
                },
            },
        },
    };
    let limits = HashJoinLimitsV3 {
        max_part_bytes: 1 << 20,
        max_build_bytes: 1 << 20,
        max_pool_bytes: 1 << 20,
        batch_rows: 1024,
        max_output_rows: 1 << 20,
        max_output_bytes: 1 << 20,
        max_buffered_bytes: 16 << 20,
    };
    let clock = axon_scan_leaf::ManualClock::new(1);
    let joiner = Joiner {
        task: &envelope,
        store: store.as_ref(),
        authorized: &root,
        clock: &clock,
        options: JoinOptions::default(),
        table: None,
    };
    let input = Input {
        name: "probe",
        spec: &side,
        reference: &reference,
    };
    let held = Held::default();
    let sealed = joiner
        .open(&input, &limits, &held, OutputKindV3::RowExchange)
        .await
        .unwrap();
    // The parts a reader of `split` reads, by key, in order.
    let read = |split: Option<ProbeSplitV3>| {
        let (joiner, input, sealed, held, limits) = (&joiner, &input, &sealed, &held, &limits);
        async move {
            let mut reader = PartReader::new(input, sealed, held, Role::Probe).with(split, None);
            let mut rows = 0u64;
            while let Some((decoded, _, _)) =
                joiner.next_part(&mut reader, held, limits).await.unwrap()
            {
                rows += decoded.rows;
            }
            (reader.ledger.iter().cloned().collect::<BTreeSet<_>>(), rows)
        }
    };
    let (all, all_rows) = read(None).await;
    // Three winners of eleven parts each in the partition (two of their 13 are partition 0's);
    // the losing attempt's parts are never read.
    assert_eq!(all.len(), 33);
    assert!(all.is_disjoint(&losing));
    for count in 2..=MAX_PROBE_SPLITS_V3 {
        let mut union = BTreeSet::new();
        let mut parts = 0;
        let mut rows = 0;
        for index in 0..count {
            let split = Some(ProbeSplitV3 { index, count });
            let (mine, mine_rows) = read(split).await;
            assert!(!mine.is_empty(), "{index}/{count} reads at least one part");
            assert!(
                union.is_disjoint(&mine),
                "{index}/{count} reads a part another sub-task read"
            );
            parts += mine.len();
            rows += mine_rows;
            union.extend(mine.iter().cloned());
            // A retried sub-task (a fresh invocation over the same seal) reads the same parts.
            if index == 1 {
                assert_eq!(read(split).await.0, mine, "{index}/{count} retried");
            }
        }
        assert_eq!(
            union, all,
            "count {count}: the union is the partition's probe parts"
        );
        assert_eq!(
            (parts, rows),
            (all.len(), all_rows),
            "count {count}: each part once"
        );
    }
    // Everything the passes charged was released.
    assert_eq!(held.ledgers.load(Ordering::Relaxed), 0);
    assert_eq!(held.probe.load(Ordering::Relaxed), 0);
}
