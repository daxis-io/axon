//! Seals hand-written exchange parts through the commit protocol with an inspector that only
//! reads part headers and vouches for the stage's fingerprint, so the join's own checks are what
//! refuse bad inputs, and builds the join envelope of partition [`PARTITION`].
#![allow(dead_code)]
use std::sync::Arc;

use axon_join_task::{execute_run_partition, JoinMetrics, JoinOptions};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{
    AttemptWriter, CommitStore, Coordinator, CoordinatorOptions, PartInspector, WriterOptions,
};
use axon_scan_leaf::export::join_output_schema;
use axon_scan_leaf::export::row_exchange::encode_part;
use axon_scan_task::v3::*;
use axon_scan_task::{partition_of, KeyHashV2, LeafErrorKindV1, ScalarV1};
use bytes::Bytes;

pub const ROOT: &str = "s3://exchange/join/";
pub const PLAN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
pub const P: u32 = 4;
pub const PARTITION: u32 = 2;

pub fn spec(fields: &[(&str, RowTypeV3)], key: &str) -> RowExchangeSpecV3 {
    let key_type = JoinKeyTypeV3::coerce(&fields.iter().find(|f| f.0 == key).unwrap().1).unwrap();
    RowExchangeSpecV3 {
        fields: fields
            .iter()
            .map(|(name, t)| RowFieldV3 {
                name: name.to_string(),
                nullable: true,
                data_type: t.clone(),
            })
            .collect(),
        key_columns: vec![key.into()],
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types: vec![key_type],
            num_partitions: P,
        },
    }
}

/// `n` keys hashing to `partition` (each repeated `repeat` times).
pub fn keys(partition: u32, n: usize, repeat: usize) -> Vec<i64> {
    (0i64..)
        .filter(|k| partition_of(&[ScalarV1::Int64(*k)], P) == partition)
        .take(n)
        .flat_map(|k| std::iter::repeat_n(k, repeat))
        .collect()
}

/// Reads only the part header's fingerprint claim and vouches for the stage's fingerprint, so
/// acceptance lets through whatever the join must refuse itself.
struct Lenient(String);

impl PartInspector for Lenient {
    fn schema_fingerprint(&self, _codec: PartCodecV3, _bytes: &[u8]) -> Result<String, String> {
        Ok(self.0.clone())
    }
}

/// One part to seal: its partition, the rows its manifest entry records, and its bytes.
pub struct Part {
    pub partition: u32,
    pub rows: u64,
    pub bytes: Bytes,
}

pub fn part(spec: &RowExchangeSpecV3, batch: arrow_array::RecordBatch) -> Part {
    Part {
        partition: PARTITION,
        rows: batch.num_rows() as u64,
        bytes: encode_part(spec, PARTITION, &[batch]).unwrap(),
    }
}

pub struct Case {
    pub store: Arc<dyn CommitStore>,
    pub root: OutputRootV3,
    pub envelope: TaskEnvelopeV3,
}

/// Changes an exchange stage's registered plan and its writer's sink before it is sealed (to
/// seal a stage that disagrees with the join's spec).
pub type Tweak<'a> = &'a dyn Fn(&str, &mut StagePlanV3, &mut SinkSpecV3);

pub fn no_tweak(_: &str, _: &mut StagePlanV3, _: &mut SinkSpecV3) {}

/// Starts execution `id`, seals a left and a right exchange stage of `left_parts` and
/// `right_parts` (one task each), registers the join stage, and returns the join envelope of
/// partition [`PARTITION`].
pub async fn seal(
    id: &str,
    spec: &HashJoinSpecV3,
    left_parts: Vec<Part>,
    right_parts: Vec<Part>,
    limits: HashJoinLimitsV3,
    tweak: Tweak<'_>,
) -> Case {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let root = OutputRootV3::parse(ROOT).unwrap();
    let clock = axon_object_commit::clock::SystemClock;
    let (_, output_fingerprint) = join_output_schema(spec).unwrap();
    let output_partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: spec.output_key_columns(),
            num_partitions: P,
        },
    };
    let exchange_limits = SinkLimitsV3 {
        max_parts: 100_000,
        max_open_partitions: 8,
        max_bytes: 1 << 34,
    };
    let sink = |side: &RowExchangeSpecV3| SinkSpecV3 {
        output: OutputKindV3::RowExchange,
        output_root: ROOT.into(),
        partitioning: side.partitioning(),
        schema_fingerprint: side.fingerprint(),
        part_target_bytes: 1 << 20,
        limits: exchange_limits.clone(),
    };
    let plan = |stage: &str, side: Option<&RowExchangeSpecV3>| StagePlanV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: id.into(),
        plan_digest: PLAN.into(),
        stage_id: stage.into(),
        output_root: ROOT.into(),
        output: if side.is_some() {
            OutputKindV3::RowExchange
        } else {
            OutputKindV3::ParquetExport
        },
        schema_fingerprint: side
            .map(RowExchangeSpecV3::fingerprint)
            .unwrap_or_else(|| output_fingerprint.clone()),
        partitioning: side
            .map(RowExchangeSpecV3::partitioning)
            .unwrap_or_else(|| output_partitioning.clone()),
        limits: exchange_limits.clone(),
        tasks: match side {
            Some(_) => vec![PlannedTaskV3 {
                task_id: "t".into(),
                output_partition: None,
            }],
            None => (0..P)
                .map(|p| PlannedTaskV3 {
                    task_id: format!("join-{p:05}"),
                    output_partition: Some(p),
                })
                .collect(),
        },
    };
    let mut seals = Vec::new();
    for (stage, side, parts) in [
        ("left", &spec.left, left_parts),
        ("right", &spec.right, right_parts),
    ] {
        let inspector = Lenient(side.fingerprint());
        let coordinator = Coordinator::new(
            store.as_ref(),
            root.clone(),
            &clock,
            &inspector,
            CoordinatorOptions::new(format!("test-{stage}")),
        );
        let mut stage_sink = sink(side);
        if stage == "left" {
            coordinator
                .start_execution(id, PLAN, u64::MAX / 4)
                .await
                .unwrap();
            for (s, exchange) in [
                ("left", Some(&spec.left)),
                ("right", Some(&spec.right)),
                ("join", None),
            ] {
                let mut stage_plan = plan(s, exchange);
                let mut ignored = sink(&spec.left);
                tweak(s, &mut stage_plan, &mut ignored);
                coordinator.register_stage(&stage_plan).await.unwrap();
            }
        }
        let mut ignored = plan(stage, Some(side));
        tweak(stage, &mut ignored, &mut stage_sink);
        let fence = coordinator
            .begin_attempt(id, stage, "t")
            .await
            .unwrap()
            .fence;
        let identity = TaskIdentityV3 {
            execution_id: id.into(),
            plan_digest: PLAN.into(),
            stage_id: stage.into(),
            task_id: "t".into(),
            fence,
            invocation_id: "i".into(),
        };
        let mut writer = AttemptWriter::for_sink(
            store.as_ref(),
            identity.clone(),
            &stage_sink,
            &root,
            WriterOptions::default(),
        )
        .unwrap();
        for p in parts {
            writer
                .write_part(p.partition, None, p.rows, p.bytes)
                .await
                .unwrap();
        }
        let receipt = writer.finish().await.unwrap();
        coordinator.accept(&identity, &receipt).await.unwrap();
        seals.push(coordinator.seal_stage(id, stage).await.unwrap());
    }
    let input =
        |port: u32, stage: &str, side: &RowExchangeSpecV3, seal: &ObjectRefV3| SealedInputRefV3 {
            port,
            input_root: ROOT.into(),
            stage_id: stage.into(),
            partition: PARTITION,
            schema_fingerprint: side.fingerprint(),
            seal: seal.clone(),
        };
    let envelope = TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: id.into(),
            plan_digest: PLAN.into(),
            stage_id: "join".into(),
            task_id: format!("join-{PARTITION:05}"),
            fence: 1,
            invocation_id: "i".into(),
        },
        deadline_at_ms: u64::MAX / 4,
        task: TaskKindV3::RunPartition {
            inputs: vec![
                input(0, "left", &spec.left, &seals[0]),
                input(1, "right", &spec.right, &seals[1]),
            ],
            output_partition: Some(PARTITION),
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: ROOT.into(),
                partitioning: output_partitioning,
                schema_fingerprint: output_fingerprint,
                part_target_bytes: 1 << 20,
                limits: SinkLimitsV3 {
                    max_parts: 100_000,
                    max_open_partitions: 1,
                    max_bytes: 1 << 34,
                },
            },
            operator: OperatorSpecV3::HashJoin {
                spec: Box::new(spec.clone()),
                partition: PARTITION,
                limits,
            },
        },
    };
    envelope.validate().unwrap();
    Case {
        store,
        root,
        envelope,
    }
}

/// Runs the join; returns its output rows or its error kind and message (after checking that a
/// failed invocation left no receipt), and its metrics.
pub async fn run_with(
    case: &Case,
    options: JoinOptions,
) -> (Result<u64, (LeafErrorKindV1, String)>, JoinMetrics) {
    let outcome = execute_run_partition(
        &case.envelope,
        case.store.as_ref(),
        &case.root,
        &axon_scan_leaf::ManualClock::new(1),
        options,
    )
    .await
    .unwrap();
    let receipt = case
        .root
        .receipt(&case.envelope.identity)
        .unwrap()
        .object_key;
    let stored = case.store.get(&receipt, 1 << 20).await.unwrap();
    let result = match outcome.result.outcome {
        Ok(TaskOutputV3::ObjectsWritten { receipt }) => {
            assert!(stored.is_some());
            Ok(receipt.totals.rows)
        }
        Err(e) => {
            assert!(stored.is_none(), "a failed join wrote no receipt");
            Err((e.kind, e.message))
        }
    };
    (result, outcome.metrics)
}

pub fn corrupt(r: Result<u64, (LeafErrorKindV1, String)>, needle: &str) {
    let (kind, message) = r.expect_err("refused");
    assert_eq!(kind, LeafErrorKindV1::Corrupt, "{message}");
    assert!(message.contains(needle), "{needle:?} in {message}");
}
