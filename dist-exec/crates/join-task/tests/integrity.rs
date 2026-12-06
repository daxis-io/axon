//! A `HashJoin` task fails closed on inputs that a lenient acceptance let through: a
//! wrong-partition row (on either side), a part declaring a foreign fingerprint, a part whose
//! rows are not its manifest entry's, and bytes changed after sealing are each a typed
//! `Corrupt`; a build partition over its admission budget is declined before any part is read,
//! and a build side over the DataFusion memory pool is a typed `LimitExceeded`. No failed
//! invocation leaves a receipt.
//!
//! Each case seals hand-written exchange parts through the commit protocol with an inspector
//! that only reads part headers and vouches for the stage's fingerprint, so the join's own
//! checks are what refuse them.
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use axon_join_task::{execute_run_partition, JoinOptions};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{
    AttemptWriter, CommitStore, Coordinator, CoordinatorOptions, PartInspector, WriterOptions,
};
use axon_scan_leaf::export::join_output_schema;
use axon_scan_leaf::export::row_exchange::{encode_part, exchange_schema};
use axon_scan_task::v3::*;
use axon_scan_task::{partition_of, KeyHashV2, LeafErrorKindV1, ScalarV1};
use bytes::Bytes;

const ROOT: &str = "s3://exchange/join/";
const PLAN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const P: u32 = 4;
const PARTITION: u32 = 2;

fn spec(fields: &[(&str, RowTypeV3)], key: &str) -> RowExchangeSpecV3 {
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

fn left() -> RowExchangeSpecV3 {
    spec(&[("k", RowTypeV3::Int64), ("a", RowTypeV3::Utf8)], "k")
}

fn right() -> RowExchangeSpecV3 {
    spec(&[("k", RowTypeV3::Int32), ("b", RowTypeV3::Utf8)], "k")
}

fn join_spec() -> HashJoinSpecV3 {
    HashJoinSpecV3 {
        join_type: JoinTypeV3::Inner,
        left: left(),
        right: right(),
        build_side: JoinSideV3::Right,
        output_names: vec!["lk".into(), "la".into(), "rk".into(), "rb".into()],
    }
}

/// `n` keys hashing to `partition` (each repeated `repeat` times).
fn keys(partition: u32, n: usize, repeat: usize) -> Vec<i64> {
    (0i64..)
        .filter(|k| partition_of(&[ScalarV1::Int64(*k)], P) == partition)
        .take(n)
        .flat_map(|k| std::iter::repeat_n(k, repeat))
        .collect()
}

fn left_rows(keys: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        exchange_schema(&left()),
        vec![
            Arc::new(Int64Array::from(keys.to_vec())),
            Arc::new(StringArray::from(
                keys.iter().map(|k| format!("a{k}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn right_rows(keys: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        exchange_schema(&right()),
        vec![
            Arc::new(arrow_array::Int32Array::from(
                keys.iter().map(|k| *k as i32).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                keys.iter().map(|k| format!("b{k}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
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
struct Part {
    partition: u32,
    rows: u64,
    bytes: Bytes,
}

fn part(spec: &RowExchangeSpecV3, batch: RecordBatch) -> Part {
    Part {
        partition: PARTITION,
        rows: batch.num_rows() as u64,
        bytes: encode_part(spec, PARTITION, &[batch]).unwrap(),
    }
}

struct Case {
    store: Arc<dyn CommitStore>,
    root: OutputRootV3,
    envelope: TaskEnvelopeV3,
}

fn limits() -> HashJoinLimitsV3 {
    HashJoinLimitsV3 {
        max_part_bytes: 16 << 20,
        max_build_bytes: 16 << 20,
        max_pool_bytes: 64 << 20,
        batch_rows: 1024,
        max_output_rows: 1 << 20,
        max_output_bytes: 1 << 30,
        max_buffered_bytes: 32 << 20,
    }
}

/// Starts execution `id`, seals a left and a right exchange stage of `left_parts` and
/// `right_parts` (one task each), registers the join stage, and returns the join envelope of
/// partition [`PARTITION`].
async fn case(
    id: &str,
    left_parts: Vec<Part>,
    right_parts: Vec<Part>,
    limits: HashJoinLimitsV3,
) -> Case {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let root = OutputRootV3::parse(ROOT).unwrap();
    let clock = axon_object_commit::clock::SystemClock;
    let spec = join_spec();
    let (_, output_fingerprint) = join_output_schema(&spec).unwrap();
    let output_partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: spec.output_key_columns(),
            num_partitions: P,
        },
    };
    let exchange_limits = SinkLimitsV3 {
        max_parts: 100,
        max_open_partitions: 8,
        max_bytes: 1 << 30,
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
        ("left", left(), left_parts),
        ("right", right(), right_parts),
    ] {
        let inspector = Lenient(side.fingerprint());
        let coordinator = Coordinator::new(
            store.as_ref(),
            root.clone(),
            &clock,
            &inspector,
            CoordinatorOptions::new(format!("test-{stage}")),
        );
        if stage == "left" {
            coordinator
                .start_execution(id, PLAN, u64::MAX / 4)
                .await
                .unwrap();
            for (s, side) in [
                ("left", Some(left())),
                ("right", Some(right())),
                ("join", None),
            ] {
                coordinator
                    .register_stage(&plan(s, side.as_ref()))
                    .await
                    .unwrap();
            }
        }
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
            &sink(&side),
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
                input(0, "left", &left(), &seals[0]),
                input(1, "right", &right(), &seals[1]),
            ],
            output_partition: Some(PARTITION),
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: ROOT.into(),
                partitioning: output_partitioning,
                schema_fingerprint: output_fingerprint,
                part_target_bytes: 1 << 20,
                limits: SinkLimitsV3 {
                    max_parts: 100,
                    max_open_partitions: 1,
                    max_bytes: 1 << 30,
                },
            },
            operator: OperatorSpecV3::HashJoin {
                spec: Box::new(spec),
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

/// Runs the join; returns its error kind and message, after checking that a failed invocation
/// left no receipt (a successful one returns `Ok` with its rows).
async fn run(case: &Case) -> Result<u64, (LeafErrorKindV1, String)> {
    let outcome = execute_run_partition(
        &case.envelope,
        case.store.as_ref(),
        &case.root,
        &axon_scan_leaf::ManualClock::new(1),
        JoinOptions::default(),
    )
    .await
    .unwrap();
    let receipt = case
        .root
        .receipt(&case.envelope.identity)
        .unwrap()
        .object_key;
    let stored = case.store.get(&receipt, 1 << 20).await.unwrap();
    match outcome.result.outcome {
        Ok(TaskOutputV3::ObjectsWritten { receipt }) => {
            assert!(stored.is_some());
            Ok(receipt.totals.rows)
        }
        Err(e) => {
            assert!(stored.is_none(), "a failed join wrote no receipt");
            Err((e.kind, e.message))
        }
    }
}

fn corrupt(r: Result<u64, (LeafErrorKindV1, String)>, needle: &str) {
    let (kind, message) = r.expect_err("refused");
    assert_eq!(kind, LeafErrorKindV1::Corrupt, "{message}");
    assert!(message.contains(needle), "{needle:?} in {message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn verified_inputs_join() {
    let l = keys(PARTITION, 20, 3);
    let r = keys(PARTITION, 10, 2);
    let case = case(
        "ok",
        vec![part(&left(), left_rows(&l))],
        vec![part(&right(), right_rows(&r))],
        limits(),
    )
    .await;
    // 10 shared keys x 3 left rows x 2 right rows.
    assert_eq!(run(&case).await.unwrap(), 60);
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_partition_rows_fail_closed_on_either_side() {
    let good_l = left_rows(&keys(PARTITION, 5, 1));
    let good_r = right_rows(&keys(PARTITION, 5, 1));
    // A probe part (left) holding a row of partition 1 under a header claiming partition 2.
    let mut stray = keys(PARTITION, 3, 1);
    stray.push(keys(1, 1, 1)[0]);
    let case_l = case(
        "stray-probe",
        vec![part(&left(), left_rows(&stray))],
        vec![part(&right(), good_r.clone())],
        limits(),
    )
    .await;
    corrupt(run(&case_l).await, "hashes to partition 1");
    // The same on the build side (right).
    let case_r = case(
        "stray-build",
        vec![part(&left(), good_l)],
        vec![part(&right(), right_rows(&stray))],
        limits(),
    )
    .await;
    corrupt(run(&case_r).await, "hashes to partition 1");
}

#[tokio::test(flavor = "multi_thread")]
async fn foreign_fingerprints_and_wrong_counts_fail_closed() {
    let r = part(&right(), right_rows(&keys(PARTITION, 5, 1)));
    // A left part written under another spec (another partition count, so another
    // fingerprint): the consumer refuses its declared fingerprint against the seal's.
    let mut foreign = left();
    foreign.routing.num_partitions = 8;
    let batch = left_rows(&[]);
    let foreign_rows: Vec<i64> = (0i64..)
        .filter(|k| partition_of(&[ScalarV1::Int64(*k)], 8) == PARTITION)
        .take(3)
        .collect();
    let bytes = encode_part(
        &foreign,
        PARTITION,
        &[
            RecordBatch::try_new(batch.schema(), left_rows(&foreign_rows).columns().to_vec())
                .unwrap(),
        ],
    )
    .unwrap();
    let case_f = case(
        "foreign",
        vec![Part {
            partition: PARTITION,
            rows: 3,
            bytes,
        }],
        vec![part(&right(), right_rows(&keys(PARTITION, 5, 1)))],
        limits(),
    )
    .await;
    corrupt(run(&case_f).await, "schema");
    // A part whose manifest entry records more rows than it holds.
    let mut short = part(&left(), left_rows(&keys(PARTITION, 4, 1)));
    short.rows = 5;
    let case_c = case("count", vec![short], vec![r], limits()).await;
    corrupt(run(&case_c).await, "its manifest entry 5");
}

#[tokio::test(flavor = "multi_thread")]
async fn bytes_changed_after_sealing_fail_closed() {
    let case = case(
        "tampered",
        vec![part(&left(), left_rows(&keys(PARTITION, 50, 2)))],
        vec![part(&right(), right_rows(&keys(PARTITION, 50, 1)))],
        limits(),
    )
    .await;
    // Flip one byte of the sealed left part (its manifest checksum is unchanged).
    let prefix = case.root.object_prefix();
    let listed = case
        .store
        .list(&format!("{prefix}tampered/left/"))
        .await
        .unwrap();
    let key = listed
        .iter()
        .find(|o| o.key.ends_with(".rows"))
        .unwrap()
        .key
        .clone();
    let mut bytes = case
        .store
        .get(&key, 1 << 30)
        .await
        .unwrap()
        .unwrap()
        .bytes
        .to_vec();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x01;
    case.store.delete(&key).await.unwrap();
    case.store
        .put_if_absent(&key, Bytes::from(bytes))
        .await
        .unwrap();
    corrupt(run(&case).await, "sealed input");
}

#[tokio::test(flavor = "multi_thread")]
async fn over_budget_build_sides_fail_typed_without_a_receipt() {
    let l = left_rows(&keys(PARTITION, 2000, 1));
    let r = right_rows(&keys(PARTITION, 2000, 4));
    let build = part(&right(), r.clone());
    // Admission: the build partition's manifest bytes over max_build_bytes; nothing is read and
    // no output part is written.
    let declined = case(
        "declined",
        vec![part(&left(), l.clone())],
        vec![build],
        HashJoinLimitsV3 {
            max_build_bytes: 1024,
            ..limits()
        },
    )
    .await;
    let (kind, message) = run(&declined).await.err().unwrap();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded);
    assert!(message.contains("declined at admission"), "{message}");
    let prefix = declined.root.object_prefix();
    assert!(declined
        .store
        .list(&format!("{prefix}declined/join/"))
        .await
        .unwrap()
        .is_empty());
    // The DataFusion pool below the build side's batches and hash table.
    let pool = case(
        "pool",
        vec![part(&left(), l)],
        vec![part(&right(), r)],
        HashJoinLimitsV3 {
            max_pool_bytes: 32 << 10,
            ..limits()
        },
    )
    .await;
    let (kind, message) = run(&pool).await.err().unwrap();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded);
    assert!(message.contains("memory pool"), "{message}");
}

/// Read budgets are caps, not corruption: a part over `max_part_bytes` is refused before it is
/// read, and the seals, receipts and pages are reserved at three times their declared size
/// before they are read, so a buffer that cannot hold them fails typed, with no receipt.
#[tokio::test(flavor = "multi_thread")]
async fn read_budgets_are_typed_caps() {
    let l = part(&left(), left_rows(&keys(PARTITION, 400, 1)));
    let r = part(&right(), right_rows(&keys(PARTITION, 400, 1)));
    let small_part = l.bytes.len() as u64 / 2;
    let case_p = case(
        "part-budget",
        vec![l],
        vec![r],
        HashJoinLimitsV3 {
            max_part_bytes: small_part,
            ..limits()
        },
    )
    .await;
    let (kind, message) = run(&case_p).await.expect_err("refused");
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("over max_part_bytes"), "{message}");
    // A buffer below three times the seals' declared size.
    let l = part(&left(), left_rows(&keys(PARTITION, 4, 1)));
    let r = part(&right(), right_rows(&keys(PARTITION, 4, 1)));
    let case_d = case(
        "doc-budget",
        vec![l],
        vec![r],
        HashJoinLimitsV3 {
            max_buffered_bytes: 1024,
            ..limits()
        },
    )
    .await;
    let (kind, message) = run(&case_d).await.expect_err("refused");
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(
        message.contains("seal") || message.contains("receipt"),
        "{message}"
    );
}
