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
mod common;

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use axon_join_task::JoinOptions;
use axon_scan_leaf::export::row_exchange::{encode_part, exchange_schema};
use axon_scan_task::v3::*;
use axon_scan_task::{partition_of, LeafErrorKindV1, ScalarV1};
use bytes::Bytes;
use common::*;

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

async fn case(
    id: &str,
    left_parts: Vec<Part>,
    right_parts: Vec<Part>,
    limits: HashJoinLimitsV3,
) -> Case {
    seal(id, &join_spec(), left_parts, right_parts, limits, &no_tweak).await
}

async fn run(case: &Case) -> Result<u64, (LeafErrorKindV1, String)> {
    run_with(case, JoinOptions::default()).await.0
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

/// A stored seal that disagrees with the join's exchange spec (here, its routing) is a corrupt
/// stored input, not an invalid task: the task asked for the right thing.
#[tokio::test(flavor = "multi_thread")]
async fn a_seal_routed_otherwise_is_corrupt() {
    let reroute = |stage: &str, plan: &mut StagePlanV3, sink: &mut SinkSpecV3| {
        if stage == "left" {
            let other = PartitioningSpecV3 {
                version: PARTITIONING_VERSION_V3,
                scheme: PartitionSchemeV3::Hash {
                    hash: axon_scan_task::KeyHashV2::AxonKeyHashV1,
                    columns: vec!["a".into()],
                    num_partitions: P,
                },
            };
            plan.partitioning = other.clone();
            sink.partitioning = other;
        }
    };
    let case = seal(
        "rerouted",
        &join_spec(),
        vec![part(&left(), left_rows(&keys(PARTITION, 5, 1)))],
        vec![part(&right(), right_rows(&keys(PARTITION, 5, 1)))],
        limits(),
        &reroute,
    )
    .await;
    corrupt(run(&case).await, "partitioned");
}
