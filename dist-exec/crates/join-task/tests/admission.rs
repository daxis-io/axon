//! Output admission: the output batch size is derived before DataFusion runs, in the same
//! accounting the output cap measures (each output array's overhead plus every row's bytes), and
//! a join that could not produce even a one-row batch within the output allowance is a typed
//! `LimitExceeded` before DataFusion runs. A partition with an empty side joins nothing, so it
//! skips that admission and publishes the empty result.
mod common;

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use axon_join_task::JoinOptions;
use axon_scan_leaf::export::row_exchange::exchange_schema;
use axon_scan_task::v3::*;
use axon_scan_task::LeafErrorKindV1;
use common::*;

/// Both sides `k bigint, v string`, the right side builds.
fn wide_spec() -> HashJoinSpecV3 {
    let side = || spec(&[("k", RowTypeV3::Int64), ("v", RowTypeV3::Utf8)], "k");
    HashJoinSpecV3 {
        join_type: JoinTypeV3::Inner,
        left: side(),
        right: side(),
        build_side: JoinSideV3::Right,
        output_names: vec!["lk".into(), "lv".into(), "rk".into(), "rv".into()],
    }
}

/// Both sides `k bigint` only, the right side builds.
fn key_spec() -> HashJoinSpecV3 {
    let side = || spec(&[("k", RowTypeV3::Int64)], "k");
    HashJoinSpecV3 {
        join_type: JoinTypeV3::Inner,
        left: side(),
        right: side(),
        build_side: JoinSideV3::Right,
        output_names: vec!["lk".into(), "rk".into()],
    }
}

/// One part of `rows` rows of key `key`, each with a `width`-byte value.
fn wide_part(key: i64, rows: usize, width: usize) -> Part {
    let side = wide_spec().left;
    let batch = RecordBatch::try_new(
        exchange_schema(&side),
        vec![
            Arc::new(Int64Array::from(vec![key; rows])),
            Arc::new(StringArray::from(vec!["v".repeat(width); rows])),
        ],
    )
    .unwrap();
    part(&side, batch)
}

/// One part of the given keys.
fn key_part(keys: &[i64]) -> Part {
    let side = key_spec().left;
    let batch = RecordBatch::try_new(
        exchange_schema(&side),
        vec![Arc::new(Int64Array::from(keys.to_vec()))],
    )
    .unwrap();
    part(&side, batch)
}

fn limits(max_buffered_bytes: u64, max_output_bytes: u64) -> HashJoinLimitsV3 {
    HashJoinLimitsV3 {
        max_part_bytes: 16 << 20,
        max_build_bytes: 64 << 20,
        max_pool_bytes: 64 << 20,
        batch_rows: 8192,
        max_output_rows: 1 << 20,
        max_output_bytes,
        max_buffered_bytes,
    }
}

fn refused_before_datafusion(
    label: &str,
    (result, metrics): (
        Result<u64, (LeafErrorKindV1, String)>,
        axon_join_task::JoinMetrics,
    ),
) {
    let (kind, message) = result.expect_err(label);
    eprintln!("{label}: {kind:?}: {message}");
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{label}: {message}");
    assert!(message.contains("cannot fit"), "{label}: {message}");
    // Nothing was joined: DataFusion never ran.
    assert_eq!(metrics.output_rows, 0, "{label}");
    assert_eq!(metrics.output_parts, 0, "{label}");
}

/// K1: one joined row of about 3 MiB fits the 4 MiB allowance (16 MiB / 4) once, but not in
/// both copies DataFusion holds with its indices: no batch size fits, so the join is refused
/// before DataFusion runs (it used to run with a one-row batch).
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_no_row_fits_is_refused_before_datafusion_runs() {
    let key = keys(PARTITION, 1, 1)[0];
    let l = limits(16 << 20, 8 << 20);
    let case = seal(
        "no-batch-fits",
        &wide_spec(),
        vec![wide_part(key, 1, 8)],
        vec![wide_part(key, 1, 3 << 20)],
        l,
        &no_tweak,
    )
    .await;
    refused_before_datafusion(
        "3 MiB row, 4 MiB allowance",
        run_with(&case, JoinOptions::default()).await,
    );
}

/// K2: the admission counts what the output cap counts, Arrow's per-array overhead included,
/// so one matching `bigint` key per side under a 64-byte output cap is refused at admission, not
/// after DataFusion materialized the row.
#[tokio::test(flavor = "multi_thread")]
async fn fixed_width_output_is_admitted_in_the_caps_accounting() {
    let key = keys(PARTITION, 1, 1)[0];
    let case = seal(
        "tiny-cap",
        &key_spec(),
        vec![key_part(&[key])],
        vec![key_part(&[key])],
        limits(32 << 20, 64),
        &no_tweak,
    )
    .await;
    refused_before_datafusion(
        "64-byte output cap",
        run_with(&case, JoinOptions::default()).await,
    );
    // Under a cap that admits a batch, the cap measures the same accounting: the join succeeds.
    let case = seal(
        "small-cap",
        &key_spec(),
        vec![key_part(&[key])],
        vec![key_part(&[key])],
        limits(32 << 20, 4096),
        &no_tweak,
    )
    .await;
    let (result, metrics) = run_with(&case, JoinOptions::default()).await;
    assert_eq!(result.expect("admitted"), 1);
    assert!(metrics.output_arrow_bytes <= 4096, "{metrics:?}");
}

/// K3: a partition with an empty side joins nothing: it skips the output admission (whatever
/// the caps) and publishes an empty result, after verifying every part of the other side.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_side_skips_output_admission() {
    let ks = keys(PARTITION, 50, 1);
    for (label, probe, build) in [
        ("empty build", vec![key_part(&ks)], vec![]),
        ("empty probe", vec![], vec![key_part(&ks)]),
    ] {
        let case = seal(
            &label.replace(' ', "-"),
            &key_spec(),
            probe,
            build,
            limits(32 << 20, 1),
            &no_tweak,
        )
        .await;
        let (result, metrics) = run_with(&case, JoinOptions::default()).await;
        assert_eq!(result.unwrap_or_else(|e| panic!("{label}: {e:?}")), 0);
        assert_eq!(metrics.output_parts, 0, "{label}");
        assert_eq!(
            metrics.build_rows + metrics.probe_rows,
            50,
            "{label}: verified"
        );
    }
}
