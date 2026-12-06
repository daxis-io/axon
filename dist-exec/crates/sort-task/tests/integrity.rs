//! The sort operators refuse bad inputs themselves (the stages here are sealed through a
//! lenient acceptance): a run part whose rows violate the declared order, a run whose part
//! `n + 1` starts before part `n` ends, a part of another order (fingerprint), a run or input
//! task that is not a sealed winner, a wrong-partition exchange row (`Corrupt`), a run part over
//! a merge cursor's budget (`LimitExceeded`); no failed invocation leaves a receipt, and every
//! scratch directory is removed, after a spill, a failure or a kill.
mod common;

use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch};
use axon_scan_leaf::export::run_schema;
use axon_scan_task::v3::*;
use axon_scan_task::{partition_of, LeafErrorKindV1, ScalarV1};
use axon_sort_task::{SortFault, SortOptions};
use common::*;

fn fields() -> Vec<RowFieldV3> {
    vec![
        field("id", RowTypeV3::Int64),
        field("v", RowTypeV3::Float64),
    ]
}

fn run() -> SortedRunSpecV3 {
    SortedRunSpecV3 {
        fields: fields(),
        order: vec![asc("v"), asc("id")],
    }
}

fn rows(ids: &[i64], values: &[f64]) -> RecordBatch {
    RecordBatch::try_new(
        run_schema(&run()),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Float64Array::from(values.to_vec())),
        ],
    )
    .unwrap()
}

fn runs(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| s.to_string()).collect()
}

fn scratch_options(dir: &tempfile::TempDir) -> SortOptions {
    SortOptions {
        scratch_root: Some(dir.path().to_path_buf()),
        ..SortOptions::default()
    }
}

/// The scratch root holds nothing (`track_caller`: a failure names the step that leaked).
#[track_caller]
fn assert_clean(dir: &tempfile::TempDir) {
    let left: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
    assert!(left.is_empty(), "scratch left behind: {left:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_refuses_runs_that_break_their_declared_order() {
    let spec = run();
    let scratch = tempfile::tempdir().unwrap();
    let options = || scratch_options(&scratch);
    // In order: two runs of two parts each.
    let env = Env::new("ok").await;
    let seal = env
        .seal_runs(
            &spec,
            vec![
                (
                    "a".into(),
                    vec![
                        run_part(&spec, &[rows(&[1, 2], &[1.0, 2.0])]),
                        run_part(&spec, &[rows(&[3], &[3.0])]),
                    ],
                ),
                (
                    "b".into(),
                    vec![
                        run_part(&spec, &[rows(&[4], &[1.5])]),
                        run_part(&spec, &[rows(&[5, 6], &[2.5, 9.0])]),
                    ],
                ),
            ],
        )
        .await;
    let envelope = env
        .merge_envelope(&spec, &seal, &runs(&["a", "b"]), limits(1 << 20, 8 << 20))
        .await;
    let (result, metrics) = run_with(&env.store, &envelope, options()).await;
    assert_eq!(result.unwrap(), 6);
    assert_eq!((metrics.input_parts, metrics.input_tasks), (4, 2));

    // Run b's second part starts (1.0) before its first part ends (1.5).
    let env = Env::new("boundary").await;
    let seal = env
        .seal_runs(
            &spec,
            vec![
                ("a".into(), vec![run_part(&spec, &[rows(&[1], &[1.0])])]),
                (
                    "b".into(),
                    vec![
                        run_part(&spec, &[rows(&[4], &[1.5])]),
                        run_part(&spec, &[rows(&[5], &[1.0])]),
                    ],
                ),
            ],
        )
        .await;
    let envelope = env
        .merge_envelope(&spec, &seal, &runs(&["a", "b"]), limits(1 << 20, 8 << 20))
        .await;
    corrupt(
        run_with(&env.store, &envelope, options()).await.0,
        "starts before the end",
    );

    // A part whose own rows are out of order.
    let env = Env::new("inside").await;
    let seal = env
        .seal_runs(
            &spec,
            vec![(
                "a".into(),
                vec![run_part(&spec, &[rows(&[1, 2], &[2.0, 1.0])])],
            )],
        )
        .await;
    let envelope = env
        .merge_envelope(&spec, &seal, &runs(&["a"]), limits(1 << 20, 8 << 20))
        .await;
    corrupt(
        run_with(&env.store, &envelope, options()).await.0,
        "declared order",
    );

    // A part of another order (another fingerprint) inside a stage sealed as this run's.
    let mut other = run();
    other.order = vec![asc("id")];
    let env = Env::new("foreign").await;
    let seal = env
        .seal_runs(
            &spec,
            vec![(
                "a".into(),
                vec![run_part(&other, &[rows(&[1, 2], &[2.0, 1.0])])],
            )],
        )
        .await;
    let envelope = env
        .merge_envelope(&spec, &seal, &runs(&["a"]), limits(1 << 20, 8 << 20))
        .await;
    corrupt(
        run_with(&env.store, &envelope, options()).await.0,
        "fingerprint",
    );

    // A listed run that is not a sealed winner.
    let env = Env::new("missing").await;
    let seal = env
        .seal_runs(
            &spec,
            vec![("a".into(), vec![run_part(&spec, &[rows(&[1], &[1.0])])])],
        )
        .await;
    let envelope = env
        .merge_envelope(&spec, &seal, &runs(&["a", "z"]), limits(1 << 20, 8 << 20))
        .await;
    corrupt(
        run_with(&env.store, &envelope, options()).await.0,
        "no winner",
    );

    // A run part over a merge cursor's budget (64 KiB buffer, fan-in 2: 4 KiB parts).
    let env = Env::new("budget").await;
    let ids: Vec<i64> = (0..2000).collect();
    let values: Vec<f64> = ids.iter().map(|i| *i as f64).collect();
    let seal = env
        .seal_runs(
            &spec,
            vec![
                ("a".into(), vec![run_part(&spec, &[rows(&ids, &values)])]),
                ("b".into(), vec![run_part(&spec, &[rows(&[1], &[1.0])])]),
            ],
        )
        .await;
    let envelope = env
        .merge_envelope(&spec, &seal, &runs(&["a", "b"]), limits(1 << 20, 64 << 10))
        .await;
    let (kind, message) = run_with(&env.store, &envelope, options())
        .await
        .0
        .unwrap_err();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("per-cursor budget"), "{message}");
    assert_clean(&scratch);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sort_refuses_bad_exchange_inputs_and_cleans_its_scratch() {
    let scratch = tempfile::tempdir().unwrap();
    let input = exchange(fields(), "id", 2);
    let spec = run();
    // A row hashing to partition 1 inside a partition 0 part.
    let in_zero: Vec<i64> = (0..)
        .filter(|k| partition_of(&[ScalarV1::Int64(*k)], 2) == 0)
        .take(3)
        .collect();
    let in_one = (0..)
        .find(|k| partition_of(&[ScalarV1::Int64(*k)], 2) == 1)
        .unwrap();
    let env = Env::new("partition").await;
    let seal = env
        .seal_exchange(
            &input,
            vec![(
                "t0".into(),
                vec![exchange_part(
                    &input,
                    0,
                    rows(&[in_zero[0], in_one], &[1.0, 2.0]),
                )],
            )],
        )
        .await;
    let envelope = env
        .sort_envelope(
            &input,
            &seal,
            &["t0"],
            &spec,
            None,
            limits(1 << 20, 8 << 20),
        )
        .await;
    corrupt(
        run_with(&env.store, &envelope, scratch_options(&scratch))
            .await
            .0,
        "hashes to partition",
    );
    // A listed input task that is not a sealed winner.
    let env = Env::new("winner").await;
    let seal = env
        .seal_exchange(
            &input,
            vec![(
                "t0".into(),
                vec![exchange_part(&input, 0, rows(&in_zero, &[3.0, 2.0, 1.0]))],
            )],
        )
        .await;
    let envelope = env
        .sort_envelope(
            &input,
            &seal,
            &["t0", "t9"],
            &spec,
            None,
            limits(1 << 20, 8 << 20),
        )
        .await;
    corrupt(
        run_with(&env.store, &envelope, scratch_options(&scratch))
            .await
            .0,
        "no winner",
    );
    // Only the listed tasks are read: t1's rows are not in t0's run.
    let env = Env::new("disjoint").await;
    let seal = env
        .seal_exchange(
            &input,
            vec![
                (
                    "t0".into(),
                    vec![exchange_part(&input, 0, rows(&in_zero, &[3.0, 2.0, 1.0]))],
                ),
                (
                    "t1".into(),
                    vec![exchange_part(&input, 0, rows(&in_zero[..1], &[0.5]))],
                ),
            ],
        )
        .await;
    let envelope = env
        .sort_envelope(
            &input,
            &seal,
            &["t0"],
            &spec,
            None,
            limits(1 << 20, 8 << 20),
        )
        .await;
    let (result, metrics) = run_with(&env.store, &envelope, scratch_options(&scratch)).await;
    assert_eq!(result.unwrap(), 3);
    assert_eq!((metrics.input_tasks, metrics.input_rows), (1, 3));
    assert_clean(&scratch);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spilling_sort_cleans_its_scratch_after_success_and_after_a_kill() {
    let scratch = tempfile::tempdir().unwrap();
    let input = exchange(fields(), "id", 1);
    let spec = run();
    let env = Env::new("spill").await;
    let parts: Vec<Part> = (0..20)
        .map(|p| {
            let ids: Vec<i64> = (p * 1000..(p + 1) * 1000).collect();
            let values: Vec<f64> = ids.iter().map(|i| ((i * 7919) % 1000) as f64).collect();
            exchange_part(&input, 0, rows(&ids, &values))
        })
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let envelope = env
        .sort_envelope(
            &input,
            &seal,
            &["t0"],
            &spec,
            None,
            limits(64 << 10, 8 << 20),
        )
        .await;
    let (result, metrics) = run_with(&env.store, &envelope, scratch_options(&scratch)).await;
    assert_eq!(result.unwrap(), 20_000);
    assert!(
        metrics.spill_count > 0 && metrics.spilled_bytes > 0,
        "{metrics:?}"
    );
    assert!(metrics.peak_scratch_bytes > 0 || metrics.spilled_bytes > 0);
    assert!(metrics.output_parts > 1, "the run spans several parts");
    assert_clean(&scratch);
    // The same task killed after its first output part: no receipt, scratch removed.
    let env = Env::new("killed").await;
    let parts: Vec<Part> = (0..20)
        .map(|p| {
            let ids: Vec<i64> = (p * 1000..(p + 1) * 1000).collect();
            let values: Vec<f64> = ids.iter().map(|i| ((i * 7919) % 1000) as f64).collect();
            exchange_part(&input, 0, rows(&ids, &values))
        })
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let envelope = env
        .sort_envelope(
            &input,
            &seal,
            &["t0"],
            &spec,
            None,
            limits(64 << 10, 8 << 20),
        )
        .await;
    let (result, _) = run_with(
        &env.store,
        &envelope,
        SortOptions {
            fault: Some(SortFault::KillAfterOutputParts(1)),
            ..scratch_options(&scratch)
        },
    )
    .await;
    assert_eq!(result.unwrap_err().0, LeafErrorKindV1::Internal);
    assert_clean(&scratch);
    // A quota below the spill: typed LimitExceeded, scratch removed.
    let env = Env::new("quota").await;
    let parts: Vec<Part> = (0..20)
        .map(|p| {
            let ids: Vec<i64> = (p * 1000..(p + 1) * 1000).collect();
            let values: Vec<f64> = ids.iter().map(|i| ((i * 7919) % 1000) as f64).collect();
            exchange_part(&input, 0, rows(&ids, &values))
        })
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let envelope = env
        .sort_envelope(
            &input,
            &seal,
            &["t0"],
            &spec,
            None,
            SortLimitsV3 {
                max_scratch_bytes: 16 << 10,
                ..limits(64 << 10, 8 << 20)
            },
        )
        .await;
    let (kind, message) = run_with(&env.store, &envelope, scratch_options(&scratch))
        .await
        .0
        .unwrap_err();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("scratch quota"), "{message}");
    assert_clean(&scratch);
}

/// A sort killed mid-merge leaves no scratch behind, every time. Dropping its plan only aborts
/// DataFusion's spill readers (spawned tasks): they release their spill files and DataFusion's
/// working directory later, on a runtime worker, so a removal that does not wait for them races
/// their deletes (and a failed removal keeps the directory, marker and lock). Repeated to catch
/// the interleaving: `AXON_SORT_SCRATCH_STRESS=<n>` runs `n` kills (CI: a bounded default).
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_spilling_sort_never_leaves_its_scratch_behind() {
    let kills: usize = std::env::var("AXON_SORT_SCRATCH_STRESS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(24);
    let scratch = tempfile::tempdir().unwrap();
    let input = exchange(fields(), "id", 1);
    let spec = run();
    for kill in 0..kills {
        let env = Env::new(&format!("killed-{kill}")).await;
        let parts: Vec<Part> = (0..20)
            .map(|p| {
                let ids: Vec<i64> = (p * 1000..(p + 1) * 1000).collect();
                let values: Vec<f64> = ids.iter().map(|i| ((i * 7919) % 1000) as f64).collect();
                exchange_part(&input, 0, rows(&ids, &values))
            })
            .collect();
        let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
        let envelope = env
            .sort_envelope(
                &input,
                &seal,
                &["t0"],
                &spec,
                None,
                limits(64 << 10, 8 << 20),
            )
            .await;
        let (result, _) = run_with(
            &env.store,
            &envelope,
            SortOptions {
                fault: Some(SortFault::KillAfterOutputParts(1)),
                ..scratch_options(&scratch)
            },
        )
        .await;
        assert_eq!(result.unwrap_err().0, LeafErrorKindV1::Internal);
        let left: Vec<_> = std::fs::read_dir(scratch.path()).unwrap().collect();
        assert!(
            left.is_empty(),
            "kill {kill} of {kills}: scratch left behind: {left:?}"
        );
    }
}

/// One row too wide for its share of the pool is refused before DataFusion runs: a merge cursor's
/// share (`max_pool_bytes / (fan-in + 1) / 2`) and a sort batch's (`max_pool_bytes / 8`). A
/// window over a partition whose spill exceeds the scratch quota fails typed, scratch removed.
#[tokio::test(flavor = "multi_thread")]
async fn rows_too_wide_for_the_pool_and_window_quotas_fail_typed() {
    use arrow_array::StringArray;
    let scratch = tempfile::tempdir().unwrap();
    let wide_fields = vec![
        field("id", RowTypeV3::Int64),
        field("v", RowTypeV3::Float64),
        field("s", RowTypeV3::Utf8),
    ];
    let spec = SortedRunSpecV3 {
        fields: wide_fields.clone(),
        order: vec![asc("v"), asc("id")],
    };
    let wide = |ids: &[i64], width: usize| {
        RecordBatch::try_new(
            run_schema(&spec),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Float64Array::from(
                    ids.iter().map(|i| *i as f64).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(vec!["w".repeat(width); ids.len()])),
            ],
        )
        .unwrap()
    };
    // A merge of two runs, one holding a 20 KB row, under a 64 KiB pool (10.9 KB per cursor).
    let env = Env::new("wide-merge").await;
    let seal = env
        .seal_runs(
            &spec,
            vec![
                ("a".into(), vec![run_part(&spec, &[wide(&[1], 20_000)])]),
                ("b".into(), vec![run_part(&spec, &[wide(&[2], 10)])]),
            ],
        )
        .await;
    let envelope = env
        .merge_envelope(&spec, &seal, &runs(&["a", "b"]), limits(64 << 10, 8 << 20))
        .await;
    let (kind, message) = run_with(&env.store, &envelope, scratch_options(&scratch))
        .await
        .0
        .unwrap_err();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("share of the pool"), "{message}");
    // A sort of the same row under the same pool (8 KiB per batch).
    let input = exchange(wide_fields.clone(), "id", 1);
    let env = Env::new("wide-sort").await;
    let seal = env
        .seal_exchange(
            &input,
            vec![(
                "t0".into(),
                vec![exchange_part(&input, 0, wide(&[1], 20_000))],
            )],
        )
        .await;
    let envelope = env
        .sort_envelope(
            &input,
            &seal,
            &["t0"],
            &spec,
            None,
            limits(64 << 10, 8 << 20),
        )
        .await;
    let (kind, message) = run_with(&env.store, &envelope, scratch_options(&scratch))
        .await
        .0
        .unwrap_err();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("share of the pool"), "{message}");
    // A window whose hot partition spills past a 16 KiB scratch quota.
    let input = exchange(fields(), "id", 1);
    let env = Env::new("window-quota").await;
    let parts: Vec<Part> = (0..20)
        .map(|p| {
            let ids: Vec<i64> = (p * 1000..(p + 1) * 1000).collect();
            let values: Vec<f64> = ids.iter().map(|i| ((i * 7919) % 1000) as f64).collect();
            exchange_part(&input, 0, rows(&ids, &values))
        })
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let window = RowNumberSpecV3 {
        input: input.clone(),
        order: vec![asc("v")],
        ties: vec![asc("id")],
        output_name: "rn".into(),
    };
    let envelope = env
        .window_envelope(
            &window,
            &seal,
            0,
            SortLimitsV3 {
                max_scratch_bytes: 16 << 10,
                ..limits(64 << 10, 8 << 20)
            },
        )
        .await;
    let (kind, message) = run_with(&env.store, &envelope, scratch_options(&scratch))
        .await
        .0
        .unwrap_err();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("scratch quota"), "{message}");
    assert_clean(&scratch);
}
