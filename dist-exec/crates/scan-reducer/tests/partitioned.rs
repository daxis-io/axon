use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use axon_scan_reducer::{
    concatenate_partitions, finalize_aggregates_v2, GroupReducerV2, PartitionReducer,
    PartitionedReducer, ReduceError, ReducerLimits,
};
use axon_scan_task::*;

fn metrics() -> LeafMetricsV1 {
    LeafMetricsV1 {
        rows_read: 0,
        rows_after_dv: 0,
        rows_after_filter: 0,
        bytes_fetched: 0,
        row_groups_read: 0,
        peak_buffered_bytes: 0,
    }
}

/// Group `k` with COUNT(*) = `n` and the distinct set `values` (Int64).
fn group(k: i64, n: u64, values: &[i64]) -> GroupStateV2 {
    let mut values: Vec<ScalarV1> = values.iter().map(|v| ScalarV1::Int64(*v)).collect();
    let enc = |v: &ScalarV1| {
        let mut b = Vec::new();
        key_hash::encode_value(v, &mut b);
        b
    };
    values.sort_by_key(enc);
    values.dedup();
    GroupStateV2 {
        keys: vec![ScalarV1::Int64(k)],
        states: vec![AggStateV2::Count(n), AggStateV2::CountDistinct { values }],
    }
}

/// A leaf result routing `groups` into `n` partitions.
fn result(task: &str, attempt: u32, n: u32, groups: Vec<GroupStateV2>) -> LeafResultV2 {
    let mut partitions: std::collections::BTreeMap<u32, Vec<GroupStateV2>> = Default::default();
    for g in groups {
        partitions
            .entry(partition_of(&g.keys, n))
            .or_default()
            .push(g);
    }
    LeafResultV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "q".into(),
        task_id: task.into(),
        attempt,
        outcome: Ok(LeafPayloadV2::PartitionedAggregates {
            num_partitions: n,
            partitions: partitions
                .into_iter()
                .map(|(partition, groups)| PartitionV2 { partition, groups })
                .collect(),
        }),
        metrics: metrics(),
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int32, true),
    ]))
}

fn spec() -> PartialAggSpecV2 {
    PartialAggSpecV2 {
        group_by: vec!["k".into()],
        aggs: vec![
            AggSpecV2 {
                func: AggFuncV2::CountStar,
                column: None,
                alias: "n".into(),
            },
            AggSpecV2 {
                func: AggFuncV2::CountDistinct,
                column: Some("v".into()),
                alias: "d".into(),
            },
        ],
    }
}

fn limits(max_groups: u64, max_distinct_values: u64) -> ReducerLimits {
    ReducerLimits {
        max_groups,
        max_distinct_values,
    }
}

fn sorted_rows(batch: &RecordBatch) -> Vec<(i64, i64, i64)> {
    let col = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
    };
    let mut rows: Vec<_> = (0..batch.num_rows())
        .map(|r| (col(0).value(r), col(1).value(r), col(2).value(r)))
        .collect();
    rows.sort();
    rows
}

fn finalize_all(parts: Vec<PartitionReducer>) -> (RecordBatch, Vec<u64>) {
    let mut batches = Vec::new();
    let mut peaks = Vec::new();
    for part in parts {
        let (batch, m) = part.finalize(schema(), &spec()).unwrap();
        peaks.push(m.peak_groups);
        batches.push(batch);
    }
    let out_schema = batches[0].schema();
    (concatenate_partitions(out_schema, &batches).unwrap(), peaks)
}

#[test]
fn distinct_sets_merge_exactly_and_respect_the_cap() {
    let mut r = GroupReducerV2::new(10, 6);
    r.add(group(1, 2, &[1, 2, 3])).unwrap();
    r.add(group(1, 3, &[3, 4, 256])).unwrap();
    assert_eq!(r.distinct_values(), 5);
    // One more distinct value fits; two do not, and the failed add changes nothing.
    assert!(matches!(
        r.add(group(1, 1, &[5, 6])),
        Err(ReduceError::DistinctLimit)
    ));
    assert_eq!(r.distinct_values(), 5);
    assert!(matches!(
        r.add(group(2, 1, &[7, 8])),
        Err(ReduceError::DistinctLimit)
    ));
    r.add(group(2, 1, &[7])).unwrap();
    let groups = r.into_groups();
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].states[0], AggStateV2::Count(5));
    let AggStateV2::CountDistinct { values } = &groups[0].states[1] else {
        panic!()
    };
    validate_distinct_values(values).unwrap();
    assert_eq!(values.len(), 5);
    // Mixed value types are rejected rather than counted.
    let mut r = GroupReducerV2::new(10, 100);
    r.add(group(1, 1, &[1])).unwrap();
    let mut other = group(1, 1, &[]);
    other.states[1] = AggStateV2::CountDistinct {
        values: vec![ScalarV1::Utf8("1".into())],
    };
    assert!(matches!(r.add(other), Err(ReduceError::IncompatibleState)));
    // Invalid (unsorted) sets fail validation.
    let mut bad = group(1, 1, &[]);
    bad.states[1] = AggStateV2::CountDistinct {
        values: vec![ScalarV1::Int64(1), ScalarV1::Int64(256)],
    };
    assert!(matches!(r.add(bad), Err(ReduceError::Invalid(_))));
}

#[test]
fn decimal256_average_sums_merge_with_checked_digits() {
    let avg = |value: &str| GroupStateV2 {
        keys: vec![],
        states: vec![AggStateV2::Avg {
            sum: Some(SumValueV2::Decimal256 {
                value: value.into(),
                precision: 76,
                scale: 2,
            }),
            count: 1,
        }],
    };
    let big = format!("5{}", "0".repeat(74)); // 75 digits
    let mut r = GroupReducerV2::new(1, 1);
    r.add(avg(&big)).unwrap();
    r.add(avg(&big)).unwrap(); // 10^75: 76 digits, fits
    let groups = r.into_groups();
    assert_eq!(
        groups[0].states[0],
        AggStateV2::Avg {
            sum: Some(SumValueV2::Decimal256 {
                value: format!("1{}", "0".repeat(75)),
                precision: 76,
                scale: 2
            }),
            count: 2
        }
    );
    let mut r = GroupReducerV2::new(1, 1);
    let nines = "9".repeat(76);
    r.add(avg(&nines)).unwrap();
    assert!(matches!(
        r.add(avg("1")),
        Err(ReduceError::ArithmeticOverflow)
    ));
}

#[test]
fn partitioned_reduction_is_exactly_once_per_task_and_matches_one_reducer() {
    let n = 8;
    // Two tasks with overlapping keys and distinct values.
    let a: Vec<_> = (0..50).map(|k| group(k, 1, &[k, k + 1])).collect();
    let b: Vec<_> = (25..75).map(|k| group(k, 2, &[k + 1, k + 2])).collect();
    let mut partitioned = PartitionedReducer::new("q", ["a", "b"], n, limits(100, 1000)).unwrap();
    partitioned.add(result("a", 0, n, a.clone())).unwrap();
    // Identical duplicates (an attempt retry) are accepted and add nothing.
    partitioned.add(result("a", 1, n, a.clone())).unwrap();
    partitioned.add(result("b", 0, n, b.clone())).unwrap();
    partitioned.add(result("b", 0, n, b.clone())).unwrap();
    let parts = partitioned.finish().unwrap();
    assert_eq!(parts.len(), n as usize);
    let input: u64 = parts.iter().map(|p| p.metrics().input_groups).sum();
    assert_eq!(input, 100, "each task's groups are merged once");
    let (batch, peaks) = finalize_all(parts);
    assert_eq!(peaks.iter().sum::<u64>(), 75);
    assert!(peaks.iter().all(|p| *p < 75));

    let mut single = GroupReducerV2::new(1000, 1000);
    for g in a.into_iter().chain(b) {
        single.add(g).unwrap();
    }
    let expected = finalize_aggregates_v2(schema(), &spec(), single.into_groups()).unwrap();
    assert_eq!(sorted_rows(&batch), sorted_rows(&expected));
    assert_eq!(batch.schema(), expected.schema());
    assert!(!batch.schema().field(2).is_nullable());
    // Key 30: COUNT(*) = 1 + 2, distinct {30, 31} ∪ {31, 32}.
    assert!(sorted_rows(&batch).contains(&(30, 3, 3)));
}

#[test]
fn partitioned_reduction_fails_closed() {
    let n = 4;
    let a = vec![group(1, 1, &[1])];
    // Conflicting attempt after release.
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(10, 10)).unwrap();
    p.add(result("a", 0, n, a.clone())).unwrap();
    assert!(matches!(
        p.add(result("a", 1, n, vec![group(1, 2, &[1])])),
        Err(ReduceError::ConflictingAttempt(_))
    ));
    assert!(matches!(p.finish(), Err(ReduceError::PreviousFailure)));
    // A missing task.
    let mut p = PartitionedReducer::new("q", ["a", "b"], n, limits(10, 10)).unwrap();
    p.add(result("a", 0, n, a.clone())).unwrap();
    assert!(matches!(p.finish(), Err(ReduceError::MissingTask(t)) if t == "b"));
    // Another partition count, an unpartitioned payload, a leaf failure.
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(10, 10)).unwrap();
    assert!(matches!(
        p.add(result("a", 0, 8, a.clone())),
        Err(ReduceError::IncompatibleState)
    ));
    assert!(matches!(p.finish(), Err(ReduceError::PreviousFailure)));
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(10, 10)).unwrap();
    let mut flat = result("a", 0, n, vec![]);
    flat.outcome = Ok(LeafPayloadV2::PartialAggregates { groups: a.clone() });
    assert!(matches!(p.add(flat), Err(ReduceError::IncompatibleState)));
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(10, 10)).unwrap();
    let mut failed = result("a", 0, n, vec![]);
    failed.outcome = Err(LeafErrorV1 {
        kind: LeafErrorKindV1::Io,
        message: "boom".into(),
    });
    assert!(matches!(p.add(failed), Err(ReduceError::Leaf(_))));
    // A group in the wrong partition is rejected by validation (and by a partition reducer).
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(10, 10)).unwrap();
    let mut wrong = result("a", 0, n, a.clone());
    if let Ok(LeafPayloadV2::PartitionedAggregates { partitions, .. }) = &mut wrong.outcome {
        partitions[0].partition = (partitions[0].partition + 1) % n;
    }
    assert!(matches!(p.add(wrong), Err(ReduceError::Invalid(_))));
    let home = partition_of(&a[0].keys, n);
    let mut part = PartitionReducer::new((home + 1) % n, n, limits(10, 10)).unwrap();
    assert!(matches!(
        part.add(a[0].clone()),
        Err(ReduceError::WrongPartition { expected, .. }) if expected == home
    ));
    assert!(PartitionedReducer::new("q", ["a"], 0, limits(1, 1)).is_err());
    assert!(PartitionedReducer::new("q", ["a"], 4097, limits(1, 1)).is_err());
}

#[test]
fn caps_apply_per_partition() {
    // 64 groups over 8 partitions with a per-partition cap of 16 groups: the total exceeds the
    // cap, no partition does.
    let n = 8;
    let groups: Vec<_> = (0..64).map(|k| group(k, 1, &[k])).collect();
    let max = (0..8u32)
        .map(|p| {
            groups
                .iter()
                .filter(|g| partition_of(&g.keys, n) == p)
                .count()
        })
        .max()
        .unwrap() as u64;
    assert!(max < 64);
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(max, max)).unwrap();
    p.add(result("a", 0, n, groups.clone())).unwrap();
    let (batch, peaks) = finalize_all(p.finish().unwrap());
    assert_eq!(batch.num_rows(), 64);
    assert_eq!(*peaks.iter().max().unwrap(), max);
    // One fewer than the busiest partition needs fails as that slice is merged, and poisons the
    // reducer.
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(max - 1, 1000)).unwrap();
    assert!(matches!(
        p.add(result("a", 0, n, groups.clone())),
        Err(ReduceError::GroupLimit)
    ));
    assert!(matches!(p.finish(), Err(ReduceError::PreviousFailure)));
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(1000, max - 1)).unwrap();
    assert!(matches!(
        p.add(result("a", 0, n, groups)),
        Err(ReduceError::DistinctLimit)
    ));
}

#[test]
fn global_aggregates_come_from_one_partition() {
    let n = 16;
    let spec = PartialAggSpecV2 {
        group_by: vec![],
        aggs: vec![AggSpecV2 {
            func: AggFuncV2::CountDistinct,
            column: Some("v".into()),
            alias: "d".into(),
        }],
    };
    let schema = schema();
    let finalize = |parts: Vec<PartitionReducer>| -> Vec<RecordBatch> {
        parts
            .into_iter()
            .map(|p| p.finalize(schema.clone(), &spec).unwrap().0)
            .collect()
    };
    // No task at all: exactly one default row (COUNT(DISTINCT) = 0).
    let p = PartitionedReducer::new("q", Vec::<String>::new(), n, limits(1, 1)).unwrap();
    let batches = finalize(p.finish().unwrap());
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let home = partition_of(&[], n) as usize;
    assert_eq!(batches[home].num_rows(), 1);
    let d = batches[home]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(d.value(0), 0);
    // Two tasks, each with the global group.
    let global = |values: &[i64]| GroupStateV2 {
        keys: vec![],
        states: vec![AggStateV2::CountDistinct {
            values: group(0, 0, values).states[1].clone().into_values(),
        }],
    };
    let mut p = PartitionedReducer::new("q", ["a", "b"], n, limits(1, 10)).unwrap();
    p.add(result("a", 0, n, vec![global(&[1, 2])])).unwrap();
    p.add(result("b", 0, n, vec![global(&[2, 3])])).unwrap();
    let batches = finalize(p.finish().unwrap());
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let d = batches[home]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(d.value(0), 3);
    assert!(!d.is_null(0));
}

trait IntoValues {
    fn into_values(self) -> Vec<ScalarV1>;
}
impl IntoValues for AggStateV2 {
    fn into_values(self) -> Vec<ScalarV1> {
        match self {
            AggStateV2::CountDistinct { values } => values,
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn v2_finalize_checks_datafusion_average_state_types() {
    use arrow_array::Decimal128Array;
    let schema = |p| {
        Arc::new(Schema::new(vec![Field::new(
            "x",
            DataType::Decimal128(p, 2),
            true,
        )]))
    };
    let spec = PartialAggSpecV2 {
        group_by: vec![],
        aggs: vec![AggSpecV2 {
            func: AggFuncV2::Avg,
            column: Some("x".into()),
            alias: "a".into(),
        }],
    };
    let avg = |sum: SumValueV2| {
        vec![GroupStateV2 {
            keys: vec![],
            states: vec![AggStateV2::Avg {
                sum: Some(sum),
                count: 2,
            }],
        }]
    };
    let d128 = |precision| SumValueV2::Decimal128 {
        value: "500".into(),
        precision,
        scale: 2,
    };
    let d256 = || SumValueV2::Decimal256 {
        value: "500".into(),
        precision: 76,
        scale: 2,
    };
    // p = 25: Decimal128(38, 2) state, Decimal128(29, 6) result.
    let batch = finalize_aggregates_v2(schema(25), &spec, avg(d128(38))).unwrap();
    assert_eq!(
        batch.schema().field(0).data_type(),
        &DataType::Decimal128(29, 6)
    );
    let v = batch
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(v.value(0), 2_500_000); // 2.500000
                                       // The version 1 state width is not a version 2 state.
    assert!(matches!(
        finalize_aggregates_v2(schema(25), &spec, avg(d128(35))),
        Err(ReduceError::IncompatibleState)
    ));
    // p = 26: Decimal256(76, 2) state.
    assert!(finalize_aggregates_v2(schema(26), &spec, avg(d256())).is_ok());
    assert!(matches!(
        finalize_aggregates_v2(schema(26), &spec, avg(d128(38))),
        Err(ReduceError::IncompatibleState)
    ));
    // p = 36: Decimal256(40, 6) result from a 41-digit sum over 10^6 rows (beyond Decimal128).
    let groups = vec![GroupStateV2 {
        keys: vec![],
        states: vec![AggStateV2::Avg {
            sum: Some(SumValueV2::Decimal256 {
                value: format!("1{}", "0".repeat(40)),
                precision: 76,
                scale: 2,
            }),
            count: 1_000_000,
        }],
    }];
    let batch = finalize_aggregates_v2(schema(36), &spec, groups.clone()).unwrap();
    assert_eq!(
        batch.schema().field(0).data_type(),
        &DataType::Decimal256(40, 6)
    );
    assert_eq!(
        arrow_cast::display::array_value_to_string(batch.column(0), 0).unwrap(),
        format!("1{}.000000", "0".repeat(32))
    );
    // An average that does not fit the result type is an overflow, as in DataFusion.
    let mut overflow = groups;
    overflow[0].states[0] = AggStateV2::Avg {
        sum: Some(SumValueV2::Decimal256 {
            value: format!("1{}", "0".repeat(45)),
            precision: 76,
            scale: 2,
        }),
        count: 2,
    };
    assert!(matches!(
        finalize_aggregates_v2(schema(36), &spec, overflow),
        Err(ReduceError::ArithmeticOverflow)
    ));
}

#[test]
fn merged_state_is_independent_of_task_count() {
    // Every task returns the same 32 groups with the same distinct values. Merging each slice as
    // it arrives keeps every partition at one task's worth of state, for 50 tasks or 500.
    let n = 8;
    let groups: Vec<_> = (0..32).map(|k| group(k, 1, &[k % 4, 100 + k])).collect();
    let run = |tasks: usize| {
        let ids: Vec<String> = (0..tasks).map(|t| format!("t{t}")).collect();
        // Caps fit one task's state, never the sum over tasks.
        let mut p = PartitionedReducer::new("q", ids.clone(), n, limits(32, 64)).unwrap();
        for id in &ids {
            p.add(result(id, 0, n, groups.clone())).unwrap();
            // A retried delivery of the same task adds nothing.
            p.add(result(id, 1, n, groups.clone())).unwrap();
        }
        let metrics = p.metrics();
        let (batch, _) = finalize_all(p.finish().unwrap());
        (metrics, batch)
    };
    let (small, small_batch) = run(50);
    let (large, large_batch) = run(500);
    for (a, b) in small.iter().zip(&large) {
        assert_eq!(a.peak_groups, b.peak_groups);
        assert_eq!(a.peak_distinct_values, b.peak_distinct_values);
        assert_eq!(a.peak_state_bytes, b.peak_state_bytes);
        assert_eq!(b.input_slices, 10 * a.input_slices);
    }
    assert_eq!(large.iter().map(|m| m.peak_groups).sum::<u64>(), 32);
    assert_eq!(large.iter().map(|m| m.input_groups).sum::<u64>(), 500 * 32);
    let expect = |tasks: i64| -> Vec<(i64, i64, i64)> { (0..32).map(|k| (k, tasks, 2)).collect() };
    assert_eq!(sorted_rows(&small_batch), expect(50));
    assert_eq!(sorted_rows(&large_batch), expect(500));
}

#[test]
fn oversized_distinct_merges_fail_before_state_is_built_or_changed() {
    let cap = 10;
    let mut r = GroupReducerV2::new(10, cap);
    r.add(group(1, 1, &[1, 2, 3, 4])).unwrap();
    let before = r.distinct_values();
    // A set larger than the whole cap is refused outright.
    let huge: Vec<i64> = (100..150).collect();
    assert!(matches!(
        r.add(group(1, 1, &huge)),
        Err(ReduceError::DistinctLimit)
    ));
    // A set within the cap whose new values exceed the remaining budget (6) stops the union.
    assert!(matches!(
        r.add(group(1, 1, &[1, 2, 200, 201, 202, 203, 204, 205, 206])),
        Err(ReduceError::DistinctLimit)
    ));
    // A new group whose set exceeds the remaining budget is refused too.
    assert!(matches!(
        r.add(group(2, 1, &[300, 301, 302, 303, 304, 305, 306])),
        Err(ReduceError::DistinctLimit)
    ));
    assert_eq!(r.distinct_values(), before, "failed merges change nothing");
    assert_eq!(r.len(), 1);
    // Exactly the remaining budget fits.
    r.add(group(1, 1, &[1, 200, 201, 202, 203, 204, 205]))
        .unwrap();
    assert_eq!(r.distinct_values(), cap);
    let groups = r.into_groups();
    assert_eq!(groups[0].states[0], AggStateV2::Count(2));

    // A slice whose own distinct values exceed the partition cap is refused before any of its
    // groups is merged, and the partition stays failed.
    let n = 8;
    let (g1, g2) = {
        let mut same: Vec<i64> = (0..10_000)
            .filter(|k| partition_of(&[ScalarV1::Int64(*k)], n) == 0)
            .collect();
        same.truncate(2);
        (same[0], same[1])
    };
    let mut part = PartitionReducer::new(0, n, limits(10, cap)).unwrap();
    let slice = vec![
        group(g1, 1, &[1, 2, 3, 4, 5, 6]),
        group(g2, 1, &[1, 2, 3, 4, 5, 6]),
    ];
    assert!(matches!(
        part.add_slice(slice),
        Err(ReduceError::DistinctLimit)
    ));
    assert_eq!(part.metrics().input_slices, 0);
    assert_eq!(part.metrics().peak_groups, 0);
    assert!(matches!(
        part.add_slice(vec![group(g1, 1, &[1])]),
        Err(ReduceError::PreviousFailure)
    ));
    assert!(matches!(
        part.finalize(schema(), &spec()),
        Err(ReduceError::PreviousFailure)
    ));
}

/// A task whose groups land in several partitions, the last of which (partition 7 of 8) gets
/// three groups while every other gets one: with `max_groups = 2` only the last slice fails.
fn spanning_task(task: &str) -> (LeafResultV2, Vec<GroupStateV2>) {
    let n = 8;
    let mut by_partition: std::collections::BTreeMap<u32, Vec<i64>> = Default::default();
    for k in 0..10_000i64 {
        let p = partition_of(&[ScalarV1::Int64(k)], n);
        let want = if p == 7 { 3 } else { 1 };
        let keys = by_partition.entry(p).or_default();
        if keys.len() < want {
            keys.push(k);
        }
    }
    let groups: Vec<_> = by_partition
        .values()
        .flatten()
        .map(|k| group(*k, 1, &[*k]))
        .collect();
    (result(task, 0, n, groups.clone()), groups)
}

/// A task with one group in partition 7 under a key the spanning task does not use.
fn filler(task: &str) -> LeafResultV2 {
    let (_, used) = spanning_task("x");
    let key = (10_000..)
        .find(|k| {
            partition_of(&[ScalarV1::Int64(*k)], 8) == 7
                && used.iter().all(|g| g.keys != vec![ScalarV1::Int64(*k)])
        })
        .unwrap();
    result(task, 0, 8, vec![group(key, 1, &[key])])
}

#[test]
fn a_failed_task_applies_nothing_and_no_partial_result_is_obtainable() {
    let n = 8;
    // Partition 7 already holds one group. The spanning task's slice for it (three new groups)
    // passes the per-slice checks (3 <= max_groups) but crosses max_groups = 3 when staged,
    // after its slices for partitions 0..6 staged without error.
    let caps = limits(3, 100);
    let (task, _) = spanning_task("a");
    let mut p = PartitionedReducer::new("q", ["z", "a", "b"], n, caps).unwrap();
    p.add(filler("z")).unwrap();
    let before = p.metrics();
    assert!(matches!(p.add(task.clone()), Err(ReduceError::GroupLimit)));
    assert_eq!(
        p.metrics(),
        before,
        "no slice of the failed task was applied"
    );
    let ok = result("b", 0, n, vec![group(1, 1, &[1])]);
    assert!(matches!(
        p.add(ok.clone()),
        Err(ReduceError::PreviousFailure)
    ));
    assert!(matches!(p.finish(), Err(ReduceError::PreviousFailure)));
    // into_parts(): a failed reducer has no ledger or partitions to give.
    let mut p = PartitionedReducer::new("q", ["z", "a"], n, caps).unwrap();
    p.add(filler("z")).unwrap();
    assert!(p.add(task.clone()).is_err());
    assert!(matches!(p.into_parts(), Err(ReduceError::PreviousFailure)));
    // A slice with more groups than max_groups is refused at the ledger, before validation.
    let mut p = PartitionedReducer::new("q", ["a"], n, limits(2, 100)).unwrap();
    assert!(matches!(p.add(task.clone()), Err(ReduceError::GroupLimit)));
    assert!(p.metrics().iter().all(|m| m.input_slices == 0));
    assert!(matches!(p.finish(), Err(ReduceError::PreviousFailure)));
    // The parts of a healthy reducer, poisoned by a failed slice, still cannot be finalized.
    let p = PartitionedReducer::new("q", ["z", "a"], n, caps).unwrap();
    let (mut ledger, mut parts) = p.into_parts().unwrap();
    for slice in ledger.accept(filler("z")).unwrap() {
        parts[slice.partition as usize]
            .add_slice(slice.groups)
            .unwrap();
    }
    let mut failed = None;
    for slice in ledger.accept(task).unwrap() {
        let partition = slice.partition as usize;
        if parts[partition].add_slice(slice.groups).is_err() {
            failed = Some(partition);
        }
    }
    assert_eq!(
        failed,
        Some(7),
        "the three-group slice crosses max_groups = 3"
    );
    let part = parts.remove(7);
    assert!(matches!(
        part.finalize(schema(), &spec()),
        Err(ReduceError::PreviousFailure)
    ));
}
