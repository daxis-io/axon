//! Allocation bounds of distinct-set merges: an untrusted result can only make the reducer
//! allocate within the distinct budget, never in proportion to the set it sends.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use axon_scan_reducer::{
    GroupReducerV2, PartitionReducer, PartitionedReducer, PayloadShape, ReduceError, Reducer,
    ReducerLimits, ReducibleResult,
};
use axon_scan_task::{
    partition_of, AggStateV2, GroupStateV2, LeafMetricsV1, LeafPayloadV1, LeafPayloadV2,
    LeafResultV2, PartitionV2, ScalarV1, CONTRACT_VERSION_V2,
};

/// Counts the bytes allocated by the current thread while tracking is on (live and peak).
struct Counting;

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}

/// The largest single allocation (or reallocation target) while tracking.
fn record_size(size: usize) {
    if TRACKING.with(Cell::get) {
        LARGEST.with(|l| l.set(l.get().max(size)));
    }
}

fn record(delta: isize) {
    if TRACKING.with(Cell::get) {
        let live = LIVE.with(|l| {
            l.set(l.get() + delta);
            l.get()
        });
        PEAK.with(|p| p.set(p.get().max(live)));
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_size(layout.size());
        record(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_size(new_size);
        record(new_size as isize - layout.size() as isize);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Peak bytes allocated (net of frees) by `f` on this thread.
fn peak_allocation<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let (out, peak, _) = allocations(f);
    (out, peak)
}

/// Peak net bytes and the largest single allocation made by `f` on this thread.
fn allocations<T>(f: impl FnOnce() -> T) -> (T, usize, usize) {
    LIVE.with(|l| l.set(0));
    PEAK.with(|p| p.set(0));
    LARGEST.with(|l| l.set(0));
    TRACKING.with(|t| t.set(true));
    let out = f();
    TRACKING.with(|t| t.set(false));
    (
        out,
        PEAK.with(Cell::get).max(0) as usize,
        LARGEST.with(Cell::get),
    )
}

fn group(values: impl Iterator<Item = i64>) -> GroupStateV2 {
    keyed_group(1, values)
}

fn keyed_group(key: i64, values: impl Iterator<Item = i64>) -> GroupStateV2 {
    // Int64 values encode little-endian, so ascending encoding order is ascending by bytes:
    // sort by the encoding.
    let mut values: Vec<ScalarV1> = values.map(ScalarV1::Int64).collect();
    values.sort_by_key(|v| {
        let mut b = Vec::new();
        axon_scan_task::key_hash::encode_value(v, &mut b);
        b
    });
    GroupStateV2 {
        keys: vec![ScalarV1::Int64(key)],
        states: vec![AggStateV2::CountDistinct { values }],
    }
}

/// A valid partitioned result routing `groups` into `n` partitions.
fn partitioned(task: &str, attempt: u32, n: u32, groups: Vec<GroupStateV2>) -> LeafResultV2 {
    let mut slices: std::collections::BTreeMap<u32, Vec<GroupStateV2>> = Default::default();
    for g in groups {
        slices.entry(partition_of(&g.keys, n)).or_default().push(g);
    }
    let result = LeafResultV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "q".into(),
        task_id: task.into(),
        attempt,
        outcome: Ok(LeafPayloadV2::PartitionedAggregates {
            num_partitions: n,
            partitions: slices
                .into_iter()
                .map(|(partition, groups)| PartitionV2 { partition, groups })
                .collect(),
        }),
        metrics: LeafMetricsV1 {
            rows_read: 0,
            rows_after_dv: 0,
            rows_after_filter: 0,
            bytes_fetched: 0,
            row_groups_read: 0,
            peak_buffered_bytes: 0,
        },
    };
    result.validate().unwrap();
    result
}

#[test]
fn distinct_unions_allocate_within_the_budget_not_the_incoming_set() {
    let value = std::mem::size_of::<ScalarV1>();
    // An existing group with 1,000 values, a cap of 1,010: 10 values of budget left.
    let mut r = GroupReducerV2::new(10, 1_010);
    r.add(group(0..1_000)).unwrap();

    // 100,000 new values (a ~4 MB set) against a 1,010 cap: refused before anything is built.
    let huge = group(1_000_000..1_100_000);
    let (outcome, peak) = peak_allocation(|| r.add(huge));
    assert!(matches!(outcome, Err(ReduceError::DistinctLimit)));
    eprintln!("100,000-value set vs cap 1,010: peak allocation {peak} bytes");
    assert!(
        peak < 64 << 10,
        "refusing a huge set allocated {peak} bytes"
    );

    // 1,000 new values (within the cap on its own) against 10 values of remaining budget: the
    // union reserves at most the existing set plus the budget and stops at the 11th new value.
    let wide = group(2_000_000..2_001_000);
    let (outcome, peak) = peak_allocation(|| r.add(wide));
    assert!(matches!(outcome, Err(ReduceError::DistinctLimit)));
    let bounded = (1_000 + 10) * value;
    let unbounded = (1_000 + 1_000) * value;
    eprintln!("1,000 new values vs 10 remaining: peak allocation {peak} bytes (budget bound {bounded}, full union {unbounded})");
    assert!(
        peak <= bounded + (16 << 10),
        "union allocated {peak} bytes; the budget allows {bounded}, the full union {unbounded}"
    );
    assert!(peak < unbounded);

    // Nothing changed.
    assert_eq!(r.distinct_values(), 1_000);
    let groups = r.into_groups();
    let AggStateV2::CountDistinct { values } = &groups[0].states[0] else {
        panic!()
    };
    assert_eq!(values.len(), 1_000);
}

#[test]
fn partitioned_add_rejects_oversized_payloads_before_validation_or_digest() {
    let n = 4;
    // A valid result whose one group carries 200,000 distinct values (megabytes as JSON) against
    // a partition cap of 1,000: refused before it is validated, digested or merged.
    let huge = partitioned("a", 0, n, vec![keyed_group(1, 0..200_000)]);
    let caps = ReducerLimits {
        max_groups: 100,
        max_distinct_values: 1_000,
    };
    let mut p = PartitionedReducer::new("q", ["a", "b"], n, caps).unwrap();
    let (outcome, peak) = peak_allocation(|| p.add(huge));
    eprintln!(
        "200,000-value payload vs cap 1,000 through PartitionedReducer::add: peak {peak} bytes"
    );
    assert!(matches!(outcome, Err(ReduceError::DistinctLimit)));
    assert!(peak < 1 << 10, "allocated {peak} bytes");
    assert!(p
        .metrics()
        .iter()
        .all(|m| m.input_slices == 0 && m.peak_groups == 0));
    // The reducer is poisoned: nothing more is accepted and nothing can be finished.
    let ok = partitioned("b", 0, n, vec![keyed_group(2, 0..3)]);
    assert!(matches!(p.add(ok), Err(ReduceError::PreviousFailure)));
    assert!(matches!(p.finish(), Err(ReduceError::PreviousFailure)));

    // A normal payload within the caps is accepted, ...
    let caps = ReducerLimits {
        max_groups: 100,
        max_distinct_values: 100_000,
    };
    let normal = partitioned(
        "a",
        0,
        n,
        vec![keyed_group(1, 0..50_000), keyed_group(2, 0..10)],
    );
    let mut p = PartitionedReducer::new("q", ["a"], n, caps).unwrap();
    p.add(normal.clone()).unwrap();
    let merged = p.metrics();
    // ... an identical retry is deduplicated by digest without buffering the payload's JSON
    // (about 0.7 MB here), adding nothing, ...
    let mut retry = normal.clone();
    retry.attempt = 1;
    let (outcome, peak) = peak_allocation(|| p.add(retry));
    eprintln!("duplicate delivery of a 50,010-value payload: peak {peak} bytes");
    outcome.unwrap();
    assert!(peak < 16 << 10, "allocated {peak} bytes");
    assert_eq!(p.metrics(), merged);
    // ... and a different payload for the same task is still a conflict.
    let conflict = partitioned(
        "a",
        2,
        n,
        vec![keyed_group(1, 0..50_001), keyed_group(2, 0..10)],
    );
    assert!(matches!(
        p.add(conflict),
        Err(ReduceError::ConflictingAttempt(_))
    ));
}

#[test]
fn streamed_digests_equal_the_buffered_digests() {
    let payload = partitioned(
        "a",
        0,
        8,
        vec![keyed_group(1, 0..100), keyed_group(2, 0..5)],
    )
    .outcome
    .unwrap();
    let mut expected = blake3::Hasher::new();
    expected.update(b"v2:aggregates:");
    expected.update(&serde_json::to_vec(&payload).unwrap());
    assert_eq!(
        <LeafResultV2 as ReducibleResult>::digest(&payload).unwrap(),
        expected.finalize()
    );
    let v1 = LeafPayloadV1::PartialAggregates {
        groups: vec![axon_scan_task::GroupStateV1 {
            keys: vec![ScalarV1::Utf8("k".into())],
            states: vec![axon_scan_task::AggStateV1::Count(3)],
        }],
    };
    let mut expected = blake3::Hasher::new();
    expected.update(b"groups:");
    expected.update(&serde_json::to_vec(&v1).unwrap());
    assert_eq!(
        <axon_scan_task::LeafResultV1 as ReducibleResult>::digest(&v1).unwrap(),
        expected.finalize()
    );
}

#[test]
fn wrong_shape_payloads_are_rejected_before_validation_or_digest() {
    // 8 MB of valid, canonical base64 rows sent to a partitioned reducer.
    let rows = "AAAA".repeat(2_000_000);
    let mut ipc = partitioned("a", 0, 4, vec![]);
    ipc.outcome = Ok(LeafPayloadV2::ArrowIpc {
        base64: rows.clone(),
    });
    ipc.validate().unwrap();
    let caps = ReducerLimits {
        max_groups: 10,
        max_distinct_values: 10,
    };
    let mut p = PartitionedReducer::new("q", ["a", "b"], 4, caps).unwrap();
    let (outcome, peak) = peak_allocation(|| p.add(ipc));
    eprintln!("8 MB ArrowIpc payload to PartitionedReducer::add: peak {peak} bytes");
    assert!(matches!(outcome, Err(ReduceError::IncompatibleState)));
    assert!(peak < 1 << 10, "allocated {peak} bytes");
    // Like every rejected delivery, a wrong-shape delivery poisons the reducer.
    assert!(p.metrics().iter().all(|m| m.input_slices == 0));
    let ok = partitioned("b", 0, 4, vec![keyed_group(2, 0..3)]);
    assert!(matches!(p.add(ok), Err(ReduceError::PreviousFailure)));
    assert!(matches!(p.finish(), Err(ReduceError::PreviousFailure)));

    // A version 1 aggregate reducer that expects aggregates rejects rows the same way.
    let v1 = axon_scan_task::LeafResultV1 {
        contract_version: axon_scan_task::CONTRACT_VERSION,
        query_id: "q".into(),
        task_id: "a".into(),
        attempt: 0,
        outcome: Ok(LeafPayloadV1::ArrowIpc {
            base64: rows.clone(),
        }),
        metrics: LeafMetricsV1 {
            rows_read: 0,
            rows_after_dv: 0,
            rows_after_filter: 0,
            bytes_fetched: 0,
            row_groups_read: 0,
            peak_buffered_bytes: 0,
        },
    };
    let mut r = Reducer::new("q", ["a"]).expect_shape(PayloadShape::Aggregates);
    let delivery = v1.clone();
    let (outcome, peak) = peak_allocation(|| r.add(delivery));
    eprintln!("8 MB ArrowIpc payload to a v1 aggregate Reducer: peak {peak} bytes");
    assert!(matches!(outcome, Err(ReduceError::IncompatibleState)));
    assert!(peak < 1 << 10, "allocated {peak} bytes");
    assert!(r.finish().is_err());

    // A rows reducer accepts it, and canonical-base64 validation no longer copies it.
    let mut r = Reducer::new("q", ["a"]).expect_shape(PayloadShape::Rows);
    let (outcome, peak) = peak_allocation(|| r.add(v1));
    eprintln!("8 MB ArrowIpc payload accepted by a v1 rows Reducer: peak {peak} bytes");
    outcome.unwrap();
    assert!(peak < 1 << 10, "allocated {peak} bytes");
    assert_eq!(r.finish().unwrap().len(), 1);
}

/// `count` groups with distinct 1 KiB string keys (all in one slice, whatever their partitions).
fn wide_key_groups(count: usize) -> Vec<GroupStateV2> {
    (0..count)
        .map(|i| GroupStateV2 {
            keys: vec![ScalarV1::Utf8(format!("{i:08}{}", "k".repeat(1016)))],
            states: vec![AggStateV2::Count(1)],
        })
        .collect()
}

#[test]
fn over_cap_wide_key_slices_are_refused_before_any_key_is_hashed() {
    let caps = ReducerLimits {
        max_groups: 16,
        max_distinct_values: 16,
    };
    let mut peaks = Vec::new();
    for count in [2_000usize, 20_000] {
        let slice = wide_key_groups(count);
        let mut part = PartitionReducer::new(0, 8, caps).unwrap();
        let (outcome, peak) = peak_allocation(|| part.add_slice(slice));
        eprintln!(
            "{count} groups of 1 KiB keys (~{} MB) vs max_groups 16 through add_slice: peak {peak} bytes",
            count / 1000
        );
        assert!(
            matches!(outcome, Err(ReduceError::GroupLimit)),
            "{outcome:?}"
        );
        assert!(peak < 1 << 10, "allocated {peak} bytes");
        assert_eq!(part.metrics().input_slices, 0);
        // Like every failed merge, it poisons the partition.
        assert!(matches!(
            part.add_slice(vec![]),
            Err(ReduceError::PreviousFailure)
        ));
        peaks.push(peak);
    }
    assert_eq!(peaks[0], peaks[1], "independent of the slice's size");
}

#[test]
fn partition_of_a_wide_key_allocates_nothing() {
    let wide = vec![
        ScalarV1::Utf8("w".repeat(1 << 20)),
        ScalarV1::Binary("QUFB".repeat(1 << 16)),
        ScalarV1::Decimal128 {
            value: "-12345678901234567890".into(),
            precision: 38,
            scale: 2,
        },
        ScalarV1::TimestampMicros {
            value: 1,
            tz: Some("America/New_York".into()),
        },
        ScalarV1::Float64(-0.0),
        ScalarV1::Null,
    ];
    let mut encoded = Vec::new();
    axon_scan_task::key_hash::encode_key(&wide, &mut encoded);
    let expected = axon_scan_task::key_hash::hash_bytes(&encoded);
    let ((hash, partition), peak) = peak_allocation(|| {
        (
            axon_scan_task::key_hash::key_hash(&wide),
            partition_of(&wide, 64),
        )
    });
    eprintln!("partition_of on a ~1.3 MB key: peak {peak} bytes");
    assert_eq!(peak, 0);
    // Streaming hashes exactly the canonical encoding.
    assert_eq!(hash, expected);
    assert_eq!(u64::from(partition), expected % 64);
}

/// A one-key group: `key` as a `width`-byte Utf8 key, a count, and a distinct set.
fn wide_group(key: &str, width: usize, values: Vec<ScalarV1>) -> GroupStateV2 {
    GroupStateV2 {
        keys: vec![ScalarV1::Utf8(format!("{key}{}", "w".repeat(width)))],
        states: vec![AggStateV2::Count(1), AggStateV2::CountDistinct { values }],
    }
}

#[test]
fn a_new_wide_key_at_the_group_cap_is_refused_before_its_key_is_materialized() {
    // A group reducer at max_groups = 2.
    let mut r = GroupReducerV2::new(2, 100);
    r.add(wide_group("a", 16, vec![])).unwrap();
    r.add(wide_group("b", 16, vec![])).unwrap();
    // A new 1 MiB key whose distinct set also carries two 256 KiB strings: refused without
    // encoding the key or validating the set into buffers.
    let big = |c: &str| ScalarV1::Utf8(c.repeat(256 << 10));
    let incoming = wide_group("c", 1 << 20, vec![big("x"), big("y")]);
    let (outcome, peak) = peak_allocation(|| r.add(incoming));
    eprintln!("new 1 MiB key at max_groups via GroupReducerV2::add: peak {peak} bytes");
    assert!(
        matches!(outcome, Err(ReduceError::GroupLimit)),
        "{outcome:?}"
    );
    assert_eq!(peak, 0, "allocated {peak} bytes");
    assert_eq!(r.len(), 2);
    // An existing key at the cap still merges.
    r.add(wide_group("a", 16, vec![])).unwrap();
    assert_eq!(r.len(), 2);
    let a = r
        .into_groups()
        .into_iter()
        .find(|g| g.keys == wide_group("a", 16, vec![]).keys)
        .unwrap();
    assert_eq!(a.states[0], AggStateV2::Count(2));

    // The same through a full partition's one-group add (it passes the whole-slice checks).
    let n = 4;
    let keys: Vec<String> = (0..)
        .map(|i| format!("k{i}"))
        .filter(|k| partition_of(&[ScalarV1::Utf8(format!("{k}{}", "w".repeat(16)))], n) == 0)
        .take(2)
        .collect();
    let wide_key = (0..)
        .map(|i| format!("z{i}"))
        .find(|k| partition_of(&[ScalarV1::Utf8(format!("{k}{}", "w".repeat(1 << 20)))], n) == 0)
        .unwrap();
    let caps = ReducerLimits {
        max_groups: 1,
        max_distinct_values: 100,
    };
    let mut part = PartitionReducer::new(0, n, caps).unwrap();
    part.add(wide_group(&keys[0], 16, vec![])).unwrap();
    let incoming = wide_group(&wide_key, 1 << 20, vec![]);
    let (outcome, peak) = peak_allocation(|| part.add(incoming));
    eprintln!("new 1 MiB key at a full partition via PartitionReducer::add: peak {peak} bytes");
    assert!(
        matches!(outcome, Err(ReduceError::GroupLimit)),
        "{outcome:?}"
    );
    assert_eq!(peak, 0, "allocated {peak} bytes");
    let _ = &keys[1];
}

/// Full observable state of a group reducer.
fn snapshot(r: GroupReducerV2) -> (usize, u64, u64, Vec<GroupStateV2>) {
    (
        r.len(),
        r.distinct_values(),
        r.state_bytes(),
        r.into_groups(),
    )
}

#[test]
fn a_failed_merge_leaves_the_receiver_exactly_unchanged() {
    // Caps of 2 groups and 6 distinct values; the receiver holds keys 1 {0, 1} and 3 {0}. Every
    // source below fits those caps on its own, so it passes the up-front source checks and only
    // the union crosses a cap, part way through staging (keys are visited in canonical order,
    // key 1 first): the late failure must roll back what was already staged.
    let receiver = || {
        let mut r = GroupReducerV2::new(2, 6);
        r.add(keyed_group(1, 0..2)).unwrap();
        r.add(keyed_group(3, 0..1)).unwrap();
        r
    };
    let fits_alone = |other: &GroupReducerV2| other.len() <= 2 && other.distinct_values() <= 6;
    // Key 1 merges ({0..4}), then key 2 is a third group.
    let mut other = GroupReducerV2::new(10, 100);
    other.add(keyed_group(1, 0..4)).unwrap();
    other.add(keyed_group(2, 0..1)).unwrap();
    assert!(fits_alone(&other));
    let mut r = receiver();
    assert!(matches!(r.merge(other), Err(ReduceError::GroupLimit)));
    assert_eq!(snapshot(r), snapshot(receiver()));
    // Key 1 merges to {0..5} (5 values), then key 3 grows to {0, 10, 11, 12}: 9 > 6.
    let mut other = GroupReducerV2::new(10, 100);
    other.add(keyed_group(1, 2..5)).unwrap();
    other.add(keyed_group(3, 10..13)).unwrap();
    assert!(fits_alone(&other));
    let mut r = receiver();
    assert!(matches!(r.merge(other), Err(ReduceError::DistinctLimit)));
    assert_eq!(snapshot(r), snapshot(receiver()));
    // A merge that fits applies entirely.
    let mut other = GroupReducerV2::new(10, 100);
    other.add(keyed_group(1, 0..3)).unwrap();
    other.add(keyed_group(3, 10..12)).unwrap();
    let mut r = receiver();
    r.merge(other).unwrap();
    let (len, distinct, _, groups) = snapshot(r);
    assert_eq!((len, distinct), (2, 6));
    assert_eq!(groups[0].keys, vec![ScalarV1::Int64(1)]);
}

#[test]
fn v1_group_reducer_admits_and_merges_atomically_without_materializing_new_keys() {
    use axon_scan_reducer::GroupReducer;
    use axon_scan_task::{AggStateV1, GroupStateV1};
    let v1 = |key: String, n: u64| GroupStateV1 {
        keys: vec![ScalarV1::Utf8(key)],
        states: vec![AggStateV1::Count(n)],
    };
    let mut r = GroupReducer::new(1);
    r.add(v1("a".into(), 1)).unwrap();
    let wide = v1("w".repeat(1 << 20), 1);
    let (outcome, peak) = peak_allocation(|| r.add(wide));
    eprintln!("new 1 MiB key at the limit via v1 GroupReducer::add: peak {peak} bytes");
    assert!(matches!(outcome, Err(ReduceError::GroupLimit)));
    assert_eq!(peak, 0, "allocated {peak} bytes");
    // merge is all or nothing. The source fits the cap of 2 on its own, so only the union
    // crosses it: "a" merges first (canonical order), then the new key "b" is a third group, and
    // the staged "a" must be rolled back.
    let mut r = GroupReducer::new(2);
    r.add(v1("a".into(), 1)).unwrap();
    r.add(v1("c".into(), 1)).unwrap();
    let mut other = GroupReducer::new(10);
    other.add(v1("a".into(), 5)).unwrap();
    other.add(v1("b".into(), 1)).unwrap();
    assert_eq!(other.len(), 2);
    assert!(matches!(r.merge(other), Err(ReduceError::GroupLimit)));
    assert_eq!(r.into_groups(), vec![v1("a".into(), 1), v1("c".into(), 1)]);
}

#[test]
fn deliveries_are_admitted_without_copying_untrusted_ids() {
    let n = 4;
    let caps = ReducerLimits {
        max_groups: 10,
        max_distinct_values: 10,
    };
    // An unplanned 1 MiB task id and a foreign 1 MiB query id are rejected with the id
    // truncated in the error, never copied in full.
    let mut unplanned = partitioned("a", 0, n, vec![keyed_group(1, 0..2)]);
    unplanned.task_id = "t".repeat(1 << 20);
    let mut p = PartitionedReducer::new("q", ["a"], n, caps).unwrap();
    let (outcome, peak) = peak_allocation(|| p.add(unplanned));
    eprintln!("unplanned 1 MiB task id via PartitionedReducer::add: peak {peak} bytes");
    assert!(
        matches!(&outcome, Err(ReduceError::UnexpectedTask(id)) if id.len() == 128),
        "{outcome:?}"
    );
    assert!(peak < 1 << 10, "allocated {peak} bytes");
    let mut foreign = partitioned("a", 0, n, vec![keyed_group(1, 0..2)]);
    foreign.query_id = "q".repeat(1 << 20);
    let mut p = PartitionedReducer::new("q", ["a"], n, caps).unwrap();
    let (outcome, peak) = peak_allocation(|| p.add(foreign));
    assert!(matches!(outcome, Err(ReduceError::UnexpectedQuery(_))));
    assert!(peak < 1 << 10, "allocated {peak} bytes");

    // add_and_release: the first delivery is released, an identical one is deduplicated, a
    // different one conflicts; a payload left pending by `add` is released by a matching
    // delivery.
    let first = partitioned("a", 0, n, vec![keyed_group(1, 0..2)]);
    let mut r = Reducer::<LeafResultV2>::new("q", ["a", "b"]);
    assert!(r.add_and_release(first.clone()).unwrap().is_some());
    let mut retry = first.clone();
    retry.attempt = 1;
    assert!(r.add_and_release(retry).unwrap().is_none());
    let pending = partitioned("b", 0, n, vec![keyed_group(2, 0..2)]);
    r.add(pending.clone()).unwrap();
    assert!(r.add_and_release(pending).unwrap().is_some());
    assert!(r.finish().unwrap().is_empty(), "both released");
    let mut r = Reducer::<LeafResultV2>::new("q", ["a"]);
    r.add_and_release(first.clone()).unwrap();
    let other = partitioned("a", 1, n, vec![keyed_group(1, 0..3)]);
    assert!(matches!(
        r.add_and_release(other),
        Err(ReduceError::ConflictingAttempt(_))
    ));
    assert!(matches!(r.finish(), Err(ReduceError::PreviousFailure)));
}

#[test]
fn merge_errors_do_not_depend_on_hash_order() {
    use axon_scan_reducer::GroupReducer;
    use axon_scan_task::{AggStateV1, GroupStateV1};
    // The receiver is full (keys 1 and 3, max_groups = 2) and key 1's count is at u64::MAX.
    // The source (keys 1 and 2) fits the cap on its own, but merging key 1 overflows and key 2
    // is a new group at a full cap. Visiting in canonical key order, every run reports the
    // overflow first, whatever the random hash keys.
    let mut v2_errors = std::collections::BTreeSet::new();
    let mut v1_errors = std::collections::BTreeSet::new();
    for _ in 0..256 {
        let count = |key: i64, n: u64| GroupStateV2 {
            keys: vec![ScalarV1::Int64(key)],
            states: vec![AggStateV2::Count(n)],
        };
        let mut receiver = GroupReducerV2::new(2, 10);
        receiver.add(count(1, u64::MAX)).unwrap();
        receiver.add(count(3, 1)).unwrap();
        let mut other = GroupReducerV2::new(10, 10);
        other.add(count(1, 1)).unwrap();
        other.add(count(2, 1)).unwrap();
        let error = receiver.merge(other).unwrap_err();
        v2_errors.insert(format!("{error:?}"));
        assert_eq!(
            receiver.into_groups(),
            vec![count(1, u64::MAX), count(3, 1)]
        );

        let count = |key: i64, n: u64| GroupStateV1 {
            keys: vec![ScalarV1::Int64(key)],
            states: vec![AggStateV1::Count(n)],
        };
        let mut receiver = GroupReducer::new(2);
        receiver.add(count(1, u64::MAX)).unwrap();
        receiver.add(count(3, 1)).unwrap();
        let mut other = GroupReducer::new(10);
        other.add(count(1, 1)).unwrap();
        other.add(count(2, 1)).unwrap();
        let error = receiver.merge(other).unwrap_err();
        v1_errors.insert(format!("{error:?}"));
        assert_eq!(
            receiver.into_groups(),
            vec![count(1, u64::MAX), count(3, 1)]
        );
    }
    assert_eq!(
        v2_errors.into_iter().collect::<Vec<_>>(),
        ["ArithmeticOverflow"]
    );
    assert_eq!(
        v1_errors.into_iter().collect::<Vec<_>>(),
        ["ArithmeticOverflow"]
    );
}

/// `values` as a canonical distinct set (sorted by canonical encoding).
fn distinct_ints(values: impl Iterator<Item = i64>) -> Vec<ScalarV1> {
    let AggStateV2::CountDistinct { values } = group(values).states.remove(0) else {
        unreachable!()
    };
    values
}

#[test]
fn every_admission_check_runs_before_any_state_is_merged() {
    // An existing group holds 8 of 10 distinct values. The incoming group carries a 1 MiB
    // binary MAX and 5 new distinct values (only 2 fit): DistinctLimit before the MAX is
    // compared or any state is built, in either aggregate order.
    let huge = ScalarV1::Binary("QUFB".repeat(1 << 18));
    let small = ScalarV1::Binary("QUFB".into());
    for distinct_first in [false, true] {
        let make = |max: &ScalarV1, values: Vec<ScalarV1>| {
            let mut states = vec![
                AggStateV2::Max(Some(max.clone())),
                AggStateV2::CountDistinct { values },
            ];
            if distinct_first {
                states.reverse();
            }
            GroupStateV2 {
                keys: vec![ScalarV1::Int64(7)],
                states,
            }
        };
        let receiver = || {
            let mut r = GroupReducerV2::new(10, 10);
            r.add(make(&small, distinct_ints(0..8))).unwrap();
            r
        };
        let mut r = receiver();
        let incoming = make(&huge, distinct_ints(100..105));
        let (outcome, peak) = peak_allocation(|| r.add(incoming));
        eprintln!(
            "MAX(1 MiB binary) + over-budget COUNT(DISTINCT), distinct_first={distinct_first}: \
             peak {peak} bytes"
        );
        assert!(
            matches!(outcome, Err(ReduceError::DistinctLimit)),
            "{outcome:?}"
        );
        assert_eq!(peak, 0, "allocated {peak} bytes");
        assert_eq!(snapshot(r), snapshot(receiver()));
    }
}

#[test]
fn merges_bound_the_source_before_collecting_it() {
    use axon_scan_reducer::GroupReducer;
    use axon_scan_task::{AggStateV1, GroupStateV1};
    // A 100,000-group source into a receiver capped at 1 group (and full): the union cannot be
    // smaller than the source, so both merges refuse it before collecting or sorting anything.
    let v2 = |key: i64, values: std::ops::Range<i64>| GroupStateV2 {
        keys: vec![ScalarV1::Int64(key)],
        states: vec![
            AggStateV2::Count(1),
            AggStateV2::CountDistinct {
                values: distinct_ints(values),
            },
        ],
    };
    let receiver = || {
        let mut r = GroupReducerV2::new(1, 1_000);
        r.add(v2(-1, 0..1)).unwrap();
        r
    };
    let mut other = GroupReducerV2::new(200_000, 1_000);
    for key in 0..100_000 {
        other.add(v2(key, 0..0)).unwrap();
    }
    let mut r = receiver();
    let (outcome, peak, largest) = allocations(|| r.merge(other));
    eprintln!("GroupReducerV2::merge of 100,000 groups into a 1-group cap: peak {peak} B, largest single allocation {largest} B");
    assert!(
        matches!(outcome, Err(ReduceError::GroupLimit)),
        "{outcome:?}"
    );
    assert_eq!((peak, largest), (0, 0), "peak, largest single allocation");
    assert_eq!(snapshot(r), snapshot(receiver()));
    // The same for distinct values: a source holding more than the receiver's whole budget.
    let mut other = GroupReducerV2::new(10, 10_000);
    other.add(v2(-1, 0..5_000)).unwrap();
    let mut r = receiver();
    let (outcome, peak, largest) = allocations(|| r.merge(other));
    eprintln!(
        "GroupReducerV2::merge of 5,000 distinct values into a 1,000 budget: peak {peak} B, largest single allocation {largest} B"
    );
    assert!(
        matches!(outcome, Err(ReduceError::DistinctLimit)),
        "{outcome:?}"
    );
    assert_eq!((peak, largest), (0, 0), "peak, largest single allocation");
    assert_eq!(snapshot(r), snapshot(receiver()));

    let v1 = |key: i64| GroupStateV1 {
        keys: vec![ScalarV1::Int64(key)],
        states: vec![AggStateV1::Count(1)],
    };
    let mut other = GroupReducer::new(200_000);
    for key in 0..100_000 {
        other.add(v1(key)).unwrap();
    }
    let mut r = GroupReducer::new(1);
    r.add(v1(-1)).unwrap();
    let (outcome, peak, largest) = allocations(|| r.merge(other));
    eprintln!("v1 GroupReducer::merge of 100,000 groups into a 1-group cap: peak {peak} B, largest single allocation {largest} B");
    assert!(
        matches!(outcome, Err(ReduceError::GroupLimit)),
        "{outcome:?}"
    );
    assert_eq!((peak, largest), (0, 0), "peak, largest single allocation");
    assert_eq!(r.into_groups(), vec![v1(-1)]);
}
