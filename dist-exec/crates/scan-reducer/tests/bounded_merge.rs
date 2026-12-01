//! Allocation bounds of distinct-set merges: an untrusted result can only make the reducer
//! allocate within the distinct budget, never in proportion to the set it sends.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use axon_scan_reducer::{GroupReducerV2, ReduceError};
use axon_scan_task::{AggStateV2, GroupStateV2, ScalarV1};

/// Counts the bytes allocated by the current thread while tracking is on (live and peak).
struct Counting;

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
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
        record(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record(new_size as isize - layout.size() as isize);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Peak bytes allocated (net of frees) by `f` on this thread.
fn peak_allocation<T>(f: impl FnOnce() -> T) -> (T, usize) {
    LIVE.with(|l| l.set(0));
    PEAK.with(|p| p.set(0));
    TRACKING.with(|t| t.set(true));
    let out = f();
    TRACKING.with(|t| t.set(false));
    (out, PEAK.with(Cell::get).max(0) as usize)
}

fn group(values: impl Iterator<Item = i64>) -> GroupStateV2 {
    // Int64 values encode little-endian, so ascending encoding order is ascending by bytes:
    // sort by the encoding.
    let mut values: Vec<ScalarV1> = values.map(ScalarV1::Int64).collect();
    values.sort_by_key(|v| {
        let mut b = Vec::new();
        axon_scan_task::key_hash::encode_value(v, &mut b);
        b
    });
    GroupStateV2 {
        keys: vec![ScalarV1::Int64(1)],
        states: vec![AggStateV2::CountDistinct { values }],
    }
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
