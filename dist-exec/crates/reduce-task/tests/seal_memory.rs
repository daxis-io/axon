//! The input's seal (every winner, up to the 64 MiB document ceiling), each receipt and each
//! manifest page are reserved from their declared sizes before they are read, so a reducer
//! whose budget cannot hold them fails typed before buffering them (a counting global allocator
//! measures the heap; everything runs in one test so nothing else allocates concurrently).
mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use axon_scan_task::LeafErrorKindV1;
use support::*;

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grow(n: usize) {
    let live = LIVE.fetch_add(n, Ordering::SeqCst) + n;
    PEAK.fetch_max(live, Ordering::SeqCst);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            grow(layout.size());
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            grow(layout.size());
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            grow(new_size);
            LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        }
        p
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

#[test]
fn a_seal_of_many_long_winners_is_reserved_before_it_is_read() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    // 2,048 winners with 128-byte task ids under a long root: every receipt key is about 750
    // bytes, the seal about 2.2 MB.
    const WINNERS: usize = 2048;
    let root = format!("s3://exchange/{}/{}/", "r".repeat(200), "s".repeat(200));
    let execution = format!("e{}", "x".repeat(100));
    let ids: Vec<String> = (0..WINNERS)
        .map(|i| format!("t{i:05}{}", "k".repeat(122)))
        .collect();
    let tasks: Vec<Vec<Vec<axon_scan_task::GroupStateV2>>> = vec![Vec::new(); WINNERS];
    let sealed = runtime.block_on(sealed_stage(&root, &execution, &ids, &tasks, 1024));
    let seal_bytes = sealed.seal.bytes;
    assert!(seal_bytes > 2 << 20, "seal of {seal_bytes} bytes");
    for budget in [2u64 << 20, 4 << 20, 16 << 20] {
        let envelope = with_budget(sealed.envelope.clone(), budget);
        let base = LIVE.load(Ordering::SeqCst);
        PEAK.store(base, Ordering::SeqCst);
        let outcome = runtime.block_on(reduce(&sealed, &envelope));
        let peak = (PEAK.load(Ordering::SeqCst) - base) as u64;
        let bound = 2 * budget + (8 << 20);
        eprintln!(
            "seal {seal_bytes} bytes, budget {budget}: heap high-water {peak} (bound {bound}), \
             accounted {}, outcome {:?}",
            outcome.metrics.peak_buffered_bytes,
            outcome.result.outcome.as_ref().err().map(|e| &e.message)
        );
        assert!(peak <= bound, "budget {budget}: heap {peak} > {bound}");
        if budget < seal_bytes * 3 {
            // Refused before the seal is fetched: nothing near its size was allocated.
            let error = outcome.result.outcome.unwrap_err();
            assert_eq!(
                error.kind,
                LeafErrorKindV1::LimitExceeded,
                "{}",
                error.message
            );
            assert!(
                error.message.contains("opening the sealed input"),
                "{}",
                error.message
            );
            assert!(peak < seal_bytes, "heap {peak}");
        } else {
            assert!(
                outcome.result.outcome.is_ok(),
                "{:?}",
                outcome.result.outcome
            );
            assert!(outcome.metrics.peak_buffered_bytes <= budget);
        }
    }
}
