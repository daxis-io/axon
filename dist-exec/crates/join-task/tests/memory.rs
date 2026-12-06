//! The join's measured heap stays within its documented bound (the pool, plus twice
//! `max_buffered_bytes`, plus 8 MiB), measured with a counting global allocator (one test
//! function, so nothing else allocates concurrently). Parts are read through a store that
//! copies every object, as a remote store's body would be a fresh allocation.
//!
//! - J5: single-batch parts queue in both input channels before DataFusion polls the probe
//!   side: each part's charge lasts until DataFusion has taken its batches (and, for the probe,
//!   finished with them), so the accounting covers every part alive.
//! - J1: a 128 KiB build row matching 8,192 probe rows at an 8 MiB cap: the output batch size is
//!   derived from the widest rows, so DataFusion never materializes more than the output
//!   allowance; the cap fails typed (or, under it, the join succeeds within bound). A joined
//!   row that cannot fit the allowance is refused before DataFusion runs.
mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use axon_join_task::{JoinMetrics, JoinOptions};
use axon_object_commit::{
    CommitStore, ETag, ListedObject, PutIfAbsent, PutIfMatch, StoreFuture, StoredObject,
};
use axon_scan_leaf::export::row_exchange::exchange_schema;
use axon_scan_task::v3::*;
use axon_scan_task::LeafErrorKindV1;
use bytes::Bytes;
use common::*;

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

/// A store whose reads return fresh copies (as a remote store's response bodies are).
struct Copying(Arc<dyn CommitStore>);

impl CommitStore for Copying {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        self.0.put_if_absent(key, bytes)
    }
    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            Ok(self.0.get(key, max_bytes).await?.map(|o| StoredObject {
                bytes: Bytes::from(o.bytes.to_vec()),
                etag: o.etag,
            }))
        })
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        self.0.put_if_match(key, bytes, etag)
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.0.delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.0.list(prefix)
    }
    fn backend(&self) -> String {
        "copying".into()
    }
}

/// Both sides `k bigint, v string`, the right side builds.
fn join_spec() -> HashJoinSpecV3 {
    let side = || spec(&[("k", RowTypeV3::Int64), ("v", RowTypeV3::Utf8)], "k");
    HashJoinSpecV3 {
        join_type: JoinTypeV3::Inner,
        left: side(),
        right: side(),
        build_side: JoinSideV3::Right,
        output_names: vec!["lk".into(), "lv".into(), "rk".into(), "rv".into()],
    }
}

/// One single-batch part of `rows` rows of key `key`, each with a `width`-byte value.
fn rows_part(key: i64, rows: usize, width: usize) -> Part {
    let batch = RecordBatch::try_new(
        exchange_schema(&join_spec().left),
        vec![
            Arc::new(Int64Array::from(vec![key; rows])),
            Arc::new(StringArray::from(vec!["v".repeat(width); rows])),
        ],
    )
    .unwrap();
    part(&join_spec().left, batch)
}

fn limits(max_buffered_bytes: u64, max_output_bytes: u64) -> HashJoinLimitsV3 {
    HashJoinLimitsV3 {
        max_part_bytes: 16 << 20,
        max_build_bytes: 64 << 20,
        max_pool_bytes: 32 << 20,
        batch_rows: 8192,
        max_output_rows: 1 << 20,
        max_output_bytes,
        max_buffered_bytes,
    }
}

struct Measured {
    result: Result<u64, (LeafErrorKindV1, String)>,
    metrics: JoinMetrics,
    heap: u64,
    bound: u64,
}

/// Runs the case through a copying store and measures the heap's high water above the
/// baseline (the sealed objects).
async fn measure(name: &str, case: Case, limits: &HashJoinLimitsV3) -> Measured {
    let case = Case {
        store: Arc::new(Copying(case.store)),
        root: case.root,
        envelope: case.envelope,
    };
    let base = LIVE.load(Ordering::SeqCst);
    PEAK.store(base, Ordering::SeqCst);
    let (result, metrics) = run_with(&case, JoinOptions::default()).await;
    let heap = PEAK.load(Ordering::SeqCst).saturating_sub(base) as u64;
    let bound = limits.max_pool_bytes + 2 * limits.max_buffered_bytes + (8 << 20);
    eprintln!(
        "{name}: {:?}; heap high-water {heap} (bound {bound}); accounted peak {}, pool peak {}, \
         output batch rows {}, output rows {}",
        result.as_ref().map_err(|(k, m)| format!("{k:?}: {m}")),
        metrics.peak_buffered_bytes,
        metrics.peak_pool_bytes,
        metrics.output_batch_rows,
        metrics.output_rows,
    );
    assert!(heap <= bound, "{name}: heap {heap} over the bound {bound}");
    Measured {
        result,
        metrics,
        heap,
        bound,
    }
}

#[tokio::test]
async fn measured_heap_stays_within_the_documented_bound() {
    let spec = join_spec();
    let ks = keys(PARTITION, 128, 1);

    // J5: 64 small build parts keep DataFusion collecting while 16 single-batch probe parts
    // of 4 MiB queue in their channel (and the feeder holds the next); none match, so the
    // input path is all there is. Every part alive is charged: the heap stays within the
    // accounted peak, the pool's peak and 2 MiB.
    let build: Vec<Part> = (0..64).map(|i| rows_part(ks[i], 1, 1 << 10)).collect();
    let probe: Vec<Part> = (0..16)
        .map(|i| rows_part(ks[100 + i], 1, 4 << 20))
        .collect();
    // 40 MiB: a batch of one 4 MiB joined row, in both copies DataFusion holds, fits the
    // 10 MiB output allowance.
    let l = limits(40 << 20, 1 << 30);
    let case = seal("queued", &spec, probe, build, l.clone(), &no_tweak).await;
    let m = measure("J5 queued parts", case, &l).await;
    match &m.result {
        Ok(rows) => assert_eq!(*rows, 0),
        Err((kind, message)) => assert_eq!(*kind, LeafErrorKindV1::LimitExceeded, "{message}"),
    }
    let covered = m.metrics.peak_buffered_bytes + m.metrics.peak_pool_bytes + (2 << 20);
    assert!(
        m.heap <= covered,
        "J5: heap {} beyond the accounted {} + pool {} + 2 MiB",
        m.heap,
        m.metrics.peak_buffered_bytes,
        m.metrics.peak_pool_bytes
    );
    // With output (two 4 MiB probe rows match): within the documented bound.
    let build: Vec<Part> = (0..64).map(|i| rows_part(ks[i], 1, 1 << 10)).collect();
    let probe: Vec<Part> = (0..16)
        .map(|i| rows_part(if i < 2 { ks[i] } else { ks[100 + i] }, 1, 4 << 20))
        .collect();
    let case = seal("queued-out", &spec, probe, build, l.clone(), &no_tweak).await;
    let m = measure("J5 queued parts, two matches", case, &l).await;
    match &m.result {
        Ok(rows) => assert_eq!(*rows, 2),
        Err((kind, message)) => assert_eq!(*kind, LeafErrorKindV1::LimitExceeded, "{message}"),
    }

    // J1: one 128 KiB build row matching 8,192 probe rows (1 GiB of joined rows) at an 8 MiB
    // cap: typed LimitExceeded, DataFusion's batches bounded by the derived batch size.
    let key = ks[0];
    let l = limits(8 << 20, 8 << 20);
    let case = seal(
        "wide",
        &spec,
        vec![rows_part(key, 8192, 8)],
        vec![rows_part(key, 1, 128 << 10)],
        l.clone(),
        &no_tweak,
    )
    .await;
    let m = measure("J1 128 KiB x 8192 at 8 MiB", case, &l).await;
    let (kind, message) = m.result.expect_err("over the output cap");
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("max_output_bytes"), "{message}");
    assert!(
        m.metrics.output_batch_rows < 64,
        "{}",
        m.metrics.output_batch_rows
    );
    let _ = m.bound;

    // Under the cap: 48 matching probe rows (6 MiB of joined rows) succeed within bound.
    let case = seal(
        "wide-ok",
        &spec,
        vec![rows_part(key, 48, 8)],
        vec![rows_part(key, 1, 128 << 10)],
        l.clone(),
        &no_tweak,
    )
    .await;
    let m = measure("J1 128 KiB x 48 at 8 MiB", case, &l).await;
    assert_eq!(m.result.expect("under the cap"), 48);

    // A single joined row over the output allowance (16 MiB / 4) is refused before DataFusion
    // runs.
    let l = limits(16 << 20, 8 << 20);
    let case = seal(
        "too-wide",
        &spec,
        vec![rows_part(key, 1, 8)],
        vec![rows_part(key, 1, 4608 << 10)],
        l.clone(),
        &no_tweak,
    )
    .await;
    let m = measure("J1 one 4.5 MiB row at 16 MiB", case, &l).await;
    let (kind, message) = m.result.expect_err("a row over the allowance");
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("cannot fit"), "{message}");
    assert_eq!(m.metrics.output_rows, 0);
}
