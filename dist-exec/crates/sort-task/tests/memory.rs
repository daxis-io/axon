//! The sort operators' measured heap stays within the documented bound (the pool, plus twice
//! `max_buffered_bytes`, plus 8 MiB), measured with a counting global allocator (one test
//! function, so nothing else allocates concurrently). Inputs are read through a store that
//! copies every object, as a remote store's body would be a fresh allocation; bytes the task
//! writes are the store's once handed over (an in-memory store keeps them), so they do not count
//! as the task's heap.
//!
//! - M1: a forced-spill sort of ~24 MiB of input under a 4 MiB pool (spilling to disk).
//! - M2: a 64-way merge (fan-in 64, the contract's maximum), each run of several parts: one
//!   cursor batch per run in the pool, one part per cursor (plus the one being verified) in the
//!   accounting.
//! - M3: ROW_NUMBER over a hot partition (every row one PARTITION BY key) under a 4 MiB pool.
mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use axon_object_commit::{
    CommitStore, ETag, ListedObject, PutIfAbsent, PutIfMatch, StoreFuture, StoredObject,
};
use axon_scan_leaf::export::run_schema;
use axon_scan_task::v3::*;
use axon_sort_task::{SortMetrics, SortOptions};
use bytes::Bytes;
use common::*;

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
/// Bytes handed to the in-memory store by writes: the store keeps them, the task does not, so
/// the measured heap is what is live beyond them.
static STORED: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn net(live: usize) -> usize {
    live.saturating_sub(STORED.load(Ordering::SeqCst))
}

fn grow(n: usize) {
    let live = LIVE.fetch_add(n, Ordering::SeqCst) + n;
    PEAK.fetch_max(net(live), Ordering::SeqCst);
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
        STORED.fetch_add(bytes.len(), Ordering::SeqCst);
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

fn fields() -> Vec<RowFieldV3> {
    vec![
        field("id", RowTypeV3::Int64),
        field("v", RowTypeV3::Float64),
        field("payload", RowTypeV3::Utf8),
    ]
}

fn run() -> SortedRunSpecV3 {
    SortedRunSpecV3 {
        fields: fields(),
        order: vec![asc("v"), asc("id")],
    }
}

/// `n` rows from `first`: scattered values, a `width`-byte payload.
fn rows(first: i64, n: i64, width: usize, scattered: bool) -> RecordBatch {
    let ids: Vec<i64> = (first..first + n).collect();
    let values: Vec<f64> = ids
        .iter()
        .map(|i| {
            if scattered {
                ((i * 7919) % 100_003) as f64
            } else {
                *i as f64
            }
        })
        .collect();
    RecordBatch::try_new(
        run_schema(&run()),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Float64Array::from(values)),
            Arc::new(StringArray::from(vec!["p".repeat(width); n as usize])),
        ],
    )
    .unwrap()
}

/// Runs `envelope` through a copying store; returns the result, metrics and the heap's high
/// water above the baseline (the sealed objects), asserting the documented bound.
async fn measure(
    name: &str,
    env: &Env,
    envelope: &TaskEnvelopeV3,
    limits: &SortLimitsV3,
    scratch: &tempfile::TempDir,
) -> (u64, SortMetrics, u64) {
    let store: Arc<dyn CommitStore> = Arc::new(Copying(env.store.clone()));
    let base = net(LIVE.load(Ordering::SeqCst));
    PEAK.store(base, Ordering::SeqCst);
    let (result, metrics) = run_with(
        &store,
        envelope,
        SortOptions {
            scratch_root: Some(scratch.path().to_path_buf()),
            ..SortOptions::default()
        },
    )
    .await;
    let heap = PEAK.load(Ordering::SeqCst).saturating_sub(base) as u64;
    let bound = limits.max_pool_bytes + 2 * limits.max_buffered_bytes + (8 << 20);
    eprintln!(
        "{name}: {:?}; heap high-water {heap} (bound {bound}); pool peak {}, accounted peak {}, \
         spilled {} bytes in {} files, batch rows {}",
        result.as_ref().map_err(|(k, m)| format!("{k:?}: {m}")),
        metrics.peak_pool_bytes,
        metrics.peak_buffered_bytes,
        metrics.spilled_bytes,
        metrics.spill_count,
        metrics.batch_rows,
    );
    assert!(heap <= bound, "{name}: heap {heap} over the bound {bound}");
    assert!(
        std::fs::read_dir(scratch.path()).unwrap().next().is_none(),
        "{name}: scratch removed"
    );
    (result.expect(name), metrics, heap)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn measured_heap_stays_within_the_documented_bound() {
    let scratch = tempfile::tempdir().unwrap();

    // M1: a forced-spill sort of 200,000 rows (~24 MiB of input) under a 4 MiB pool.
    let input = exchange(fields(), "id", 1);
    let env = Env::new("m1").await;
    let parts: Vec<Part> = (0..50)
        .map(|p| exchange_part(&input, 0, rows(p * 4000, 4000, 100, true)))
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let l = limits(4 << 20, 8 << 20);
    let envelope = env
        .sort_envelope(&input, &seal, &["t0"], &run(), None, l.clone())
        .await;
    let (rows_out, metrics, _) =
        measure("M1 forced-spill sort", &env, &envelope, &l, &scratch).await;
    assert_eq!(rows_out, 200_000);
    assert!(metrics.spill_count > 0, "the sort spilled");

    // M2: a 64-way merge, 64 runs of 8 parts of 256 rows (~4 MiB of runs), 32 MiB buffer.
    let spec = run();
    let env = Env::new("m2").await;
    let tasks: Vec<(String, Vec<Part>)> = (0..64)
        .map(|r| {
            let parts = (0..8)
                .map(|p| {
                    // Run r holds ids r, r + 64, ...: sorted by v = id.
                    let ids: Vec<i64> = (0..256).map(|i| (p * 256 + i) * 64 + r).collect();
                    let batch = RecordBatch::try_new(
                        run_schema(&spec),
                        vec![
                            Arc::new(Int64Array::from(ids.clone())),
                            Arc::new(Float64Array::from(
                                ids.iter().map(|i| *i as f64).collect::<Vec<_>>(),
                            )),
                            Arc::new(StringArray::from(vec!["p".repeat(100); 256])),
                        ],
                    )
                    .unwrap();
                    run_part(&spec, &[batch])
                })
                .collect();
            (format!("run-{r:02}"), parts)
        })
        .collect();
    let names: Vec<String> = tasks.iter().map(|(n, _)| n.clone()).collect();
    let seal = env.seal_runs(&spec, tasks).await;
    let l = limits(8 << 20, 32 << 20);
    let envelope = env.merge_envelope(&spec, &seal, &names, l.clone()).await;
    let (rows_out, metrics, _) = measure("M2 64-way merge", &env, &envelope, &l, &scratch).await;
    assert_eq!(rows_out, 64 * 8 * 256);
    assert_eq!(metrics.input_tasks, 64);

    // M3: ROW_NUMBER over one hot partition (every row the same PARTITION BY key), spilling.
    let window_fields = vec![
        field("id", RowTypeV3::Int64),
        field("v", RowTypeV3::Float64),
        field("payload", RowTypeV3::Utf8),
        field("k", RowTypeV3::Int64),
    ];
    let input = exchange(window_fields.clone(), "k", 4);
    let hot = (0i64..)
        .find(|k| axon_scan_task::partition_of(&[axon_scan_task::ScalarV1::Int64(*k)], 4) == 1)
        .unwrap();
    let env = Env::new("m3").await;
    let parts: Vec<Part> = (0..50)
        .map(|p| {
            let base = rows(p * 4000, 4000, 100, true);
            let mut columns = base.columns().to_vec();
            columns.push(Arc::new(Int64Array::from(vec![hot; 4000])));
            let batch =
                RecordBatch::try_new(axon_scan_leaf::export::exchange_schema(&input), columns)
                    .unwrap();
            exchange_part(&input, 1, batch)
        })
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let spec = RowNumberSpecV3 {
        input: input.clone(),
        order: vec![asc("v")],
        ties: vec![asc("id")],
        output_name: "rn".into(),
    };
    let l = limits(4 << 20, 8 << 20);
    let envelope = env.window_envelope(&spec, &seal, 1, l.clone()).await;
    let (rows_out, metrics, _) =
        measure("M3 hot-partition window", &env, &envelope, &l, &scratch).await;
    assert_eq!(rows_out, 200_000);
    assert!(metrics.spill_count > 0, "the hot partition spilled");
}
