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

/// [`measure_result`] for a task that must succeed: its rows.
async fn measure(
    name: &str,
    env: &Env,
    envelope: &TaskEnvelopeV3,
    limits: &SortLimitsV3,
    scratch: &tempfile::TempDir,
) -> (u64, SortMetrics, u64) {
    let (result, metrics, heap) = measure_result(name, env, envelope, limits, scratch).await;
    (result.expect(name), metrics, heap)
}

/// Runs `envelope` through a copying store; returns the result, metrics and the heap's high
/// water above the baseline (the sealed objects), asserting the documented bound.
async fn measure_result(
    name: &str,
    env: &Env,
    envelope: &TaskEnvelopeV3,
    limits: &SortLimitsV3,
    scratch: &tempfile::TempDir,
) -> (
    Result<u64, (axon_scan_task::LeafErrorKindV1, String)>,
    SortMetrics,
    u64,
) {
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
    (result, metrics, heap)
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
    top_k_and_merge_fetch(&scratch).await;
    top_k_heap_capacity(&scratch).await;
    top_k_key_scratch(&scratch).await;
    merge_cursor_holds(&scratch).await;
    merge_cursor_wide_rows(&scratch).await;
    crowded_scratch_root().await;
}

/// R1: a scratch root shared with 150,000 unrelated entries (as the OS temporary directory can
/// be). Creating a task's scratch directory streams the root's entries and keeps only its own
/// candidates (`axon-stage-`, `axon-sort-`, `axon-reclaim-`), never the other names: at M10's
/// budget (pool 128 KiB, buffer 3 MiB; bound 14.8 MB) the heap stays within the bound and does
/// not grow with the root (under 4 MiB), M10's top-k is still declined at its admission (after
/// its scratch directory was created), a full sort of 1,000 rows succeeds, and only the
/// unrelated entries remain. cccf2d7 collected every name of the root before filtering (about
/// 20 MB here, over the bound).
async fn crowded_scratch_root() {
    let crowded = tempfile::tempdir().unwrap();
    for i in 0..150_000u32 {
        std::fs::File::create(crowded.path().join(format!(
            "unrelated-{i:06}-a-temporary-file-another-program-left-in-the-shared-tmp-dir.tmp"
        )))
        .unwrap();
    }
    let tiny = vec![field("b", RowTypeV3::Int8)];
    let run = SortedRunSpecV3 {
        fields: tiny.clone(),
        order: vec![asc("b")],
    };
    let input = exchange(tiny.clone(), "b", 1);
    let env = Env::new("m12").await;
    let part = |p: i64, n: i64| {
        let values: Vec<i8> = (0..n)
            .map(|i| (((p * n + i) * 7919) % 251 - 125) as i8)
            .collect();
        let batch = RecordBatch::try_new(
            run_schema(&run),
            vec![Arc::new(arrow_array::Int8Array::from(values))],
        )
        .unwrap();
        exchange_part(&input, 0, batch)
    };
    let l = limits(128 << 10, 3 << 20);
    let bound = l.max_pool_bytes + 2 * l.max_buffered_bytes + (8 << 20);
    let seal = env
        .seal_exchange(
            &input,
            vec![
                ("t0".into(), (0..4).map(|p| part(p, 8192)).collect()),
                ("t1".into(), vec![part(9, 1000)]),
            ],
        )
        .await;
    for (name, task, fetch) in [
        ("M12 LIMIT 1, crowded scratch root", "t0", Some(1)),
        ("M12 sort of 1,000 rows, crowded scratch root", "t1", None),
    ] {
        let mut envelope = env
            .sort_envelope(&input, &seal, &[task], &run, fetch, l.clone())
            .await;
        envelope.identity.task_id = format!("{name}-task");
        let store: Arc<dyn CommitStore> = Arc::new(Copying(env.store.clone()));
        let base = net(LIVE.load(Ordering::SeqCst));
        PEAK.store(base, Ordering::SeqCst);
        let (result, _) = run_with(
            &store,
            &envelope,
            SortOptions {
                scratch_root: Some(crowded.path().to_path_buf()),
                ..SortOptions::default()
            },
        )
        .await;
        let heap = PEAK.load(Ordering::SeqCst).saturating_sub(base) as u64;
        eprintln!(
            "{name}: {:?}; heap high-water {heap} (bound {bound})",
            result.as_ref().map_err(|(k, m)| format!("{k:?}: {m}"))
        );
        assert!(heap <= bound, "{name}: heap {heap} over the bound {bound}");
        assert!(
            heap < 4 << 20,
            "{name}: heap {heap} grows with the root's unrelated entries"
        );
        match fetch {
            Some(_) => {
                let (kind, message) = result.expect_err("declined at its admission");
                assert_eq!(
                    kind,
                    axon_scan_task::LeafErrorKindV1::LimitExceeded,
                    "{message}"
                );
                assert!(message.contains("declined at admission"), "{message}");
            }
            None => assert_eq!(result.expect("the sort succeeds"), 1000),
        }
    }
    let mut remaining = 0;
    for entry in std::fs::read_dir(crowded.path()).unwrap() {
        let name = entry.unwrap().file_name();
        assert!(
            !name.to_string_lossy().starts_with("axon-"),
            "{name:?} was left behind"
        );
        remaining += 1;
    }
    assert_eq!(remaining, 150_000);
}

/// Q4: a merge cursor's cross-part order check retains only the run's key columns of the last
/// row it saw (a one-row copy of those columns), charged to the cursor, never the whole row.
/// M11: a 16-way merge at the defaults over runs of six parts that each hold **one** row, as
/// wide as the largest part a cursor admits (`max_buffered_bytes / 2 / 16 /
/// MERGE_CURSOR_HOLD`): the input side's accounted peak stays within the cursors' half of the
/// buffer, and the retained keys are a few dozen bytes per cursor. bfb9312 retained a copy of
/// the whole last row (as wide as a part) beside the seven part ceilings it sized for (input
/// peak 17.2 MB, over the 16 MiB half).
async fn merge_cursor_wide_rows(scratch: &tempfile::TempDir) {
    let spec = run();
    let defaults = SortLimitsV3 {
        max_part_bytes: 64 << 20,
        max_pool_bytes: 96 << 20,
        max_scratch_bytes: 16 << 30,
        batch_rows: 8192,
        max_buffered_bytes: 32 << 20,
    };
    let per_part = defaults.max_buffered_bytes / 2 / 16 / axon_sort_task::MERGE_CURSOR_HOLD;
    let part = |id: i64, width: usize| {
        let batch = RecordBatch::try_new(
            run_schema(&spec),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(Float64Array::from(vec![id as f64])),
                Arc::new(StringArray::from(vec!["w".repeat(width)])),
            ],
        )
        .unwrap();
        run_part(&spec, &[batch])
    };
    // One row whose payload brings the part just under the cap (the framing and padding,
    // measured).
    let probe = (per_part - 8192) as usize;
    let mut width = per_part as usize - (part(0, probe).bytes.len() - probe);
    while part(0, width).bytes.len() as u64 > per_part {
        width -= 8;
    }
    let tasks: Vec<(String, Vec<Part>)> = (0..16i64)
        .map(|r| {
            let parts = (0..6i64).map(|p| part(p * 16 + r, width)).collect();
            (format!("run-{r:02}"), parts)
        })
        .collect();
    let largest = tasks
        .iter()
        .flat_map(|(_, parts)| parts.iter().map(|p| p.bytes.len() as u64))
        .max()
        .unwrap();
    assert!(
        largest <= per_part && largest + 64 > per_part,
        "{largest} vs {per_part}"
    );
    let env = Env::new("m11").await;
    let names: Vec<String> = tasks.iter().map(|(n, _)| n.clone()).collect();
    let seal = env.seal_runs(&spec, tasks).await;
    let envelope = env
        .merge_envelope(&spec, &seal, &names, defaults.clone())
        .await;
    let (rows_out, metrics, heap) = measure(
        "M11 16-way merge of one-row parts at the cursor cap",
        &env,
        &envelope,
        &defaults,
        scratch,
    )
    .await;
    assert_eq!(rows_out, 16 * 6);
    let allowance = defaults.max_buffered_bytes / 2;
    eprintln!(
        "M11: parts of {largest} bytes (cap {per_part}), input accounted peak {} (allowance \
         {allowance}), heap {heap}",
        metrics.peak_input_bytes
    );
    assert!(
        metrics.peak_input_bytes <= allowance,
        "the input side's accounted peak {} exceeds the cursors' half {allowance}",
        metrics.peak_input_bytes
    );
    assert!(
        heap <= metrics.peak_pool_bytes + allowance + defaults.max_buffered_bytes / 2 + (8 << 20),
        "heap {heap} beyond the pool's peak, the input allowance, the output half and 8 MiB"
    );
}

/// Q1: DataFusion 56's TopK allocates its key scratch when it is built, before its reservation
/// sees it: `empty_rows(batch_size, 20 x batch_size)`, 20 bytes of key data and one `usize`
/// offset per batch row (224 KiB at 8,192 rows), whatever its `k`. M10: `LIMIT 1` over 8,192-row
/// `Int8` batches under a 128 KiB pool: declined at admission (typed `LimitExceeded`, the key
/// scratch named) before the TopK is built, so DataFusion never ran (pool peak 0). bfb9312
/// admitted it (it counted one byte-wide key per batch row, 16 KiB) and built the TopK.
async fn top_k_key_scratch(scratch: &tempfile::TempDir) {
    let tiny = vec![field("b", RowTypeV3::Int8)];
    let run = SortedRunSpecV3 {
        fields: tiny.clone(),
        order: vec![asc("b")],
    };
    let input = exchange(tiny.clone(), "b", 1);
    let env = Env::new("m10").await;
    let parts: Vec<Part> = (0..4i64)
        .map(|p| {
            let values: Vec<i8> = (0..8192i64)
                .map(|i| (((p * 8192 + i) * 7919) % 251 - 125) as i8)
                .collect();
            let batch = RecordBatch::try_new(
                run_schema(&run),
                vec![Arc::new(arrow_array::Int8Array::from(values))],
            )
            .unwrap();
            exchange_part(&input, 0, batch)
        })
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let l = limits(128 << 10, 3 << 20);
    let envelope = env
        .sort_envelope(&input, &seal, &["t0"], &run, Some(1), l.clone())
        .await;
    let (result, metrics, heap) = measure_result(
        "M10 LIMIT 1 x 8,192-row Int8 batches",
        &env,
        &envelope,
        &l,
        scratch,
    )
    .await;
    let (kind, message) = result.expect_err("refused at admission");
    assert_eq!(
        kind,
        axon_scan_task::LeafErrorKindV1::LimitExceeded,
        "{message}"
    );
    assert!(
        message.contains("declined at admission") && message.contains("key scratch"),
        "{message}"
    );
    assert_eq!(metrics.batch_rows, 8192, "8,192-row batches");
    assert_eq!(
        metrics.peak_pool_bytes, 0,
        "refused before the TopK was built"
    );
    eprintln!("M10: refused, heap {heap} (pool {})", l.max_pool_bytes);
}

/// P4: a merge at the default fan-in (16) and default limits (96 MiB pool, 32 MiB buffer) over
/// runs whose parts are near the largest size a cursor admits (`max_buffered_bytes / 2 / 16 /
/// MERGE_CURSOR_HOLD`, 128 KiB): the input side's accounted peak stays within the cursors' half
/// of the buffer and the heap within the bound. Parts of ~240 KB (which 3cbb0ac admitted: it
/// counted two part holds per cursor, not eight) are declined before any part is read.
async fn merge_cursor_holds(scratch: &tempfile::TempDir) {
    let spec = run();
    let defaults = SortLimitsV3 {
        max_part_bytes: 64 << 20,
        max_pool_bytes: 96 << 20,
        max_scratch_bytes: 16 << 30,
        batch_rows: 8192,
        max_buffered_bytes: 32 << 20,
    };
    let runs = |rows_per_part: i64| -> Vec<(String, Vec<Part>)> {
        (0..16i64)
            .map(|r| {
                let parts = (0..6i64)
                    .map(|p| {
                        let ids: Vec<i64> = (0..rows_per_part)
                            .map(|i| (p * rows_per_part + i) * 16 + r)
                            .collect();
                        let batch = RecordBatch::try_new(
                            run_schema(&spec),
                            vec![
                                Arc::new(Int64Array::from(ids.clone())),
                                Arc::new(Float64Array::from(
                                    ids.iter().map(|i| *i as f64).collect::<Vec<_>>(),
                                )),
                                Arc::new(StringArray::from(vec!["p".repeat(100); ids.len()])),
                            ],
                        )
                        .unwrap();
                        run_part(&spec, &[batch])
                    })
                    .collect();
                (format!("run-{r:02}"), parts)
            })
            .collect()
    };
    let per_part = defaults.max_buffered_bytes / 2 / 16 / axon_sort_task::MERGE_CURSOR_HOLD;
    let env = Env::new("m9").await;
    let tasks = runs(1000);
    let largest = tasks
        .iter()
        .flat_map(|(_, parts)| parts.iter().map(|p| p.bytes.len() as u64))
        .max()
        .unwrap();
    assert!(
        largest <= per_part && largest > per_part * 3 / 4,
        "{largest} vs {per_part}"
    );
    let names: Vec<String> = tasks.iter().map(|(n, _)| n.clone()).collect();
    let seal = env.seal_runs(&spec, tasks).await;
    let envelope = env
        .merge_envelope(&spec, &seal, &names, defaults.clone())
        .await;
    let (rows_out, metrics, heap) = measure(
        "M9 16-way merge at defaults",
        &env,
        &envelope,
        &defaults,
        scratch,
    )
    .await;
    assert_eq!(rows_out, 16 * 6 * 1000);
    let allowance = defaults.max_buffered_bytes / 2;
    eprintln!(
        "M9: input accounted peak {} (allowance {allowance}), heap {heap}",
        metrics.peak_input_bytes
    );
    assert!(
        metrics.peak_input_bytes <= allowance,
        "the input side's accounted peak {} exceeds the cursors' half {allowance}",
        metrics.peak_input_bytes
    );
    assert!(
        heap <= metrics.peak_pool_bytes + allowance + defaults.max_buffered_bytes / 2 + (8 << 20),
        "heap {heap} beyond the pool's peak, the input allowance, the output half and 8 MiB"
    );
    // Parts of ~240 KB: a cursor could hold eight of them, beyond its share: declined.
    let env = Env::new("m9-wide").await;
    let tasks = runs(2000);
    let names: Vec<String> = tasks.iter().map(|(n, _)| n.clone()).collect();
    let seal = env.seal_runs(&spec, tasks).await;
    let envelope = env
        .merge_envelope(&spec, &seal, &names, defaults.clone())
        .await;
    let (result, metrics, _) = measure_result(
        "M9 16-way merge of 240 KB parts",
        &env,
        &envelope,
        &defaults,
        scratch,
    )
    .await;
    match result {
        Err((kind, message)) => {
            assert_eq!(
                kind,
                axon_scan_task::LeafErrorKindV1::LimitExceeded,
                "{message}"
            );
            assert!(message.contains("per-cursor budget"), "{message}");
        }
        Ok(_) => assert!(
            metrics.peak_input_bytes <= allowance,
            "admitted, and the input side's accounted peak {} exceeds {allowance}",
            metrics.peak_input_bytes
        ),
    }
}

/// P1: a top-k's admission counts DataFusion's TopK heap (40-byte entries, capacity growing by
/// doubling to the next power of two of its rows) and the owned row-format key of every
/// retained row, not only the rows' payload. M7: 600,000 one-byte (`Int8`) rows, `LIMIT
/// 600000`, a 24 MiB pool and a 3 MiB buffer: the payload is 1.2 MB, but the heap alone needs
/// 40 x 2^20 bytes: declined at admission. M8: `LIMIT 100000` of the same rows fits, within the
/// bound.
async fn top_k_heap_capacity(scratch: &tempfile::TempDir) {
    let tiny = vec![field("b", RowTypeV3::Int8)];
    let run = SortedRunSpecV3 {
        fields: tiny.clone(),
        order: vec![asc("b")],
    };
    let input = exchange(tiny.clone(), "b", 1);
    let env = Env::new("m7").await;
    let parts: Vec<Part> = (0..12i64)
        .map(|p| {
            let values: Vec<i8> = (0..50_000i64)
                .map(|i| (((p * 50_000 + i) * 7919) % 251 - 125) as i8)
                .collect();
            let batch = RecordBatch::try_new(
                run_schema(&run),
                vec![Arc::new(arrow_array::Int8Array::from(values))],
            )
            .unwrap();
            exchange_part(&input, 0, batch)
        })
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let l = limits(24 << 20, 3 << 20);
    let envelope = env
        .sort_envelope(&input, &seal, &["t0"], &run, Some(600_000), l.clone())
        .await;
    let (result, metrics, heap) =
        measure_result("M7 top-k 600,000 x Int8", &env, &envelope, &l, scratch).await;
    let (kind, message) = result.expect_err("refused at admission");
    assert_eq!(
        kind,
        axon_scan_task::LeafErrorKindV1::LimitExceeded,
        "{message}"
    );
    assert!(
        message.contains("top-k") && message.contains("heap"),
        "{message}"
    );
    assert_eq!(metrics.peak_pool_bytes, 0, "refused before DataFusion ran");
    assert!(heap < 8 << 20, "nothing materialized: heap {heap}");
    let envelope = env
        .sort_envelope(&input, &seal, &["t0"], &run, Some(100_000), l.clone())
        .await;
    let (rows_out, _, _) = measure("M8 top-k 100,000 x Int8", &env, &envelope, &l, scratch).await;
    assert_eq!(rows_out, 100_000);
}

/// M4 (O1): a top-k of 24,576 rows with 4 KiB binary payloads under a 128 MiB pool and an 8 MiB
/// buffer. DataFusion's TopK emits every retained row as one interleaved batch while its inputs
/// are live (96 MiB of rows twice, outside the pool's charge): refused at admission, typed,
/// before DataFusion runs, so nothing is materialized. M5: a wide-payload top-k that fits (900
/// rows) completes within the bound. M6: an intermediate merge keeping 800 of eight wide runs
/// (6,000 rows of 4 KiB) streams its fetch in batches, within the bound; keeping 2,000 is
/// declined at admission (a merge's whole fetch is held to the top-k admission).
async fn top_k_and_merge_fetch(scratch: &tempfile::TempDir) {
    let wide_fields = vec![
        field("id", RowTypeV3::Int64),
        field("v", RowTypeV3::Float64),
        field("payload", RowTypeV3::Binary),
    ];
    let wide_run = SortedRunSpecV3 {
        fields: wide_fields.clone(),
        order: vec![asc("v"), asc("id")],
    };
    let wide_batch = |ids: Vec<i64>, scattered: bool| {
        RecordBatch::try_new(
            run_schema(&wide_run),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Float64Array::from(
                    ids.iter()
                        .map(|i| {
                            if scattered {
                                ((i * 7919) % 100_003) as f64
                            } else {
                                *i as f64
                            }
                        })
                        .collect::<Vec<_>>(),
                )),
                Arc::new(arrow_array::BinaryArray::from_iter_values(
                    ids.iter().map(|i| vec![(*i % 251) as u8; 4096]),
                )),
            ],
        )
        .unwrap()
    };
    let input = exchange(wide_fields.clone(), "id", 1);
    let env = Env::new("m4").await;
    let parts: Vec<Part> = (0..150i64)
        .map(|p| {
            exchange_part(
                &input,
                0,
                wide_batch((p * 200..(p + 1) * 200).collect(), true),
            )
        })
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let l = limits(128 << 20, 8 << 20);
    let envelope = env
        .sort_envelope(&input, &seal, &["t0"], &wide_run, Some(24_576), l.clone())
        .await;
    let (result, metrics, heap) =
        measure_result("M4 top-k 24,576 x 4 KiB", &env, &envelope, &l, scratch).await;
    let (kind, message) = result.expect_err("refused at admission");
    assert_eq!(
        kind,
        axon_scan_task::LeafErrorKindV1::LimitExceeded,
        "{message}"
    );
    assert!(message.contains("top-k"), "{message}");
    assert_eq!(metrics.peak_pool_bytes, 0, "refused before DataFusion ran");
    assert!(heap < 16 << 20, "nothing materialized: heap {heap}");
    let envelope = env
        .sort_envelope(&input, &seal, &["t0"], &wide_run, Some(900), l.clone())
        .await;
    let (rows_out, _, _) = measure("M5 top-k 900 x 4 KiB", &env, &envelope, &l, scratch).await;
    assert_eq!(rows_out, 900);
    let env = Env::new("m6").await;
    let tasks: Vec<(String, Vec<Part>)> = (0..8i64)
        .map(|r| {
            // 50 parts of 15 rows (~62 KB each, within a cursor's share of the buffer).
            let parts = (0..50i64)
                .map(|p| {
                    let ids: Vec<i64> = (0..15).map(|i| (p * 15 + i) * 8 + r).collect();
                    run_part(&wide_run, &[wide_batch(ids, false)])
                })
                .collect();
            (format!("run-{r}"), parts)
        })
        .collect();
    let names: Vec<String> = tasks.iter().map(|(n, _)| n.clone()).collect();
    let seal = env.seal_runs(&wide_run, tasks).await;
    let l = limits(16 << 20, 8 << 20);
    // The whole fetch is held to the top-k admission (fail closed): 2,000 rows of 4 KiB emitted
    // next to the output path's copy exceed the 8 MiB buffer.
    let envelope = env
        .intermediate_merge_envelope(&wide_run, &seal, &names, Some(2000), l.clone())
        .await;
    let (result, _, _) = measure_result(
        "M6 merge with fetch 2,000 x 4 KiB",
        &env,
        &envelope,
        &l,
        scratch,
    )
    .await;
    let (kind, message) = result.expect_err("refused at admission");
    assert_eq!(
        kind,
        axon_scan_task::LeafErrorKindV1::LimitExceeded,
        "{message}"
    );
    assert!(message.contains("a merge keeping"), "{message}");
    let envelope = env
        .intermediate_merge_envelope(&wide_run, &seal, &names, Some(800), l.clone())
        .await;
    let (rows_out, _, _) = measure(
        "M6 merge with fetch 800 x 4 KiB",
        &env,
        &envelope,
        &l,
        scratch,
    )
    .await;
    assert_eq!(rows_out, 800);
}
