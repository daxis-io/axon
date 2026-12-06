//! Measured high-water marks of the **fused probe scan** of a broadcast join
//! (`axon_scan_leaf::export::scan_rows`, a counting global allocator).
//!
//! The leaf memory contract holds for it as for an export: the heap it allocates stays at most
//! `2 × max_buffered_bytes + 8 MiB` above what was live before it started, and the accounted
//! peak never exceeds `max_buffered_bytes`. The consumer here stands in for the join's probe
//! side: it really holds the last four batches it was handed (the channel's two, the one
//! DataFusion probes and one more, as the join's consumer charges), and reports them as held,
//! so the scan charges them before every fetch and decode. The tests share the process-wide
//! counters, so each holds one lock for its whole run and no other test allocates concurrently.
mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::RecordBatch;
use axon_scan_leaf::export::encoder::slice_cost;
use axon_scan_leaf::export::{scan_rows, RowConsumer, WriteFuture};
use axon_scan_leaf::ManualClock;
use axon_scan_task::*;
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
            // The old and new blocks may coexist during a move: count the larger transiently.
            grow(new_size);
            LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        }
        p
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The heap `f` allocated above what was live when it started, at its peak.
fn high_water<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let base = LIVE.load(Ordering::SeqCst);
    PEAK.store(base, Ordering::SeqCst);
    let r = f();
    let peak = PEAK.load(Ordering::SeqCst);
    (r, peak.saturating_sub(base) as u64)
}

/// A commit store that keeps documents but drops part bodies (they are uploads, not memory the
/// task holds once written), so the measurement is the task's own heap.
/// The tests of this binary share the process-wide counters: they run one at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The join's probe side as the scan sees it (a slow consumer): holds the last four batches,
/// charges what they retain, and records the most any batch retained beyond its own rows.
#[derive(Default)]
struct Window {
    held: VecDeque<RecordBatch>,
    rows: u64,
    peak_held: u64,
    /// The largest `retained - 2 x own` of any batch handed over (a view pinning a parent).
    worst_pin: i64,
}

impl RowConsumer for Window {
    fn push(&mut self, rows: RecordBatch) -> WriteFuture<'_, ()> {
        Box::pin(async move {
            let own = slice_cost(&rows) as i64;
            let retained = rows.get_array_memory_size() as i64;
            self.worst_pin = self.worst_pin.max(retained - 2 * own);
            self.rows += rows.num_rows() as u64;
            self.held.push_back(rows);
            while self.held.len() > 4 {
                self.held.pop_front();
            }
            self.peak_held = self.peak_held.max(self.held());
            Ok(())
        })
    }

    fn held(&self) -> u64 {
        self.held
            .iter()
            .map(|b| (b.get_array_memory_size() as u64).max(slice_cost(b)))
            .sum()
    }
}

/// Plain (no dictionary) UTF-8 rows with skewed widths: in every 512-row row group the first
/// 128 rows hold 8 KiB strings and the rest 16 bytes, so the scan's per-group batch size
/// (from the average width) decodes batches of the wide rows several times its per-range
/// allowance, which it reconstructs in ranges: zero-copy views of the decoded batch.
fn skewed_plain_table(name: &str, groups: usize) -> std::path::PathBuf {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("key", DataType::Utf8, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let rows = groups * 512;
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let payload: Vec<String> = (0..rows)
        .map(|i| {
            let len = if i % 512 < 128 { 8192 } else { 16 };
            (0..len)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    char::from(b'!' + (state % 90) as u8)
                })
                .collect()
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(StringArray::from(
                (0..rows)
                    .map(|i| format!("k{}", i % 997))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(payload)),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(512))
        .set_dictionary_enabled(false)
        .build();
    let file = dir.join("part-0.parquet");
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        schema,
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": rows}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "key", "type": "string", "nullable": true, "metadata": {}},
        {"name": "payload", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

/// `id bigint`, `key string` (`k{id % 997}`) and an incompressible `payload` of variable width
/// up to `width`, in row groups of 256.
fn table(name: &str, rows: usize, width: usize) -> std::path::PathBuf {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("key", DataType::Utf8, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    let payload: Vec<String> = (0..rows)
        .map(|i| {
            let len = (i * 7_919) % width.max(1);
            (0..len)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    char::from(b'!' + (state % 90) as u8)
                })
                .collect()
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(StringArray::from(
                (0..rows)
                    .map(|i| format!("k{}", i % 997))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(payload)),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(256))
        .build();
    let file = dir.join("part-0.parquet");
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        schema,
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": rows}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "key", "type": "string", "nullable": true, "metadata": {}},
        {"name": "payload", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

/// A table of `rows` rows whose `payload` is one of four 4 KiB strings (dictionary-encoded by
/// the Parquet writer, expanded by the scan once admitted), in row groups of 2,048.
fn dictionary_table(name: &str, rows: usize) -> std::path::PathBuf {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("key", DataType::Utf8, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let values: Vec<String> = (0..4)
        .map(|i| char::from(b'a' + i).to_string().repeat(4096))
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(StringArray::from(
                (0..rows)
                    .map(|i| format!("k{}", i % 997))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                (0..rows).map(|i| values[i % 4].clone()).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(2048))
        .build();
    let file = dir.join("part-0.parquet");
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        schema,
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": rows}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "key", "type": "string", "nullable": true, "metadata": {}},
        {"name": "payload", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

fn scan(dir: &std::path::Path, budget: u64) -> ScanTaskV2 {
    let (task, _) = table_task(dir, &["id", "key", "payload"]);
    ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "e".into(),
        task_id: "t".into(),
        attempt: 1,
        table: task.table.clone(),
        physical_schema: task.physical_schema.clone(),
        logical_schema: task.logical_schema.clone(),
        physical_predicate: None,
        files: task.files.clone(),
        projection: task.projection.clone(),
        residual_filter: None,
        aggregate: None,
        output_partitioning: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: budget,
            max_groups: 1,
            max_output_bytes: 1,
            deadline_ms: 600_000,
            max_distinct_values: 1,
        },
    }
}

#[test]
fn measured_fused_probe_scan_heap_stays_within_twice_the_budget_plus_8_mib() {
    let _serial = serial();
    for (name, dir, rows, budget, ok) in [
        // Rows up to 8 KiB (about 48 MB of payload) under 4 MiB.
        (
            "probe-mem-wide",
            table("probe-mem-wide", 12_000, 8_192),
            12_000u64,
            4u64 << 20,
            true,
        ),
        // Variable widths up to 2 KiB under a Worker-sized budget.
        (
            "probe-mem-mixed",
            table("probe-mem-mixed", 40_000, 2_048),
            40_000,
            16 << 20,
            true,
        ),
        // Dictionary-encoded 4 KiB strings, expanded by the scan (40 MB expanded) under 2 MiB.
        (
            "probe-mem-dict",
            dictionary_table("probe-mem-dict", 10_000),
            10_000,
            2 << 20,
            true,
        ),
        // 8 KiB rows under 256 KiB: a typed failure, never an abort.
        (
            "probe-mem-small",
            table("probe-mem-small", 4_000, 8_192),
            4_000,
            256 << 10,
            false,
        ),
    ] {
        let task = scan(&dir, budget);
        let io = memory_reader(&dir);
        let mut window = Window::default();
        let mut metrics = LeafMetricsV1 {
            rows_read: 0,
            rows_after_dv: 0,
            rows_after_filter: 0,
            bytes_fetched: 0,
            row_groups_read: 0,
            peak_buffered_bytes: 0,
        };
        let (outcome, peak) = high_water(|| {
            futures::executor::block_on(scan_rows(
                &task,
                &io,
                &ManualClock::new(1),
                u64::MAX / 2,
                &mut window,
                &mut metrics,
            ))
        });
        let bound = 2 * budget + (8 << 20);
        eprintln!(
            "{name}: heap high-water {peak} bytes (bound {bound}), accounted peak {} (budget \
             {budget}), consumer held at most {}, rows {} of {rows}, bytes fetched {}, outcome {:?}",
            metrics.peak_buffered_bytes,
            window.peak_held,
            window.rows,
            metrics.bytes_fetched,
            outcome.as_ref().map(|(_, rows, batches)| (*rows, *batches)).map_err(|e| e.to_string())
        );
        assert!(peak <= bound, "{name}: heap {peak} > {bound}");
        assert!(metrics.peak_buffered_bytes <= budget, "{name}");
        if ok {
            let (_, handed, _) = outcome.unwrap();
            assert_eq!((handed, window.rows), (rows, rows));
        } else {
            let error = outcome.unwrap_err();
            assert_eq!(
                error.kind,
                LeafErrorKindV1::LimitExceeded,
                "{}",
                error.message
            );
        }
    }
}

/// A selective residual filter over large plain UTF-8 batches, with a slow consumer: the rows
/// the filter keeps whole are zero-copy views of their decoded batch, and the scan's ranges of
/// a wide decoded batch are views too. Every batch handed over must be compact (retaining at
/// most twice its own rows plus slack), else the consumer would pin decoded batches the scan no
/// longer charges; the heap stays within `2 x max_buffered_bytes + 8 MiB`, or the scan fails
/// typed.
#[test]
fn a_slow_consumer_never_pins_decoded_batches_beyond_its_charge() {
    let _serial = serial();
    let dir = skewed_plain_table("probe-mem-pinned", 16);
    for (budget, ok) in [(4u64 << 20, true), (16u64 << 10, false)] {
        let mut task = scan(&dir, budget);
        // Keeps the first four row groups whole (2,048 of 8,192 rows), drops the rest.
        task.residual_filter = Some(bin("LessThan", col("id"), lit_long(2048)));
        let io = memory_reader(&dir);
        let mut window = Window::default();
        let mut metrics = LeafMetricsV1 {
            rows_read: 0,
            rows_after_dv: 0,
            rows_after_filter: 0,
            bytes_fetched: 0,
            row_groups_read: 0,
            peak_buffered_bytes: 0,
        };
        let (outcome, peak) = high_water(|| {
            futures::executor::block_on(scan_rows(
                &task,
                &io,
                &ManualClock::new(1),
                u64::MAX / 2,
                &mut window,
                &mut metrics,
            ))
        });
        let bound = 2 * budget + (8 << 20);
        eprintln!(
            "probe-mem-pinned budget {budget}: heap high-water {peak} bytes (bound {bound}), \
             accounted peak {}, consumer held at most {}, worst pin {} bytes, rows {}, \
             outcome {:?}",
            metrics.peak_buffered_bytes,
            window.peak_held,
            window.worst_pin,
            window.rows,
            outcome
                .as_ref()
                .map(|(_, rows, batches)| (*rows, *batches))
                .map_err(|e| e.to_string())
        );
        assert!(peak <= bound, "heap {peak} > {bound}");
        assert!(metrics.peak_buffered_bytes <= budget);
        assert!(
            window.worst_pin <= 64 << 10,
            "a handed-over batch retains {} bytes beyond twice its own rows",
            window.worst_pin
        );
        if ok {
            let (_, rows, _) = outcome.unwrap();
            assert_eq!((rows, window.rows), (2048, 2048));
        } else {
            assert_eq!(outcome.unwrap_err().kind, LeafErrorKindV1::LimitExceeded);
        }
    }
}
