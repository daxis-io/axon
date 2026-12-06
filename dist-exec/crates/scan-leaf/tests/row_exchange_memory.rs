//! Measured high-water marks of the row exchange sink (a counting global allocator).
//!
//! The export sink's guarantee holds for row exchange parts too: while a `ScanToObjects` task
//! with a `RowExchange` sink runs, the heap it allocates stays at most
//! `2 × max_buffered_bytes + 8 MiB` above what was live before it started. Everything that grows
//! with the input is reserved first: decoder fetches, the decoded batch, routing, every piece's
//! Arrow IPC encoding (an upper bound, into fixed chunks that never reallocate), closing a part
//! (one buffer of its exact size), the manifest, the receipt and upload copies. Every scenario
//! runs in one test function so no other test allocates concurrently.
mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axon_object_commit::{
    CommitStore, ListedObject, MemoryCommitStore, PutIfAbsent, PutIfMatch, StoreFuture,
    StoredObject,
};
use axon_scan_leaf::export::sink_row_exchange_spec;
use axon_scan_leaf::{execute_scan_to_objects, ExportOptions, ManualClock};
use axon_scan_task::v3::*;
use axon_scan_task::*;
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
struct DropParts(MemoryCommitStore);

impl CommitStore for DropParts {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        if key.ends_with(".rows") {
            drop(bytes);
            return Box::pin(async { Ok(PutIfAbsent::Created) });
        }
        self.0.put_if_absent(key, bytes)
    }
    fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
        self.0.get(key, max)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a axon_object_commit::ETag,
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
        "drop-parts".into()
    }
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

struct Case {
    name: &'static str,
    rows: usize,
    width: usize,
    budget: u64,
    target: u64,
    keys: &'static [&'static str],
    partitions: u32,
}

fn run(case: &Case) -> (TaskResultV3, axon_scan_leaf::ExportMetrics, u64) {
    let dir = table(case.name, case.rows, case.width);
    let (task, _) = table_task(&dir, &["id", "key", "payload"]);
    let io = memory_reader(&dir);
    let store = DropParts(MemoryCommitStore::new(Arc::new(
        axon_object_commit::ManualClock::new(1),
    )));
    let scan = ScanTaskV2 {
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
            max_buffered_bytes: case.budget,
            max_groups: 1,
            max_output_bytes: 1,
            deadline_ms: 600_000,
            max_distinct_values: 1,
        },
    };
    let mut sink = SinkSpecV3 {
        output: OutputKindV3::RowExchange,
        output_root: "s3://exports/out/".into(),
        partitioning: PartitioningSpecV3 {
            version: PARTITIONING_VERSION_V3,
            scheme: PartitionSchemeV3::Hash {
                hash: KeyHashV2::AxonKeyHashV1,
                columns: case.keys.iter().map(|k| k.to_string()).collect(),
                num_partitions: case.partitions,
            },
        },
        schema_fingerprint: String::new(),
        part_target_bytes: case.target,
        limits: SinkLimitsV3 {
            max_parts: 1_000_000,
            max_open_partitions: 64,
            max_bytes: 1 << 40,
        },
    };
    sink.schema_fingerprint = sink_row_exchange_spec(&scan, &sink).unwrap().fingerprint();
    let envelope = TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: "e".into(),
            plan_digest: "a".repeat(64),
            stage_id: "s".into(),
            task_id: "t".into(),
            fence: 1,
            invocation_id: "i".into(),
        },
        deadline_at_ms: u64::MAX / 2,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink,
        },
    };
    envelope.validate().unwrap();
    let authorized = OutputRootV3::parse("s3://exports/").unwrap();
    let (outcome, peak) = high_water(|| {
        futures::executor::block_on(execute_scan_to_objects(
            &envelope,
            &io,
            &store,
            &authorized,
            &ManualClock::new(1),
            ExportOptions::default(),
        ))
        .unwrap()
    });
    (outcome.result, outcome.metrics, peak)
}

#[test]
fn measured_heap_stays_within_twice_the_budget_plus_8_mib() {
    let cases = [
        // Many hash partitions on an integer key, variable widths.
        Case {
            name: "rx-mem-hash64",
            rows: 12_000,
            width: 4_096,
            budget: 8 << 20,
            target: 256 << 10,
            keys: &["id"],
            partitions: 64,
        },
        // A wide projection (rows up to 8 KiB) into one partition under a small budget.
        Case {
            name: "rx-mem-wide",
            rows: 12_000,
            width: 8_192,
            budget: 4 << 20,
            target: 128 << 10,
            keys: &["id"],
            partitions: 1,
        },
        // A two-column string and integer key into 16 partitions, Worker-sized budget.
        Case {
            name: "rx-mem-multi",
            rows: 20_000,
            width: 2_048,
            budget: 16 << 20,
            target: 4 << 20,
            keys: &["key", "id"],
            partitions: 16,
        },
    ];
    for case in &cases {
        let (result, metrics, peak) = run(case);
        let bound = 2 * case.budget + (8 << 20);
        let scan = metrics.scan.clone().unwrap();
        eprintln!(
            "{}: heap high-water {peak} bytes (bound {bound}), accounted peak {} (budget {}), \
             parts {}, rows {}, bytes {}, max part {}",
            case.name,
            scan.peak_buffered_bytes,
            case.budget,
            metrics.parts,
            metrics.rows,
            metrics.bytes,
            metrics.encoder.max_part_bytes
        );
        assert!(
            result.outcome.is_ok(),
            "{}: {:?}",
            case.name,
            result.outcome
        );
        assert_eq!(metrics.rows, case.rows as u64);
        assert!(scan.peak_buffered_bytes <= case.budget, "{}", case.name);
        assert!(peak <= bound, "{}: heap {peak} > {bound}", case.name);
    }
    // Under a budget that cannot hold one wide row group's batch, the task fails typed.
    let (result, _, peak) = run(&Case {
        name: "rx-mem-small",
        rows: 4_000,
        width: 8_192,
        budget: 256 << 10,
        target: 64 << 10,
        keys: &["id"],
        partitions: 8,
    });
    let error = result.outcome.unwrap_err();
    eprintln!(
        "rx-mem-small: {:?} {} (heap {peak})",
        error.kind, error.message
    );
    assert_eq!(error.kind, LeafErrorKindV1::LimitExceeded);
    assert!(peak <= 2 * (256 << 10) + (8 << 20));
}
