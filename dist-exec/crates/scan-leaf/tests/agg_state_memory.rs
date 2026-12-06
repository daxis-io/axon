//! Measured high-water marks of the aggregate-state exchange sink (a counting global allocator).
//!
//! The documented guarantee, the same as the export sink's: while a task runs, the heap it
//! allocates stays at most `2 × max_buffered_bytes + 8 MiB` above what was live before it
//! started. The aggregation charges its table against `max_buffered_bytes` as it grows; the sink
//! reserves the conversion of that table to contract groups (both coexist while it runs), every
//! growth of a part buffer, the upload copies, the manifest entries and pages and the receipt.
//! Every scenario runs in one test function so no other test allocates concurrently.
mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axon_object_commit::{
    CommitStore, ListedObject, MemoryCommitStore, PutIfAbsent, PutIfMatch, StoreFuture,
    StoredObject,
};
use axon_scan_leaf::export::agg_state_spec;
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

/// A commit store that keeps documents but drops state part bodies (they are uploads, not
/// memory the task holds once written), so the measurement is the task's own heap.
struct DropParts(MemoryCommitStore);

impl CommitStore for DropParts {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        if key.ends_with(".aggstate") {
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

/// One file, one row group: `k = i % keys` and a string `v` of up to `width` bytes with
/// `distinct` values, so one task holds `keys` groups and their distinct sets.
fn table(
    name: &str,
    rows: usize,
    keys: usize,
    distinct: usize,
    width: usize,
) -> std::path::PathBuf {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]));
    let v: Vec<String> = (0..rows)
        .map(|i| {
            let d = (i * 7_919) % distinct.max(1);
            format!("{d:0>width$}")
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|i| (i % keys) as i64),
            )),
            Arc::new(StringArray::from(v)),
        ],
    )
    .unwrap();
    let file = dir.join("part-0.parquet");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&file).unwrap(), schema, None)
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": rows}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "k", "type": "long", "nullable": true, "metadata": {}},
        {"name": "v", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

struct Case {
    name: &'static str,
    rows: usize,
    keys: usize,
    distinct: usize,
    width: usize,
    budget: u64,
    target: u64,
    partitions: Option<u32>,
}

fn run(case: &Case) -> (TaskResultV3, axon_scan_leaf::ExportMetrics, u64) {
    let dir = table(case.name, case.rows, case.keys, case.distinct, case.width);
    let (task, _) = table_task(&dir, &["k", "v"]);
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
        aggregate: Some(PartialAggSpecV2 {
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
                AggSpecV2 {
                    func: AggFuncV2::Max,
                    column: Some("v".into()),
                    alias: "m".into(),
                },
            ],
        }),
        output_partitioning: case.partitions.map(|num_partitions| OutputPartitioningV2 {
            num_partitions,
            hash: KeyHashV2::AxonKeyHashV1,
        }),
        limits: TaskLimitsV2 {
            max_buffered_bytes: case.budget,
            max_groups: 1 << 24,
            max_output_bytes: 1,
            deadline_ms: 600_000,
            max_distinct_values: 1 << 24,
        },
    };
    let partitioning = match case.partitions {
        Some(n) => PartitioningSpecV3 {
            version: PARTITIONING_VERSION_V3,
            scheme: PartitionSchemeV3::Hash {
                hash: KeyHashV2::AxonKeyHashV1,
                columns: vec!["k".into()],
                num_partitions: n,
            },
        },
        None => PartitioningSpecV3::single(),
    };
    let sink = SinkSpecV3 {
        output: OutputKindV3::AggregateStateExchange,
        output_root: "s3://exports/state/".into(),
        partitioning,
        schema_fingerprint: agg_state_spec(&scan).unwrap().fingerprint(),
        part_target_bytes: case.target,
        limits: SinkLimitsV3 {
            max_parts: 1_000_000,
            max_open_partitions: 1,
            max_bytes: 1 << 40,
        },
    };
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
        // 40,000 groups in one task, eight partitions, small parts.
        Case {
            name: "state-mem-groups",
            rows: 80_000,
            keys: 40_000,
            distinct: 5_000,
            width: 16,
            budget: 32 << 20,
            target: 128 << 10,
            partitions: Some(8),
        },
        // A few hot groups with large distinct sets of wide values, one partition (a group's
        // line, about 750 KB here, must fit the hard ceiling of twice the target).
        Case {
            name: "state-mem-hot",
            rows: 60_000,
            keys: 4,
            distinct: 50_000,
            width: 48,
            budget: 32 << 20,
            target: 1 << 20,
            partitions: None,
        },
    ];
    for case in &cases {
        let (result, metrics, peak) = run(case);
        let bound = 2 * case.budget + (8 << 20);
        let scan = metrics.scan.clone().unwrap();
        eprintln!(
            "{}: heap high-water {peak} bytes (bound {bound}), accounted peak {} (budget {}), \
             parts {}, groups {}, max part {}",
            case.name,
            scan.peak_buffered_bytes,
            case.budget,
            metrics.parts,
            metrics.rows,
            metrics.encoder.max_part_bytes
        );
        assert!(
            result.outcome.is_ok(),
            "{}: {:?}",
            case.name,
            result.outcome
        );
        assert!(metrics.parts > 1, "{}: several parts", case.name);
        assert!(scan.peak_buffered_bytes <= case.budget, "{}", case.name);
        assert!(peak <= bound, "{}: heap {peak} > {bound}", case.name);
    }
    max_of_wide_strings_is_charged_as_it_grows();
    // The same groups under a budget that cannot hold the table and its conversion fail typed.
    let (result, _, peak) = run(&Case {
        budget: 4 << 20,
        ..cases[0]
    });
    let error = result.outcome.unwrap_err();
    assert_eq!(
        error.kind,
        LeafErrorKindV1::LimitExceeded,
        "{}",
        error.message
    );
    assert!(peak <= 2 * (4 << 20) + (8 << 20), "heap {peak}");
}

/// One file of 40 row groups (250 rows each): `k` distinct per row (10,000 groups) and an
/// incompressible 4 KiB string `s`, so `MAX(s)` retains 4 KiB per group across row groups.
fn wide_max_table() -> std::path::PathBuf {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    const ROWS: usize = 10_000;
    let dir = scratch_dir("state-mem-max");
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let s: Vec<String> = (0..ROWS)
        .map(|_| {
            (0..4096)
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
            Arc::new(Int64Array::from_iter_values(0..ROWS as i64)),
            Arc::new(StringArray::from(s)),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(250))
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
        "stats": serde_json::json!({"numRecords": ROWS}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "k", "type": "long", "nullable": true, "metadata": {}},
        {"name": "s", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

/// `GROUP BY k` with `MAX(s)` alone (no distinct set over the same column): every retained
/// extremum's bytes are charged as it grows, so a small budget fails typed before the heap
/// passes `2 × max_buffered_bytes + 8 MiB`, and a large one completes within it.
fn max_of_wide_strings_is_charged_as_it_grows() {
    let dir = wide_max_table();
    let (task, _) = table_task(&dir, &["k", "s"]);
    let io = memory_reader(&dir);
    let scan = |budget: u64| ScanTaskV2 {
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
        aggregate: Some(PartialAggSpecV2 {
            group_by: vec!["k".into()],
            aggs: vec![AggSpecV2 {
                func: AggFuncV2::Max,
                column: Some("s".into()),
                alias: "m".into(),
            }],
        }),
        output_partitioning: Some(OutputPartitioningV2 {
            num_partitions: 4,
            hash: KeyHashV2::AxonKeyHashV1,
        }),
        limits: TaskLimitsV2 {
            max_buffered_bytes: budget,
            max_groups: 1 << 24,
            max_output_bytes: 1 << 30,
            deadline_ms: 600_000,
            max_distinct_values: 1 << 24,
        },
    };
    let envelope = |budget: u64| {
        let scan = scan(budget);
        let sink = SinkSpecV3 {
            output: OutputKindV3::AggregateStateExchange,
            output_root: "s3://exports/state/".into(),
            partitioning: PartitioningSpecV3 {
                version: PARTITIONING_VERSION_V3,
                scheme: PartitionSchemeV3::Hash {
                    hash: KeyHashV2::AxonKeyHashV1,
                    columns: vec!["k".into()],
                    num_partitions: 4,
                },
            },
            schema_fingerprint: agg_state_spec(&scan).unwrap().fingerprint(),
            part_target_bytes: 512 << 10,
            limits: SinkLimitsV3 {
                max_parts: 1_000_000,
                max_open_partitions: 1,
                max_bytes: 1 << 40,
            },
        };
        TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: TaskIdentityV3 {
                execution_id: "e".into(),
                plan_digest: "a".repeat(64),
                stage_id: "s".into(),
                task_id: "t".into(),
                fence: 1,
                invocation_id: format!("i{budget}"),
            },
            deadline_at_ms: u64::MAX / 2,
            task: TaskKindV3::ScanToObjects {
                scan: Box::new(scan),
                sink,
            },
        }
    };
    let store = DropParts(MemoryCommitStore::new(Arc::new(
        axon_object_commit::ManualClock::new(1),
    )));
    let authorized = OutputRootV3::parse("s3://exports/").unwrap();
    for budget in [8u64 << 20, 128 << 20] {
        let task = envelope(budget);
        let (outcome, peak) = high_water(|| {
            futures::executor::block_on(execute_scan_to_objects(
                &task,
                &io,
                &store,
                &authorized,
                &ManualClock::new(1),
                ExportOptions::default(),
            ))
            .unwrap()
        });
        let bound = 2 * budget + (8 << 20);
        let accounted = outcome.metrics.scan.as_ref().unwrap().peak_buffered_bytes;
        eprintln!(
            "state-mem-max budget {budget}: heap high-water {peak} (bound {bound}), accounted \
             {accounted}, outcome {:?}",
            outcome
                .result
                .outcome
                .as_ref()
                .map(|_| outcome.metrics.rows)
        );
        assert!(peak <= bound, "budget {budget}: heap {peak} > {bound}");
        assert!(accounted <= budget);
        if budget == 8 << 20 {
            // The retained extrema are charged as they grow (without that the task would hold
            // all 40 MB of them uncharged): the task fails typed, at the extremum's charge or at
            // the next fetch that sees it, with the charged state past half the budget.
            let error = outcome.result.outcome.unwrap_err();
            assert_eq!(
                error.kind,
                LeafErrorKindV1::LimitExceeded,
                "{}",
                error.message
            );
            assert!(accounted > budget / 2, "accounted {accounted}");
            // The inline version 2 path charges the same extrema.
            let (inline, peak) = high_water(|| {
                futures::executor::block_on(axon_scan_leaf::execute_task_v2(
                    &scan(budget),
                    &io,
                    &ManualClock::new(1),
                ))
                .unwrap()
            });
            let error = inline.outcome.unwrap_err();
            assert_eq!(
                error.kind,
                LeafErrorKindV1::LimitExceeded,
                "{}",
                error.message
            );
            assert!(peak <= bound, "inline: heap {peak} > {bound}");
        } else {
            assert!(
                outcome.result.outcome.is_ok(),
                "{:?}",
                outcome.result.outcome
            );
            assert_eq!(outcome.metrics.rows, 10_000);
        }
    }
}
