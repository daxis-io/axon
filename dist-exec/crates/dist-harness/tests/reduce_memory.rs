//! Measured high-water marks of a `FinalAggregate` reducer (a counting global allocator).
//!
//! The documented guarantee: while one reducer invocation runs, the heap it allocates stays at
//! most `2 × max_buffered_bytes + 8 MiB` above what was live before it started. The reducer
//! accounts twice its merged state (`group_state_bytes` units), the input part being read and
//! twice its decoded chunk, then the finalized batch, the receipt and the encoder, each reserved
//! before it is allocated. Stage 1 and a full run are set up unmeasured; then one extra reducer
//! invocation (its own fence and invocation, never accepted) reads the sealed inputs and is
//! measured with its output part bodies dropped (uploads, not memory it holds). Everything runs
//! in one test function so no other test allocates concurrently.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{run_reduce, ReduceOptions};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{
    CommitStore, ListedObject, PutIfAbsent, PutIfMatch, StoreFuture, StoredObject,
};
use axon_reduce_task::{execute_run_partition, ReduceOptions as TaskOptions};
use axon_scan_coordinator::{ReduceSpec, ScanCoordinator, ScanRequest};
use axon_scan_task::v3::{FinalAggregateLimitsV3, OperatorSpecV3, OutputRootV3, TaskKindV3};
use axon_scan_task::{AggFuncV2, AggSpecV2, LeafErrorKindV1, PartialAggSpecV2, TaskLimitsV2};
use bytes::Bytes;
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::json;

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

fn high_water<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let base = LIVE.load(Ordering::SeqCst);
    PEAK.store(base, Ordering::SeqCst);
    let r = f();
    let peak = PEAK.load(Ordering::SeqCst);
    (r, peak.saturating_sub(base) as u64)
}

/// The shared output store with result part bodies dropped (the measured reducer's uploads).
struct DropParts(Arc<dyn CommitStore>);

impl CommitStore for DropParts {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        if key.ends_with(".parquet") {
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

/// A table of `files` files (one row group each) whose rows are `(k, v)` for `rows(file)`.
fn generated(files: usize, rows: impl Fn(usize) -> Vec<(i64, i64)>) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let mut actions = vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        json!({"metaData":{"id":"reduce-memory","format":{"provider":"parquet","options":{}},"schemaString":json!({"type":"struct","fields":[
            {"name":"k","type":"long","nullable":true,"metadata":{}},
            {"name":"v","type":"long","nullable":true,"metadata":{}}]}).to_string(),"partitionColumns":[],"configuration":{}}}),
    ];
    for f in 0..files {
        let data = rows(f);
        let k: Int64Array = data.iter().map(|(k, _)| Some(*k)).collect();
        let v: Int64Array = data.iter().map(|(_, v)| Some(*v)).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(v)]).unwrap();
        let path = format!("part-{f:05}.parquet");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(data.len().max(1)))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(dir.path().join(&path)).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = std::fs::metadata(dir.path().join(&path)).unwrap().len();
        actions.push(json!({"add":{"path":path,"partitionValues":{},"size":size,"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":data.len()}).to_string()}}));
    }
    let log: Vec<String> = actions.iter().map(|a| a.to_string()).collect();
    std::fs::write(
        dir.path().join("_delta_log/00000000000000000000.json"),
        log.join("\n") + "\n",
    )
    .unwrap();
    (dir, uri)
}

/// 4 files x 32,768 rows: `k = id % 110000` (about 110k groups), `v = id % 13`.
fn table() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let mut actions = vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        json!({"metaData":{"id":"reduce-memory","format":{"provider":"parquet","options":{}},"schemaString":json!({"type":"struct","fields":[
            {"name":"k","type":"long","nullable":true,"metadata":{}},
            {"name":"v","type":"long","nullable":true,"metadata":{}}]}).to_string(),"partitionColumns":[],"configuration":{}}}),
    ];
    for f in 0..4usize {
        let ids = (0..32_768).map(|r| (f * 32_768 + r) as i64);
        let k: Int64Array = ids.clone().map(|id| Some(id % 110_000)).collect();
        let v: Int64Array = ids.map(|id| Some(id % 13)).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(v)]).unwrap();
        let path = format!("part-{f:05}.parquet");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4096))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(dir.path().join(&path)).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = std::fs::metadata(dir.path().join(&path)).unwrap().len();
        actions.push(json!({"add":{"path":path,"partitionValues":{},"size":size,"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":32_768}).to_string()}}));
    }
    let log: Vec<String> = actions.iter().map(|a| a.to_string()).collect();
    std::fs::write(
        dir.path().join("_delta_log/00000000000000000000.json"),
        log.join("\n") + "\n",
    )
    .unwrap();
    (dir, uri)
}

fn request(query: &str) -> ScanRequest {
    ScanRequest {
        query_id: query.into(),
        snapshot_version: None,
        projection: vec!["k".into(), "v".into()],
        predicate: None,
        aggregate: Some(PartialAggSpecV2 {
            group_by: vec!["k".into()],
            aggs: [
                (AggFuncV2::CountStar, None, "n"),
                (AggFuncV2::CountDistinct, Some("v"), "d"),
                (AggFuncV2::Sum, Some("v"), "s"),
            ]
            .into_iter()
            .map(|(func, column, alias)| AggSpecV2 {
                func,
                column: column.map(str::to_string),
                alias: alias.into(),
            })
            .collect(),
        }),
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1 << 20,
            max_output_bytes: 1 << 30,
            deadline_ms: 600_000,
            max_distinct_values: 1 << 22,
        },
        output_partitions: None,
        target_task_bytes: 1,
    }
}

#[test]
fn measured_reducer_heap_stays_within_twice_the_budget_plus_8_mib() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (_dir, uri) = table();
    let table_store = store_from_url(&delta_kernel::try_parse_uri(&uri).unwrap()).unwrap();
    let output: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let authorized = OutputRootV3::parse("s3://exchange/").unwrap();
    for (p, budget) in [(1u32, 96u64 << 20), (4, 32 << 20)] {
        let query = format!("mem-{p}");
        let mut spec = ReduceSpec::new(format!("s3://exchange/{query}/"), p);
        spec.reducer = Some(FinalAggregateLimitsV3 {
            max_groups: 1 << 20,
            max_distinct_values: 1 << 22,
            max_part_bytes: 64 << 20,
            max_buffered_bytes: budget,
        });
        let (sealed, summary) = runtime
            .block_on(run_reduce(
                &uri,
                request(&query),
                spec.clone(),
                ReduceOptions::default(),
                table_store.clone(),
                output.clone(),
                authorized.clone(),
            ))
            .unwrap();
        // The same plan again (deterministic digest), and one extra, never-accepted invocation
        // of reducer 0 from the sealed inputs.
        let engine = Arc::new(DefaultEngineBuilder::new(table_store.clone()).build());
        let mut plan = runtime
            .block_on(
                ScanCoordinator::new(&uri, engine, table_store.clone())
                    .plan_reduce(request(&query), spec),
            )
            .unwrap();
        // The run committed under its own digest (the plan's bound to its owner token).
        assert_ne!(plan.plan_digest, sealed.plan_digest);
        plan.plan_digest = sealed.plan_digest.clone();
        let envelope = plan
            .final_envelope(0, 9, "measured", u64::MAX / 2, &sealed.partial_seal)
            .unwrap();
        let store = DropParts(output.clone());
        let measure = |envelope| {
            high_water(|| {
                runtime
                    .block_on(execute_run_partition(
                        &envelope,
                        &store,
                        &authorized,
                        &axon_scan_leaf::EpochClock,
                        TaskOptions::default(),
                    ))
                    .unwrap()
            })
        };
        let (outcome, peak) = measure(envelope.clone());
        let bound = 2 * budget + (8 << 20);
        let m = &outcome.metrics;
        eprintln!(
            "P={p}: reducer heap high-water {peak} bytes (bound {bound}), accounted peak {} \
             (budget {budget}), groups {}, state bytes {}, input parts {}, output rows {}",
            m.peak_buffered_bytes, m.peak_groups, m.peak_state_bytes, m.input_parts, m.output_rows
        );
        assert!(
            outcome.result.outcome.is_ok(),
            "{:?}",
            outcome.result.outcome
        );
        assert_eq!(m.output_rows, summary.reducers[0].metrics.output_rows);
        assert!(m.peak_buffered_bytes <= budget);
        assert!(peak <= bound, "P={p}: heap {peak} > {bound}");
        // Under a budget that cannot hold twice the merged state, the reducer fails typed
        // before it grows past it.
        if p == 1 {
            let mut small = envelope;
            let small_budget = 8u64 << 20;
            if let TaskKindV3::RunPartition {
                operator: OperatorSpecV3::FinalAggregate { limits, .. },
                ..
            } = &mut small.task
            {
                limits.max_buffered_bytes = small_budget;
            }
            small.identity.invocation_id = "measured-small".into();
            let (outcome, peak) = measure(small);
            let error = outcome.result.outcome.unwrap_err();
            eprintln!("P=1 budget {small_budget}: {} (heap {peak})", error.message);
            assert_eq!(error.kind, LeafErrorKindV1::LimitExceeded);
            assert!(peak <= 2 * small_budget + (8 << 20), "heap {peak}");
        }
    }

    // A single large distinct line (one group, 200,000 distinct values, about 3.4 MB in one
    // line) is charged before it is decoded: under an 8 MiB budget the reducer fails typed
    // before decoding it.
    let (_hot_dir, hot_uri) = generated(1, |_| (0..200_000).map(|v| (0, v)).collect());
    // Many tiny parts (64 tasks, about two groups per part) contributing to 32 groups: the
    // ledger of part keys is charged and the reducer stays within the bound.
    let (_tiny_dir, tiny_uri) = generated(64, |_| (0..32).map(|k| (k, k % 5)).collect());
    for (name, uri, stage1_target, budget, ok) in [
        ("line", &hot_uri, 8u64 << 20, 8u64 << 20, false),
        ("tiny", &tiny_uri, 256, 4 << 20, true),
    ] {
        let table_store = store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap();
        let query = format!("mem-{name}");
        let mut spec = ReduceSpec::new(format!("s3://exchange/{query}/"), 1);
        spec.part_target_bytes = Some(stage1_target);
        spec.reducer_part_target_bytes = Some(1 << 20);
        let (sealed, summary) = runtime
            .block_on(run_reduce(
                uri,
                request(&query),
                spec.clone(),
                ReduceOptions::default(),
                table_store.clone(),
                output.clone(),
                authorized.clone(),
            ))
            .unwrap();
        let engine = Arc::new(DefaultEngineBuilder::new(table_store.clone()).build());
        let mut plan = runtime
            .block_on(
                ScanCoordinator::new(uri, engine, table_store.clone())
                    .plan_reduce(request(&query), spec),
            )
            .unwrap();
        plan.plan_digest = sealed.plan_digest.clone();
        let mut envelope = plan
            .final_envelope(0, 9, "measured", u64::MAX / 2, &sealed.partial_seal)
            .unwrap();
        if let TaskKindV3::RunPartition {
            operator: OperatorSpecV3::FinalAggregate { limits, .. },
            ..
        } = &mut envelope.task
        {
            limits.max_buffered_bytes = budget;
        }
        let store = DropParts(output.clone());
        let (outcome, peak) = high_water(|| {
            runtime
                .block_on(execute_run_partition(
                    &envelope,
                    &store,
                    &authorized,
                    &axon_scan_leaf::EpochClock,
                    TaskOptions::default(),
                ))
                .unwrap()
        });
        let bound = 2 * budget + (8 << 20);
        let m = &outcome.metrics;
        eprintln!(
            "{name}: stage 1 parts {} groups {}; reducer heap high-water {peak} (bound {bound}), \
             accounted {}, input parts {}, outcome {:?}",
            summary.partial.parts,
            summary.partial.rows,
            m.peak_buffered_bytes,
            m.input_parts,
            outcome.result.outcome.as_ref().map(|_| m.output_rows)
        );
        assert!(peak <= bound, "{name}: heap {peak} > {bound}");
        if ok {
            assert!(
                outcome.result.outcome.is_ok(),
                "{:?}",
                outcome.result.outcome
            );
            assert!(m.input_parts >= 512, "many tiny parts: {}", m.input_parts);
            assert_eq!(m.output_rows, 32);
        } else {
            let error = outcome.result.outcome.unwrap_err();
            assert_eq!(
                error.kind,
                LeafErrorKindV1::LimitExceeded,
                "{}",
                error.message
            );
            assert!(error.message.contains("state line"), "{}", error.message);
            // Typed before the line was decoded: nothing near the decoded set was allocated.
            assert!(peak < 3 * summary.partial.bytes, "heap {peak}");
        }
    }
}
