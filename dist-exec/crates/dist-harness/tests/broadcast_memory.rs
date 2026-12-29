//! Measured high-water marks of a broadcast join task (a counting global allocator): the
//! broadcast build read and the fused probe scan inside one `BroadcastJoin` invocation.
//!
//! Each measured invocation is an extra, never-accepted invocation (its own fence) of a join
//! task of a published broadcast run, reading the run's sealed broadcast build, with its output
//! part bodies dropped (uploads, not memory it holds). A broadcast join holds three budgets:
//! the join's `max_buffered_bytes` (documents, the build part being verified, reserved before
//! it is read and decoded, the output path), the DataFusion pool (the build's batches, their
//! concatenation and the hash table) and the probe scan's `max_buffered_bytes` (the leaf memory
//! contract, batches in flight to the join included). The documented bound of the task is
//! `2 × (join buffered + pool + probe buffered) + 8 MiB`; an exhausted pool or a part that does
//! not fit its reservation is a typed `LimitExceeded`, never an abort. Everything runs in one
//! test function so no other test allocates concurrently.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{run_join, JoinInput, JoinOptions};
use axon_join_task::{execute_join_task, JoinOptions as TaskOptions};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{
    CommitStore, ListedObject, PutIfAbsent, PutIfMatch, StoreFuture, StoredObject,
};
use axon_scan_coordinator::{
    plan_equijoin, JoinRoute, JoinSpec, RoutedPlan, ScanCoordinator, ScanRequest,
};
use axon_scan_task::v3::{OperatorSpecV3, OutputRootV3, TaskEnvelopeV3, TaskKindV3};
use axon_scan_task::{LeafErrorKindV1, TaskLimitsV2};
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

/// A table of `k bigint` and a `pad string` of `width` incompressible bytes (`rows(i)` gives
/// row `i`'s key), `files` files of `rows_per_file` rows in row groups of `row_group`.
fn table(
    files: usize,
    rows_per_file: usize,
    row_group: usize,
    width: usize,
    key: impl Fn(usize) -> i64,
) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("pad", DataType::Utf8, true),
    ]));
    let mut actions = vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        json!({"metaData":{"id":"broadcast-memory","format":{"provider":"parquet","options":{}},"schemaString":json!({"type":"struct","fields":[
            {"name":"k","type":"long","nullable":true,"metadata":{}},
            {"name":"pad","type":"string","nullable":true,"metadata":{}}]}).to_string(),"partitionColumns":[],"configuration":{}}}),
    ];
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    for f in 0..files {
        let ids: Vec<usize> = (0..rows_per_file).map(|r| f * rows_per_file + r).collect();
        let k: Int64Array = ids.iter().map(|i| Some(key(*i))).collect();
        let pad: StringArray = ids
            .iter()
            .map(|_| {
                Some(
                    (0..width)
                        .map(|_| {
                            state ^= state << 13;
                            state ^= state >> 7;
                            state ^= state << 17;
                            char::from(b'!' + (state % 90) as u8)
                        })
                        .collect::<String>(),
                )
            })
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(pad)]).unwrap();
        let path = format!("part-{f:05}.parquet");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group))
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
        actions.push(json!({"add":{"path":path,"partitionValues":{},"size":size,"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":rows_per_file}).to_string()}}));
    }
    let log: Vec<String> = actions.iter().map(|a| a.to_string()).collect();
    std::fs::write(
        dir.path().join("_delta_log/00000000000000000000.json"),
        log.join("\n") + "\n",
    )
    .unwrap();
    (dir, uri)
}

/// A row scan request; `target` packs row groups into tasks up to that many bytes.
fn request(query: &str, budget: u64, target: u64) -> ScanRequest {
    ScanRequest {
        query_id: query.into(),
        snapshot_version: None,
        projection: vec!["k".into(), "pad".into()],
        predicate: None,
        aggregate: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: budget,
            max_groups: 1,
            max_output_bytes: 1 << 30,
            deadline_ms: 600_000,
            max_distinct_values: 1,
        },
        output_partitions: None,
        target_task_bytes: target,
    }
}

struct Measured {
    error: Option<(LeafErrorKindV1, String)>,
    peak: u64,
    metrics: axon_join_task::JoinMetrics,
}

/// Runs the broadcast route of `fact` (probe, left) ⋈ `dim` (build, right) once, then measures
/// one extra invocation of join task 0 under each `(join buffered, pool, probe buffered)`.
fn measure(
    runtime: &tokio::runtime::Runtime,
    label: &str,
    (fact, dim): (&str, &str),
    probe_budget: u64,
    target: u64,
    budgets: &[(u64, u64)],
) -> Vec<Measured> {
    let output: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let authorized = OutputRootV3::parse("s3://exchange/").unwrap();
    let store = |uri: &str| store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap();
    let mut spec = JoinSpec::new(format!("s3://exchange/{label}/"), 1, &["k"], &["k"]);
    spec.output_names = Some(vec!["fk".into(), "fpad".into(), "dk".into(), "dpad".into()]);
    spec.route = JoinRoute::Broadcast;
    spec.build_side = Some(axon_scan_task::v3::JoinSideV3::Right);
    // Many small broadcast parts.
    spec.part_target_bytes = Some(64 << 10);
    spec.broadcast.max_build_bytes = 1 << 30;
    let input = |uri: &str| JoinInput {
        table_uri: uri.into(),
        request: request(label, probe_budget, target),
        store: store(uri),
    };
    let (sealed, summary) = runtime
        .block_on(run_join(
            input(fact),
            input(dim),
            spec.clone(),
            JoinOptions::default(),
            output.clone(),
            authorized.clone(),
        ))
        .unwrap();
    eprintln!(
        "{label}: broadcast build {} parts, {} rows, {} bytes; {} probe tasks",
        summary.broadcast_stage.parts,
        summary.broadcast_stage.rows,
        summary.broadcast_stage.bytes,
        summary.joins.len()
    );
    let coordinator = |uri: &str| {
        let engine = Arc::new(DefaultEngineBuilder::new(store(uri)).build());
        ScanCoordinator::new(uri, engine, store(uri))
    };
    let (fc, dc) = (coordinator(fact), coordinator(dim));
    let planned = runtime
        .block_on(plan_equijoin(
            (&fc, request(label, probe_budget, target)),
            (&dc, request(label, probe_budget, target)),
            spec,
        ))
        .unwrap();
    let RoutedPlan::Broadcast(mut plan) = planned.plan else {
        panic!("forced broadcast")
    };
    // The run committed under its own digest (the plan's bound to its owner token).
    plan.plan_digest = sealed.plan_digest.clone();
    let base = plan
        .join_envelope(0, 9, "measured", u64::MAX / 2, &sealed.inputs[0].1)
        .unwrap();
    let reader = axon_scan_leaf::ObjectStoreRangeReader::new(store(fact), "file:///");
    let drop_parts = DropParts(output.clone());
    budgets
        .iter()
        .enumerate()
        .map(|(i, (buffered, pool))| {
            let mut envelope: TaskEnvelopeV3 = base.clone();
            envelope.identity.invocation_id = format!("measured-{i}");
            if let TaskKindV3::RunPartition {
                operator: OperatorSpecV3::BroadcastJoin { limits, .. },
                ..
            } = &mut envelope.task
            {
                limits.max_buffered_bytes = *buffered;
                limits.max_pool_bytes = *pool;
            }
            let (outcome, peak) = high_water(|| {
                runtime
                    .block_on(execute_join_task(
                        &envelope,
                        Some(&reader),
                        &drop_parts,
                        &authorized,
                        &axon_scan_leaf::EpochClock,
                        TaskOptions::default(),
                    ))
                    .unwrap()
            });
            Measured {
                error: outcome.result.outcome.err().map(|e| (e.kind, e.message)),
                peak,
                metrics: outcome.metrics,
            }
        })
        .collect()
}

/// The tests of this binary share the process-wide counters: they run one at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The output store with every read copied into a fresh buffer, so a part a reader fetches is
/// memory it allocates (an in-memory store would hand out its own buffer).
struct CopyingStore(Arc<dyn CommitStore>);

impl CommitStore for CopyingStore {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        self.0.put_if_absent(key, bytes)
    }
    fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            Ok(self.0.get(key, max).await?.map(|o| StoredObject {
                bytes: Bytes::copy_from_slice(&o.bytes),
                etag: o.etag,
            }))
        })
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
        "copying".into()
    }
}

#[test]
fn measured_broadcast_join_heap_stays_within_its_budgets() {
    let _serial = serial();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // The broadcast build read: 40,000 dimension rows of 100-byte pads (about 4.5 MB in many
    // 64 KiB parts) against one small probe task.
    let (_d, dim) = table(1, 40_000, 4_000, 100, |i| i as i64);
    let (_f, fact) = table(1, 2_000, 2_000, 16, |i| (i * 17) as i64);
    let probe = 4u64 << 20;
    let runs = measure(
        &runtime,
        "mem-build",
        (&fact, &dim),
        probe,
        1,
        &[
            // Fits: the pool holds the build and its hash table.
            (8 << 20, 32 << 20),
            // A pool below the build: typed LimitExceeded from DataFusion, never an abort.
            (8 << 20, 2 << 20),
            // A join buffer below one broadcast part's reservation (twice its size): refused
            // before the part is read or decoded.
            (96 << 10, 32 << 20),
        ],
    );
    for (i, ((buffered, pool), run)) in [
        (8u64 << 20, 32u64 << 20),
        (8 << 20, 2 << 20),
        (96 << 10, 32 << 20),
    ]
    .iter()
    .zip(&runs)
    .enumerate()
    {
        let bound = 2 * (buffered + pool + probe) + (8 << 20);
        let m = &run.metrics;
        eprintln!(
            "build read {i}: heap high-water {} bytes (bound {bound}), join accounted {} (budget \
             {buffered}), pool peak {} (pool {pool}), build parts {} rows {} decoded {} bytes, \
             probe rows {}, output rows {}, outcome {:?}",
            run.peak,
            m.peak_buffered_bytes,
            m.peak_pool_bytes,
            m.build_parts,
            m.build_rows,
            m.build_decoded_bytes,
            m.probe_rows,
            m.output_rows,
            run.error
        );
        assert!(
            run.peak <= bound,
            "build read {i}: heap {} > {bound}",
            run.peak
        );
        assert!(m.peak_buffered_bytes <= *buffered);
        assert!(m.peak_pool_bytes <= *pool);
    }
    assert!(runs[0].error.is_none(), "{:?}", runs[0].error);
    assert_eq!(runs[0].metrics.build_rows, 40_000);
    let (kind, message) = runs[1].error.clone().unwrap();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded);
    assert!(message.contains("memory pool"), "{message}");
    let (kind, message) = runs[2].error.clone().unwrap();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded);
    assert!(
        message.contains("reading a broadcast build part"),
        "{message}"
    );
    assert!(
        runs[2].peak < 2 << 20,
        "refused before reading: {}",
        runs[2].peak
    );

    // The fused probe scan inside a broadcast join: one probe task of 12,000 rows of 4 KiB pads
    // (48 MB in row groups of 200) under a 4 MiB probe budget, against a tiny build (so the
    // pool and output stay small).
    let (_d, dim) = table(1, 64, 64, 8, |i| (i * 1_000) as i64);
    let (_f, fact) = table(1, 12_000, 200, 4_096, |i| i as i64);
    let budgets = [(8u64 << 20, 16u64 << 20)];
    let runs = measure(
        &runtime,
        "mem-probe",
        (&fact, &dim),
        probe,
        1 << 40,
        &budgets,
    );
    let run = &runs[0];
    let m = &run.metrics;
    let bound = 2 * (budgets[0].0 + budgets[0].1 + probe) + (8 << 20);
    eprintln!(
        "fused probe scan: heap high-water {} bytes (bound {bound}), probe scan accounted {} \
         (budget {probe}), join accounted {}, pool peak {}, probe rows {} read {} fetched {} \
         bytes, output rows {}",
        run.peak,
        m.probe_peak_buffered_bytes,
        m.peak_buffered_bytes,
        m.peak_pool_bytes,
        m.probe_rows,
        m.probe_rows_read,
        m.probe_bytes_fetched,
        m.output_rows
    );
    assert!(run.error.is_none(), "{:?}", run.error);
    assert_eq!(m.probe_rows, 12_000, "one probe task scans the whole file");
    assert_eq!(m.output_rows, 12);
    assert!(m.probe_peak_buffered_bytes <= probe);
    assert!(run.peak <= bound, "heap {} > {bound}", run.peak);
    // The probe side alone stays within the leaf contract: the tiny build and its output add
    // well under a megabyte.
    assert!(
        run.peak <= 2 * probe + (8 << 20) + (2 << 20),
        "heap {}",
        run.peak
    );
}

/// The build verification of a fully pruned probe side (no probe task reads the build, so the
/// coordinator verifies it through the join's own build reader) holds the join's memory
/// contract: with a valid ~32 MiB broadcast part, 64 MiB build and part caps and an 8 MiB pool,
/// a 4 MiB join buffer cannot hold the part's charge (`PART_VERIFY_FACTOR` x its size) and is a
/// typed `LimitExceeded` before the part is fetched, end to end (nothing published) and
/// measured; a 128 MiB buffer verifies it, the heap within `pool + 2 x buffer + 8 MiB`.
#[test]
fn a_pruned_probe_verifies_the_build_within_the_join_buffer() {
    use axon_join_task::verify_broadcast_build;
    use axon_scan_task::v3::{
        BroadcastJoinLimitsV3, ExecutionRecordV3, ExecutionStateV3, HashJoinSpecV3, JoinSideV3,
        SealedInputRefV3, TaskIdentityV3,
    };
    let _serial = serial();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // One row group of 32,768 incompressible 1 KiB pads yields a ~32 MiB build part.
    let (_d, dim) = table(1, 32_768, 32_768, 1_024, |i| i as i64);
    let probe = {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../scan-coordinator/tests/data/table-with-dv-small")
            .canonicalize()
            .unwrap();
        format!("file://{}/", dir.display())
    };
    let store = |uri: &str| store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap();
    let output: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let authorized = OutputRootV3::parse("s3://exchange/").unwrap();
    let limits = |buffer: u64| BroadcastJoinLimitsV3 {
        max_part_bytes: 64 << 20,
        max_build_bytes: 64 << 20,
        max_pool_bytes: 8 << 20,
        batch_rows: 8192,
        max_output_rows: 1 << 32,
        max_output_bytes: 64 << 30,
        max_buffered_bytes: buffer,
    };
    let pruned = |label: &str| {
        use delta_kernel::expressions::{Expression, Scalar};
        let mut r = request(label, 4 << 20, 1);
        r.projection = vec!["value".into()];
        r.predicate = Some(delta_kernel::Predicate::gt(
            Expression::column(["value"]),
            Expression::Literal(Scalar::Integer(1_000_000)),
        ));
        r
    };
    let spec = |label: &str, buffer: u64| {
        let mut spec = JoinSpec::new(format!("s3://exchange/{label}/"), 1, &["value"], &["k"]);
        spec.output_names = Some(vec!["lv".into(), "rk".into(), "rpad".into()]);
        spec.route = JoinRoute::Broadcast;
        spec.build_side = Some(JoinSideV3::Right);
        // Keep the build producer independent of the verification budget.
        // With a whole 32 MiB row group, the projected decoder reservation,
        // open part and its closing copy can coexist. The default 128 MiB
        // producer cap can refuse before the consumer ever sees a seal.
        spec.native_max_buffered_bytes = 160 << 20;
        spec.part_target_bytes = Some(32 << 20);
        spec.broadcast.limits = Some(limits(buffer));
        spec
    };
    let run = |label: &str, buffer: u64| {
        runtime.block_on(run_join(
            JoinInput {
                table_uri: probe.clone(),
                request: pruned(label),
                store: store(&probe),
            },
            JoinInput {
                table_uri: dim.clone(),
                request: request(label, 4 << 20, 1),
                store: store(&dim),
            },
            spec(label, buffer),
            JoinOptions::default(),
            output.clone(),
            authorized.clone(),
        ))
    };
    // End to end: a 4 MiB buffer is refused, typed, and nothing is published.
    let err = run("verify-small", 4 << 20).expect_err("the part cannot be charged");
    eprintln!("pruned probe, 4 MiB buffer: {err}");
    assert_eq!(
        err.task_kind(),
        Some(&LeafErrorKindV1::LimitExceeded),
        "{err}"
    );
    assert!(err
        .to_string()
        .contains("verifying the sealed broadcast build"));
    assert!(
        err.to_string().contains("reading a broadcast build part"),
        "{err}"
    );
    let key = OutputRootV3::parse("s3://exchange/verify-small/")
        .unwrap()
        .execution_record("verify-small")
        .unwrap()
        .object_key;
    let record = runtime
        .block_on(output.get(&key, 1 << 20))
        .unwrap()
        .unwrap();
    let record = ExecutionRecordV3::from_json(std::str::from_utf8(&record.bytes).unwrap()).unwrap();
    assert!(matches!(record.state, ExecutionStateV3::Cancelled { .. }));
    // A 128 MiB buffer verifies it and publishes the empty result.
    let (sealed, summary) = run("verify-ok", 128 << 20).unwrap();
    eprintln!(
        "pruned probe, 128 MiB buffer: build parts {}, rows {}, bytes {}",
        summary.broadcast_stage.parts, summary.broadcast_stage.rows, summary.broadcast_stage.bytes
    );
    assert_eq!(summary.joins.len(), 0);
    assert!(summary.broadcast_stage.bytes > 32 << 20);
    assert_eq!(summary.broadcast_stage.tasks, 1);
    assert!(
        summary.broadcast_stage.max_part_bytes >= 31 << 20,
        "verification needs one large part, got a maximum of {} bytes",
        summary.broadcast_stage.max_part_bytes
    );
    // Measured: the verification alone, from the sealed build, through a copying store.
    let reference = SealedInputRefV3 {
        port: HashJoinSpecV3::port(JoinSideV3::Right),
        input_root: sealed.output_root.clone(),
        stage_id: sealed.inputs[0].0.clone(),
        partition: 0,
        schema_fingerprint: sealed.spec.right.fingerprint(),
        seal: sealed.inputs[0].1.clone(),
    };
    let identity = TaskIdentityV3 {
        execution_id: sealed.execution_id.clone(),
        plan_digest: sealed.plan_digest.clone(),
        stage_id: "join".into(),
        task_id: "empty".into(),
        fence: 1,
        invocation_id: "measured".into(),
    };
    let copying = CopyingStore(output.clone());
    for buffer in [4u64 << 20, 128 << 20] {
        let (outcome, peak) = high_water(|| {
            runtime.block_on(verify_broadcast_build(
                &identity,
                u64::MAX / 2,
                &reference,
                &sealed.spec.right,
                &limits(buffer),
                &copying,
                &authorized,
                &axon_scan_leaf::EpochClock,
                TaskOptions::default(),
            ))
        });
        let bound = (8 << 20) + 2 * buffer + (8 << 20);
        eprintln!(
            "build verification, buffer {buffer}: heap high-water {peak} bytes (bound {bound}), \
             outcome {:?}",
            outcome.as_ref().map_err(|e| e.message.clone())
        );
        assert!(peak <= bound, "heap {peak} > {bound}");
        if buffer == 4 << 20 {
            let e = outcome.unwrap_err();
            assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
            assert!(
                e.message.contains("reading a broadcast build part"),
                "{}",
                e.message
            );
            // Refused before the ~32 MiB part was fetched.
            assert!(peak < 4 << 20, "heap {peak}");
        } else {
            let verified = outcome.unwrap();
            assert_eq!(verified.rows, 32_768);
            assert_eq!(verified.bytes, summary.broadcast_stage.bytes);
            assert!(verified.peak_buffered_bytes <= buffer);
        }
    }
}
