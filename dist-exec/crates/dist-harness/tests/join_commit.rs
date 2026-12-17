//! The join driver's commit semantics are the export's (#162's adapter, shared with the reduce
//! driver): the run owns its execution through its own digest, so an identical concurrent run
//! or another run's record is a `Conflict` that is never fenced or cancelled; publication runs
//! outside the cancel path and settles its own outcome: a lost acknowledgement is reconciled
//! (success, a definitive failure after a settling cancellation, or `OutcomeUnknown` with the
//! sealed reference when storage hides both), and a terminal answer from publish itself is
//! final without a re-read.
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{read_join, run_join, JoinInput, JoinOptions, JoinRunError};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{
    CommitStore, ETag, ListedObject, PutIfAbsent, PutIfMatch, StoreError, StoreFuture, StoredObject,
};
use axon_scan_coordinator::{JoinSpec, ScanRequest};
use axon_scan_task::v3::{ExecutionRecordV3, ExecutionStateV3, OutputRootV3};
use axon_scan_task::TaskLimitsV2;
use delta_kernel::{
    arrow::compute::concat_batches, committer::FileSystemCommitter,
    engine::arrow_conversion::TryFromArrow, engine::arrow_data::ArrowEngineData,
    schema::StructType, transaction::create_table::create_table, FileMeta, Snapshot,
};
use delta_kernel_default_engine::{
    build_add_file_metadata, parquet::DataFileMetadata, storage::store_from_url,
    DefaultEngineBuilder,
};
use parquet::arrow::ArrowWriter;

const AUTHORIZED: &str = "s3://exchange/";
/// Every left key `k` (0..400) matches the right rows with `k % 100` equal: 4 x 4 per key.
const EXPECTED_ROWS: usize = 400 * 4;

/// A one-file Delta table of `k bigint`, `v string` with `k = i % keys` for `rows` rows.
fn table(rows: i64, keys: i64) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("file://{}/", dir.path().canonicalize().unwrap().display());
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(
                (0..rows).map(|i| i % keys).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                (0..rows).map(|i| format!("v{i}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let path = "part-00000.parquet";
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(dir.path().join(path)).unwrap(),
        schema,
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let size = std::fs::metadata(dir.path().join(path)).unwrap().len();

    let url = delta_kernel::try_parse_uri(&uri).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
    let delta_schema = Arc::new(StructType::try_from_arrow(batch.schema()).unwrap());
    let data_change = true; // CREATE inserts the fixture's initial rows.
    let mut txn = create_table(&uri, delta_schema, "join-commit", data_change)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
        .unwrap();
    let write_context = txn
        .write_state()
        .unwrap()
        .write_context_builder()
        .build()
        .unwrap();
    let stats = StructArray::from(vec![(
        Arc::new(Field::new("numRecords", DataType::Int64, true)),
        Arc::new(Int64Array::from(vec![rows])) as ArrayRef,
    )]);
    let file = FileMeta {
        location: url.join(path).unwrap(),
        last_modified: 0,
        size,
    };
    txn.add_files(
        build_add_file_metadata(DataFileMetadata::new(file, stats), &write_context).unwrap(),
    );
    let outcome = txn.commit(engine.as_ref()).unwrap();
    assert!(outcome.is_committed(), "{outcome:?}");

    let snapshot = Snapshot::builder_for(&uri).build(engine.as_ref()).unwrap();
    assert_eq!(snapshot.version(), 0);
    let readback: Vec<RecordBatch> = snapshot
        .scan_builder()
        .build()
        .unwrap()
        .execute(engine)
        .unwrap()
        .map(|data| {
            RecordBatch::from(*ArrowEngineData::try_from_engine_data(data.unwrap()).unwrap())
        })
        .collect();
    assert_eq!(concat_batches(&batch.schema(), &readback).unwrap(), batch);
    (dir, uri)
}

struct Tables {
    _left: tempfile::TempDir,
    _right: tempfile::TempDir,
    left: String,
    right: String,
}

fn tables() -> Tables {
    let (l, left) = table(1600, 400);
    let (r, right) = table(400, 100);
    Tables {
        _left: l,
        _right: r,
        left,
        right,
    }
}

fn request(query_id: &str) -> ScanRequest {
    ScanRequest {
        query_id: query_id.into(),
        snapshot_version: None,
        projection: vec!["k".into(), "v".into()],
        predicate: None,
        aggregate: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 16 << 20,
            max_groups: 1,
            max_output_bytes: 64 << 20,
            deadline_ms: 60_000,
            max_distinct_values: 1,
        },
        output_partitions: None,
        target_task_bytes: 1,
    }
}

fn input(uri: &str, query_id: &str) -> JoinInput {
    JoinInput {
        table_uri: uri.into(),
        request: request(query_id),
        store: store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap(),
    }
}

fn spec(root: &str) -> JoinSpec {
    let mut spec = JoinSpec::new(root, 4, &["k"], &["k"]);
    spec.output_names = Some(vec!["lk".into(), "lv".into(), "rk".into(), "rv".into()]);
    // The hash route's commit semantics (the broadcast route shares them: broadcast_oracle.rs).
    spec.route = axon_scan_coordinator::JoinRoute::Hash;
    spec
}

fn output() -> (Arc<dyn CommitStore>, OutputRootV3) {
    let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    (store, OutputRootV3::parse(AUTHORIZED).unwrap())
}

async fn execution_record(store: &dyn CommitStore, root: &str, id: &str) -> ExecutionRecordV3 {
    let key = OutputRootV3::parse(root)
        .unwrap()
        .execution_record(id)
        .unwrap()
        .object_key;
    let stored = store.get(&key, 1 << 20).await.unwrap().expect("the record");
    ExecutionRecordV3::from_json(std::str::from_utf8(&stored.bytes).unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_creator_of_the_execution_fences_cancels_or_publishes() {
    let t = tables();
    // Another run's Running record of the same plan already exists.
    let (store, authorized) = output();
    let root = format!("{AUTHORIZED}owner/");
    let engine = |uri: &str| {
        let s = store_from_url(&delta_kernel::try_parse_uri(uri).unwrap()).unwrap();
        axon_scan_coordinator::ScanCoordinator::new(
            uri,
            Arc::new(DefaultEngineBuilder::new(s.clone()).build()),
            s,
        )
    };
    let (lc, rc) = (engine(&t.left), engine(&t.right));
    let plan = axon_scan_coordinator::plan_join(
        (&lc, request("owner")),
        (&rc, request("owner")),
        spec(&root),
    )
    .await
    .unwrap();
    let clock = axon_object_commit::clock::SystemClock;
    let inspector = axon_scan_leaf::export::ExchangePartInspector;
    axon_object_commit::Coordinator::new(
        store.as_ref(),
        OutputRootV3::parse(&root).unwrap(),
        &clock,
        &inspector,
        axon_object_commit::CoordinatorOptions::new("the-other-run"),
    )
    .start_execution(&plan.execution_id, &plan.plan_digest, u64::MAX / 2)
    .await
    .unwrap();
    let err = run_join(
        input(&t.left, "owner"),
        input(&t.right, "owner"),
        spec(&root),
        JoinOptions::default(),
        store.clone(),
        authorized.clone(),
    )
    .await
    .expect_err("another run's execution");
    assert!(matches!(err, JoinRunError::Conflict(_)), "{err}");
    let record = execution_record(store.as_ref(), &root, "owner").await;
    assert_eq!(record.state, ExecutionStateV3::Running, "never cancelled");
    assert!(record.stages.is_empty(), "nothing registered");
    // A saturating deadline is refused up front (1 ms through seven days, checked).
    let err = run_join(
        input(&t.left, "owner"),
        input(&t.right, "owner"),
        spec(&root),
        JoinOptions {
            deadline_ms: u64::MAX,
            ..JoinOptions::default()
        },
        store.clone(),
        authorized.clone(),
    )
    .await
    .expect_err("an unbounded deadline");
    assert!(err.to_string().contains("deadline_ms"), "{err}");

    // Two identical callers at once: exactly one owns and publishes; the other touches nothing.
    let (store, authorized) = output();
    let root = format!("{AUTHORIZED}race/");
    let run = || {
        run_join(
            input(&t.left, "race"),
            input(&t.right, "race"),
            spec(&root),
            JoinOptions::default(),
            store.clone(),
            authorized.clone(),
        )
    };
    let (a, b) = tokio::join!(run(), run());
    let (ok, other) = match (a, b) {
        (Ok(ok), Err(e)) | (Err(e), Ok(ok)) => (ok, e),
        (a, b) => panic!(
            "expected one owner, got {:?} and {:?}",
            a.map(|r| r.1.wall),
            b.map(|r| r.1.wall)
        ),
    };
    assert!(matches!(other, JoinRunError::Conflict(_)), "{other}");
    let record = execution_record(store.as_ref(), &root, "race").await;
    assert!(matches!(record.state, ExecutionStateV3::Published { .. }));
    let (batch, _, _) = read_join(store.as_ref(), &ok.0, &authorized).await.unwrap();
    assert_eq!(batch.num_rows(), EXPECTED_ROWS);
}

/// A store that loses the acknowledgement of the publication (which `lands` or not) and, with
/// `fail_reads`, makes the execution record unreadable from then on.
struct LostPublish {
    inner: Arc<dyn CommitStore>,
    lands: bool,
    fail_reads: bool,
    reads_fail: AtomicBool,
    cancel_attempted: AtomicBool,
}

impl CommitStore for LostPublish {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> StoreFuture<'a, PutIfAbsent> {
        self.inner.put_if_absent(key, bytes)
    }
    fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
        if key.ends_with("_execution.json") && self.reads_fail.load(Ordering::SeqCst) {
            return Box::pin(async move {
                Err(StoreError::Ambiguous {
                    op: "get",
                    key: key.to_string(),
                    message: "injected: the record cannot be read".into(),
                })
            });
        }
        self.inner.get(key, max)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        let text = String::from_utf8_lossy(&bytes).to_string();
        if key.ends_with("_execution.json") && text.contains("\"Cancelled\"") {
            self.cancel_attempted.store(true, Ordering::SeqCst);
        }
        if key.ends_with("_execution.json") && text.contains("\"Published\"") {
            return Box::pin(async move {
                if self.lands {
                    let _ = self.inner.put_if_match(key, bytes, etag).await;
                }
                self.reads_fail.store(self.fail_reads, Ordering::SeqCst);
                Err(StoreError::Ambiguous {
                    op: "put_if_match",
                    key: key.to_string(),
                    message: "injected: acknowledgement lost".into(),
                })
            });
        }
        self.inner.put_if_match(key, bytes, etag)
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "lost-publish".into()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_publication_with_a_lost_acknowledgement_is_settled_or_unknown() {
    let t = tables();
    for (lands, fail_reads) in [(true, true), (false, true), (true, false), (false, false)] {
        let (inner, authorized) = output();
        let lossy = Arc::new(LostPublish {
            inner: inner.clone(),
            lands,
            fail_reads,
            reads_fail: false.into(),
            cancel_attempted: false.into(),
        });
        let query = format!("lost-{lands}-{fail_reads}");
        let root = format!("{AUTHORIZED}{query}/");
        let result = run_join(
            input(&t.left, &query),
            input(&t.right, &query),
            spec(&root),
            JoinOptions::default(),
            lossy.clone(),
            authorized.clone(),
        )
        .await;
        let record = execution_record(inner.as_ref(), &root, &query).await;
        let cancel_attempted = lossy.cancel_attempted.load(Ordering::SeqCst);
        match (lands, fail_reads, result) {
            // Unreadable record: neither outcome can be established; nothing is cancelled.
            (_, true, Err(JoinRunError::OutcomeUnknown { sealed, reason })) => {
                eprintln!("lands={lands}: {reason}");
                assert!(!cancel_attempted, "no cancellation decision was written");
                if lands {
                    assert!(matches!(record.state, ExecutionStateV3::Published { .. }));
                    // The caller settles it later through the execution record.
                    let (batch, _, _) = read_join(inner.as_ref(), &sealed, &authorized)
                        .await
                        .unwrap();
                    assert_eq!(batch.num_rows(), EXPECTED_ROWS);
                } else {
                    assert_eq!(record.state, ExecutionStateV3::Running);
                }
            }
            // The publication landed: reconciled as success.
            (true, false, Ok((sealed, _))) => {
                assert!(!cancel_attempted);
                let (batch, _, _) = read_join(inner.as_ref(), &sealed, &authorized)
                    .await
                    .unwrap();
                assert_eq!(batch.num_rows(), EXPECTED_ROWS);
            }
            // It did not land: the settling cancellation wins, a confirmed failure.
            (false, false, Err(JoinRunError::Commit(m))) => {
                assert!(cancel_attempted, "{m}");
                assert!(matches!(record.state, ExecutionStateV3::Cancelled { .. }));
            }
            (lands, fail_reads, other) => panic!(
                "lands={lands} fail_reads={fail_reads}: unexpected {:?}",
                other.map(|r| r.1.wall)
            ),
        }
    }
}

/// Another coordinator cancels the execution while the creator reads the join stage's sealed
/// totals (after its seal is created, before publication); right after the creator's publish
/// reads the record (`Cancelled`), storage becomes unavailable.
struct CancelBeforePublish {
    inner: Arc<dyn CommitStore>,
    root: OutputRootV3,
    sealed: AtomicBool,
    /// 0: before the join stage's totals read; 1: cancelled; 2: the record was read once
    /// since, and storage is unavailable.
    phase: AtomicU8,
}

impl CancelBeforePublish {
    fn unavailable(&self, op: &'static str, key: &str) -> Option<StoreError> {
        (self.phase.load(Ordering::SeqCst) == 2).then(|| StoreError::Failed {
            op,
            key: key.to_string(),
            message: "injected: storage unavailable".into(),
        })
    }
}

impl CommitStore for CancelBeforePublish {
    fn put_if_absent<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
    ) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            if let Some(e) = self.unavailable("put_if_absent", key) {
                return Err(e);
            }
            let created = self.inner.put_if_absent(key, bytes).await;
            if key.ends_with("/join/_seal.json") {
                self.sealed.store(true, Ordering::SeqCst);
            }
            created
        })
    }
    fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            if let Some(e) = self.unavailable("get", key) {
                return Err(e);
            }
            if key.ends_with("/join/_seal.json")
                && self.sealed.load(Ordering::SeqCst)
                && self.phase.load(Ordering::SeqCst) == 0
            {
                // The creator's join-stage totals read: a racing cancellation wins meanwhile.
                let clock = axon_object_commit::clock::SystemClock;
                let inspector = axon_scan_leaf::export::ExchangePartInspector;
                axon_object_commit::Coordinator::new(
                    self.inner.as_ref(),
                    self.root.clone(),
                    &clock,
                    &inspector,
                    axon_object_commit::CoordinatorOptions::new("racer"),
                )
                .cancel("late", "a racing cancellation")
                .await
                .unwrap();
                self.phase.store(1, Ordering::SeqCst);
            }
            let read = self.inner.get(key, max).await;
            if key.ends_with("_execution.json") {
                let _ = self
                    .phase
                    .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst);
            }
            read
        })
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: bytes::Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            if let Some(e) = self.unavailable("put_if_match", key) {
                return Err(e);
            }
            self.inner.put_if_match(key, bytes, etag).await
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.inner.delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.inner.list(prefix)
    }
    fn backend(&self) -> String {
        "cancel-before-publish".into()
    }
}

/// The protocol's publish answers `ExecutionTerminal(Cancelled)` (a racing cancellation won
/// after the totals were verified): that answer settles the outcome as a definitive failure,
/// without re-reading, though storage fails right after it (a re-read or a cancellation would
/// have hit that failure and reported an unknown outcome).
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_answer_from_publish_settles_it_without_rereading() {
    let t = tables();
    let (base, authorized) = output();
    let root = format!("{AUTHORIZED}late/");
    let store = Arc::new(CancelBeforePublish {
        inner: base.clone(),
        root: OutputRootV3::parse(&root).unwrap(),
        sealed: AtomicBool::new(false),
        phase: AtomicU8::new(0),
    });
    let err = run_join(
        input(&t.left, "late"),
        input(&t.right, "late"),
        spec(&root),
        JoinOptions::default(),
        store.clone(),
        authorized,
    )
    .await
    .expect_err("a racing cancellation won before publication");
    assert!(matches!(err, JoinRunError::Commit(_)), "{err}");
    assert_eq!(store.phase.load(Ordering::SeqCst), 2);
    let record = execution_record(base.as_ref(), &root, "late").await;
    assert!(matches!(record.state, ExecutionStateV3::Cancelled { .. }));
}
