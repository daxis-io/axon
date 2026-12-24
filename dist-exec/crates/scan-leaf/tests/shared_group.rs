use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray};
use axon_scan_leaf::export::{scan_rows, RowConsumer, WriteFuture};
use axon_scan_leaf::*;
use axon_scan_task::*;
use futures::{future::BoxFuture, stream::BoxStream};
use object_store::{
    memory::InMemory, path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult,
};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::{json, Value};

const ROOT: &str = "s3://orders/";
const FILE: &str = "orders.parquet";

fn equal(column: &str, value: &str) -> Value {
    json!({"Binary":{"op":"Equal","left":{"Column":{"path":[column]}},
        "right":{"Literal":{"String":value}}}})
}

fn orders() -> (ScanTaskV2, Bytes) {
    let strings = |s: Vec<&str>| Arc::new(StringArray::from(s)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([
        (
            "region",
            strings(vec!["East", "East", "West", "West", "West"]),
        ),
        ("product", strings(vec!["A", "B", "A", "B", "A"])),
        (
            "status",
            strings(vec!["Paid", "Paid", "Paid", "Paid", "Pending"]),
        ),
        (
            "amount_cents",
            Arc::new(Int64Array::from(vec![1200, 800, 500, 300, 900])),
        ),
        ("x", Arc::new(Float64Array::from(vec![0.0; 5]))),
        (
            "price",
            Arc::new(
                Decimal128Array::from(vec![1; 5])
                    .with_precision_and_scale(38, 30)
                    .unwrap(),
            ),
        ),
    ])
    .unwrap();
    // One row per group makes the third GET a deterministic mid-scan interruption.
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let bytes = Bytes::from(writer.into_inner().unwrap());
    let schema = json!({"type":"struct","fields":[
        {"name":"region","type":"string","nullable":true,"metadata":{}},
        {"name":"product","type":"string","nullable":true,"metadata":{}},
        {"name":"status","type":"string","nullable":true,"metadata":{}},
        {"name":"amount_cents","type":"long","nullable":true,"metadata":{}},
        {"name":"x","type":"double","nullable":false,"metadata":{}},
        {"name":"price","type":"decimal(38,30)","nullable":false,"metadata":{}}
    ]});
    let task = ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "q".into(),
        task_id: "t".into(),
        attempt: 1,
        table: TableRefV1 {
            root_uri: ROOT.into(),
            snapshot_version: 42,
            column_mapping_mode: ColumnMappingModeV1::None,
            reader_features: vec![],
        },
        physical_schema: schema.clone(),
        logical_schema: schema,
        physical_predicate: None,
        files: vec![FileTaskV1 {
            path: FILE.into(),
            size: bytes.len() as u64,
            modification_time: 0,
            num_records: Some(5),
            partition_values: Default::default(),
            deletion_vector: None,
            transform: None,
            row_groups: (0..5)
                .map(|index| RowGroupRefV1 {
                    index,
                    first_row_index: index.into(),
                    num_rows: 1,
                })
                .collect(),
            non_finite_partitions: vec![],
        }],
        projection: vec!["region".into(), "product".into(), "amount_cents".into()],
        residual_filter: Some(equal("status", "Paid")),
        aggregate: None,
        output_partitioning: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 4 << 20,
            max_groups: 20,
            max_output_bytes: 4096,
            deadline_ms: 1000,
            max_distinct_values: 20,
        },
    };
    (task, bytes)
}

fn reader(bytes: Bytes) -> MemoryRangeReader {
    let mut io = MemoryRangeReader::new();
    io.insert(format!("{ROOT}{FILE}"), bytes);
    io
}

fn sum(key: &str) -> PartialAggSpecV2 {
    PartialAggSpecV2 {
        group_by: vec![key.into()],
        aggs: vec![AggSpecV2 {
            func: AggFuncV2::Sum,
            column: Some("amount_cents".into()),
            alias: "total".into(),
        }],
    }
}

fn group(task: ScanTaskV2) -> SharedScanGroup {
    let mut g = SharedScanGroup::new(task).unwrap();
    for name in ["region", "product"] {
        g.set_branch(name, sum(name), None).unwrap();
    }
    g
}

fn totals(g: &SharedScanGroup, branch: &str, expected: &[(&str, i64)]) {
    let result = g.result(branch).unwrap();
    assert_eq!(result.len(), expected.len());
    for &(key, value) in expected {
        assert!(
            result.contains(&GroupStateV2 {
                keys: vec![ScalarV1::Utf8(key.into())],
                states: vec![AggStateV2::Sum(Some(SumValueV2::Int64(value)))]
            }),
            "{result:?}"
        );
    }
}

struct Discard;
impl RowConsumer for Discard {
    fn push(&mut self, _: RecordBatch) -> WriteFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn held(&self) -> u64 {
        0
    }
}

#[tokio::test]
async fn paid_totals_one_scan_and_selective_invalidation() {
    let (task, bytes) = orders();
    let baseline = reader(bytes.clone());
    let io = reader(bytes);
    let clock = ManualClock::default();
    let mut g = group(task.clone());
    let mut metrics = g.metrics().clone();
    scan_rows(
        &task,
        &baseline,
        &clock,
        u64::MAX,
        &mut Discard,
        &mut metrics,
    )
    .await
    .unwrap();
    g.collect(&io, &clock).await.unwrap();
    assert_eq!(g.metrics().rows_after_filter, 4);
    assert_eq!(io.requests(), baseline.requests());
    totals(&g, "region", &[("East", 2000), ("West", 800)]);
    totals(&g, "product", &[("A", 1700), ("B", 1100)]);
    let product = g.result("product").unwrap();
    assert_eq!((g.runs("region"), g.runs("product")), (1, 1));
    let west = Some(equal("region", "West"));
    g.set_branch("region", sum("region"), west.clone()).unwrap();
    assert!(g.result("region").is_none());
    g.collect(&io, &clock).await.unwrap();
    totals(&g, "region", &[("West", 800)]);
    let region = g.result("region").unwrap();
    g.set_branch("region", sum("region"), west).unwrap();
    g.collect(&io, &clock).await.unwrap();
    assert_eq!((g.runs("region"), g.runs("product")), (2, 1));
    assert!(Arc::ptr_eq(&product, &g.result("product").unwrap()));
    assert!(Arc::ptr_eq(&region, &g.result("region").unwrap()));
    assert_eq!(io.requests(), baseline.requests());
    let memory = g.memory();
    assert!(memory.bytes() > 0);
    drop(g);
    assert_eq!(memory.bytes(), 0);
    assert_eq!(product.len(), 2);
}

#[tokio::test]
async fn invalid_branches_fail_before_io_and_preserve_cached_answers() {
    let (task, bytes) = orders();
    let io = reader(bytes);
    for filter in [equal("missing", "x"), equal("amount_cents", "x")] {
        let mut invalid = task.clone();
        invalid.residual_filter = Some(filter);
        assert!(SharedScanGroup::new(invalid).is_err());
    }
    let mut g = group(task);
    let bad = |g: &mut SharedScanGroup| {
        assert!(g.set_branch("region", sum("missing"), None).is_err());
        for filter in [
            equal("missing", "x"),
            equal("amount_cents", "x"),
            json!({"Binary":{"op":"In","left":{"Column":{"path":["region"]}},"right":{"Literal":{"Long":2}}}}),
        ] {
            assert!(g.set_branch("region", sum("region"), Some(filter)).is_err());
        }
    };
    bad(&mut g);
    assert!(io.requests().is_empty());
    g.collect(&io, &ManualClock::default()).await.unwrap();
    let region = g.result("region").unwrap();
    let product = g.result("product").unwrap();
    let requests = io.requests();
    bad(&mut g);
    let unchanged = |g: &SharedScanGroup| {
        assert!(Arc::ptr_eq(&region, &g.result("region").unwrap()));
        assert!(Arc::ptr_eq(&product, &g.result("product").unwrap()));
        assert_eq!((g.runs("region"), g.runs("product")), (1, 1));
    };
    unchanged(&g);
    g.collect(&io, &ManualClock::default()).await.unwrap();
    unchanged(&g);
    assert_eq!(io.requests(), requests);
}

#[tokio::test]
async fn signed_zero_changes_the_branch_answer() {
    let (mut task, bytes) = orders();
    task.projection.push("x".into());
    let io = reader(bytes);
    let mut g = group(task);
    for (threshold, runs) in [(0.0, 1), (-0.0, 2)] {
        let filter = json!({"Binary":{"op":"GreaterThan","left":{"Column":{"path":["x"]}},
            "right":{"Literal":{"Double":threshold}}}});
        g.set_branch("region", sum("region"), Some(filter)).unwrap();
        g.collect(&io, &ManualClock::default()).await.unwrap();
        if runs == 1 {
            totals(&g, "region", &[]);
        } else {
            totals(&g, "region", &[("East", 2000), ("West", 800)]);
        }
        assert_eq!(g.runs("region"), runs);
        assert_eq!(g.runs("product"), 1);
    }
}

fn overflowing_literal() -> Value {
    json!({"Binary":{"op":"GreaterThan","left":{"Column":{"path":["price"]}},
        "right":{"Literal":{"Long":1000000000}}}})
}

#[test]
fn task_rejects_an_impossible_decimal_cast_before_io() {
    let (mut task, bytes) = orders();
    task.residual_filter = Some(overflowing_literal());
    let io = reader(bytes);
    assert!(matches!(
        SharedScanGroup::new(task),
        Err(LeafError {
            kind: LeafErrorKindV1::UnsupportedFeature,
            ..
        })
    ));
    assert!(io.requests().is_empty());
}

#[tokio::test]
async fn impossible_decimal_edit_preserves_the_answer() {
    let (mut task, bytes) = orders();
    task.projection.push("price".into());
    let io = reader(bytes);
    let mut g = group(task);
    let clock = ManualClock::default();
    g.collect(&io, &clock).await.unwrap();
    let reads = io.requests();
    let old = g.result("region").unwrap();
    assert!(matches!(
        g.set_branch("region", sum("region"), Some(overflowing_literal())),
        Err(LeafError {
            kind: LeafErrorKindV1::UnsupportedFeature,
            ..
        })
    ));
    g.collect(&io, &clock).await.unwrap();
    assert!(Arc::ptr_eq(&old, &g.result("region").unwrap()));
    assert_eq!(g.runs("region"), 1);
    assert_eq!(io.requests(), reads);
}

#[tokio::test]
async fn empty_collect_does_no_io() {
    let (task, bytes) = orders();
    let io = reader(bytes);
    let mut g = SharedScanGroup::new(task).unwrap();
    g.collect(&io, &ManualClock::default()).await.unwrap();
    assert!(io.requests().is_empty());
}

#[tokio::test]
async fn cancellation_at_the_final_deadline_check_does_not_count_runs() {
    struct LastCheck {
        ticks: AtomicUsize,
        at: usize,
        cancel: ScanCancel,
    }
    impl Clock for LastCheck {
        fn now_ms(&self) -> u64 {
            if self.ticks.fetch_add(1, Ordering::Relaxed) + 1 == self.at {
                self.cancel.cancel();
            }
            0
        }
    }
    // Replay the identical input, cancelling on the last clock read before publication.
    let (task, bytes) = orders();
    let mut g = group(task.clone());
    let mut clock = LastCheck {
        ticks: AtomicUsize::new(0),
        at: usize::MAX,
        cancel: g.cancel_handle(),
    };
    g.collect(&reader(bytes.clone()), &clock).await.unwrap();
    clock.at = clock.ticks.swap(0, Ordering::Relaxed);
    let mut g = group(task);
    clock.cancel = g.cancel_handle();
    assert_eq!(
        g.collect(&reader(bytes), &clock).await,
        Err(GroupError::Cancelled)
    );
    assert_eq!((g.runs("region"), g.runs("product")), (0, 0));
    assert_eq!(g.memory().bytes(), 0);
}

#[tokio::test]
async fn later_branch_failure_publishes_nothing() {
    let (mut task, bytes) = orders();
    task.limits.max_groups = 1;
    let io = reader(bytes);
    let mut g = SharedScanGroup::new(task).unwrap();
    let mut global = sum("region");
    global.group_by.clear();
    g.set_branch("all", global, None).unwrap();
    g.set_branch("region", sum("region"), None).unwrap();
    let clock = ManualClock::default();
    assert!(matches!(
        g.collect(&io, &clock).await,
        Err(GroupError::Leaf(LeafError {
            kind: LeafErrorKindV1::LimitExceeded,
            ..
        }))
    ));
    assert!(g.result("all").is_none() && g.result("region").is_none());
    assert_eq!(g.runs("all"), 0);
    let reads = io.requests();
    g.set_branch("region", sum("region"), Some(equal("region", "West")))
        .unwrap();
    g.collect(&io, &clock).await.unwrap();
    assert_eq!(io.requests(), reads);
    assert_eq!(
        g.result("all").unwrap()[0].states,
        [AggStateV2::Sum(Some(SumValueV2::Int64(2800)))]
    );
    totals(&g, "region", &[("West", 800)]);
}

#[tokio::test]
async fn dropping_a_pending_scan_releases_batches_and_retries_cleanly() {
    struct Stall(MemoryRangeReader);
    impl RangeReader for Stall {
        fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
            let read = self.0.get_range(location, range);
            if self.0.requests().len() == 3 {
                return Box::pin(futures::future::pending());
            }
            read
        }
    }
    let (task, bytes) = orders();
    let io = Stall(reader(bytes));
    let clock = ManualClock::default();
    let mut g = group(task);
    let memory = g.memory();
    {
        let mut pending = std::pin::pin!(g.collect(&io, &clock));
        assert!(futures::poll!(&mut pending).is_pending());
        assert!(memory.bytes() > 0);
    }
    assert_eq!(memory.bytes(), 0);
    assert!(g.result("region").is_none() && g.result("product").is_none());
    g.collect(&io, &clock).await.unwrap();
    assert_eq!(g.metrics().rows_after_filter, 4);
    totals(&g, "region", &[("East", 2000), ("West", 800)]);
    totals(&g, "product", &[("A", 1700), ("B", 1100)]);
}

struct Interrupt {
    inner: MemoryRangeReader,
    cancel: Vec<ScanCancel>,
}
impl RangeReader for Interrupt {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        let read = self.inner.get_range(location, range);
        if self.inner.requests().len() == 3 {
            if self.cancel.is_empty() {
                return Box::pin(async { Err(IoError::new("interrupted")) });
            }
            for flag in &self.cancel {
                flag.cancel();
            }
        }
        read
    }
}

#[tokio::test]
async fn detach_one_branch_then_stop_when_none_remain() {
    for all in [false, true] {
        let (task, bytes) = orders();
        let mut g = group(task);
        let mut cancel = vec![g.set_branch("region", sum("region"), None).unwrap()];
        if all {
            cancel.push(g.set_branch("product", sum("product"), None).unwrap());
        }
        let io = Interrupt {
            inner: reader(bytes),
            cancel,
        };
        let outcome = g.collect(&io, &ManualClock::default()).await;
        assert!(g.result("region").is_none());
        assert_eq!(g.runs("region"), 0);
        if all {
            assert_eq!(outcome, Err(GroupError::Cancelled));
            assert_eq!(io.inner.requests().len(), 3);
            assert_eq!(g.memory().bytes(), 0);
        } else {
            outcome.unwrap();
            assert!(io.inner.requests().len() > 3);
            totals(&g, "product", &[("A", 1700), ("B", 1100)]);
        }
    }
}

#[tokio::test]
async fn reattaching_after_the_last_branch_cancels_rescans() {
    let (task, bytes) = orders();
    let mut g = SharedScanGroup::new(task).unwrap();
    let io = reader(bytes);
    let clock = ManualClock::default();
    let branch = g.set_branch("region", sum("region"), None).unwrap();
    g.collect(&io, &clock).await.unwrap();
    let reads = io.requests();
    branch.cancel();
    g.set_branch("region", sum("region"), None).unwrap();
    g.collect(&io, &clock).await.unwrap();
    assert_eq!(&io.requests()[reads.len()..], reads);
    assert_eq!(g.runs("region"), 2);
    totals(&g, "region", &[("East", 2000), ("West", 800)]);
}

#[tokio::test]
async fn group_cancellation_stops_requests_and_releases_batches() {
    let (task, bytes) = orders();
    let mut g = group(task);
    let io = Interrupt {
        inner: reader(bytes),
        cancel: vec![g.cancel_handle()],
    };
    for _ in 0..2 {
        assert_eq!(
            g.collect(&io, &ManualClock::default()).await,
            Err(GroupError::Cancelled)
        );
        assert_eq!(io.inner.requests().len(), 3);
        assert!(g.result("region").is_none() && g.result("product").is_none());
        assert_eq!(g.memory().bytes(), 0);
    }
}

#[tokio::test]
async fn failed_scan_restarts_from_input() {
    let (task, bytes) = orders();
    let mut g = group(task);
    let io = Interrupt {
        inner: reader(bytes),
        cancel: vec![],
    };
    let clock = ManualClock::default();
    assert!(matches!(
        g.collect(&io, &clock).await,
        Err(GroupError::Leaf(LeafError {
            kind: LeafErrorKindV1::Io,
            ..
        }))
    ));
    assert!(g.metrics().rows_after_filter > 0);
    assert!(g.result("region").is_none() && g.result("product").is_none());
    assert_eq!(g.memory().bytes(), 0);
    g.collect(&io, &clock).await.unwrap();
    let requests = io.inner.requests();
    assert_eq!(requests[..3], requests[3..6]);
    assert_eq!(g.metrics().rows_after_filter, 4);
    totals(&g, "region", &[("East", 2000), ("West", 800)]);
    totals(&g, "product", &[("A", 1700), ("B", 1100)]);
}

#[derive(Debug, Default)]
struct CountingStore {
    inner: InMemory,
    puts: AtomicUsize,
    multipart: AtomicUsize,
    copies: AtomicUsize,
    deletes: AtomicUsize,
    gets: AtomicUsize,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}
// `ObjectStore` is an `async_trait`; these are its desugared signatures.
impl ObjectStore for CountingStore {
    fn put_opts<'a, 'b, 'c>(
        &'a self,
        location: &'b Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> BoxFuture<'c, object_store::Result<PutResult>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_opts(location, payload, opts)
    }

    fn put_multipart_opts<'a, 'b, 'c>(
        &'a self,
        location: &'b Path,
        opts: PutMultipartOptions,
    ) -> BoxFuture<'c, object_store::Result<Box<dyn MultipartUpload>>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        self.multipart.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(location, opts)
    }

    fn get_opts<'a, 'b, 'c>(
        &'a self,
        location: &'b Path,
        options: GetOptions,
    ) -> BoxFuture<'c, object_store::Result<GetResult>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.inner.get_opts(location, options)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.deletes.fetch_add(1, Ordering::Relaxed);
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_delimiter<'a, 'b, 'c>(
        &'a self,
        prefix: Option<&'b Path>,
    ) -> BoxFuture<'c, object_store::Result<ListResult>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        self.inner.list_with_delimiter(prefix)
    }

    fn copy_opts<'a, 'b, 'c, 'd>(
        &'a self,
        from: &'b Path,
        to: &'c Path,
        options: CopyOptions,
    ) -> BoxFuture<'d, object_store::Result<()>>
    where
        'a: 'd,
        'b: 'd,
        'c: 'd,
        Self: 'd,
    {
        self.copies.fetch_add(1, Ordering::Relaxed);
        self.inner.copy_opts(from, to, options)
    }
}

#[tokio::test]
async fn only_reads_from_object_store() {
    let (task, bytes) = orders();
    let store = Arc::new(CountingStore::default());
    store
        .inner
        .put(&Path::from(FILE), bytes.into())
        .await
        .unwrap();
    let io = ObjectStoreRangeReader::new(store.clone(), ROOT);
    let mut g = group(task);
    g.collect(&io, &ManualClock::default()).await.unwrap();
    g.set_branch("region", sum("region"), Some(equal("region", "West")))
        .unwrap();
    g.collect(&io, &ManualClock::default()).await.unwrap();
    totals(&g, "region", &[("West", 800)]);
    assert!(store.gets.load(Ordering::Relaxed) > 0);
    for count in [&store.puts, &store.multipart, &store.copies, &store.deletes] {
        assert_eq!(count.load(Ordering::Relaxed), 0);
    }
}
