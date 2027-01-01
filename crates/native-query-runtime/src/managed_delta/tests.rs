use std::path::Path as FsPath;
use std::time::Duration;

use delta_kernel::Engine;
use deltalake::arrow::array::Int64Array;
use deltalake::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use deltalake::datafusion::datasource::physical_plan::FileScanConfigBuilder;
use deltalake::datafusion::execution::memory_pool::MemoryConsumer;
use deltalake::datafusion::execution::object_store::ObjectStoreUrl;
use deltalake::datafusion::physical_plan::empty::EmptyExec;
use deltalake::datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use deltalake::datafusion::physical_plan::union::UnionExec;
use deltalake::delta_datafusion::engine::DataFusionEngine;
use deltalake::logstore::default_logstore;
use deltalake::parquet::errors::ParquetError;
use object_store::memory::InMemory;
use object_store::prefix::PrefixStore;
use object_store::ObjectStoreExt;
use query_contract::{QueryResource, QueryResourceDetails, QueryResourceReason};
use serde_json::{json, Value};

use super::guard::{find_in_chain, UNEXPECTED_FAILURE};
use super::scoped_log_store::ScopedObjectStoreRegistry;
use super::test_support::{
    memory_store, proxy_configured, with_watchdog, Fault, FaultStore, LoopbackListener,
    PANIC_SECRET,
};
use super::*;

const TABLE_URI: &str = "s3://managed/org/workspace/t";
const TABLE_KEY: &str = "org/workspace/t";
const OUT_OF_SCOPE_TEXT: &str =
    "managed Delta storage access was outside the authorized table scope";
const LEAKS: [&str; 5] = [
    "127.0.0.1",
    "sp=",
    "X-Amz",
    "AKIDEXAMPLE7",
    "secret-example-7",
];

fn storage() -> ScopedS3Storage {
    ScopedS3Storage {
        bucket: "managed".into(),
        prefix: "org/workspace".into(),
        endpoint: "https://storage.invalid".into(),
        region: "us-east-1".into(),
        access_key_id: "AKIDEXAMPLE7".into(),
        secret_access_key: "secret-example-7".into(),
        session_token: None,
        allow_http: false,
    }
}

fn single(version: i64) -> ManagedDeltaFixtureRequest {
    ManagedDeltaFixtureRequest {
        protocol_version: 1,
        query_id: "attempt-1".into(),
        table_uri: TABLE_URI.into(),
        snapshot_version: version,
        storage: storage(),
    }
}

fn pair() -> ManagedDeltaSnapshotsRequest {
    ManagedDeltaSnapshotsRequest {
        protocol_version: 2,
        query_id: "pair-1".into(),
        table_uri: TABLE_URI.into(),
        snapshot_versions: [0, 1],
        storage: storage(),
    }
}

fn run_single(
    version: i64,
    store: Arc<dyn ObjectStore>,
) -> Result<ManagedDeltaFixtureResult, QueryError> {
    execute_managed_delta_fixture_with_store(single(version), store)
}

fn run_pair(store: Arc<dyn ObjectStore>) -> Result<ManagedDeltaSnapshotsResult, QueryError> {
    execute_managed_delta_snapshots_with_store(pair(), store)
}

fn key(relative: &str) -> String {
    format!("{TABLE_KEY}/{relative}")
}

fn lines(actions: &[Value]) -> Vec<u8> {
    let mut text = actions
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    text.push('\n');
    text.into_bytes()
}

fn commit_info() -> Value {
    json!({"commitInfo": {"timestamp": 0, "operation": "CREATE TABLE"}})
}

fn classic_protocol() -> Value {
    json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
}

fn v2_checkpoint_protocol() -> Value {
    json!({"protocol": {
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": ["v2Checkpoint"],
        "writerFeatures": ["v2Checkpoint"],
    }})
}

fn metadata() -> Value {
    let schema = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "amount", "type": "long", "nullable": true, "metadata": {}},
    ]});
    json!({"metaData": {
        "id": "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema.to_string(),
        "partitionColumns": [],
        "configuration": {},
        "createdTime": 0,
    }})
}

/// A v2-checkpoint table whose JSON checkpoint names one sidecar at `sidecar_path`.
fn v2_sidecar_table(sidecar_path: &str) -> Arc<InMemory> {
    memory_store(vec![
        (
            key("_delta_log/00000000000000000000.json"),
            lines(&[commit_info(), v2_checkpoint_protocol(), metadata()]),
        ),
        (
            key("_delta_log/00000000000000000000.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json"),
            lines(&[
                json!({"checkpointMetadata": {"version": 0}}),
                v2_checkpoint_protocol(),
                metadata(),
                json!({"sidecar": {"path": sidecar_path, "sizeInBytes": 1, "modificationTime": 0}}),
            ]),
        ),
    ])
}

/// A classic table whose only add action names `add_path` with `size`, plus any `extra` objects.
fn add_path_table(add_path: &str, size: u64, extra: Vec<(String, Vec<u8>)>) -> Arc<InMemory> {
    let mut objects = vec![(
        key("_delta_log/00000000000000000000.json"),
        lines(&[
            commit_info(),
            classic_protocol(),
            metadata(),
            json!({"add": {
                "path": add_path,
                "partitionValues": {},
                "size": size,
                "modificationTime": 0,
                "dataChange": true,
            }}),
        ]),
    )];
    objects.extend(extra);
    memory_store(objects)
}

fn assert_fixed_out_of_scope(error: &QueryError, listener: &LoopbackListener) {
    assert_eq!(
        error.code,
        QueryErrorCode::SecurityPolicyViolation,
        "{error:?}"
    );
    assert_eq!(error.message, OUT_OF_SCOPE_TEXT);
    assert_eq!(listener.hits(), 0, "the listener was contacted");
    let serialized = serde_json::to_string(error).unwrap();
    for leak in LEAKS {
        assert!(
            !serialized.contains(leak),
            "error exposed {leak}: {serialized}"
        );
    }
}

fn assert_single_response_is_fixed(store: Arc<dyn ObjectStore>, listener: &LoopbackListener) {
    let error = run_single(0, Arc::clone(&store)).unwrap_err();
    assert_fixed_out_of_scope(&error, listener);
    let response = fixture_response(Some("attempt-1".into()), run_single(0, store));
    let serialized = serde_json::to_string(&response).unwrap();
    assert!(
        serialized.contains("security_policy_violation"),
        "{serialized}"
    );
    for leak in LEAKS {
        assert!(
            !serialized.contains(leak),
            "response exposed {leak}: {serialized}"
        );
    }
}

#[test]
fn presigned_sidecar_in_v2_json_checkpoint_is_never_fetched() {
    with_watchdog(|| {
        let listener = LoopbackListener::start();
        for query in ["sp=1", "X-Amz-Signature=x"] {
            let sidecar = format!("http://{}/s.parquet?{query}", listener.address());
            let store: Arc<dyn ObjectStore> = v2_sidecar_table(&sidecar);
            assert_single_response_is_fixed(Arc::clone(&store), &listener);
            assert_fixed_out_of_scope(&run_pair(store).unwrap_err(), &listener);
        }
    });
}

#[test]
fn presigned_sidecar_control_reaches_the_listener_through_the_stock_engine() {
    with_watchdog(|| {
        let listener = LoopbackListener::start();
        let mem: Arc<dyn ObjectStore> =
            v2_sidecar_table(&format!("http://{}/s.parquet?sp=1", listener.address()));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let loaded = runtime.block_on(async {
            let log_store = default_logstore(
                Arc::new(PrefixStore::new(Arc::clone(&mem), TABLE_KEY)),
                Arc::clone(&mem),
                &Url::parse(TABLE_URI).unwrap(),
                &Default::default(),
            );
            DeltaTable::new(log_store, Default::default())
                .load_version(0)
                .await
                .map(|_| ())
        });
        drop(runtime);
        assert!(
            loaded.is_err(),
            "the listener answers 404, so the stock load must fail"
        );
        if proxy_configured() {
            eprintln!("skipping the listener assertion: an HTTP proxy is configured");
            return;
        }
        assert!(
            listener.hits() >= 1,
            "the fixture must reach Delta Kernel's presigned fetch without the scoped engine"
        );
    });
}

#[test]
fn sidecar_host_confusion_and_traversal_refused() {
    with_watchdog(|| {
        let listener = LoopbackListener::start();
        for sidecar in [
            "//other/org/workspace/t/_delta_log/_sidecars/x.parquet",
            "../../../other/x.parquet",
        ] {
            let error = run_single(0, v2_sidecar_table(sidecar)).unwrap_err();
            assert_fixed_out_of_scope(&error, &listener);
        }
    });
}

#[test]
fn presigned_add_path_fails_closed_in_registry() {
    with_watchdog(|| {
        let listener = LoopbackListener::start();
        let add = format!("http://{}/x.parquet?sp=1", listener.address());
        let error = run_single(0, add_path_table(&add, 1, Vec::new())).unwrap_err();
        assert_fixed_out_of_scope(&error, &listener);
    });
}

#[test]
fn out_of_scope_add_paths_are_refused() {
    with_watchdog(|| {
        // Real objects sit at the escaped keys, so only the scope checks can stop the reads.
        let parquet = written_table(false, false);
        let (_, first) = parquet.files.first().unwrap().clone();
        let data = get_object(&parquet.store, &key(&first));
        let size = data.len() as u64;
        let planted = vec![
            (
                "org/workspace/sibling/part.parquet".to_owned(),
                data.clone(),
            ),
            ("org/workspace/other/part.parquet".to_owned(), data.clone()),
            ("org/workspace/t/part.parquet".to_owned(), data),
        ];
        for add in [
            "../sibling/part.parquet",
            "s3://managed/org/workspace/other/part.parquet",
            "s3://other/org/workspace/t/part.parquet",
        ] {
            let error = run_single(0, add_path_table(add, size, planted.clone())).unwrap_err();
            assert_eq!(
                error.code,
                QueryErrorCode::SecurityPolicyViolation,
                "{add}: {error:?}"
            );
            assert_eq!(error.message, OUT_OF_SCOPE_TEXT, "{add}");
        }
    });
}

fn batch(ids: &[i64], amounts: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(amounts.to_vec())),
        ],
    )
    .unwrap()
}

struct WrittenTable {
    store: Arc<InMemory>,
    /// Data file paths relative to the table root, with the version that added them.
    files: Vec<(i64, String)>,
}

/// Writes versions 0 (2 rows, sum 30) and 1 (1 row, sum 30) with delta-rs, then copies every
/// file under the managed table key of an in-memory store.
fn written_table(partition_by_amount: bool, checkpoint: bool) -> WrittenTable {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().to_owned();
    let files = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move {
            let url = deltalake::ensure_table_uri(root.to_str().unwrap()).unwrap();
            let mut table = DeltaTable::try_from_url(url).await.unwrap();
            let mut files = Vec::new();
            for (version, rows) in [(0, batch(&[1, 2], &[10, 20])), (1, batch(&[3], &[30]))] {
                let write = table.write(vec![rows]);
                let write = if partition_by_amount {
                    write.with_partition_columns(["amount"])
                } else {
                    write
                };
                table = write.await.unwrap();
                let known: Vec<_> = files
                    .iter()
                    .map(|(_, path): &(i64, String)| path.clone())
                    .collect();
                for file in table.snapshot().unwrap().log_data().iter() {
                    let path = file.path().into_owned();
                    if !known.contains(&path) {
                        files.push((version, path));
                    }
                }
            }
            if checkpoint {
                deltalake::checkpoints::create_checkpoint(&table, None)
                    .await
                    .unwrap();
            }
            files
        });
    let mut objects = Vec::new();
    collect_files(directory.path(), directory.path(), &mut objects);
    WrittenTable {
        store: memory_store(objects),
        files,
    }
}

fn collect_files(root: &FsPath, directory: &FsPath, objects: &mut Vec<(String, Vec<u8>)>) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            collect_files(root, &path, objects);
        } else {
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            objects.push((key(&relative), std::fs::read(&path).unwrap()));
        }
    }
}

fn snapshots_are_expected(result: &ManagedDeltaSnapshotsResult) {
    assert_eq!(
        result.snapshots,
        [
            ManagedDeltaSnapshot {
                version: 0,
                row_count: 2,
                total_amount: 30,
            },
            ManagedDeltaSnapshot {
                version: 1,
                row_count: 3,
                total_amount: 60,
            },
        ]
    );
    assert!(result.read_budget_charged_bytes > 0);
}

fn single_is_expected(store: Arc<dyn ObjectStore>) {
    let result = run_single(1, store).unwrap();
    assert_eq!(
        (
            result.snapshot_version,
            result.row_count,
            result.total_amount
        ),
        (1, 3, 60)
    );
}

#[test]
fn no_false_refusals() {
    with_watchdog(|| {
        let plain = written_table(false, false);
        single_is_expected(plain.store.clone());
        snapshots_are_expected(&run_pair(plain.store.clone()).unwrap());

        let checkpointed = written_table(false, true);
        let checkpoint = format!("{TABLE_KEY}/_delta_log/00000000000000000001.checkpoint.parquet");
        let last_checkpoint = format!("{TABLE_KEY}/_delta_log/_last_checkpoint");
        let objects = list_keys(&checkpointed.store);
        assert!(objects.contains(&checkpoint), "{objects:?}");
        assert!(objects.contains(&last_checkpoint), "{objects:?}");
        single_is_expected(checkpointed.store.clone());
        snapshots_are_expected(&run_pair(checkpointed.store.clone()).unwrap());

        let stray = written_table(false, false);
        put_object(
            &stray.store,
            &key("_delta_log/stray file.tmp"),
            b"not a log entry".to_vec(),
        );
        single_is_expected(stray.store.clone());
        snapshots_are_expected(&run_pair(stray.store.clone()).unwrap());
    });
}

fn list_keys(store: &Arc<InMemory>) -> Vec<String> {
    let store = Arc::clone(store);
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async move {
            store
                .list(None)
                .map(|meta| meta.unwrap().location.to_string())
                .collect()
                .await
        })
}

fn put_object(store: &Arc<InMemory>, path: &str, data: Vec<u8>) {
    let (store, path) = (Arc::clone(store), Path::from(path));
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async move { store.put(&path, data.into()).await.unwrap() });
}

fn get_object(store: &Arc<InMemory>, path: &str) -> Vec<u8> {
    let (store, path) = (Arc::clone(store), Path::from(path));
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async move {
            store
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .to_vec()
        })
}

fn delete_object(store: &Arc<InMemory>, path: &str) {
    let (store, path) = (Arc::clone(store), Path::from(path));
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async move { store.delete(&path).await.unwrap() });
}

#[test]
fn corrupt_resized_and_missing_parquet_share_one_code() {
    with_watchdog(|| {
        let table = written_table(false, false);
        let (_, first) = table.files.first().unwrap().clone();
        let data_key = key(&first);
        let original = list_sizes(&table.store, &data_key);
        for replacement in [vec![0_u8; original], vec![0_u8; 512]] {
            put_object(&table.store, &data_key, replacement);
            let error = run_single(0, table.store.clone()).unwrap_err();
            assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol, "{error:?}");
        }
        delete_object(&table.store, &data_key);
        let error = run_pair(table.store.clone()).unwrap_err();
        assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol, "{error:?}");
        assert!(!error.message.contains("secret-example-7"));
    });
}

fn list_sizes(store: &Arc<InMemory>, path: &str) -> usize {
    let (store, path) = (Arc::clone(store), Path::from(path));
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async move { store.head(&path).await.unwrap().size as usize })
}

#[test]
fn amount_partitioned_tables_are_refused() {
    with_watchdog(|| {
        let table = written_table(true, false);
        let error = run_single(1, table.store.clone()).unwrap_err();
        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature, "{error:?}");
        assert!(error.message.contains("partition column"));
        assert_eq!(
            run_pair(table.store).unwrap_err().code,
            QueryErrorCode::UnsupportedFeature
        );
    });
}

#[test]
fn shared_budget_fails_the_pair_with_resource_exhausted() {
    with_watchdog(|| {
        let table = written_table(false, false);
        let log = key("_delta_log/00000000000000000000.json");
        let mut padded = get_object(&table.store, &log);
        let newline = padded.iter().position(|&byte| byte == b'\n').unwrap();
        padded.splice(
            newline..newline,
            std::iter::repeat_n(b' ', 20 * 1024 * 1024),
        );
        put_object(&table.store, &log, padded);

        single_is_expected(table.store.clone());
        let error = run_pair(table.store.clone()).unwrap_err();
        assert_eq!(error.code, QueryErrorCode::ResourceExhausted, "{error:?}");
        assert!(error.message.contains("storage-read budget exceeded"));
    });
}

#[test]
fn transport_failures_on_data_files_are_not_reported_as_corrupt() {
    with_watchdog(|| {
        // Parquet readers wrap storage errors in `ParquetError`, which must not make a transport
        // failure look like a corrupt object.
        let table = written_table(false, false);
        let corrupt = ManagedStorageFault::CorruptObject.to_string();
        for fault in [Fault::FailParquetGet, Fault::FailParquetBody] {
            let store = Arc::new(FaultStore::new(table.store.clone(), fault));
            let error = run_single(0, store.clone()).unwrap_err();
            assert_eq!(
                error.code,
                QueryErrorCode::ExecutionFailed,
                "{fault:?}: {error:?}"
            );
            assert_ne!(error.message, corrupt, "{fault:?}");
            assert!(store.payload_gets() > 0, "{fault:?} never read a data file");
        }
    });
}

#[test]
fn panics_inside_delta_tasks_return_one_fixed_message() {
    with_watchdog(|| {
        let table = written_table(false, false);
        let store: Arc<dyn ObjectStore> =
            Arc::new(FaultStore::new(table.store.clone(), Fault::PanicOnList));
        for error in [
            run_single(0, Arc::clone(&store)).unwrap_err(),
            run_pair(store).unwrap_err(),
        ] {
            assert_eq!(error.code, QueryErrorCode::ExecutionFailed, "{error:?}");
            assert_eq!(error.message, UNEXPECTED_FAILURE);
        }
    });
}

#[tokio::test]
async fn joined_task_panics_never_reach_the_message() {
    async fn panicked() -> tokio::task::JoinError {
        tokio::spawn(async { panic!("{PANIC_SECRET} appeared in a panic message") })
            .await
            .unwrap_err()
    }
    let rendered = panicked().await.to_string();
    assert!(rendered.contains(PANIC_SECRET), "{rendered}");
    let meter = ReadBudget::default();
    let errors = [
        // delta-rs's spawn_blocking join sites.
        classify_delta(DeltaTableError::Generic(rendered.clone()), &meter),
        classify_datafusion(
            DataFusionError::External(Box::new(DeltaTableError::Generic(rendered))),
            &meter,
        ),
        classify_delta(
            DeltaTableError::ObjectStore {
                source: object_store::Error::JoinError {
                    source: panicked().await,
                },
            },
            &meter,
        ),
        classify_datafusion(
            DataFusionError::ExecutionJoin(Box::new(panicked().await)),
            &meter,
        ),
    ];
    for error in errors {
        assert_eq!(error.code, QueryErrorCode::ExecutionFailed, "{error:?}");
        assert_eq!(error.message, UNEXPECTED_FAILURE);
    }
}

// ---- metered store -------------------------------------------------------------------------

struct Metered {
    store: MeteredObjectStore,
    faults: Arc<FaultStore>,
    latch: Arc<ViolationLatch>,
    meter: Arc<ReadBudget>,
}

async fn metered(fault: Fault, meter: Arc<ReadBudget>, deadline: Instant) -> Metered {
    let memory = Arc::new(InMemory::new());
    for (path, size) in [
        ("org/workspace/t/a", 10),
        ("org/workspace/t/b", 60),
        ("org/workspace/t/c.parquet", 10),
        ("org/workspace/other/x", 10),
        ("org/workspace/t2/x", 10),
    ] {
        memory
            .put(&Path::from(path), vec![7_u8; size].into())
            .await
            .unwrap();
    }
    let faults = Arc::new(FaultStore::new(memory, fault));
    let latch = Arc::new(ViolationLatch::default());
    Metered {
        store: MeteredObjectStore {
            inner: faults.clone(),
            meter: Arc::clone(&meter),
            scope: Path::from(TABLE_KEY),
            deadline,
            latch: Arc::clone(&latch),
        },
        faults,
        latch,
        meter,
    }
}

async fn plain(fault: Fault) -> Metered {
    metered(
        fault,
        Arc::new(ReadBudget::default()),
        Instant::now() + Duration::from_secs(20),
    )
    .await
}

fn sentinel<T: StdError + Copy + 'static>(error: &object_store::Error) -> Option<T> {
    find_in_chain::<T>(error).copied()
}

#[tokio::test]
async fn metered_store_refuses_out_of_scope_requests() {
    let outside = Path::from("org/workspace/other/x");
    let sibling = Path::from("org/workspace/t2/x");
    let parent = Path::from("org/workspace");
    let inside = Path::from(TABLE_KEY);
    for name in [
        "get",
        "get sibling",
        "get_range",
        "head",
        "list parent",
        "list root",
        "list sibling",
        "list_with_offset prefix",
        "list_with_offset offset",
        "list_with_delimiter",
        "list_with_delimiter root",
    ] {
        let metered = plain(Fault::None).await;
        let store = &metered.store;
        let error = match name {
            "get" => store.get(&outside).await.unwrap_err(),
            "get sibling" => store.get(&sibling).await.unwrap_err(),
            "get_range" => store.get_range(&outside, 0..1).await.unwrap_err(),
            "head" => store.head(&outside).await.unwrap_err(),
            "list parent" => first_error(store.list(Some(&parent))).await,
            "list root" => first_error(store.list(None)).await,
            "list sibling" => first_error(store.list(Some(&sibling))).await,
            "list_with_offset prefix" => {
                first_error(store.list_with_offset(Some(&parent), &inside)).await
            }
            "list_with_offset offset" => {
                first_error(store.list_with_offset(Some(&inside), &outside)).await
            }
            "list_with_delimiter" => store.list_with_delimiter(Some(&sibling)).await.unwrap_err(),
            "list_with_delimiter root" => store.list_with_delimiter(None).await.unwrap_err(),
            other => unreachable!("{other}"),
        };
        assert_eq!(
            sentinel::<ManagedStorageViolation>(&error),
            Some(ManagedStorageViolation::OutOfScope),
            "{name}: {error}"
        );
        assert_eq!(metered.faults.calls(), 0, "{name} reached the inner store");
        assert!(metered.latch.out_of_scope(), "{name} did not latch");
        assert_eq!(metered.meter.charged(), 0, "{name} was charged");
    }

    let metered = plain(Fault::None).await;
    let bytes = metered
        .store
        .get(&Path::from("org/workspace/t/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes.len(), 10);
    assert_eq!(metered.meter.charged(), 10);
    assert_eq!(metered.latch.any(), None);
}

async fn first_error<T>(
    mut items: BoxStream<'static, ObjectStoreResult<T>>,
) -> object_store::Error {
    loop {
        match items.next().await {
            Some(Err(error)) => return error,
            Some(Ok(_)) => continue,
            None => panic!("the listing ended without an error"),
        }
    }
}

#[tokio::test]
async fn metered_store_refuses_writes() {
    let inside = Path::from("org/workspace/t/a");
    let other = Path::from("org/workspace/t/c");
    let metered = plain(Fault::None).await;
    let store = &metered.store;
    let errors = vec![
        store.put(&other, b"x".to_vec().into()).await.unwrap_err(),
        store.put_multipart(&other).await.unwrap_err(),
        store.delete(&inside).await.unwrap_err(),
        store.copy(&inside, &other).await.unwrap_err(),
        store.rename(&inside, &other).await.unwrap_err(),
        first_error(store.delete_stream(stream::iter([Ok(inside.clone())]).boxed())).await,
    ];
    for error in errors {
        assert_eq!(
            sentinel::<ManagedStorageViolation>(&error),
            Some(ManagedStorageViolation::ReadOnly),
            "{error}"
        );
    }
    assert_eq!(metered.faults.calls(), 0);
    assert_eq!(metered.latch.any(), Some(ManagedStorageViolation::ReadOnly));
}

#[tokio::test]
async fn metered_store_requires_strong_object_identity() {
    for fault in [Fault::WeakEtag, Fault::MissingEtag] {
        let metered = plain(fault).await;
        let error = metered
            .store
            .get(&Path::from("org/workspace/t/a"))
            .await
            .unwrap_err();
        assert_eq!(
            sentinel::<ManagedStorageFault>(&error),
            Some(ManagedStorageFault::MissingObjectIdentity),
            "{fault:?}"
        );
        assert_eq!(metered.faults.payload_gets(), 0, "{fault:?}");
        assert_eq!(metered.meter.charged(), 0, "{fault:?}");
    }
}

#[tokio::test]
async fn metered_store_rejects_mismatched_responses() {
    for fault in [Fault::RangeMismatch, Fault::SizeMismatch] {
        let metered = plain(fault).await;
        let error = metered
            .store
            .get_range(&Path::from("org/workspace/t/a"), 2..6)
            .await
            .unwrap_err();
        assert_eq!(
            sentinel::<ManagedStorageFault>(&error),
            Some(ManagedStorageFault::SizeMismatch),
            "{fault:?}"
        );
    }
    let metered = plain(Fault::None).await;
    let error = metered
        .store
        .get_range(&Path::from("org/workspace/t/a"), 8..20)
        .await
        .unwrap_err();
    assert_eq!(
        sentinel::<ManagedStorageFault>(&error),
        Some(ManagedStorageFault::SizeMismatch)
    );
    assert_eq!(metered.faults.payload_gets(), 0);
    assert_eq!(
        classify_chain_code(&error),
        Some(QueryErrorCode::ObjectStoreProtocol)
    );
}

fn classify_chain_code(error: &object_store::Error) -> Option<QueryErrorCode> {
    super::guard::classify_chain(error).map(|error| error.code)
}

#[tokio::test]
async fn metered_store_records_inner_failures_but_not_missing_objects() {
    let missing = plain(Fault::None).await;
    missing
        .store
        .get(&Path::from("org/workspace/t/missing"))
        .await
        .unwrap_err();
    assert!(!missing.meter.inner_failed(), "a missing object is routine");

    let data = Path::from("org/workspace/t/c.parquet");
    let request = plain(Fault::FailParquetGet).await;
    request.store.get(&data).await.unwrap_err();
    assert!(request.meter.inner_failed());

    let body = plain(Fault::FailParquetBody).await;
    let result = body.store.get(&data).await.unwrap();
    assert!(!body.meter.inner_failed());
    result.bytes().await.unwrap_err();
    assert!(body.meter.inner_failed());
}

#[test]
fn flattened_parquet_text_is_corrupt_only_without_a_storage_failure() {
    // DataFusion's footer fetch flattens every error, storage or decoding, into this shape.
    let flattened = || {
        DataFusionError::ParquetError(Box::new(ParquetError::General(
            "Failed to fetch metadata for file org/workspace/t/c.parquet: ...".into(),
        )))
    };
    let meter = ReadBudget::default();
    assert_eq!(
        classify_datafusion(flattened(), &meter).code,
        QueryErrorCode::ObjectStoreProtocol
    );
    let not_found = object_store::Error::NotFound {
        path: "org/workspace/t/_delta_log/_last_checkpoint".into(),
        source: "missing".into(),
    };
    meter.observe(Err::<(), _>(not_found)).unwrap_err();
    assert_eq!(
        classify_datafusion(flattened(), &meter).code,
        QueryErrorCode::ObjectStoreProtocol
    );
    let transport = object_store::Error::Generic {
        store: "S3",
        source: "connection reset by peer".into(),
    };
    meter.observe(Err::<(), _>(transport)).unwrap_err();
    assert_eq!(
        classify_datafusion(flattened(), &meter).code,
        QueryErrorCode::ExecutionFailed
    );
}

#[tokio::test]
async fn metered_store_pins_payloads_to_the_measured_etag() {
    let location = Path::from("org/workspace/t/a");
    let metered = plain(Fault::None).await;
    let measured = metered.faults.head(&location).await.unwrap().e_tag;
    assert!(measured.is_some());
    metered
        .store
        .get(&location)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    metered.store.get_range(&location, 2..6).await.unwrap();
    assert_eq!(
        metered.faults.payload_if_match(),
        vec![measured.clone(), measured]
    );

    // The object changes between the measuring HEAD and the payload GET.
    let swapped = plain(Fault::SwapAfterHead).await;
    let error = swapped.store.get(&location).await.unwrap_err();
    assert!(
        matches!(error, object_store::Error::Precondition { .. }),
        "the swapped bytes were served: {error}"
    );
    assert_eq!(swapped.faults.payload_gets(), 1);
    // A concurrent rewrite is a retryable storage failure, not a corrupt or resized object.
    assert_eq!(classify_chain_code(&error), None);
    assert_eq!(
        delta_runtime_support::map_object_store_error(error, runtime_target()).code,
        QueryErrorCode::ExecutionFailed
    );
}

#[tokio::test]
async fn metered_store_bounds_streamed_bodies() {
    for (fault, expected) in [
        (Fault::LongBody, ManagedStorageFault::BodyTooLong),
        (Fault::ShortBody, ManagedStorageFault::TruncatedBody),
    ] {
        for range in [None, Some(2..6)] {
            let metered = plain(fault).await;
            let location = Path::from("org/workspace/t/a");
            let error = match range.clone() {
                None => metered.store.get(&location).await.unwrap().bytes().await,
                Some(range) => metered.store.get_range(&location, range).await,
            }
            .unwrap_err();
            assert_eq!(
                sentinel::<ManagedStorageFault>(&error),
                Some(expected),
                "{fault:?} {range:?}"
            );
            assert_eq!(
                classify_chain_code(&error),
                Some(QueryErrorCode::ObjectStoreProtocol)
            );
        }
    }
    let metered = plain(Fault::None).await;
    let bytes = metered
        .store
        .get_range(&Path::from("org/workspace/t/b"), 5..45)
        .await
        .unwrap();
    assert_eq!(bytes.len(), 40);
    assert_eq!(metered.meter.charged(), 40);
}

#[tokio::test]
async fn shared_read_budget_spans_both_snapshot_stores() {
    let deadline = Instant::now() + Duration::from_secs(20);
    let meter = Arc::new(ReadBudget::new(100));
    let first = metered(Fault::None, Arc::clone(&meter), deadline).await;
    let second = metered(Fault::None, Arc::clone(&meter), deadline).await;
    let object = Path::from("org/workspace/t/b");
    assert_eq!(
        first
            .store
            .get(&object)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .len(),
        60
    );
    let error = second.store.get(&object).await.unwrap_err();
    assert_eq!(
        sentinel::<ManagedLimit>(&error),
        Some(ManagedLimit::StorageReadBudget)
    );
    assert_eq!(
        second.faults.payload_gets(),
        0,
        "the refused read reached storage"
    );
    assert!(meter.exhausted());
    assert_eq!(
        classify_chain_code(&error),
        Some(QueryErrorCode::ResourceExhausted)
    );
    // The refusal reserved nothing, so the remaining 40 bytes are still available.
    assert_eq!(
        second.store.get_range(&object, 0..40).await.unwrap().len(),
        40
    );
    assert_eq!(meter.charged(), 100);
}

#[test]
fn shared_read_budget_rejects_a_read_before_delegation() {
    let budget = Arc::new(ReadBudget::default());
    budget.reserve(MANAGED_DELTA_MAX_READ_BYTES / 2).unwrap();
    let next_snapshot = Arc::clone(&budget);
    assert!(next_snapshot
        .reserve(MANAGED_DELTA_MAX_READ_BYTES / 2 + 1)
        .is_err());
    next_snapshot
        .reserve(MANAGED_DELTA_MAX_READ_BYTES / 2)
        .unwrap();
    assert_eq!(budget.charged(), MANAGED_DELTA_MAX_READ_BYTES);
}

/// Fails the test, instead of hanging it, when the deadline under test does not fire.
async fn within_five_seconds<T>(case: &str, operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), operation)
        .await
        .unwrap_or_else(|_| panic!("{case}: the deadline did not fire within five seconds"))
}

#[tokio::test]
async fn storage_deadline_stops_stalled_requests_and_streams() {
    let location = Path::from("org/workspace/t/a");
    let table = Path::from(TABLE_KEY);
    for case in [
        "head",
        "body",
        "list",
        "list_with_offset",
        "list_with_delimiter",
    ] {
        let fault = match case {
            "head" => Fault::StallHead,
            "body" => Fault::StallBody,
            _ => Fault::StallList,
        };
        let metered = metered(
            fault,
            Arc::new(ReadBudget::default()),
            Instant::now() + Duration::from_millis(200),
        )
        .await;
        let store = &metered.store;
        let error = within_five_seconds(case, async {
            match case {
                "head" | "body" => match store.get(&location).await {
                    Ok(result) => result.bytes().await.unwrap_err(),
                    Err(error) => error,
                },
                "list" => first_error(store.list(Some(&table))).await,
                "list_with_offset" => {
                    first_error(store.list_with_offset(Some(&table), &location)).await
                }
                "list_with_delimiter" => store.list_with_delimiter(Some(&table)).await.unwrap_err(),
                other => unreachable!("{other}"),
            }
        })
        .await;
        assert_eq!(
            sentinel::<ManagedLimit>(&error),
            Some(ManagedLimit::StorageDeadline),
            "{case}: {error}"
        );
        assert_eq!(
            classify_chain_code(&error),
            Some(QueryErrorCode::ResourceExhausted),
            "{case}"
        );
        assert!(metered.faults.calls() > 0, "{case} never reached storage");
    }
}

#[tokio::test]
async fn overall_deadline_is_typed() {
    let error = within_five_seconds(
        "pending operation",
        with_deadline_after(Duration::from_millis(400), |_| {
            std::future::pending::<Result<(), QueryError>>()
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, QueryErrorCode::ResourceExhausted);
    assert!(error.message.contains("30-second deadline"));

    // An error that arrives after the storage deadline is reported as the deadline.
    let late = within_five_seconds(
        "late error",
        with_deadline_after(Duration::from_millis(400), |storage_deadline| async move {
            tokio::time::sleep_until(storage_deadline).await;
            Err::<(), _>(QueryError::new(
                QueryErrorCode::ExecutionFailed,
                "transport error",
                runtime_target(),
            ))
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(late.code, QueryErrorCode::ResourceExhausted);
}

#[test]
fn enforce_ranks_violations_then_limits() {
    let failed = || {
        Err::<(), _>(QueryError::new(
            QueryErrorCode::ExecutionFailed,
            "Generic error",
            runtime_target(),
        ))
    };
    let exhausted = || Err::<(), _>(limit_error(ManagedLimit::ExecutionDeadline));

    let latch = ViolationLatch::default();
    let meter = ReadBudget::new(1);
    assert!(enforce(&latch, &meter, Ok(())).is_ok());
    assert_eq!(
        enforce(&latch, &meter, failed()).unwrap_err().code,
        QueryErrorCode::ExecutionFailed
    );

    assert!(meter.reserve(2).is_err());
    let budget = enforce(&latch, &meter, failed()).unwrap_err();
    assert_eq!(budget.code, QueryErrorCode::ResourceExhausted);
    assert!(budget.message.contains("storage-read budget"));
    assert!(enforce(&latch, &meter, exhausted())
        .unwrap_err()
        .message
        .contains("deadline"));

    latch.trip(ManagedStorageViolation::ReadOnly);
    assert!(enforce(&latch, &meter, Ok(())).is_ok());
    assert_eq!(
        enforce(&latch, &meter, exhausted()).unwrap_err().message,
        "managed Delta storage is read-only"
    );

    latch.trip(ManagedStorageViolation::OutOfScope);
    let swallowed = enforce(&latch, &meter, Ok(())).unwrap_err();
    assert_eq!(swallowed.code, QueryErrorCode::SecurityPolicyViolation);
    assert_eq!(swallowed.message, OUT_OF_SCOPE_TEXT);
}

// ---- DataFusion runtime ------------------------------------------------------------------

fn sealed_registry() -> Arc<ScopedObjectStoreRegistry> {
    Arc::new(ScopedObjectStoreRegistry {
        bucket: "b".into(),
        store: Arc::new(InMemory::new()),
    })
}

#[test]
fn managed_runtime_rejects_engine_reservations_above_one_gibibyte() {
    let runtime = managed_execution_runtime(sealed_registry()).unwrap();
    let reservation = MemoryConsumer::new("managed-ceiling").register(&runtime.memory_pool);
    reservation
        .try_grow(MANAGED_DELTA_MAX_MEMORY_BYTES)
        .unwrap();
    let error = classify_datafusion(reservation.try_grow(1).unwrap_err(), &ReadBudget::default());
    assert_eq!(error.code, QueryErrorCode::ResourceExhausted);
    assert_eq!(
        error.resource_details,
        Some(QueryResourceDetails {
            resource: QueryResource::OperatorMemory,
            reason: QueryResourceReason::QuotaExceeded,
        })
    );
}

#[test]
fn optimizer_guard_removes_exactly_the_statistics_rule() {
    let kept = managed_optimizer_rules().unwrap();
    assert_eq!(kept.len() + 1, PhysicalOptimizer::new().rules.len());
    assert!(kept
        .iter()
        .all(|rule| rule.name() != "aggregate_statistics"));
}

fn parquet_scan(schema: &SchemaRef) -> Arc<dyn ExecutionPlan> {
    let source = Arc::new(ParquetSource::new(Arc::clone(schema)));
    DataSourceExec::from_data_source(
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source).build(),
    )
}

#[test]
fn plan_guard_requires_a_parquet_scan() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    let placeholder =
        || Arc::new(PlaceholderRowExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>;
    ensure_parquet_scan(parquet_scan(&schema).as_ref()).unwrap();
    // A metadata answer is refused even when a real Parquet scan sits beside it.
    let mixed = UnionExec::try_new(vec![parquet_scan(&schema), placeholder()]).unwrap();
    for (name, plan) in [
        ("placeholder", placeholder()),
        ("empty", Arc::new(EmptyExec::new(Arc::clone(&schema))) as _),
        ("parquet beside placeholder", mixed),
    ] {
        let error = ensure_parquet_scan(plan.as_ref()).unwrap_err();
        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature, "{name}");
    }
}

#[test]
fn accepted_table_roots_are_readable_by_the_scoped_engine() {
    let storage = storage();
    for uri in [
        TABLE_URI,
        "s3://managed/org/workspace/t/",
        "s3://managed/org/workspace/nested/t-1_v.2",
    ] {
        let (_, root) = storage.table_location(uri).unwrap();
        let scope = ManagedScope {
            bucket: "managed".into(),
            table_root: root,
            latch: Arc::new(ViolationLatch::default()),
        };
        let commit = format!(
            "{}/_delta_log/00000000000000000000.json",
            uri.trim_end_matches('/')
        );
        assert!(scope.admits(&Url::parse(&commit).unwrap()), "{uri}");
    }
    // `Path::from` escapes these characters and `Path::from_url_path` does not, so the scoped
    // engine could never admit a key under such a root.
    for uri in [
        "s3://managed/org/workspace/orders~v2",
        "s3://managed/org/workspace/a[b]",
        "s3://managed/org/workspace/a^b",
        "s3://managed/org/workspace/a|b",
        "s3://managed/org/workspace/a*b",
        "s3://managed/org/workspace/a%20b",
    ] {
        assert_eq!(
            storage.table_location(uri).unwrap_err().code,
            QueryErrorCode::SecurityPolicyViolation,
            "{uri}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn datafusion_engine_path_fails_closed() {
    let listener = LoopbackListener::start();
    let address = listener.address();
    tokio::time::timeout(Duration::from_secs(20), async move {
        let runtime = managed_execution_runtime(sealed_registry()).unwrap();
        let state = SessionStateBuilder::new()
            .with_runtime_env(Arc::new(runtime))
            .build();
        let context = SessionContext::new_with_state(state);
        let engine = DataFusionEngine::new_from_session(&context.state());
        let presigned = delta_kernel::FileMeta {
            location: Url::parse(&format!("http://{address}/x.parquet?X-Amz-Signature=1")).unwrap(),
            size: 1,
            last_modified: 0,
        };
        let schema = Arc::new(
            delta_kernel::schema::StructType::try_new([
                delta_kernel::schema::StructField::nullable(
                    "x",
                    delta_kernel::schema::DataType::LONG,
                ),
            ])
            .unwrap(),
        );
        let outcomes = tokio::task::spawn_blocking(move || {
            let found = |error: delta_kernel::Error| {
                find_in_chain::<ManagedStorageViolation>(&error).copied()
            };
            [
                engine
                    .parquet_handler()
                    .read_parquet_footer(&presigned)
                    .err()
                    .and_then(found),
                engine
                    .storage_handler()
                    .read_files(vec![(presigned.location.clone(), None)])
                    .err()
                    .and_then(found),
                engine
                    .json_handler()
                    .read_json_files(std::slice::from_ref(&presigned), schema, None)
                    .err()
                    .and_then(found),
            ]
        })
        .await
        .unwrap();
        assert_eq!(outcomes, [Some(ManagedStorageViolation::OutOfScope); 3]);
    })
    .await
    .expect("DataFusion engine probe exceeded its watchdog");
    assert_eq!(listener.hits(), 0);
}
