use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{self, Cursor};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, Weak};

use arrow::array::Int64Array;
use arrow::datatypes::DataType;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use axon_scan_leaf::{ObjectStoreRangeReader, SystemClock, execute};
use axon_scan_task::stream::{
    BATCH, CONTENT_TYPE, FAILURE, Failure, FailureCode, Request, SCHEMA, SUCCESS, Success,
};
use axon_scan_task::{LeafPayloadV1, LeafPayloadV2, LeafResult, TaskLimitsV2};
use ballista_core::extension::SessionConfigHelperExt;
use ballista_core::serde::protobuf::{
    CreateUpdateSessionParams, ExecuteQueryParams, KeyValuePair, execute_query_params,
};
use ballista_core::version::insert_version_header;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use datafusion::execution::FunctionRegistry;
use delta_kernel::Snapshot;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::local::LocalFileSystem;
use serde::Serialize;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tonic::Code;
use url::Url;

use super::*;

const SECRET: &str = "axon-worker-credential-canary";
const ZERO: &str = "_delta_log/00000000000000000000.json";

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/scan-coordinator/tests/data/multi-rg-dv")
        .canonicalize()
        .unwrap()
}

fn spec(name: &str, root: &Path, snapshot: u64) -> TableSpec {
    TableSpec {
        name: name.into(),
        root: Url::from_directory_path(root).unwrap().to_string(),
        snapshot_version: snapshot,
        columns: vec!["id".into(), "value".into()],
        limits: TaskLimitsV2 {
            max_buffered_bytes: 16 << 20,
            max_output_bytes: 4 << 20,
            max_groups: 1024,
            max_distinct_values: 1024,
            deadline_ms: 10_000,
        },
        target_task_bytes: 1,
    }
}

fn options(sql: &str, worker: &Worker) -> HostQuery {
    HostQuery {
        sql: sql.into(),
        tables: vec![spec("fact", &fixture(), 1)],
        worker: worker.address,
        leaf_secret: SECRET.into(),
        deadline: Instant::now() + Duration::from_secs(25),
        max_concurrent_scans: NonZeroUsize::MIN,
        adaptive: false,
        one_slice_per_task: false,
    }
}

#[tokio::test]
async fn start_refuses_before_process_checks() {
    let worker = Worker::start(Mode::Normal).await;
    let outcome = TrustedQuery::start(options("SELECT id FROM fact", &worker), |_, _| {});
    assert!(
        matches!(outcome, Err(DataFusionError::Execution(ref reason)) if reason == "guest_not_prepared")
    );
    assert!(worker.calls.lock().unwrap().ids.is_empty());
}

#[tokio::test]
async fn guest_view_expansion_skips_a_bare_union() {
    use arrow::array::{ArrayRef, StringViewArray};

    let ctx = SessionContext::new_with_config(host_config(false, false, true));
    let values = Arc::new(StringViewArray::from(vec!["view"])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("v", values)]).unwrap();
    ctx.register_batch("view_data", batch).unwrap();
    let plan = ctx
        .sql("SELECT v FROM view_data UNION ALL SELECT v FROM view_data")
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    assert_eq!(
        plan.schema().as_arrow().field(0).data_type(),
        &DataType::Utf8View
    );
}

#[tokio::test]
async fn guest_result_plan_is_stable_and_matches_physical_types() {
    use arrow::array::{ArrayRef, StringArray};

    let ctx = SessionContext::new_with_config(host_config(false, false, true));
    let strings = Arc::new(StringArray::from(vec!["alpha", "beta", "alpha"])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("raw", strings)]).unwrap();
    ctx.register_batch("input", batch).unwrap();
    let state = ctx.state();
    for (sql, expected) in [
        (
            "SELECT DISTINCT md5(raw) AS v FROM input",
            DataType::LargeUtf8,
        ),
        (
            "SELECT md5(raw) AS v FROM input UNION SELECT md5(concat(raw, '!')) AS v FROM input",
            DataType::LargeUtf8,
        ),
        (
            "SELECT md5(raw) AS v FROM input UNION ALL SELECT md5(raw) AS v FROM input",
            DataType::Utf8View,
        ),
        (
            "SELECT md5(raw) AS v FROM input UNION ALL SELECT md5(raw) AS v FROM input WHERE false",
            DataType::LargeUtf8,
        ),
        (
            "SELECT md5(raw) AS v FROM input ORDER BY v",
            DataType::LargeUtf8,
        ),
        ("SELECT md5(raw) AS v FROM input", DataType::LargeUtf8),
        (
            "SELECT arrow_cast(raw, 'BinaryView') AS v FROM input UNION ALL SELECT arrow_cast(raw, 'BinaryView') AS v FROM input",
            DataType::BinaryView,
        ),
    ] {
        let initial = ctx.sql(sql).await.unwrap().into_optimized_plan().unwrap();
        let plan = finalize_guest_plan(&state, initial).unwrap();
        let next = state.optimize(&plan).unwrap();
        assert_eq!(plan, next, "another optimization changed {sql}");
        assert_eq!(
            plan.schema().as_arrow().field(0).data_type(),
            &expected,
            "{sql}"
        );
        let physical = state.create_physical_plan(&plan).await.unwrap();
        validate_guest_result_types(&plan, &physical.schema())
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[tokio::test]
async fn guest_declared_view_rejects_large_utf8_physical_type() {
    use arrow::datatypes::Field;

    let ctx = SessionContext::new_with_config(host_config(false, false, true));
    let plan = ctx
        .sql("SELECT arrow_cast('value', 'Utf8View') AS v")
        .await
        .unwrap()
        .into_unoptimized_plan();
    assert_eq!(
        plan.schema().as_arrow().field(0).data_type(),
        &DataType::Utf8View
    );
    let physical = Schema::new(vec![Field::new("v", DataType::LargeUtf8, false)]);
    assert!(matches!(
        validate_guest_result_types(&plan, &physical),
        Err(DataFusionError::Execution(code)) if code == "guest_result_schema_mismatch"
    ));
}

#[test]
fn guest_scheduler_and_executor_use_small_batches_and_writer_queue() {
    let scratch = tempdir().unwrap();
    let scratch = scratch.path().to_str().unwrap();
    let config = host_config(false, false, true);
    let runtime = query_runtime(scratch).unwrap();
    let scheduler = scheduler_session(config, runtime.clone()).unwrap();
    assert_eq!(scheduler.config().batch_size(), 1024);
    assert!(
        !scheduler
            .config()
            .ballista_config()
            .semi_join_reduction_enabled()
    );
    assert_eq!(
        scheduler
            .config()
            .ballista_config()
            .shuffle_writer_channel_capacity(),
        1
    );

    // Recreate the executor's task config from the scheduler's task properties.
    let config = host_config(false, false, false);
    let planner = planner_context(config.clone(), runtime.clone()).state();
    let executor = query_executor(
        ExecutorRegistration::default(),
        scratch,
        runtime,
        config,
        &planner,
    );
    let executor_config = executor.produce_config();
    assert_eq!(
        executor_config
            .ballista_config()
            .shuffle_writer_channel_capacity(),
        8
    );
    let task_config =
        executor_config.update_from_key_value_pair(&scheduler.config().to_key_value_pairs());
    assert_eq!(
        task_config
            .ballista_config()
            .shuffle_writer_channel_capacity(),
        1
    );
}

#[test]
fn executor_function_sets_match_planners() {
    let scratch = tempdir().unwrap();
    let scratch = scratch.path().to_str().unwrap();
    let config = host_config(false, false, true);
    let runtime = query_runtime(scratch).unwrap();
    let planner = planner_context(config.clone(), runtime.clone()).state();
    let scheduler = scheduler_session(config.clone(), runtime.clone()).unwrap();
    let executor = query_executor(
        ExecutorRegistration::default(),
        scratch,
        runtime,
        config,
        &planner,
    );
    let registry = &executor.function_registry;
    fn compare<T: Eq>(
        planner: &str,
        kind: &str,
        planned: &HashMap<String, Arc<T>>,
        executable: &HashMap<String, Arc<T>>,
    ) -> Option<String> {
        let missing = planned
            .keys()
            .filter(|name| !executable.contains_key(*name))
            .collect::<BTreeSet<_>>();
        let extra = executable
            .keys()
            .filter(|name| !planned.contains_key(*name))
            .collect::<BTreeSet<_>>();
        let mismatched = planned
            .iter()
            .filter_map(|(name, expected)| {
                let actual = executable.get(name)?;
                let equal = expected.as_ref() == actual.as_ref();
                (!equal).then_some(name)
            })
            .collect::<BTreeSet<_>>();
        let comparison = format!(
            "{planner} {kind}: planner={}, executor={}, missing={missing:?}, extra={extra:?}, mismatched={mismatched:?}",
            planned.len(),
            executable.len(),
        );
        println!("{comparison}");
        (!missing.is_empty() || !extra.is_empty() || !mismatched.is_empty()).then_some(comparison)
    }

    let differences = [("client", &planner), ("scheduler", &scheduler)]
        .into_iter()
        .flat_map(|(name, state)| {
            [
                compare(
                    name,
                    "scalar",
                    state.scalar_functions(),
                    &registry.scalar_functions,
                ),
                compare(
                    name,
                    "aggregate",
                    state.aggregate_functions(),
                    &registry.aggregate_functions,
                ),
                compare(
                    name,
                    "window",
                    state.window_functions(),
                    &registry.window_functions,
                ),
                compare(
                    name,
                    "higher-order",
                    state.higher_order_functions(),
                    &registry.higher_order_functions,
                ),
            ]
        })
        .flatten()
        .collect::<Vec<_>>();
    assert!(
        differences.is_empty(),
        "executor function sets differ: {differences:?}"
    );
}

#[tokio::test]
async fn planner_refuses_sql_function_registration() {
    let scratch = tempdir().unwrap();
    let runtime = query_runtime(scratch.path().to_str().unwrap()).unwrap();
    let planner = planner_context(host_config(false, false, true), runtime);
    let error = planner
        .sql_with_options(
            "CREATE FUNCTION guest_test (DOUBLE) RETURNS DOUBLE RETURN $1 + 1.0",
            read_only_sql_options(),
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("DDL not supported: CreateFunction"),
        "{error}"
    );
    assert!(!planner.state().udfs().contains("guest_test"));
}

#[test]
fn query_sessions_compete_for_one_memory_pool() {
    use datafusion::execution::memory_pool::MemoryConsumer;

    let scratch = tempfile::tempdir().unwrap();
    let runtime = query_runtime(scratch.path().to_str().unwrap()).unwrap();
    let scheduler = scheduler_session(host_config(false, false, false), runtime.clone()).unwrap();
    let executor = MemoryConsumer::new("executor").register(&runtime.memory_pool);
    let planner = MemoryConsumer::new("planner").register(&scheduler.runtime_env().memory_pool);
    executor.try_grow(QUERY_BYTES - 1).unwrap();
    planner.try_grow(1).unwrap();
    assert!(planner.try_grow(1).is_err());
    executor.free();
    planner.try_grow(1).unwrap();
}

static GUEST_POOLS: Mutex<Option<[Option<usize>; 3]>> = Mutex::new(None);

pub(super) fn observe_pool(index: usize, runtime: &RuntimeEnv) {
    if let Some(pools) = GUEST_POOLS.lock().unwrap().as_mut() {
        let pool = Arc::as_ptr(&runtime.memory_pool) as *const () as usize;
        assert_eq!(*pools[index].get_or_insert(pool), pool);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn protected_guest_query_in_child_process() {
    for scenario in [
        "success",
        "limit",
        "allocator_wrong",
        "allocator_missing",
        "logging",
        "tmpfs",
        "non_empty",
    ] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "host::tests::protected_guest_child",
                "--ignored",
                "--nocapture",
            ])
            .env("AXON_GUEST_TEST", scenario)
            .env("MALLOC_ARENA_MAX", "2");
        match scenario {
            "allocator_wrong" => {
                child.env("MALLOC_ARENA_MAX", "1");
            }
            "allocator_missing" => {
                child.env_remove("MALLOC_ARENA_MAX");
            }
            _ => {}
        }
        let outcome = child.output().unwrap();
        assert!(
            outcome.status.success(),
            "{scenario}: {} {}",
            String::from_utf8_lossy(&outcome.stdout),
            String::from_utf8_lossy(&outcome.stderr)
        );
        assert!(String::from_utf8_lossy(&outcome.stdout).contains("protected_guest_ok"));
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "run only in an isolated process"]
async fn protected_guest_child() {
    use crate::{arm_guest_exit, prepare_guest_process};
    use tracing_subscriber::util::SubscriberInitExt;

    let scenario = std::env::var("AXON_GUEST_TEST").unwrap();
    let root = tempdir().unwrap();
    let scratch = root.path();
    let refusal = match scenario.as_str() {
        "allocator_wrong" | "allocator_missing" => Some("guest_allocator_invalid"),
        "logging" => {
            tracing_subscriber::registry().try_init().unwrap();
            Some("guest_logging_unavailable")
        }
        "tmpfs" => Some("guest_scratch_memory_backed"),
        "non_empty" => {
            fs::write(scratch.join("existing"), b"existing").unwrap();
            Some("guest_scratch_not_empty")
        }
        _ => None,
    };
    let prepared = prepare_guest_process(if scenario == "tmpfs" {
        Path::new("/dev/shm")
    } else {
        scratch
    });
    if let Some(code) = refusal {
        assert!(matches!(prepared, Err(DataFusionError::Execution(ref actual)) if actual == code));
    } else {
        prepared.unwrap();
        let limit = scenario == "limit";
        let worker = Worker::start(if limit { Mode::Stall } else { Mode::Normal }).await;
        let sql = "SELECT id FROM fact ORDER BY id";
        assert!(matches!(
            TrustedQuery::start(options(sql, &worker), |_, _| {}),
            Err(DataFusionError::Execution(ref code)) if code == "guest_timer_not_armed"
        ));
        let query = options(sql, &worker);
        let deadline = query.deadline;
        arm_guest_exit(deadline.into_std()).unwrap();
        let mut too_late = options(sql, &worker);
        too_late.deadline = deadline + Duration::from_secs(1);
        assert!(matches!(
            TrustedQuery::start(too_late, |_, _| {}),
            Err(DataFusionError::Execution(ref code)) if code == "guest_timer_deadline_mismatch"
        ));
        *GUEST_POOLS.lock().unwrap() = Some([None; 3]);
        let query = TrustedQuery::start(query, |_, _| {}).unwrap();
        if limit {
            timeout(Duration::from_secs(10), worker.accepted.notified())
                .await
                .unwrap();
            let active = scratch.read_dir().unwrap().next().unwrap().unwrap().path();
            crate::process::TEST_SCRATCH_CAP.store(4096, std::sync::atomic::Ordering::Relaxed);
            fs::File::create(active.join("test-shuffle"))
                .unwrap()
                .set_len(4097)
                .unwrap();
            let outcome = timeout(Duration::from_secs(8), query.finish())
                .await
                .unwrap();
            assert!(
                matches!(outcome, Err(DataFusionError::Execution(ref code)) if code == "guest_scratch_limit")
            );
        } else {
            let (_, rows) = collect(query).await.unwrap();
            assert_eq!(int_rows(&rows), expected_ids());
            let pools = GUEST_POOLS.lock().unwrap().unwrap();
            assert!(pools[0].is_some() && pools[0] == pools[1] && pools[1] == pools[2]);
        }
        assert!(scratch.read_dir().unwrap().next().is_none());
    }
    println!("protected_guest_ok");
}

fn fixture_copy(prefix: &str, adds: bool) -> TempDir {
    let target = tempfile::Builder::new().prefix(prefix).tempdir().unwrap();
    fs::create_dir(target.path().join("_delta_log")).unwrap();
    let source = fixture();
    let log = fs::read_to_string(source.join(ZERO)).unwrap();
    let entries = log
        .lines()
        .filter(|line| adds || !line.starts_with("{\"add\""))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(target.path().join(ZERO), entries + "\n").unwrap();
    if adds {
        for item in fs::read_dir(source)
            .unwrap()
            .map(std::result::Result::unwrap)
        {
            if item.path().is_file() {
                fs::copy(item.path(), target.path().join(item.file_name())).unwrap();
            }
        }
    }
    target
}

#[derive(Clone, Copy)]
enum Mode {
    Normal,
    Transient,
    BusyFive,
    PartialBundle,
    Stall,
}

#[derive(Default)]
struct Calls {
    ids: Vec<Identity>,
    row_groups: Vec<usize>,
    partial: usize,
}

struct Worker {
    address: SocketAddr,
    calls: Arc<Mutex<Calls>>,
    accepted: Arc<Notify>,
    disconnected: Arc<Notify>,
    serve: JoinHandle<()>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.serve.abort();
    }
}

impl Worker {
    async fn start(mode: Mode) -> Self {
        let (listener, address) = bind_loopback().await.unwrap();
        let calls = Arc::new(Mutex::new(Calls::default()));
        let accepted = Arc::new(Notify::new());
        let disconnected = Arc::new(Notify::new());
        let serve = tokio::spawn(serve(
            listener,
            mode,
            calls.clone(),
            accepted.clone(),
            disconnected.clone(),
        ));
        Self {
            address,
            calls,
            accepted,
            disconnected,
            serve,
        }
    }
}

fn bundle(a: &Identity, b: &Identity) -> bool {
    a.job == b.job
        && a.stage == b.stage
        && a.stage_attempt == b.stage_attempt
        && a.task == b.task
        && a.task_attempt == b.task_attempt
        && a.scan == b.scan
        && a.slice != b.slice
}

async fn serve(
    listener: TcpListener,
    mode: Mode,
    calls: Arc<Mutex<Calls>>,
    accepted: Arc<Notify>,
    disconnected: Arc<Notify>,
) {
    while let Ok((mut socket, _)) = listener.accept().await {
        let request = match read_request(&mut socket).await {
            Ok(request) => request,
            Err(error) if disconnected_early(&error) => continue,
            Err(error) => panic!("fake Worker request read failed: {error}"),
        };
        let (busy, fail) = {
            let mut calls = calls.lock().unwrap();
            let busy = matches!(mode, Mode::BusyFive) && calls.ids.len() < 5;
            let partial = matches!(mode, Mode::PartialBundle)
                && request.identity.task_attempt == 0
                && calls.partial == 0
                && calls.ids.iter().any(|id| bundle(id, &request.identity));
            calls.partial += usize::from(partial);
            calls.ids.push(request.identity.clone());
            calls.row_groups.push(
                request
                    .task
                    .files()
                    .iter()
                    .map(|f| f.row_groups.len())
                    .sum(),
            );
            (busy, partial || matches!(mode, Mode::Transient))
        };
        accepted.notify_one();
        if matches!(mode, Mode::Stall) {
            assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
            disconnected.notify_one();
        } else if let Err(error) = write_reply(&mut socket, request, busy, fail).await {
            assert!(
                disconnected_early(&error),
                "fake Worker reply failed: {error}"
            );
        }
    }
}

fn disconnected_early(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
    )
}

async fn write_reply(
    socket: &mut TcpStream,
    request: Request,
    busy: bool,
    fail: bool,
) -> io::Result<()> {
    if busy {
        return socket.write_all(b"HTTP/1.1 503 Busy\r\nContent-Length: 16\r\nConnection: close\r\n\r\n{\"error\":\"busy\"}").await;
    }
    let body = frames(request, fail).await;
    socket.write_all(format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {CONTENT_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ).as_bytes()).await?;
    socket.write_all(&body).await
}

async fn read_request(socket: &mut TcpStream) -> io::Result<Request> {
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        headers.push(socket.read_u8().await?);
        assert!(headers.len() < 16 << 10);
    }
    let headers = String::from_utf8(headers).unwrap();
    assert!(headers.starts_with("POST /v1/scan-stream HTTP/1.1\r\n"));
    assert!(
        headers
            .lines()
            .any(|line| line == format!("x-leaf-shared-secret: {SECRET}"))
    );
    let length: usize = headers
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await?;
    assert!(!String::from_utf8_lossy(&body).contains(SECRET));
    Ok(serde_json::from_slice(&body).unwrap())
}

fn append_frame(bytes: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    bytes.push(tag);
    bytes.extend((payload.len() as u32).to_le_bytes());
    bytes.extend(payload);
}

fn append_control(bytes: &mut Vec<u8>, tag: u8, payload: impl Serialize) {
    append_frame(bytes, tag, &serde_json::to_vec(&payload).unwrap());
}

async fn frames(request: Request, fail: bool) -> Vec<u8> {
    let native = execute(
        &request.task,
        &ObjectStoreRangeReader::local(),
        &SystemClock::default(),
    )
    .await
    .unwrap();
    let payload = match native {
        LeafResult::V1(result) => match result.outcome.unwrap() {
            LeafPayloadV1::ArrowIpc { base64 } => base64,
            _ => panic!("row task produced no Arrow IPC"),
        },
        LeafResult::V2(result) => match result.outcome.unwrap() {
            LeafPayloadV2::ArrowIpc { base64 } => base64,
            _ => panic!("row task produced no Arrow IPC"),
        },
    };
    let reader =
        StreamReader::try_new(Cursor::new(STANDARD.decode(payload).unwrap()), None).unwrap();
    let schema = reader.schema();
    let mut bytes = Vec::new();
    append_frame(
        &mut bytes,
        SCHEMA,
        &StreamWriter::try_new(Vec::new(), &schema)
            .unwrap()
            .into_inner()
            .unwrap(),
    );
    let mut rows = 0;
    let mut batches = 0;
    for batch in reader {
        let batch = batch.unwrap();
        if batch.num_rows() == 0 {
            continue;
        }
        let mut writer = StreamWriter::try_new(Vec::new(), &schema).unwrap();
        writer.write(&batch).unwrap();
        append_frame(&mut bytes, BATCH, &writer.into_inner().unwrap());
        rows += batch.num_rows() as u64;
        batches += 1;
        if fail {
            break;
        }
    }
    let metrics = Metrics {
        table_gets: 0,
        bytes_fetched: 0,
        scan_ms: 0,
    };
    if fail {
        append_control(
            &mut bytes,
            FAILURE,
            Failure {
                identity: request.identity,
                code: FailureCode::StorageUnavailable,
                metrics,
            },
        );
    } else {
        append_control(
            &mut bytes,
            SUCCESS,
            Success {
                identity: request.identity,
                rows,
                batches,
                metrics,
            },
        );
    }
    bytes
}

async fn collect(mut query: TrustedQuery) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let mut schema = None;
    let mut batches = Vec::new();
    while let Some(event) = query.next_event().await {
        match event {
            QueryEvent::Schema(value) => assert!(schema.replace(value).is_none()),
            QueryEvent::Batch(batch) => batches.push(batch),
        }
    }
    query.finish().await?;
    Ok((schema.unwrap(), batches))
}

fn int_rows(batches: &[RecordBatch]) -> Vec<i64> {
    let mut rows = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(Option::unwrap)
        })
        .collect::<Vec<_>>();
    rows.sort_unstable();
    rows
}

fn expected_ids() -> Vec<i64> {
    let engine = Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    let root = Url::from_directory_path(fixture()).unwrap();
    let snapshot = Snapshot::builder_for(root.as_str())
        .at_version(1)
        .build(engine.as_ref())
        .unwrap();
    let rows: Vec<_> = snapshot
        .scan_builder()
        .build()
        .unwrap()
        .execute(engine)
        .unwrap()
        .map(|batch| {
            RecordBatch::from(*ArrowEngineData::try_from_engine_data(batch.unwrap()).unwrap())
        })
        .collect();
    int_rows(&rows)
}

#[tokio::test]
async fn identical_sql_jobs_send_different_identities() {
    let worker = Worker::start(Mode::Normal).await;
    let expected = expected_ids();
    for _ in 0..2 {
        let (_, rows) = collect(
            TrustedQuery::start_loopback_test(options("SELECT id FROM fact", &worker), |_, _| {})
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(int_rows(&rows), expected);
    }
    let calls = worker.calls.lock().unwrap();
    let jobs = calls.ids.iter().map(|id| &id.job).collect::<HashSet<_>>();
    assert_eq!(jobs.len(), 2);
    for job in jobs {
        let ids: Vec<_> = calls.ids.iter().filter(|id| &id.job == job).collect();
        assert!(ids.iter().all(|id| id.valid() && id.task_attempt == 0));
        assert_eq!(
            ids.iter().map(|id| id.slice).collect::<HashSet<_>>(),
            (0..5).collect()
        );
    }
}

#[tokio::test]
async fn transient_http_failure_has_four_ballista_attempts() {
    let worker = Worker::start(Mode::Transient).await;
    let failure = collect(
        TrustedQuery::start_loopback_test(options("SELECT COUNT(*) FROM fact", &worker), |_, _| {})
            .unwrap(),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(failure.contains("failed 4 times"), "{failure}");
    let calls = worker.calls.lock().unwrap();
    assert_eq!(
        calls
            .ids
            .iter()
            .map(|id| id.task_attempt)
            .collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
}

#[tokio::test]
async fn busy_http_admission_keeps_the_ballista_attempt() {
    let worker = Worker::start(Mode::BusyFive).await;
    let (_, rows) = collect(
        TrustedQuery::start_loopback_test(options("SELECT COUNT(*) FROM fact", &worker), |_, _| {})
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(int_rows(&rows), [105]);
    let calls = worker.calls.lock().unwrap();
    assert_eq!(calls.ids.len(), 6);
    assert_eq!(calls.ids[0].task_attempt, 0);
    assert!(calls.ids.iter().all(|id| id == &calls.ids[0]));
}

#[tokio::test]
async fn retry_after_partial_http_output_preserves_bundled_rows() {
    let worker = Worker::start(Mode::PartialBundle).await;
    let (_, rows) = collect(
        TrustedQuery::start_loopback_test(options("SELECT id FROM fact", &worker), |_, _| {})
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(int_rows(&rows), expected_ids());
    let calls = worker.calls.lock().unwrap();
    assert_eq!(calls.partial, 1);
    assert!(calls.ids.iter().any(|id| id.task_attempt == 1
        && calls.ids.iter().any(|first| {
            first.task_attempt == 0
                && first.scan == id.scan
                && first.slice == id.slice
                && calls.ids.iter().any(|other| bundle(first, other))
        })));
}

fn many_files() -> TempDir {
    let fixture = fixture();
    let target = fixture_copy("axon-many-files-", false);
    let mut log = fs::read_to_string(target.path().join(ZERO)).unwrap();
    let part = "part-00001-single-rg.snappy.parquet";
    let source = fixture.join(part);
    for i in 0..130 {
        let file = format!("part-{i:03}.parquet");
        let size = fs::copy(&source, target.path().join(&file)).unwrap();
        log.push_str(
            &json!({"add": {
                "path": file, "size": size, "partitionValues": {}, "dataChange": true,
                "modificationTime": 1, "stats": "{\"numRecords\":10}",
            }})
            .to_string(),
        );
        log.push('\n');
    }
    fs::write(target.path().join(ZERO), log).unwrap();
    target
}

#[tokio::test]
async fn count_over_130_files_uses_bounded_slices() {
    let worker = Worker::start(Mode::Normal).await;
    let fixture = many_files();
    let mut query = options("SELECT COUNT(*) FROM fact", &worker);
    query.tables = vec![spec("fact", fixture.path(), 0)];
    let (_, rows) = collect(TrustedQuery::start_loopback_test(query, |_, _| {}).unwrap())
        .await
        .unwrap();
    assert_eq!(int_rows(&rows), [1300]);
    let calls = worker.calls.lock().unwrap();
    assert_eq!(
        calls.ids.iter().map(|id| id.slice).collect::<HashSet<_>>(),
        [0, 1].into()
    );
    assert_eq!(calls.row_groups.iter().sum::<usize>(), 130);
    assert_eq!(calls.row_groups.iter().copied().max(), Some(128));
}

#[tokio::test]
async fn empty_snapshot_keeps_its_schema_without_contacting_worker() {
    let worker = Worker::start(Mode::Normal).await;
    let root = fixture_copy("axon-empty-delta-", false);
    let mut query = options("SELECT id FROM fact", &worker);
    query.tables = vec![spec("fact", root.path(), 0)];
    let (schema, rows) = collect(TrustedQuery::start_loopback_test(query, |_, _| {}).unwrap())
        .await
        .unwrap();
    assert_eq!(schema.field(0).name(), "id");
    assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    assert!(schema.field(0).is_nullable());
    assert!(rows.iter().all(|batch| batch.num_rows() == 0));
    assert!(worker.calls.lock().unwrap().ids.is_empty());
}

fn oversized_table() -> TempDir {
    let source = fixture().with_file_name("basic_partitioned");
    let target = tempdir().unwrap();
    fs::create_dir(target.path().join("_delta_log")).unwrap();
    let contents = fs::read_to_string(source.join(ZERO)).unwrap();
    let mut lines = contents.lines();
    let protocol = lines.next().unwrap();
    let metadata = lines.next().unwrap();
    let mut add: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    let relative = add["add"]["path"].as_str().unwrap();
    let copying_to = target.path().join(relative);
    fs::create_dir_all(copying_to.parent().unwrap()).unwrap();
    fs::copy(source.join(relative), copying_to).unwrap();
    add["add"]["partitionValues"]["letter"] = json!("w".repeat(1 << 20));
    fs::write(
        target.path().join(ZERO),
        format!("{protocol}\n{metadata}\n{add}\n"),
    )
    .unwrap();
    target
}

#[tokio::test]
async fn a_late_native_or_oversize_scan_prevents_all_worker_calls() {
    use datafusion::catalog::TableProvider;

    let worker = Worker::start(Mode::Normal).await;
    let root = oversized_table();
    for (mut blocked, expected) in [
        (spec("blocked", &fixture(), 1), "Worker placement limit"),
        (spec("blocked", root.path(), 0), "HTTP request limit"),
    ] {
        if expected == "Worker placement limit" {
            blocked.limits.max_buffered_bytes = 1;
        } else {
            blocked.columns = vec!["number".into(), "letter".into()];
        }
        let column = blocked.columns[0].clone();
        // Assert the specific underlying refusal, then try the query
        // with an otherwise valid first scan against the actual host.
        let registry = Arc::new(AdmissionRegistry::for_http());
        let target = TableSpec {
            name: blocked.name.clone(),
            root: blocked.root.clone(),
            snapshot_version: blocked.snapshot_version,
            columns: blocked.columns.clone(),
            limits: blocked.limits.clone(),
            target_task_bytes: blocked.target_task_bytes,
        };
        let table: Arc<dyn TableProvider> = registry.admit(target).await.unwrap();
        let state = SessionContext::new().state();
        assert!(
            table
                .scan(&state, Some(&[0]), &[], None)
                .await
                .unwrap_err()
                .to_string()
                .contains(expected)
        );

        let mut query = options(
            &format!("SELECT id FROM fact UNION ALL SELECT {column} FROM blocked"),
            &worker,
        );
        query.tables.push(blocked);
        let failure = collect(TrustedQuery::start_loopback_test(query, |_, _| {}).unwrap())
            .await
            .unwrap_err();
        assert!(
            failure
                .to_string()
                .contains("cannot use the admitted Worker slices")
        );
        assert!(worker.calls.lock().unwrap().ids.is_empty());
    }
}

#[tokio::test]
async fn changed_task_root_is_refused_before_http() {
    let worker = Worker::start(Mode::Normal).await;
    let query = TrustedQuery::launch(
        options("SELECT id FROM fact", &worker),
        |_, _| {},
        |_, registry, _, _| registry.change_planned_root("file:///wrong-axon-admission/"),
    )
    .unwrap();
    let message = collect(query).await.unwrap_err().to_string();
    assert!(
        message.contains("Delta task changed the admitted root or snapshot"),
        "{message}"
    );
    assert!(worker.calls.lock().unwrap().ids.is_empty());
}

type Ready = ([SocketAddr; 3], Weak<AdmissionRegistry>, String, String);

fn observe(query: HostQuery) -> (TrustedQuery, oneshot::Receiver<Ready>) {
    let (ready, receive) = oneshot::channel();
    let query = TrustedQuery::launch(
        query,
        |_, _| {},
        move |ports, registry, session, credential| {
            ready
                .send((
                    ports,
                    Arc::downgrade(registry),
                    session.to_owned(),
                    credential.to_owned(),
                ))
                .unwrap();
        },
    )
    .unwrap();
    (query, receive)
}

async fn wait_for_host(
    query: TrustedQuery,
    ready: oneshot::Receiver<Ready>,
) -> (TrustedQuery, Ready) {
    match ready.await {
        Ok(ready) => (query, ready),
        Err(_) => panic!(
            "host exited before its RPCs were ready: {:?}",
            query.finish().await
        ),
    }
}

#[tokio::test]
async fn raw_grpc_refuses_settings_before_create_update_and_both_query_rpcs() {
    let worker = Worker::start(Mode::Stall).await;
    let (running, ready) = observe(options("SELECT id FROM fact", &worker));
    let (mut running, ([scheduler, _, _], _, session, credential)) =
        wait_for_host(running, ready).await;
    let mut client = SchedulerGrpcClient::connect(format!("http://{scheduler}"))
        .await
        .unwrap();
    let authorize = |metadata: &mut tonic::metadata::MetadataMap| {
        metadata.insert(SUBMITTER_HEADER, credential.parse().unwrap());
        insert_version_header(metadata);
    };
    let bad_setting = KeyValuePair {
        key: "datafusion.execution.target_partitions".into(),
        value: Some("99".into()),
    };
    let settings_error = |status: tonic::Status| {
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(status.message(), "host session setting is not allowed");
    };

    let mut create = tonic::Request::new(CreateUpdateSessionParams {
        session_id: "uncreated-session".into(),
        settings: vec![bad_setting.clone()],
    });
    authorize(create.metadata_mut());
    settings_error(client.create_update_session(create).await.unwrap_err());
    let mut update = tonic::Request::new(CreateUpdateSessionParams {
        session_id: session.clone(),
        settings: vec![bad_setting.clone()],
    });
    authorize(update.metadata_mut());
    settings_error(client.create_update_session(update).await.unwrap_err());

    let make_query = |settings| {
        let mut query = tonic::Request::new(ExecuteQueryParams {
            session_id: session.clone(),
            settings,
            operation_id: "raw".into(),
            query: Some(execute_query_params::Query::PhysicalPlan(vec![])),
        });
        authorize(query.metadata_mut());
        query
    };
    settings_error(
        client
            .execute_query_push(make_query(vec![bad_setting.clone()]))
            .await
            .unwrap_err(),
    );
    settings_error(
        client
            .execute_query(make_query(vec![bad_setting]))
            .await
            .unwrap_err(),
    );
    let refusal = client
        .create_update_session(CreateUpdateSessionParams {
            session_id: session.clone(),
            settings: vec![],
        })
        .await
        .unwrap_err();
    assert_eq!(refusal.code(), Code::PermissionDenied);

    timeout(Duration::from_secs(10), worker.accepted.notified())
        .await
        .unwrap();
    let duplicate = client
        .execute_query_push(make_query(Vec::new()))
        .await
        .unwrap_err();
    assert_eq!(duplicate.code(), Code::FailedPrecondition);
    assert_eq!(duplicate.message(), "host accepts one query");
    drop(client);
    running.cancel();
    let outcome = running.finish().await.unwrap_err();
    assert!(outcome.to_string().contains("query cancelled"), "{outcome}");
}

fn assert_listeners(ports: [SocketAddr; 3]) {
    assert!(ports.iter().all(SocketAddr::is_ipv4));
    assert!(ports.iter().all(|addr| addr.ip().is_loopback()));
    assert_eq!(ports.into_iter().collect::<HashSet<_>>().len(), 3);
    #[cfg(target_os = "linux")]
    {
        let tcp = fs::read_to_string("/proc/self/net/tcp").unwrap();
        let tcp6 = fs::read_to_string("/proc/self/net/tcp6").unwrap();
        for port in ports {
            let port = format!(":{:04X}", port.port());
            let actual = tcp
                .lines()
                .chain(tcp6.lines())
                .filter_map(|line| {
                    let fields: Vec<_> = line.split_ascii_whitespace().collect();
                    (fields.len() > 3 && fields[3] == "0A" && fields[1].ends_with(&port))
                        .then(|| fields[1])
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, [format!("0100007F{port}")]);
        }
    }
}

#[tokio::test]
async fn success_failure_and_cancellation_release_listeners_registry_and_http() {
    for mode in [Mode::Normal, Mode::Transient, Mode::Stall] {
        let worker = Worker::start(mode).await;
        let (query, ready) = observe(options("SELECT COUNT(*) FROM fact", &worker));
        let (mut query, (ports, registry, _, _)) = wait_for_host(query, ready).await;
        assert_listeners(ports);
        for address in ports {
            assert!(TcpStream::connect(address).await.is_ok());
        }
        if matches!(mode, Mode::Stall) {
            timeout(Duration::from_secs(10), worker.accepted.notified())
                .await
                .unwrap();
            query.cancel();
        }
        let result = query.finish().await;
        assert_eq!(result.is_ok(), matches!(mode, Mode::Normal), "{result:?}");
        if matches!(mode, Mode::Transient) {
            assert!(
                result
                    .as_ref()
                    .unwrap_err()
                    .to_string()
                    .contains("failed 4 times")
            );
        }
        if matches!(mode, Mode::Stall) {
            assert!(
                result
                    .as_ref()
                    .unwrap_err()
                    .to_string()
                    .contains("query cancelled")
            );
            timeout(Duration::from_secs(2), worker.disconnected.notified())
                .await
                .unwrap();
        }
        assert!(
            registry.upgrade().is_none(),
            "query-scoped registry survived shutdown"
        );
        for address in ports {
            assert!(TcpStream::connect(address).await.is_err());
        }
    }
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn info_logs_and_plans_redact_roots_and_credential_even_on_failed_planning() {
    let worker = Worker::start(Mode::Normal).await;
    let logs = Logs::default();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .try_init()
        .unwrap();
    let canary = "private-axon-delta-path-canary";
    let root = fixture_copy(canary, true);
    let mut explain = options("EXPLAIN SELECT id FROM fact", &worker);
    explain.tables = vec![spec("fact", root.path(), 0)];
    let delta_root = explain.tables[0].root.clone();
    let (_, plan) = collect(TrustedQuery::start_loopback_test(explain, |_, _| {}).unwrap())
        .await
        .unwrap();
    let rendered = format!("{plan:?}");
    assert!(rendered.contains("AxonDeltaScan"));

    let mut scan = options("SELECT COUNT(*) FROM fact", &worker);
    scan.tables = vec![spec("fact", root.path(), 0)];
    let (_, rows) = collect(TrustedQuery::start_loopback_test(scan, |_, _| {}).unwrap())
        .await
        .unwrap();
    assert_eq!(int_rows(&rows), [110]);
    assert!(!worker.calls.lock().unwrap().ids.is_empty());

    let mut broken = options("SELECT id FROM fact", &worker);
    broken.tables = vec![spec("fact", root.path(), 77)];
    let failure = collect(TrustedQuery::start_loopback_test(broken, |_, _| {}).unwrap())
        .await
        .unwrap_err()
        .to_string();
    assert!(failure.contains("Delta planning failed"));
    let captured = logs.0.lock().unwrap().clone();
    let captured = String::from_utf8_lossy(&captured);
    assert!(captured.contains("Planning an admitted Ballista query"));
    for (kind, material) in [
        ("plan", rendered.as_str()),
        ("error", failure.as_str()),
        ("log", captured.as_ref()),
    ] {
        if let Some(line) = material.lines().find(|line| {
            [canary, delta_root.as_str(), SECRET]
                .iter()
                .any(|value| line.contains(value))
        }) {
            let scrubbed = line
                .replace(&delta_root, "<root>")
                .replace(root.path().to_str().unwrap(), "<root>")
                .replace(canary, "<root-canary>")
                .replace(SECRET, "<credential>");
            panic!("private value reached {kind}: {scrubbed}");
        }
    }
}

#[tokio::test]
async fn second_query_waits_for_the_single_host_slot() {
    let stalled = Worker::start(Mode::Stall).await;
    let (first, first_ready) = observe(options("SELECT COUNT(*) FROM fact", &stalled));
    let (mut first, _) = wait_for_host(first, first_ready).await;
    timeout(Duration::from_secs(10), stalled.accepted.notified())
        .await
        .unwrap();

    let serving = Worker::start(Mode::Normal).await;
    let (second, mut second_ready) = observe(options("SELECT COUNT(*) FROM fact", &serving));
    if let Ok(ready) = timeout(Duration::from_millis(200), &mut second_ready).await {
        assert!(
            ready.is_ok(),
            "second host exited while waiting for its slot: {:?}",
            second.finish().await,
        );
        panic!("second host became ready while the first held the slot");
    }
    assert!(serving.calls.lock().unwrap().ids.is_empty());
    first.cancel();
    let outcome = first.finish().await.unwrap_err();
    assert!(outcome.to_string().contains("query cancelled"), "{outcome}");

    let (second, _) = wait_for_host(second, second_ready).await;
    let (_, rows) = collect(second).await.unwrap();
    assert_eq!(int_rows(&rows), [105]);
}
