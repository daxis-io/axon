//! The tests are started by the loopback workerd rig, one process per suite.
pub(crate) mod rss;
use std::collections::HashSet;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Array, BinaryArray, Int64Array, RecordBatch};
use arrow::datatypes::SchemaRef;
use arrow::row::{RowConverter, SortField};
use axon_scan_coordinator::{ScanCoordinator, ScanRequest};
use axon_scan_task::TaskLimitsV2;
use axon_scan_task::stream::{FailureCode, Identity};
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use delta_kernel::Snapshot;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel_default_engine::{DefaultEngineBuilder, storage::insert_url_handler};
use futures::TryStreamExt;
use object_store::{Error, limit::LimitStore, local::LocalFileSystem};
use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep, timeout};
use tracing_subscriber::util::SubscriberInitExt;

use crate::{
    HostQuery, HttpScanRunner, QueryEvent, ScanAttempt, ScanRunner, TableSpec, TrustedQuery,
};

const SECRET: &str = "test-private-leaf-canary";
const DEADLINE: Duration = Duration::from_secs(75);
const CONTROL_LIMIT: Duration = Duration::from_secs(20);
const FINISH_LIMIT: Duration = Duration::from_secs(12);
const NEXT_SCAN_LIMIT: Duration = Duration::from_secs(5);
const SHORT_PLANNER_DEADLINE: Duration = Duration::from_millis(1500);
const MIB: usize = 1 << 20;
const RSS_LIMIT: usize = 175 * MIB;
const SLOTS: usize = 3;

// Only enabled by the suite that needs to observe the decoded frame boundary.
static TRACE_BATCHES: AtomicBool = AtomicBool::new(false);
static MAX_BATCH: AtomicUsize = AtomicUsize::new(0);
static BATCHES: Mutex<Vec<Identity>> = Mutex::new(Vec::new());
static FAILURES: Mutex<Vec<(Identity, FailureCode)>> = Mutex::new(Vec::new());
static CHANGED: Notify = Notify::const_new();
static HOLD_SEND: AtomicBool = AtomicBool::new(false);
static SEND_WAITING: Notify = Notify::const_new();
static SEND_RELEASE: Notify = Notify::const_new();
static STALL_OPENED: Notify = Notify::const_new();
static CHECK_SIBLING_DRAIN: AtomicBool = AtomicBool::new(false);
static SIBLING_STARTED: Notify = Notify::const_new();
static SIBLING_DRAINED: AtomicBool = AtomicBool::new(false);

pub(crate) async fn planning_barrier(
    request: &ScanRequest,
    budget: Option<&crate::admission::PlanningBudget>,
) {
    if !CHECK_SIBLING_DRAIN.load(Ordering::Acquire) {
        return;
    }
    match (request.query_id.as_str(), request.projection.as_slice()) {
        ("admission-0", [column]) if column == "id" => {
            SIBLING_STARTED.notify_one();
            let mut stopped = budget.unwrap().subscribe();
            stopped.wait_for(|stopped| *stopped).await.unwrap();
            // Exercise a timer on the planner's borrowed host runtime after refusal.
            sleep(Duration::from_millis(30)).await;
            SIBLING_DRAINED.store(true, Ordering::Release);
        }
        ("admission-1", [column]) if column == "number" => {
            timeout(Duration::from_secs(3), SIBLING_STARTED.notified())
                .await
                .expect("physical planner did not start both UNION scans");
        }
        _ => {}
    }
}

pub(crate) async fn before_send() {
    if HOLD_SEND.swap(false, Ordering::AcqRel) {
        SEND_WAITING.notify_one();
        SEND_RELEASE.notified().await;
    }
}

pub(crate) fn received_batch(id: &Identity, size: usize) {
    MAX_BATCH.fetch_max(size, Ordering::Relaxed);
    if TRACE_BATCHES.load(Ordering::Relaxed) {
        BATCHES.lock().unwrap().push(id.clone());
        CHANGED.notify_one();
    }
}

pub(crate) fn received_failure(id: &Identity, code: FailureCode) {
    if TRACE_BATCHES.load(Ordering::Relaxed) {
        FAILURES.lock().unwrap().push((id.clone(), code));
        CHANGED.notify_one();
    }
}

#[derive(Debug, Deserialize)]
struct Request {
    identity: Identity,
    groups: usize,
    frames: usize,
    at_ms: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
    requests: Vec<Request>,
    busy: usize,
    barriers: std::collections::HashMap<String, usize>,
    selected: Option<Identity>,
    peak_concurrent: usize,
    open_sockets: usize,
}

struct Rig {
    fixtures: PathBuf,
    worker: SocketAddr,
    control: SocketAddr,
}

impl Rig {
    fn open() -> Self {
        let fixtures = PathBuf::from(std::env::var_os("AXON_STAGE_C").unwrap()).join("fixtures");
        let backing = fixtures.clone();
        // Match Worker object keys while the independent oracle uses canonical
        // file:// URLs. An unexpected bucket is an error, never a cloud fallback.
        insert_url_handler(
            "s3",
            Arc::new(move |url, _| {
                if url.host_str() != Some("tables") || !url.path().starts_with("/fixtures/") {
                    return Err(Error::Generic {
                        store: "Stage C",
                        source: std::io::Error::other("unexpected test object-store root").into(),
                    });
                }
                let store = LocalFileSystem::new_with_prefix(backing.parent().unwrap())?;
                if url.path() == "/fixtures/stalled/" {
                    STALL_OPENED.notify_one();
                    return Ok((
                        Box::new(LimitStore::new(store, 0)),
                        object_store::path::Path::default(),
                    ));
                }
                Ok((Box::new(store), object_store::path::Path::default()))
            }),
        )
        .unwrap();
        let addr = |key| {
            (
                Ipv4Addr::LOCALHOST,
                std::env::var(key).unwrap().parse::<u16>().unwrap(),
            )
                .into()
        };
        Self {
            fixtures,
            worker: addr("AXON_STAGE_C_PROXY"),
            control: addr("AXON_STAGE_C_CONTROL"),
        }
    }

    async fn command(&self, path: &str) -> Value {
        timeout(CONTROL_LIMIT, async {
            let mut stream = TcpStream::connect(self.control).await.unwrap();
            stream
                .write_all(
                    format!("GET /{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            let mut response = Vec::new();
            stream.read_to_end(&mut response).await.unwrap();
            let boundary = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
            assert!(response.starts_with(b"HTTP/1.1 200"));
            serde_json::from_slice(&response[boundary + 4..]).unwrap()
        })
        .await
        .expect("fixture control deadline")
    }

    async fn state(&self) -> State {
        serde_json::from_value(self.command("state").await).unwrap()
    }

    async fn wait_state(&self, mut check: impl FnMut(&State) -> bool) -> State {
        timeout(CONTROL_LIMIT, async {
            loop {
                let state = self.state().await;
                if check(&state) {
                    return state;
                }
                sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("fixture counter did not reach its barrier")
    }

    async fn gets(&self) -> u64 {
        self.command("metrics").await["table_get"].as_u64().unwrap()
    }

    async fn reset(&self, mode: &str) {
        self.command(&format!("reset/{mode}")).await;
        BATCHES.lock().unwrap().clear();
        FAILURES.lock().unwrap().clear();
    }

    fn spec(&self, table: &str, pin: u64) -> TableSpec {
        let columns: &[&str] = match table {
            "multi-rg-dv" | "many" => &["id", "value"],
            "slow" | "generated" | "private-stage-c-root-canary" => {
                &["id", "event_ts", "amount", "payload"]
            }
            "memory360" | "memory720" | "memory1440" | "empty" => &["id", "payload"],
            _ => panic!("specify special columns from the oracle"),
        };
        self.spec_with_columns(table, pin, columns.iter().map(|n| (*n).into()).collect())
    }

    fn spec_with_columns(&self, table: &str, pin: u64, columns: Vec<String>) -> TableSpec {
        TableSpec {
            name: "fact".into(),
            root: format!("s3://tables/fixtures/{table}/"),
            snapshot_version: pin,
            columns,
            limits: limits(),
            target_task_bytes: 1,
        }
    }

    fn options(&self, table: TableSpec, sql: &str) -> HostQuery {
        HostQuery {
            sql: sql.into(),
            tables: vec![table],
            worker: self.worker,
            leaf_secret: SECRET.into(),
            deadline: Instant::now() + DEADLINE,
            max_concurrent_scans: NonZeroUsize::MIN,
            adaptive: false,
            one_slice_per_task: false,
        }
    }
}

fn limits() -> TaskLimitsV2 {
    TaskLimitsV2 {
        max_buffered_bytes: 64 * MIB as u64,
        max_output_bytes: 128 * MIB as u64,
        max_groups: 1024,
        max_distinct_values: 1024,
        deadline_ms: DEADLINE.as_millis() as u64,
    }
}

fn start(query: HostQuery) -> TrustedQuery {
    TrustedQuery::start_loopback_test(query, |_, _| {}).unwrap()
}

async fn collect(mut query: TrustedQuery) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
    let (schema, rows) = read_events(&mut query).await;
    query.finish().await.map_err(|e| e.to_string())?;
    Ok((schema.unwrap(), rows))
}

async fn read_events(query: &mut TrustedQuery) -> (Option<SchemaRef>, Vec<RecordBatch>) {
    let mut schema = None;
    let mut rows = Vec::new();
    while let Some(event) = query.next_event().await {
        match event {
            QueryEvent::Schema(value) => schema = Some(value),
            QueryEvent::Batch(value) => rows.push(value),
        }
    }
    (schema, rows)
}

fn oracle(root: &Path, pin: u64) -> (SchemaRef, Arc<dyn TableProvider>) {
    let url = url::Url::from_directory_path(root).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    let snapshot = Snapshot::builder_for(url.as_str())
        .at_version(pin)
        .build(engine.as_ref())
        .unwrap();
    let schema: SchemaRef = Arc::new(snapshot.schema().as_ref().try_into_arrow().unwrap());
    let rows = snapshot
        .scan_builder()
        .build()
        .unwrap()
        .execute(engine)
        .unwrap()
        .map(|row| RecordBatch::from(*ArrowEngineData::try_from_engine_data(row.unwrap()).unwrap()))
        .collect();
    (
        schema.clone(),
        Arc::new(MemTable::try_new(schema, vec![rows]).unwrap()),
    )
}

fn canonical(rows: &[RecordBatch], schema: &SchemaRef) -> Vec<Vec<u8>> {
    let converter = RowConverter::new(
        schema
            .fields()
            .iter()
            .map(|f| SortField::new(f.data_type().clone()))
            .collect(),
    )
    .unwrap();
    let mut output = Vec::new();
    for batch in rows {
        let encoded = converter.convert_columns(batch.columns()).unwrap();
        output.extend(encoded.iter().map(|row| row.as_ref().to_vec()));
    }
    output.sort();
    output
}

async fn parity(rig: &Rig) {
    let (_, native) = oracle(&rig.fixtures.join("multi-rg-dv"), 1);
    for (adaptive, wide) in [(false, false), (false, true), (true, false), (true, true)] {
        let ctx = SessionContext::new();
        ctx.register_table("fact", native.clone()).unwrap();
        let mut jobs = HashSet::new();
        for sql in [
            "SELECT id FROM fact",
            "SELECT id FROM fact",
            "SELECT COUNT(*) FROM fact",
            "SELECT COUNT(*), SUM(id) FROM fact",
            "SELECT id FROM fact WHERE value LIKE 'v%'",
            "SELECT a.id FROM fact AS a JOIN fact AS b ON a.id = b.id WHERE a.id < 80",
            "SELECT id FROM fact WHERE id < 50 UNION ALL SELECT id FROM fact WHERE id > 60",
            "SELECT id FROM fact WHERE id > (SELECT AVG(id) FROM fact)",
            "SELECT id % 7 AS grp, SUM(id), COUNT(*) FROM fact GROUP BY id % 7",
        ] {
            rig.reset("normal").await;
            let expected = ctx.sql(sql).await.unwrap();
            let schema = expected.schema().inner().clone();
            let expected = expected.collect().await.unwrap();
            let mut query = rig.options(rig.spec("multi-rg-dv", 1), sql);
            query.adaptive = adaptive;
            query.one_slice_per_task = !wide;
            let receipts = Arc::new(Mutex::new(Vec::new()));
            let receipts_copy = receipts.clone();
            let (actual_schema, actual) = collect(
                TrustedQuery::start_loopback_test(query, move |identity, _| {
                    receipts_copy.lock().unwrap().push(identity.clone());
                })
                .unwrap(),
            )
            .await
            .unwrap_or_else(|error| panic!("{sql} adaptive={adaptive} wide={wide}: {error}"));
            assert_eq!(actual_schema, schema, "{sql}");
            assert_eq!(
                canonical(&actual, &schema),
                canonical(&expected, &schema),
                "{sql}"
            );
            let state = rig.state().await;
            let received = receipts.lock().unwrap();
            assert_eq!(state.requests.len(), received.len(), "{sql}");
            assert!(
                state
                    .requests
                    .iter()
                    .all(|req| received.contains(&req.identity))
            );
            if sql == "SELECT id FROM fact" {
                assert!(jobs.insert(state.requests[0].identity.job.clone()));
                assert_eq!(state.requests.len(), 5);
                assert_eq!(
                    state
                        .requests
                        .iter()
                        .map(|r| r.identity.slice)
                        .collect::<HashSet<_>>(),
                    (0..5).collect()
                );
                let several = state.requests.iter().any(|a| {
                    state
                        .requests
                        .iter()
                        .any(|b| sibling(&a.identity, &b.identity))
                });
                assert_eq!(several, wide);
            }
        }
        for (table, version, sql) in [
            ("multi-rg-dv", 0, "SELECT COUNT(*), SUM(id) FROM fact"),
            (
                "basic_partitioned",
                1,
                "SELECT * FROM fact WHERE letter IS NULL",
            ),
            ("data-reader-timestamp_ntz", 1, "SELECT * FROM fact"),
            (
                "generated",
                0,
                "SELECT id, event_ts, amount, payload FROM fact",
            ),
            ("empty", 0, "SELECT * FROM fact"),
        ] {
            let (schema, native) = oracle(&rig.fixtures.join(table), version);
            let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
            let ctx = SessionContext::new();
            ctx.register_table("fact", native).unwrap();
            let expected = ctx.sql(sql).await.unwrap();
            let schema = expected.schema().inner().clone();
            let expected = expected.collect().await.unwrap();
            let mut query = rig.options(rig.spec_with_columns(table, version, columns), sql);
            query.adaptive = adaptive;
            query.one_slice_per_task = !wide;
            rig.reset("normal").await;
            let (actual_schema, actual) = collect(start(query))
                .await
                .unwrap_or_else(|err| panic!("{table}: {err}"));
            if table == "empty" {
                assert!(actual.iter().all(|batch| batch.num_rows() == 0));
                assert!(rig.state().await.requests.is_empty());
            }
            assert_eq!(actual_schema, schema, "{table}");
            assert_eq!(
                canonical(&actual, &schema),
                canonical(&expected, &schema),
                "{table}"
            );
        }
        println!("real_worker_parity adaptive={adaptive} wide={wide}");
    }
}

fn sibling(a: &Identity, b: &Identity) -> bool {
    a.job == b.job
        && a.stage == b.stage
        && a.stage_attempt == b.stage_attempt
        && a.task == b.task
        && a.task_attempt == b.task_attempt
        && a.scan == b.scan
        && a.slice != b.slice
}

async fn wait_batch(wanted: impl Fn(&Identity) -> bool) {
    timeout(CONTROL_LIMIT, async {
        loop {
            let next = CHANGED.notified();
            if BATCHES.lock().unwrap().iter().any(&wanted) {
                break;
            }
            next.await;
        }
    })
    .await
    .expect("host did not decode the bounded batch");
}

fn i64_rows(batches: &[RecordBatch]) -> Vec<i64> {
    let mut output: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    output.sort_unstable();
    output
}

async fn follow(rig: &Rig) -> u64 {
    follow_within(rig, DEADLINE).await.unwrap()
}

async fn follow_within(rig: &Rig, wait: Duration) -> Result<u64, tokio::time::error::Elapsed> {
    let before = rig.gets().await;
    let reads = Arc::new(AtomicU64::new(0));
    let recorded = reads.clone();
    let mut query = TrustedQuery::start_loopback_test(
        rig.options(rig.spec("multi-rg-dv", 1), "SELECT COUNT(*) FROM fact"),
        move |_, metrics| {
            recorded.fetch_add(metrics.table_gets, Ordering::Relaxed);
        },
    )
    .unwrap();
    let result = timeout(wait, read_events(&mut query)).await;
    if result.is_err() {
        query.cancel();
    }
    // The mutation deliberately times out. Join its host before the test
    // process exits so the normal scratch cleanup can finish.
    let outcome = timeout(FINISH_LIMIT, query.finish())
        .await
        .expect("following host did not shut down");
    let (_, rows) = result?;
    outcome.unwrap();
    assert_eq!(i64_rows(&rows), [105]);
    let gets = rig.gets().await - before;
    assert!(gets > 0);
    assert_eq!(
        gets,
        reads.load(Ordering::Relaxed),
        "GETs outside the following query"
    );
    Ok(gets)
}

fn slow_spec(rig: &Rig) -> TableSpec {
    let mut spec = rig.spec("slow", 0);
    spec.target_task_bytes = 128 * MIB as u64;
    spec
}

async fn transport(rig: &Rig) {
    TRACE_BATCHES.store(true, Ordering::Relaxed);
    for mode in ["before-send", "headers", "body"] {
        rig.reset(mode).await;
        if mode == "before-send" {
            HOLD_SEND.store(true, Ordering::Release);
        }
        let query = start(rig.options(slow_spec(rig), "SELECT id, payload FROM fact"));
        match mode {
            "before-send" => {
                timeout(CONTROL_LIMIT, SEND_WAITING.notified())
                    .await
                    .unwrap();
                let connected = rig.wait_state(|s| s.open_sockets > 0).await;
                assert!(connected.requests.is_empty());
            }
            "headers" => {
                rig.wait_state(|s| s.barriers.get("headers") == Some(&1))
                    .await;
            }
            _ => {
                wait_batch(|_| true).await;
            }
        }
        rig.command("restart").await;
        if mode == "before-send" {
            SEND_RELEASE.notify_one();
        }
        let (_, actual) = collect(query)
            .await
            .unwrap_or_else(|e| panic!("{mode}: {e}"));
        assert_eq!(i64_rows(&actual), (0..32_768).collect::<Vec<_>>());
        assert!(
            rig.state()
                .await
                .requests
                .iter()
                .any(|req| req.identity.task_attempt == 1),
            "{mode}"
        );
    }

    rig.reset("transient").await;
    let failure = collect(start(
        rig.options(rig.spec("multi-rg-dv", 1), "SELECT COUNT(*) FROM fact"),
    ))
    .await
    .unwrap_err();
    assert!(failure.contains("failed 4 times"), "{failure}");
    let state = rig.state().await;
    assert_eq!(
        state
            .requests
            .iter()
            .map(|r| r.identity.task_attempt)
            .collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
    assert_eq!(
        FAILURES
            .lock()
            .unwrap()
            .iter()
            .map(|(_, code)| *code)
            .collect::<Vec<_>>(),
        [FailureCode::StorageUnavailable; 4]
    );

    rig.reset("bundle").await;
    let mut spec = slow_spec(rig);
    spec.target_task_bytes = 1;
    let query = start(rig.options(spec, "SELECT id, payload FROM fact"));
    let selected = rig
        .wait_state(|s| s.selected.is_some())
        .await
        .selected
        .unwrap();
    wait_batch(|id| id == &selected).await;
    rig.command("restart").await;
    let (_, actual) = collect(query).await.unwrap();
    assert_eq!(i64_rows(&actual), (0..32_768).collect::<Vec<_>>());
    let state = rig.state().await;
    assert!(
        state
            .requests
            .iter()
            .any(|r| sibling(&r.identity, &selected))
    );
    assert!(
        state
            .requests
            .iter()
            .any(|r| r.identity.slice == selected.slice && r.identity.task_attempt > 0)
    );
    println!(
        "real_worker_restart_and_retries: all three restart phases, four R2 attempts, exact bundled retry"
    );
}

async fn busy(rig: &Rig) {
    rig.reset("body").await;
    let spec = slow_spec(rig);
    let (_, oracle) = oracle(&rig.fixtures.join("slow"), 0);
    let schema = Arc::new(oracle.schema().project(&[3]).unwrap());
    let planned = ScanCoordinator::try_new(&spec.root)
        .unwrap()
        .plan_scan(ScanRequest {
            query_id: "held-worker-slot".into(),
            snapshot_version: Some(0),
            projection: vec!["payload".into()],
            predicate: None,
            aggregate: None,
            limits: limits(),
            output_partitions: None,
            target_task_bytes: spec.target_task_bytes,
        })
        .await
        .unwrap();
    assert_eq!(planned.tasks.len(), 1);
    let hold =
        HttpScanRunner::new(rig.worker, SECRET, Instant::now() + DEADLINE, |_, _| {}).unwrap();
    let mut occupied = hold
        .scan(
            ScanAttempt {
                job: "holder".into(),
                stage: 1,
                stage_attempt: 0,
                task: 1,
                task_attempt: 0,
                scan: 1,
                slice: 0,
            },
            planned.tasks.into_iter().next().unwrap().task,
            schema,
        )
        .await
        .unwrap();
    assert!(occupied.try_next().await.unwrap().is_some());
    let before = rig.gets().await;

    let started = Instant::now();
    let blocked = start(rig.options(rig.spec("multi-rg-dv", 1), "SELECT COUNT(*) FROM fact"));
    let state = rig.wait_state(|s| s.busy >= 5).await;
    assert!(started.elapsed() >= Duration::from_secs(4));
    assert_eq!(rig.gets().await, before);
    assert!(
        state
            .requests
            .iter()
            .skip(1)
            .all(|r| r.identity.task_attempt == 0)
    );

    assert!(
        state.requests[1..]
            .windows(2)
            .all(|w| (850..=3000).contains(&(w[1].at_ms - w[0].at_ms)))
    );
    rig.command("release/body").await;
    while occupied.try_next().await.unwrap().is_some() {}
    let (_, rows) = collect(blocked).await.unwrap();
    assert_eq!(i64_rows(&rows), [105]);
    assert!(
        rig.state()
            .await
            .requests
            .iter()
            .skip(1)
            .all(|r| r.identity.task_attempt == 0)
    );
    println!("busy: five refusals, no GETs while waiting, one host slot and Ballista attempt 0");
}

async fn cancellation_case(
    rig: &Rig,
    ending: &str,
    mode: &str,
    full_gets: u64,
) -> Result<(), tokio::time::error::Elapsed> {
    rig.reset(mode).await;
    let before = rig.gets().await;
    let sql = if ending == "limit" {
        "SELECT id, payload FROM fact LIMIT 1"
    } else {
        "SELECT id, payload FROM fact"
    };
    let mut query = start(rig.options(slow_spec(rig), sql));
    rig.wait_state(|s| s.barriers.get("proxy-body") == Some(&1))
        .await;
    match ending {
        "limit" => {
            let (_, rows) = timeout(FINISH_LIMIT, collect(query))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(i64_rows(&rows), [0]);
        }
        "cancel" => {
            query.cancel();
            let error = timeout(FINISH_LIMIT, query.finish())
                .await
                .unwrap()
                .unwrap_err();
            assert!(error.to_string().contains("query cancelled"));
        }
        "drop" => drop(query),
        _ => unreachable!(),
    }

    timeout(FINISH_LIMIT, rig.wait_state(|s| s.open_sockets == 0))
        .await
        .expect("host Worker connection stayed open");
    let cancelled_at = rig.gets().await;
    assert!((before + 1..before + full_gets).contains(&cancelled_at));
    let next = follow_within(rig, NEXT_SCAN_LIMIT).await;
    rig.command("release/proxy-body").await;
    rig.wait_state(|s| s.barriers.get("proxy-resumed") == Some(&1))
        .await;
    let next_gets = next?;
    // Give any incorrectly resumed body time to launch its next read.
    sleep(Duration::from_millis(150)).await;
    assert_eq!(
        rig.gets().await,
        cancelled_at + next_gets,
        "GET after disconnect"
    );
    assert!(
        rig.state()
            .await
            .requests
            .iter()
            .all(|r| r.identity.task_attempt == 0)
    );
    println!(
        "cancellation: {ending} stopped at {}/{full_gets} GETs; next query used {next_gets}",
        cancelled_at - before
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local Worker cancellation mutation rig"]
async fn cancellation_mutation() {
    let rig = Rig::open();
    rig.reset("normal").await;
    let before = rig.gets().await;
    let query = start(rig.options(slow_spec(&rig), "SELECT id, payload FROM fact"));
    collect(query).await.unwrap();
    let full = rig.gets().await - before;
    let outcome = cancellation_case(&rig, "cancel", "ignore-disconnect", full).await;
    assert!(
        outcome.is_err(),
        "cancellation proof accepted a lost upstream disconnect"
    );
    assert!(rig.state().await.busy > 0);
    println!("cancellation_negative_control: following query timed out on busy");
}

async fn cancellation_and_stop(rig: &Rig) {
    const FULL: &str = "SELECT id, payload FROM fact";
    rig.reset("normal").await;
    let before = rig.gets().await;
    let (_, full) = collect(start(rig.options(slow_spec(rig), FULL)))
        .await
        .unwrap();
    assert_eq!(i64_rows(&full), (0..32_768).collect::<Vec<_>>());
    let full_gets = rig.gets().await - before;

    for ending in ["limit", "cancel", "drop"] {
        let proof = cancellation_case(rig, ending, "proxy-body", full_gets).await;
        proof.expect("Worker did not release its slot within five seconds");
    }

    rig.reset("body").await;
    rig.command("resume").await;
    let before = rig.gets().await;
    let query = start(rig.options(slow_spec(rig), FULL));
    wait_batch(|_| true).await;
    assert!(rig.state().await.requests[0].frames > 0);
    assert!(rig.gets().await - before < full_gets);
    rig.command("stop").await;
    // The next body poll crosses the production refresh interval.
    sleep(Duration::from_millis(10_100)).await;
    let stopped_at = rig.gets().await;
    assert!(stopped_at > before && stopped_at - before < full_gets);
    rig.command("release/body").await;
    let error = timeout(FINISH_LIMIT, collect(query))
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.contains("terminal scan runner failure"), "{error}");
    assert!(
        FAILURES
            .lock()
            .unwrap()
            .iter()
            .any(|(_, code)| *code == FailureCode::Stopped)
    );
    let state = rig.state().await;
    assert!(state.barriers.get("stopped").copied().unwrap_or(0) > 0);
    assert_eq!(state.requests.len(), 1);
    assert_eq!(rig.gets().await, stopped_at);
    rig.command("resume").await;
    follow(rig).await;
    println!(
        "real_worker_stop: no GET after the ten-second window, {}/{full_gets} GETs with no retry",
        stopped_at - before
    );
}

async fn slices_and_surface(rig: &Rig) {
    for adaptive in [false, true] {
        rig.reset("normal").await;
        let mut count = rig.options(rig.spec("many", 0), "SELECT COUNT(*) FROM fact");
        count.adaptive = adaptive;
        let (_, result) = collect(start(count)).await.unwrap();
        assert_eq!(i64_rows(&result), [1300]);
        let state = rig.state().await;
        assert_eq!(state.requests.iter().map(|r| r.groups).sum::<usize>(), 130);
        assert!(state.requests.len() > 1 && state.requests.iter().all(|r| r.groups <= 128));

        rig.reset("normal").await;
        let mut native = rig.spec("multi-rg-dv", 1);
        native.name = "blocked".into();
        native.limits.max_buffered_bytes = 1;
        let mut oversize =
            rig.spec_with_columns("oversized", 0, vec!["number".into(), "letter".into()]);
        oversize.name = "blocked".into();
        for (spec, column) in [(native, "id"), (oversize, "number")] {
            let mut query = rig.options(
                rig.spec("multi-rg-dv", 1),
                &format!("SELECT id FROM fact UNION ALL SELECT {column} FROM blocked"),
            );
            query.tables.push(spec);
            query.adaptive = adaptive;
            assert!(
                collect(start(query))
                    .await
                    .unwrap_err()
                    .contains("admitted Worker slices")
            );
            assert!(rig.state().await.requests.is_empty());
        }
    }

    let local_file = rig
        .fixtures
        .join("multi-rg-dv/part-00001-single-rg.snappy.parquet");
    assert!(local_file.is_file());
    let local_sql = format!("SELECT * FROM '{}'", local_file.display());
    for sql in [
        "SET datafusion.execution.target_partitions = 1",
        "COPY (SELECT id FROM fact) TO '/tmp/axon-stage-c-out.parquet' STORED AS PARQUET",
        "CREATE EXTERNAL TABLE external STORED AS PARQUET LOCATION '/tmp/axon-stage-c-input.parquet'",
        "INSERT INTO fact SELECT * FROM fact",
        local_sql.as_str(),
        "SELECT * FROM information_schema.tables",
    ] {
        rig.reset("normal").await;
        assert!(
            collect(start(rig.options(rig.spec("multi-rg-dv", 1), sql)))
                .await
                .is_err(),
            "{sql}"
        );
        assert!(rig.state().await.requests.is_empty(), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local non-local-stop workerd rig"]
async fn worker_adaptive_parity() {
    let rig = Rig::open();
    rig.command("resume").await;
    rig.reset("normal").await;
    parity(&rig).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local non-local-stop workerd rig"]
async fn worker_restart_and_bundled_retry() {
    let rig = Rig::open();
    rig.command("resume").await;
    rig.reset("normal").await;
    transport(&rig).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local non-local-stop workerd rig"]
async fn worker_busy_and_deadline() {
    let rig = Rig::open();
    rig.command("resume").await;
    rig.reset("normal").await;
    TRACE_BATCHES.store(true, Ordering::Relaxed);
    busy(&rig).await;
    busy_exit(&rig).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local non-local-stop workerd rig"]
async fn worker_limits_drop_cancel_and_stop() {
    let rig = Rig::open();
    rig.command("resume").await;
    rig.reset("normal").await;
    TRACE_BATCHES.store(true, Ordering::Relaxed);
    cancellation_and_stop(&rig).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local non-local-stop workerd rig"]
async fn worker_slice_caps_and_sql_surface() {
    let rig = Rig::open();
    rig.command("resume").await;
    rig.reset("normal").await;
    slices_and_surface(&rig).await;

    rig.reset("read-cap").await;
    TRACE_BATCHES.store(true, Ordering::Relaxed);
    let before = rig.gets().await;
    let query = start(rig.options(slow_spec(&rig), "SELECT id, payload FROM fact"));
    let error = collect(query).await.unwrap_err();
    assert!(error.contains("terminal scan runner failure"), "{error}");
    let requests = rig.state().await.requests;
    assert_eq!(requests.len(), 1, "Ballista retried a terminal read limit");
    assert_eq!(requests[0].identity.task_attempt, 0);
    assert_eq!(
        *FAILURES.lock().unwrap(),
        [(requests[0].identity.clone(), FailureCode::LimitExceeded)]
    );
    assert_eq!(rig.gets().await - before, 2);
    println!("table_read_cap_is_terminal: two GETs, one request, no retry");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local non-local-stop workerd rig"]
async fn worker_host_shutdown() {
    let rig = Rig::open();
    rig.command("resume").await;
    rig.reset("normal").await;
    host_shutdown(&rig).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local Worker shutdown stress rig"]
async fn shutdown_stress() {
    let rig = Rig::open();
    let unexpected = Arc::new(AtomicUsize::new(0));
    let counter = unexpected.clone();
    std::panic::set_hook(Box::new(move |info| {
        if info.payload().downcast_ref::<&str>().is_some_and(|msg| {
            matches!(
                *msg,
                "deterministic host shutdown test panic" | "deterministic scan task panic"
            )
        }) {
            return;
        }
        counter.fetch_add(1, Ordering::Relaxed);
        eprintln!("{info}\n{}", std::backtrace::Backtrace::force_capture());
    }));
    let runs = std::env::var("AXON_STAGE_C_SHUTDOWN_RUNS")
        .unwrap()
        .parse::<usize>()
        .unwrap();
    assert!([10, 50].contains(&runs));
    for iteration in 1..=runs {
        host_shutdown(&rig).await;
        // This was the last case logged when the detached Tokio panic appeared.
        slices_and_surface(&rig).await;
        println!("shutdown_iteration {iteration}/{runs}");
    }
    assert_eq!(
        unexpected.load(Ordering::Relaxed),
        0,
        "unexpected shutdown panic"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local non-local-stop workerd rig"]
async fn worker_production_logging() {
    let rig = Rig::open();
    rig.command("resume").await;
    rig.reset("normal").await;
    TRACE_BATCHES.store(true, Ordering::Relaxed);
    logs(&rig).await;
}

fn scratch_bytes(path: &Path) -> u64 {
    fs::read_dir(path)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| match entry.file_type() {
            Ok(kind) if kind.is_dir() => scratch_bytes(&entry.path()),
            Ok(kind) if kind.is_file() => entry.metadata().map_or(0, |m| m.len()),
            _ => 0,
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the local Worker CPU measurement rig"]
async fn cpu_slice_32_mib() {
    let rig = Rig::open();
    rig.reset("normal").await;
    let mut table = rig.spec_with_columns("cpu32", 0, vec!["id".into(), "payload".into()]);
    table.target_task_bytes = crate::guest::SLICE_BYTES;
    table.limits.max_buffered_bytes = crate::guest::ROW_GROUP_BYTES;
    let mut query = start(rig.options(table, "SELECT payload FROM fact"));
    let mut rows = 0;
    let mut payload = 0;
    while let Some(event) = query.next_event().await {
        if let QueryEvent::Batch(batch) = event {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            rows += values.len();
            payload += values.iter().flatten().map(<[u8]>::len).sum::<usize>();
        }
    }
    query.finish().await.unwrap();
    assert_eq!(rows, 8 * 1024);
    assert_eq!(payload, rows * 4064);
    let trace = rig.state().await;
    assert_eq!(trace.requests.len(), 1);
    println!("guest_cpu_slice rows={rows} payload_bytes={payload}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Linux RSS and the local workerd rig"]
async fn slow_consumer_host_rss() {
    let rig = Rig::open();
    rig.reset("concurrency").await;
    let parameter = |name| std::env::var(name).unwrap().parse::<usize>().unwrap();
    let mib = parameter("AXON_STAGE_C_MIB");
    let slots = parameter("AXON_STAGE_C_SLOTS");
    let name = format!("memory{mib}");
    assert!([360, 720, 1440].contains(&mib) && (1..=SLOTS).contains(&slots));
    let mut input = rig.options(rig.spec(&name, 0), "SELECT payload FROM fact");
    input.deadline = Instant::now() + Duration::from_secs(180);
    input.max_concurrent_scans = NonZeroUsize::new(slots).unwrap();
    input.one_slice_per_task = true;
    let trace = PathBuf::from(std::env::var_os("AXON_STAGE_C_TRACE").unwrap());
    let scratch = PathBuf::from(std::env::var_os("TMPDIR").unwrap());
    rss::start(&trace, scratch);
    rss::mark("idle");
    let sampler = tokio::spawn(async {
        let mut ticks = tokio::time::interval(Duration::from_millis(25));
        let mut last = 0;
        loop {
            ticks.tick().await;
            let sample = rss::sample("interval", false);
            let peak = sample["peak_bytes"].as_u64().unwrap();
            if peak >= last + (4 << 20) {
                rss::mark("high_water");
                last = peak;
            }
        }
    });
    let mut query = start(input);
    let mut payload = 0;
    let mut rows = 0;
    while let Some(event) = query.next_event().await {
        if let QueryEvent::Batch(batch) = event {
            if rows == 0 {
                rss::mark("first_result");
            }
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            payload += values.iter().flatten().map(<[u8]>::len).sum::<usize>();
            rows += values.len();
            // Keep the same slow consumer as the original C8 proof.
            sleep(Duration::from_millis(8)).await;
        }
    }
    let outcome = query.finish().await;
    sampler.abort();
    let _ = sampler.await;
    let ended = rss::sample("query_ended", true);
    rss::trim();
    rss::mark("after_trim");
    let peak = ended["peak_bytes"].as_u64().unwrap() as usize;
    let disk = ended["scratch_peak_bytes"].as_u64().unwrap();
    let frame = MAX_BATCH.load(Ordering::Relaxed);
    let state = rig.state().await;
    println!(
        "c8_result {}",
        serde_json::json!({
            "mib": mib, "slots": slots, "peak_bytes": peak, "scratch_peak_bytes": disk,
            "frame_bytes": frame, "payload_bytes": payload, "observed_concurrent": state.peak_concurrent,
            "arena_max": std::env::var("MALLOC_ARENA_MAX").ok(), "limit_bytes": RSS_LIMIT
        })
    );
    outcome.unwrap();
    assert_eq!(state.peak_concurrent, slots);
    assert!((7 * MIB / 2..=4 * MIB).contains(&frame), "frame {frame}");
    assert_eq!(rows, (mib / 360) * 96 * 1024);
    assert_eq!(payload, mib * MIB);
    assert!(
        disk >= (payload * 95 / 100) as u64,
        "shuffle compressed unexpectedly: {disk}/{payload}"
    );
    assert_eq!(std::env::var("MALLOC_ARENA_MAX").as_deref(), Ok("2"));
    if mib >= 720 {
        assert!(payload >= 4 * RSS_LIMIT);
    }
    assert!(peak <= RSS_LIMIT, "host RSS {peak} exceeds {RSS_LIMIT}");
}

async fn busy_exit(rig: &Rig) {
    rig.reset("body").await;
    let spec = slow_spec(rig);
    let (_, oracle) = oracle(&rig.fixtures.join("slow"), 0);
    let schema = Arc::new(oracle.schema().project(&[3]).unwrap());
    let plan = ScanCoordinator::try_new(&spec.root)
        .unwrap()
        .plan_scan(ScanRequest {
            query_id: "blocked-slot".into(),
            snapshot_version: Some(0),
            projection: vec!["payload".into()],
            predicate: None,
            aggregate: None,
            limits: limits(),
            output_partitions: None,
            target_task_bytes: spec.target_task_bytes,
        })
        .await
        .unwrap();
    let worker =
        HttpScanRunner::new(rig.worker, SECRET, Instant::now() + DEADLINE, |_, _| {}).unwrap();
    let mut held = worker
        .scan(
            ScanAttempt {
                job: "held".into(),
                stage: 1,
                stage_attempt: 0,
                task: 1,
                task_attempt: 0,
                scan: 1,
                slice: 0,
            },
            plan.tasks.into_iter().next().unwrap().task,
            schema,
        )
        .await
        .unwrap();
    assert!(held.try_next().await.unwrap().is_some());
    let gets = rig.gets().await;

    let mut cancelled = start(rig.options(rig.spec("multi-rg-dv", 1), "SELECT COUNT(*) FROM fact"));
    let state = rig.wait_state(|s| s.busy > 0).await;
    let now = Instant::now();
    cancelled.cancel();
    let error = timeout(Duration::from_secs(2), cancelled.finish())
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("query cancelled"));
    assert_eq!(rig.state().await.busy, state.busy);
    assert!(now.elapsed() < Duration::from_secs(2));

    let mut options = rig.options(rig.spec("multi-rg-dv", 1), "SELECT COUNT(*) FROM fact");
    options.deadline = Instant::now() + SHORT_PLANNER_DEADLINE;
    assert!(
        timeout(Duration::from_secs(3), start(options).finish())
            .await
            .unwrap()
            .is_err()
    );
    let after = rig.state().await;
    assert!(after.busy > state.busy);
    assert_eq!(rig.gets().await, gets);
    assert!(after.requests.iter().all(|r| r.identity.task_attempt == 0));
    rig.command("release/body").await;
    while held.try_next().await.unwrap().is_some() {}
    timeout(NEXT_SCAN_LIMIT, follow(rig)).await.unwrap();
}

fn scratch_empty() {
    assert_eq!(
        fs::read_dir(std::env::var_os("TMPDIR").unwrap())
            .unwrap()
            .count(),
        0
    );
}

async fn refusal_drains_planning(rig: &Rig) {
    rig.reset("normal").await;
    let mut query = rig.options(
        rig.spec("multi-rg-dv", 1),
        "SELECT id FROM fact UNION ALL SELECT number FROM blocked",
    );
    let mut blocked = rig.spec_with_columns("oversized", 0, vec!["number".into(), "letter".into()]);
    blocked.name = "blocked".into();
    query.tables.push(blocked);
    SIBLING_DRAINED.store(false, Ordering::Release);
    CHECK_SIBLING_DRAIN.store(true, Ordering::Release);
    let outcome = timeout(FINISH_LIMIT, start(query).finish()).await;
    CHECK_SIBLING_DRAIN.store(false, Ordering::Release);
    let error = outcome.unwrap().unwrap_err();
    assert!(error.to_string().contains("admitted Worker slices"));
    assert!(
        SIBLING_DRAINED.load(Ordering::Acquire),
        "finish left a planning task behind"
    );
    assert!(rig.state().await.requests.is_empty());
    scratch_empty();
}

async fn host_shutdown(rig: &Rig) {
    refusal_drains_planning(rig).await;
    TRACE_BATCHES.store(true, Ordering::Relaxed);
    rig.reset("body").await;
    let mut scan = rig.options(slow_spec(rig), "SELECT id, payload FROM fact");
    scan.deadline = Instant::now() + Duration::from_secs(3);
    let query = start(scan);
    wait_batch(|_| true).await;
    let error = timeout(FINISH_LIMIT, query.finish())
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("deadline"), "{error}");
    rig.wait_state(|s| s.open_sockets == 0).await;
    scratch_empty();
    timeout(NEXT_SCAN_LIMIT, follow(rig)).await.unwrap();
    rig.command("release/body").await;

    for cancel in [true, false] {
        let mut spec = rig.spec("empty", 0);
        spec.root = "s3://tables/fixtures/stalled/".into();
        let mut opts = rig.options(spec, "SELECT * FROM fact");
        if !cancel {
            opts.deadline = Instant::now() + SHORT_PLANNER_DEADLINE;
        }
        let mut query = start(opts);
        timeout(Duration::from_secs(3), STALL_OPENED.notified())
            .await
            .unwrap();
        if cancel {
            query.cancel();
        }
        let err = timeout(Duration::from_secs(4), query.finish())
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            err.to_string().contains("cancelled")
                || err.to_string().contains("deadline")
                || err.to_string().contains("Delta planning failed"),
            "{err}"
        );
        scratch_empty();
        timeout(NEXT_SCAN_LIMIT, follow(rig)).await.unwrap();
        scratch_empty();
    }

    rig.reset("normal").await;
    let (release, released) = oneshot::channel();
    let query = TrustedQuery::launch(
        rig.options(rig.spec("multi-rg-dv", 1), "SELECT COUNT(*) FROM fact"),
        |_, _| {},
        move |addresses, registry, _, _| {
            release.send((addresses, Arc::downgrade(registry))).unwrap();
            panic!("deterministic host shutdown test panic");
        },
    )
    .unwrap();
    let (addresses, registry) = released.await.unwrap();
    let error = timeout(FINISH_LIMIT, query.finish())
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("host query panicked"));
    assert!(registry.upgrade().is_none());
    for port in addresses {
        assert!(TcpStream::connect(port).await.is_err());
    }
    assert!(rig.state().await.requests.is_empty());
    scratch_empty();
    timeout(NEXT_SCAN_LIMIT, follow(rig)).await.unwrap();

    rig.reset("normal").await;
    let (release, released) = oneshot::channel();
    let query = TrustedQuery::launch(
        rig.options(rig.spec("multi-rg-dv", 1), "SELECT COUNT(*) FROM fact"),
        |_, _| panic!("deterministic scan task panic"),
        move |addresses, registry, _, _| {
            release.send((addresses, Arc::downgrade(registry))).unwrap();
        },
    )
    .unwrap();
    let (addresses, registry) = released.await.unwrap();
    let error = timeout(FINISH_LIMIT, query.finish())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        error.to_string().contains("deterministic scan task panic"),
        "{error}"
    );
    assert!(!rig.state().await.requests.is_empty());
    assert!(registry.upgrade().is_none());
    for port in addresses {
        assert!(TcpStream::connect(port).await.is_err());
    }
    scratch_empty();
    timeout(NEXT_SCAN_LIMIT, follow(rig)).await.unwrap();
}

#[derive(Clone)]
struct Captured(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn logs(rig: &Rig) {
    const ROOT: &str = "private-stage-c-root-canary";
    let output = Arc::new(Mutex::new(Vec::new()));
    let writer = output.clone();
    crate::host::logging::subscriber(move || Captured(writer.clone()))
        .try_init()
        .unwrap();
    tracing::trace!("stage-c-trace-must-not-appear");
    let mut spec = rig.spec(ROOT, 0);
    spec.target_task_bytes = 128 * MIB as u64;
    let (_, explain) = collect(start(
        rig.options(rig.spec(ROOT, 0), "EXPLAIN SELECT id FROM fact"),
    ))
    .await
    .unwrap();
    let rendered = format!("{explain:?}");
    assert!(rendered.contains("AxonDeltaScan"));
    let (_, rows) = collect(start(
        rig.options(rig.spec(ROOT, 0), "SELECT COUNT(*) FROM fact"),
    ))
    .await
    .unwrap();
    assert_eq!(i64_rows(&rows), [32_768]);
    let plan_failure = collect(start(
        rig.options(rig.spec(ROOT, 500), "SELECT id FROM fact"),
    ))
    .await
    .unwrap_err();

    rig.reset("transient").await;
    let transient = collect(start(
        rig.options(rig.spec(ROOT, 0), "SELECT COUNT(*) FROM fact"),
    ))
    .await
    .unwrap_err();
    assert!(transient.contains("failed 4 times"));

    rig.reset("body").await;
    let query = start(rig.options(spec, "SELECT id, payload FROM fact"));
    wait_batch(|_| true).await;
    rig.command("stop").await;
    rig.command("release/body").await;
    let stopped = collect(query).await.unwrap_err();
    rig.command("resume").await;
    assert!(
        FAILURES
            .lock()
            .unwrap()
            .iter()
            .any(|(_, code)| *code == FailureCode::Stopped)
    );
    let capture = String::from_utf8(output.lock().unwrap().clone()).unwrap();
    assert!(capture.contains("Planning an admitted Ballista query"));
    assert!(!capture.contains("stage-c-trace-must-not-appear"));
    for data in [rendered, plan_failure, transient, stopped, capture] {
        assert!(
            !data.contains(ROOT) && !data.contains(SECRET),
            "host logging exposed private metadata"
        );
    }
}

#[tokio::test]
#[ignore = "requires the joined guest, authority, and ResultReader rig"]
async fn guest_published_matches_native() {
    use arrow::compute::{concat_batches, sort_to_indices, take_record_batch};
    use arrow::ipc::reader::StreamReader;
    use datafusion::prelude::SessionConfig;
    use std::collections::BTreeMap;
    use std::fs::File;

    let fixture = PathBuf::from(std::env::var("AXON_GUEST_FIXTURES").unwrap());
    let saved = PathBuf::from(std::env::var("AXON_GUEST_PARTS").unwrap());
    let tables: BTreeMap<String, (String, u64)> =
        serde_json::from_str(&std::env::var("AXON_GUEST_ORACLE").unwrap()).unwrap();
    let mut config =
        SessionConfig::new().set_bool("datafusion.optimizer.expand_views_at_output", true);
    if let Ok(dialect) = std::env::var("AXON_GUEST_ORACLE_DIALECT") {
        config = config.set_str("datafusion.sql_parser.dialect", &dialect);
    }
    let ctx = SessionContext::new_with_config(config);
    for (name, (folder, pin)) in tables {
        let (_, native) = oracle(&fixture.join(folder), pin);
        ctx.register_table(name, native).unwrap();
    }
    let unordered = std::env::var("AXON_GUEST_UNORDERED");
    let df = ctx
        .sql(&std::env::var("AXON_GUEST_SQL").unwrap())
        .await
        .unwrap();
    // The scheduler optimizes a logical plan the client has already optimized.
    // Match that sequence for the native schema and execute the original SQL.
    let df = if unordered.as_deref() == Ok("by-value") {
        ctx.execute_logical_plan(df.into_optimized_plan().unwrap())
            .await
            .unwrap()
    } else {
        df
    };
    let mut expected = df.execute_stream().await.unwrap();
    let schema = expected.schema();
    if let Ok(output) = std::env::var("AXON_GUEST_VIEW_OUTPUT") {
        assert_eq!(
            schema.field_with_name("v").unwrap().data_type().to_string(),
            output
        );
    }
    let expected_rows = std::env::var("AXON_GUEST_EXPECTED_ROWS")
        .ok()
        .map(|rows| rows.parse::<usize>().unwrap());
    let parts = std::fs::read_dir(&saved).unwrap().count();
    let readers = (0..parts).map(|number| {
        let file = File::open(saved.join(format!("{number}.arrow"))).unwrap();
        let reader = StreamReader::try_new(file, None).unwrap();
        assert_eq!(reader.schema(), schema);
        reader
    });
    if let Some(key) = match unordered.as_deref() {
        Ok("by-id") => Some("id"),
        Ok("by-value") => Some("v"),
        _ => None,
    } {
        // By-id fixtures have unique IDs. By-value cases have one column;
        // sorting on it compares the full multiset, including duplicates.
        let sorted = |batches: Vec<RecordBatch>| {
            let batch = concat_batches(&schema, &batches).unwrap();
            let column = batch.column_by_name(key).unwrap();
            let order = sort_to_indices(column.as_ref(), None, None).unwrap();
            take_record_batch(&batch, &order).unwrap()
        };
        let actual = readers
            .flatten()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        if let Some(rows) = expected_rows {
            assert_eq!(
                actual.iter().map(RecordBatch::num_rows).sum::<usize>(),
                rows,
                "published row count"
            );
        }
        let expected = expected.try_collect().await.unwrap();
        assert_eq!(sorted(actual), sorted(expected));
        return;
    }
    if unordered.as_deref() == Ok("1") {
        // The memory fixture has just two distinct binary values. Count their
        // exact bytes without assuming any ordering of unordered SQL results.
        let mut counts = std::collections::HashMap::<Vec<u8>, usize>::new();
        fn values(batch: &RecordBatch) -> impl Iterator<Item = &[u8]> {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .iter()
                .map(Option::unwrap)
        }
        while let Some(batch) = expected.try_next().await.unwrap() {
            for value in values(&batch) {
                if let Some(count) = counts.get_mut(value) {
                    *count += 1;
                } else {
                    counts.insert(value.to_vec(), 1);
                }
            }
        }
        assert_eq!(counts.len(), 2);
        for received in readers.flatten() {
            for value in values(&received.unwrap()) {
                let count = counts.get_mut(value).expect("published unexpected value");
                *count = count.checked_sub(1).expect("published extra rows");
            }
        }
        assert!(
            counts.values().all(|&count| count == 0),
            "published rows missing"
        );
        return;
    }
    let mut next = expected.try_next().await.unwrap();
    let mut position = 0;
    let mut rows = 0;
    let mut nonempty_batches = 0;
    let mut largest_batch = 0;
    for received in readers.flatten() {
        let received = received.unwrap();
        nonempty_batches += usize::from(received.num_rows() > 0);
        largest_batch = largest_batch.max(received.num_rows());
        let mut offset = 0;
        while offset < received.num_rows() {
            while next
                .as_ref()
                .is_some_and(|batch| batch.num_rows() == position)
            {
                position = 0;
                next = expected.try_next().await.unwrap();
            }
            let batch = next.as_ref().expect("published extra rows");
            let count = (received.num_rows() - offset).min(batch.num_rows() - position);
            assert_eq!(received.slice(offset, count), batch.slice(position, count));
            position += count;
            offset += count;
            rows += count;
        }
    }
    while next
        .as_ref()
        .is_some_and(|batch| batch.num_rows() == position)
    {
        position = 0;
        next = expected.try_next().await.unwrap();
    }
    assert!(next.is_none(), "published rows missing");
    if let Ok(limit) = std::env::var("AXON_GUEST_MAX_BATCH_ROWS") {
        println!(
            "guest_published_batch_shape rows={rows} batches={nonempty_batches} max_batch_rows={largest_batch} parts={parts}"
        );
        assert!(nonempty_batches > 1, "expected multiple published batches");
        assert!(
            largest_batch <= limit.parse::<usize>().unwrap(),
            "published batch exceeds row limit"
        );
    }
    if let Some(expected) = expected_rows {
        assert_eq!(rows, expected, "published row count");
    }
    if std::env::var("AXON_GUEST_SCHEMA_ONLY").as_deref() == Ok("1") {
        assert_eq!((parts, rows), (1, 0));
    } else {
        assert!(rows > 0);
    }
}
