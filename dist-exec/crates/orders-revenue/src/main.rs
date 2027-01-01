//! Private single-request local process. The caller supplies a verified, immutable Delta directory.
mod fixture_expiry;
mod handoff;
mod hosted_worker;
mod local_worker;
use arrow_array::{Array, Date32Array, Int64Array, RecordBatch};
use axon_front_door::api::{
    AggFuncV1, AggregateQueryV1, AggregateV1, CmpOpV1, ComparisonV1, InputV1, QuerySpecV1,
};
use axon_front_door::budget::RequestBudgetV1;
use axon_front_door::ops::{CountingObjectStore, TableOps};
use axon_front_door::{
    app, Catalog, FrontDoor, FrontDoorConfig, ManifestRefV1, PlanDefaults, PricingV1,
    QueryResponseV1, RunContext, SpendGuardV1, COORDINATOR_SECRET_HEADER,
};
use axon_object_commit::checksum::sha256_hex;
use axon_object_commit::{CommitStore, CountingStore, MemoryCommitStore, OpCounts};
use axon_scan_task::v3::OutputRootV3;
use chrono::{Datelike, NaiveDate};
use delta_kernel::Snapshot;
use delta_kernel_default_engine::DefaultEngineBuilder;
use hosted_worker::HostedWorker;
use local_worker::LocalWorker;
use object_store::{memory::InMemory, ObjectStoreExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::{self, Read},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const TABLE: &str = "file:///";
const MAX_SOURCE_BYTES: u64 = 8 << 20;
const MEMORY: u64 = 64 << 20;
const MAX_ROWS: usize = 10_000;

#[derive(Debug)]
struct Refusal(&'static str);
const TOO_LARGE: Refusal = Refusal("RESULT_TOO_LARGE");
const MISMATCH: Refusal = Refusal("SOURCE_IDENTITY_MISMATCH");
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Refusal {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OrdersRevenueV1 {
    contract: String,
    delta_directory: PathBuf,
    delta_version: u64,
    active_snapshot_sha256: String,
    manifest_sha256: String,
    start_date: String,
    end_date: String,
    status: String,
    deadline_ms: u64,
    #[serde(default)]
    deadline_at_ms: Option<u64>,
    #[serde(default)]
    caller_scope_sha256: Option<String>,
}

fn date32(text: &str) -> Result<i32> {
    let date = NaiveDate::parse_from_str(text, "%Y-%m-%d")?;
    if text.len() != 10 || date.year() < 1 || date.to_string() != text {
        return Err("invalid date".into());
    }
    Ok(date.to_epoch_days())
}

async fn serve(router: axum::Router, servers: &mut tokio::task::JoinSet<()>) -> Result<String> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
    let addr = listener.local_addr()?;
    servers.spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    Ok(format!("http://{addr}"))
}

// The native reducers count equal (day, cents) keys. Accumulating weighted cents in i128
// preserves DECIMAL(38,0) even when intermediate i64 sums overflow and cancel.
fn daily(batch: &RecordBatch) -> Result<Vec<Value>> {
    let col = |name| {
        batch
            .column_by_name(name)
            .filter(|a| a.null_count() == 0)
            .ok_or("invalid reduced column")
    };
    let days = col("day")?
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or("day type")?;
    let amounts = col("amount_cents")?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("amount type")?;
    let counts = col("n")?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("count type")?;
    let mut groups = BTreeMap::<i32, (i128, i64)>::new();
    for i in 0..batch.num_rows() {
        let count = counts.value(i);
        if count < 1 {
            return Err("invalid count".into());
        }
        let group = groups.entry(days.value(i)).or_default();
        group.0 = group
            .0
            .checked_add(i128::from(amounts.value(i)) * i128::from(count))
            .ok_or("sum overflow")?;
        group.1 = group.1.checked_add(count).ok_or("count overflow")?;
        if groups.len() > MAX_ROWS {
            return Err(TOO_LARGE.into());
        }
    }
    groups
        .into_iter()
        .map(|(day, (cents, count))| {
            Ok(json!({
                "day": NaiveDate::from_epoch_days(day).ok_or("day out of range")?.to_string(),
                "total_cents": i64::try_from(cents).map_err(|_| TOO_LARGE)?.to_string(), "order_count": count
            }))
        })
        .collect()
}

// Freeze the bounded log and exactly the active files it resolves. Both HTTP stages read
// this same store; pruning predicates therefore cannot hide an unauthorized active file.
async fn frozen_source(req: &OrdersRevenueV1) -> Result<(Arc<InMemory>, Value)> {
    let frozen = Arc::new(InMemory::new());
    let mut remaining = MAX_SOURCE_BYTES;
    let identity = freeze(
        &req.delta_directory,
        req.delta_version,
        &req.active_snapshot_sha256,
        &req.manifest_sha256,
        frozen.clone(),
        &mut remaining,
        None,
    )
    .await?;
    Ok((frozen, identity))
}

#[derive(Clone, Copy)]
struct ScopedBundle<'a> {
    manifest: &'a [axon_object_commit::synthetic::Entry],
    meter: &'a CountingObjectStore,
    deadline_at_ms: Option<u64>,
}

async fn freeze(
    directory: &std::path::Path,
    pin: u64,
    active_hash: &str,
    owner_hash: &str,
    frozen: Arc<dyn object_store::ObjectStore>,
    remaining: &mut u64,
    approved: Option<ScopedBundle<'_>>,
) -> Result<Value> {
    let source = object_store::local::LocalFileSystem::new_with_prefix(directory)?;
    let mut owner_entries = Vec::new();
    for number in 0..=pin {
        let key = format!("_delta_log/{number:020}.json").into();
        let bytes = bundle_object(
            directory,
            &source,
            &key,
            (256 * 1024).min(*remaining),
            None,
            approved,
        )
        .await?;
        let size = bytes.len() as u64;
        *remaining -= size;
        owner_entries
            .push(json!({"byte_size":size,"path":key.as_ref(),"sha256":sha256_hex(&bytes)}));
        frozen.put(&key, bytes.into()).await?;
    }
    let logs = frozen.clone();
    let (version, active) = tokio::task::spawn_blocking(move || -> Result<_> {
        let engine = DefaultEngineBuilder::new(logs).build();
        let snapshot = Snapshot::builder_for(TABLE)
            .at_version(pin)
            .build(&engine)?;
        let scan = snapshot.clone().scan_builder().build()?;
        let mut files = Vec::new();
        for metadata in scan.scan_metadata(&engine)? {
            files = metadata?
                .visit_scan_files(files, |files, file| files.push((file.path, file.size)))?;
            if files.len() > 32 {
                return Err(Refusal("LIMIT_EXCEEDED").into());
            }
        }
        Ok((snapshot.version(), files))
    })
    .await??;
    let mut manifest = BTreeMap::new();
    for (name, size) in active {
        // The authorized bundle format accepts flat ASCII parquet basenames only.
        if !name.ends_with(".parquet")
            || !name.as_bytes()[0].is_ascii_alphanumeric()
            || name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            || manifest.contains_key(&name)
        {
            return Err(MISMATCH.into());
        }
        let key = name.as_str().into();
        let expected = u64::try_from(size).map_err(|_| MISMATCH)?;
        let bytes = bundle_object(
            directory,
            &source,
            &key,
            *remaining,
            Some(expected),
            approved,
        )
        .await?;
        *remaining -= bytes.len() as u64;
        manifest.insert(name, (size, sha256_hex(&bytes)));
        frozen.put(&key, bytes.into()).await?;
    }
    let entries: Vec<_> = manifest
        .iter()
        .map(|(name, (size, hash))| (name, size, hash))
        .collect();
    let sha = sha256_hex(&serde_json::to_vec(&(version, &entries))?);
    // Arco's canonical manifest lists numbered logs first, then active files in path order.
    owner_entries.extend(
        entries
            .iter()
            .map(|(name, size, hash)| json!({"byte_size":size,"path":name,"sha256":hash})),
    );
    let manifest_sha = sha256_hex(&serde_json::to_vec(&owner_entries)?);
    if version != pin || sha != active_hash || manifest_sha != owner_hash {
        return Err(MISMATCH.into());
    }
    Ok(
        json!({"delta_version":version,"file_count":entries.len(),"sha256":sha,"manifest_sha256":manifest_sha}),
    )
}

async fn bundle_object(
    directory: &std::path::Path,
    source: &object_store::local::LocalFileSystem,
    key: &object_store::path::Path,
    cap: u64,
    expected: Option<u64>,
    approved: Option<ScopedBundle<'_>>,
) -> Result<bytes::Bytes> {
    if let Some(bundle) = approved {
        let entry = bundle
            .manifest
            .iter()
            .find(|entry| entry.path == key.as_ref())
            .ok_or(MISMATCH)?;
        if entry.byte_size as u64 > cap {
            return Err(Refusal("LIMIT_EXCEEDED").into());
        }
        if expected.is_some_and(|size| size != entry.byte_size as u64) {
            return Err(MISMATCH.into());
        }
        bundle.meter.reserve_read(entry.byte_size as u64)?;
        let bytes = handoff::read_scoped_object(
            directory,
            &entry.path,
            entry.byte_size,
            bundle.deadline_at_ms,
        )
        .await?;
        entry.verify(&bytes).map_err(|_| MISMATCH)?;
        return Ok(bytes.into());
    }
    let object = source.get(key).await?;
    let size = object.meta.size;
    if size > cap {
        return Err(Refusal("LIMIT_EXCEEDED").into());
    }
    if expected.is_some_and(|expected| expected != size) {
        return Err(MISMATCH.into());
    }
    let bytes = object.bytes().await?;
    if bytes.len() as u64 != size {
        return Err(MISMATCH.into());
    }
    Ok(bytes)
}

fn front_door_refusal(code: &str, detail: Option<&Value>) -> Option<Refusal> {
    match (code, detail.and_then(|v| v["kind"].as_str())) {
        ("deadline_exceeded", _) => Some(Refusal("DEADLINE_EXCEEDED")),
        ("synthetic_binding_mismatch", _) => Some(MISMATCH),
        ("budget_exceeded" | "global_budget_exhausted", _) => Some(Refusal("LIMIT_EXCEEDED")),
        ("task_failed", Some("UnsupportedFeature")) => Some(Refusal("UNSUPPORTED_ENFORCEMENT")),
        ("task_failed", Some("ArithmeticOverflow")) => Some(TOO_LARGE),
        ("task_failed", Some("LimitExceeded")) => Some(Refusal("LIMIT_EXCEEDED")),
        // The front door's STOP record is set or unreadable: nothing new is admitted.
        ("stopped" | "stop_unknown", _) => Some(Refusal("STOPPED")),
        ("hosted_not_authorized", _) => Some(hosted_worker::NOT_AUTHORIZED),
        _ => None,
    }
}

async fn loopback(
    store: Arc<dyn object_store::ObjectStore>,
    shared_meter: bool,
    table_ops: Arc<TableOps>,
    servers: &mut tokio::task::JoinSet<()>,
) -> Result<(String, String, OutputRootV3, Arc<dyn CommitStore>)> {
    let root = OutputRootV3::parse("s3://private-results/attempt/")?;
    let output: Arc<dyn CommitStore> = Arc::new(MemoryCommitStore::new(Arc::new(
        axon_object_commit::clock::SystemClock,
    )));
    let leaf_secret = uuid::Uuid::new_v4().to_string();
    let coordinator_secret = uuid::Uuid::new_v4().to_string();
    let planner_store = if shared_meter {
        store.clone()
    } else {
        Arc::new(CountingObjectStore::new(store.clone(), table_ops.clone()))
    };
    let mut native = axon_native_executor::Config::new(
        leaf_secret.clone(),
        axon_scan_leaf::ObjectStoreRangeReader::new(store, TABLE),
        TABLE.into(),
    );
    native.allow_root_prefix = true; // The store itself is rooted at this invocation's Delta directory.
    native.set_concurrency(1);
    native.max_buffered_bytes = MEMORY;
    native.output = Some(axon_native_executor::OutputConfig {
        root: root.clone(),
        store: output.clone(),
    });
    let native = Arc::new(native);
    let endpoint = serve(axon_native_executor::app(native.clone()), servers).await?;
    let pool = Arc::new(axon_leaf_client::LeafClient::new(
        vec![endpoint.clone()],
        leaf_secret.clone(),
        1,
    )?);
    let native_pool = if shared_meter {
        let native_endpoint = serve(axon_native_executor::app(native), servers).await?;
        Arc::new(axon_leaf_client::LeafClient::new(
            vec![native_endpoint],
            leaf_secret,
            1,
        )?)
    } else {
        pool.clone()
    };
    let output_ops = Arc::new(OpCounts::default());
    let config = FrontDoorConfig {
        coordinator_secret: coordinator_secret.clone(),
        catalog: Catalog::parse(&format!("orders={TABLE}"))?,
        defaults: PlanDefaults {
            max_groups: 1_000_000,
            ..Default::default()
        },
        pricing: PricingV1::from_json(include_str!("../../front-door/config/pricing.json"))?,
        guard: SpendGuardV1::from_json(include_str!(
            "../../front-door/config/spend-guard.local.json"
        ))?,
        run: RunContext {
            table_store: planner_store,
            output: Arc::new(CountingStore::new(output.clone(), output_ops.clone())),
            authorized: root.clone(),
            executor: axon_dist_harness::Executor::Http {
                leaf_pool: pool,
                native_pool: Some(native_pool),
            },
            leaf_endpoints: vec![endpoint],
            max_concurrency: 1,
            task_concurrency: 1,
            native_max_buffered_bytes: MEMORY,
            scratch_root: None,
        },
        max_running: 1,
        max_queued: 0,
        queue_wait: Duration::ZERO,
        retry_after_secs: 1,
        max_planning: 1,
        stop_poll: Duration::from_secs(1),
        table_ops,
        output_ops,
        stop_owner: None,
    };
    let door = serve(app(FrontDoor::new(config)), servers).await?;
    Ok((door, coordinator_secret, root, output))
}

/// A preprovisioned route: the snapshot and invocation are bound into the execution ID.
enum Route {
    Local(LocalWorker),
    Hosted(Box<HostedWorker>),
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn execute(req: OrdersRevenueV1, route: Option<(Route, String, String)>) -> Result<Value> {
    let started = std::time::Instant::now();
    let start = date32(&req.start_date)?;
    let end = date32(&req.end_date)?;
    if req.delta_version > 15 {
        return Err(Refusal("LIMIT_EXCEEDED").into());
    }
    if req.contract != "orders_revenue_v1"
        || req.status.len() > 4096
        || !req.delta_directory.is_absolute()
    {
        return Err("invalid parameters".into());
    }
    let (store, resolved_source) = frozen_source(&req).await?;
    let worker = route.is_some();
    let mut hosted = None;
    let mut servers = tokio::task::JoinSet::new();
    let (door, coordinator_secret, root, output, execution_id, table) = match route {
        Some((Route::Local(route), snapshot, invocation)) => {
            let id = route.execution_id(&req, &snapshot, &invocation)?;
            let (root, store) = route.output()?;
            (
                format!("http://127.0.0.1:{}/front-door", route.port),
                route.coordinator_secret,
                root,
                store,
                id,
                snapshot,
            )
        }
        Some((Route::Hosted(route), snapshot, invocation)) => {
            let id = route.execution_id(&req, &snapshot, &invocation)?;
            let (root, store) = route.output()?;
            let door = route.front_door();
            let secret = route.profile.coordinator_secret.clone();
            hosted = Some(route);
            (door, secret, root, store, id, snapshot)
        }
        None => {
            let (door, secret, root, store) =
                loopback(store, false, Arc::new(TableOps::default()), &mut servers).await?;
            (door, secret, root, store, "revenue".into(), "orders".into())
        }
    };
    let remaining = req
        .deadline_ms
        .saturating_sub(started.elapsed().as_millis() as u64);
    if remaining == 0 {
        return Err(Refusal("DEADLINE_EXCEEDED").into());
    }
    let compare = |column: &str, op, value| ComparisonV1 {
        column: column.into(),
        op,
        value,
    };
    let deadline_at_ms = hosted.as_ref().map(|r| r.deadline(&req)).transpose()?;
    let query = axon_front_door::QueryRequestV1 {
        execution_id: execution_id.clone(),
        deadline_ms: if hosted.is_some() {
            req.deadline_ms
        } else {
            remaining
        },
        deadline_at_ms,
        expected_fixture_root: None,
        budget: Some(hosted.as_ref().map_or_else(
            || RequestBudgetV1 {
                max_scan_bytes: Some(8 << 20),
                max_tasks: Some(128),
                max_retries: Some(0),
                ..Default::default()
            },
            |r| RequestBudgetV1::from(&r.profile.budget.per_execution),
        )),
        query: QuerySpecV1::Aggregate(AggregateQueryV1 {
            input: InputV1 {
                table: table.clone(),
                projection: vec!["day".into(), "status".into(), "amount_cents".into()],
                snapshot_version: Some(req.delta_version),
                target_task_bytes: None,
                predicate: vec![
                    compare("day", CmpOpV1::Ge, json!({"date32":start})),
                    compare("day", CmpOpV1::Lt, json!({"date32":end})),
                    compare("status", CmpOpV1::Eq, req.status.into()),
                ],
            },
            group_by: vec!["day".into(), "amount_cents".into()],
            aggregates: vec![AggregateV1 {
                func: AggFuncV1::CountStar,
                column: None,
                alias: "n".into(),
            }],
            partitions: 1.into(),
        }),
    };
    let path = if let Some(route) = &hosted {
        let fixture = &route.profile.fixtures[&table];
        format!("/synthetic/v1/{table}/{}/queries", fixture.manifest_sha256)
    } else {
        "/v1/queries".into()
    };
    let mut post = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .https_only(matches!(&hosted, Some(r) if r.reach == hosted_worker::Reach::Hosted))
        .build()?
        .post(format!("{door}{path}"))
        .header(COORDINATOR_SECRET_HEADER, coordinator_secret)
        .json(&query);
    if let Some(route) = &hosted {
        post = post
            .header("x-axon-synthetic-profile", &route.profile_sha256)
            .header(
                "x-axon-synthetic-expiry",
                route.profile.expires_at_ms.to_string(),
            )
            .header("x-axon-spend-cap", route.profile.spend_cap_usd.to_string())
            .header("x-axon-stop-owner", &route.profile.stop_owner);
    }
    let mut response = post.send().await?;
    let status = response.status();
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > (64 * 1024usize).saturating_sub(body.len()) {
            return Err(TOO_LARGE.into());
        }
        body.extend_from_slice(&chunk);
    }
    if !status.is_success() {
        let error: axon_front_door::api::ErrorBodyV1 = serde_json::from_slice(&body)?;
        if let Some(refusal) = front_door_refusal(&error.error, error.detail.as_ref()) {
            return Err(refusal.into());
        }
        return Err(format!("front door returned {status} ({})", error.error).into());
    }
    let answer: QueryResponseV1 = serde_json::from_slice(&body)?;
    if answer.execution_id != execution_id
        || answer.state != "published"
        || answer.estimate.snapshot_versions != [req.delta_version]
        || hosted.as_ref().is_some_and(|r| {
            answer.applied_budget.as_ref() != Some(&r.profile.budget)
                || answer.applied_stop_owner.as_deref() != Some(r.profile.stop_owner.as_str())
                || Some(answer.deadline_at_ms) != deadline_at_ms
        })
    {
        return Err(MISMATCH.into());
    }
    if answer.metrics.result_rows > 1_000_000 || answer.metrics.result_bytes > MEMORY {
        return Err(TOO_LARGE.into());
    }
    let ManifestRefV1::Reduce(seal) = answer.manifest else {
        return Err("unexpected stage".into());
    };
    if seal.execution_id != execution_id
        || seal.output_root != format!("{}x/{execution_id}/", root.url())
    {
        return Err(MISMATCH.into());
    }
    let refs = if worker {
        Some(local_worker::result_refs(output.as_ref(), &root, &seal).await?)
    } else {
        None
    };
    let (batch, _, totals) = axon_dist_harness::read_reduce(output.as_ref(), &seal, &root).await?;
    if totals.rows != answer.metrics.result_rows
        || totals.bytes != answer.metrics.result_bytes
        || totals.parts != answer.metrics.result_parts
    {
        return Err(MISMATCH.into());
    }
    let mut config = json!({"engine":"axon/dist-exec","front_door":"POST /v1/queries","executor":"POST /v3/tasks",
        "plan_digest":seal.plan_digest,"seal_sha256":seal.seal.checksum.value,"stages":answer.metrics.stages});
    if let Some(refs) = refs {
        config["worker_route"] = json!({"execution_id":execution_id,"catalog_snapshot":table,
            "partial_seal":seal.partial_seal,"final_seal":seal.seal,
            "parts":refs,
            "verified_rows":totals.rows,"verified_bytes":totals.bytes,
            "coordinator_ops":answer.coordinator_ops});
    }
    if let Some(route) = hosted {
        config["hosted_route"] = json!({
            "reach": match route.reach {
                hosted_worker::Reach::Hosted => "hosted",
                hosted_worker::Reach::LoopbackDryRun => "loopback_dry_run",
            },
            "profile_sha256": route.profile_sha256,
            "caller_scope_sha256": req.caller_scope_sha256,
            "deadline_at_ms": answer.deadline_at_ms,
            "profile_expires_at_ms": route.profile.expires_at_ms,
            "stop_owner": answer.applied_stop_owner,
            "applied_budget": answer.applied_budget,
            "manifest_sha256": route.profile.fixtures[&table].manifest_sha256,
        });
    }
    let rows = daily(&batch)?;
    if deadline_at_ms.is_some_and(|deadline| deadline <= now_ms()) {
        return Err(Refusal("DEADLINE_EXCEEDED").into());
    }
    Ok(
        json!({"contract":req.contract,"rows":rows,"delta_version":req.delta_version,
              "resolved_source":resolved_source,"execution_config":config}),
    )
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "--fixture-expire") {
        let [_, file, sha, id] = args.as_slice() else {
            return Err("expected fixture catalog, SHA-256 and execution ID".into());
        };
        return fixture_expiry::run(file, sha, id).await;
    }
    if let [mode, file, sha] = args.as_slice() {
        if mode == "--authorized-handoff" {
            return handoff::serve(file, sha).await;
        }
        if mode == "--fixture-coordinator" {
            return LocalWorker::load(file, sha)?.serve().await;
        }
    }
    if let [mode, file, sha, flags @ ..] = args.as_slice() {
        if mode == "--check-hosted-worker" {
            let allow = match flags {
                [] => false,
                [flag] if flag == "--allow-hosted" => true,
                _ => return Err("invalid profile check arguments".into()),
            };
            let route = HostedWorker::load(file, sha, allow)?;
            println!(
                "{}",
                json!({"profile_sha256":sha, "hosted":route.reach == hosted_worker::Reach::Hosted,
                "fixtures":route.profile.fixtures.keys().collect::<Vec<_>>() })
            );
            return Ok(());
        }
    }
    let mut input = Vec::new();
    io::stdin().take(65537).read_to_end(&mut input)?;
    if input.len() > 65536 {
        return Err("request too large".into());
    }
    let req: OrdersRevenueV1 = serde_json::from_slice(&input)?;
    if !(1..=10000).contains(&req.deadline_ms) {
        return Err("invalid deadline".into());
    }
    // The executor HTTP client honors proxy variables. Keep this local entrypoint loopback-only.
    for key in [
        "http_proxy",
        "HTTP_PROXY",
        "all_proxy",
        "ALL_PROXY",
        "https_proxy",
        "HTTPS_PROXY",
    ] {
        if let Some(proxy) = std::env::var_os(key) {
            let proxy = reqwest::Url::parse(proxy.to_str().ok_or("invalid proxy")?)?;
            if std::env::var("AXON_QUALIFICATION_PROXY").as_deref() != Ok("1")
                || proxy.scheme() != "http"
                || proxy.host_str() != Some("127.0.0.1")
            {
                return Err("a local executor requires a loopback proxy".into());
            }
        }
    }
    let timeout = Duration::from_millis(req.deadline_ms);
    let run = async {
        let route = match args.as_slice() {
            [] => None,
            [mode, file, sha, snapshot, invocation] if mode == "--local-worker" => Some((
                Route::Local(LocalWorker::load(file, sha)?),
                snapshot.clone(),
                invocation.clone(),
            )),
            [mode, file, sha, snapshot, invocation, rest @ ..]
                if mode == "--hosted-worker" && rest.len() <= 1 =>
            {
                let allow = match rest {
                    [] => false,
                    [flag] if flag == "--allow-hosted" => true,
                    _ => return Err("invalid hosted adapter arguments".into()),
                };
                // The base front door builds S3 stores from ambient AWS_* settings; the hosted
                // route's stores come from its profile alone.
                if std::env::vars_os().any(|(k, _)| k.to_string_lossy().starts_with("AWS_")) {
                    return Err(hosted_worker::NOT_AUTHORIZED.into());
                }
                Some((
                    Route::Hosted(Box::new(HostedWorker::load(file, sha, allow)?)),
                    snapshot.clone(),
                    invocation.clone(),
                ))
            }
            _ => return Err("invalid local adapter arguments".into()),
        };
        execute(req, route).await
    };
    let output = match tokio::time::timeout(timeout, run).await {
        Ok(Ok(result)) => result,
        Ok(Err(e)) => match e.downcast_ref::<Refusal>() {
            Some(refusal) => json!({"error":refusal.0}),
            None if matches!(
                e.downcast_ref::<delta_kernel::KernelError>(),
                Some(delta_kernel::KernelError::Unsupported(_))
            ) =>
            {
                json!({"error":"UNSUPPORTED_ENFORCEMENT"})
            }
            None => return Err(e),
        },
        Err(_) => json!({"error":"DEADLINE_EXCEEDED"}),
    };
    serde_json::to_writer(io::stdout().lock(), &output)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ArrayRef;
    use local_worker::Fixture;

    const LOG0: &str = "_delta_log/00000000000000000000.json";
    const LOG1: &str = "_delta_log/00000000000000000001.json";
    const FILE: &str = "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet";
    // Independent compact-JSON SHA-256 vectors for the two logs followed by the data file.
    const OWNER_MANIFEST: &str = "9bbd8122efab041c3a190806fb562ec74f9728824adf18312fac50de34bf6fdf";

    #[test]
    fn fixture_route_binds_snapshot_and_query_to_execution() {
        let (_dir, req) = fixture();
        let snapshot = "a".repeat(64);
        let route = LocalWorker {
            port: 1234,
            coordinator_secret: "test".into(),
            output_key: "local".into(),
            output_secret: "test".into(),
            fixtures: BTreeMap::from([(
                snapshot.clone(),
                Fixture {
                    delta_directory: req.delta_directory.clone(),
                    delta_version: req.delta_version,
                    active_snapshot_sha256: req.active_snapshot_sha256.clone(),
                    manifest_sha256: req.manifest_sha256.clone(),
                },
            )]),
        };
        let id = route.execution_id(&req, &snapshot, "call").unwrap();
        assert_eq!(id, route.execution_id(&req, &snapshot, "call").unwrap());
        assert_ne!(
            id,
            route.execution_id(&req, &snapshot, "other-call").unwrap()
        );
        let mut changed = req;
        changed.status.push('x');
        assert_ne!(id, route.execution_id(&changed, &snapshot, "call").unwrap());
        changed.manifest_sha256 = "0".repeat(64);
        assert!(route.execution_id(&changed, &snapshot, "call").is_err());
        assert!(route
            .execution_id(&changed, &"b".repeat(64), "call")
            .is_err());
    }

    fn fixture() -> (tempfile::TempDir, OrdersRevenueV1) {
        let root = tempfile::tempdir().unwrap();
        let original = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../scan-leaf/tests/data/table-without-dv-small");
        std::fs::create_dir(root.path().join("_delta_log")).unwrap();
        for name in [LOG0, FILE] {
            std::fs::copy(original.join(name), root.path().join(name)).unwrap();
        }
        std::fs::write(
            root.path().join(LOG1),
            b"{\"commitInfo\": {\"timestamp\":1}}\n",
        )
        .unwrap();
        let req = OrdersRevenueV1 {
            contract: "orders_revenue_v1".into(),
            delta_directory: root.path().into(),
            delta_version: 1,
            manifest_sha256: OWNER_MANIFEST.into(),
            active_snapshot_sha256:
                "6c10f3ba5fad2d0a18ab6b0629ff06701da822894ba1f22777d38f35f50e24f7".into(),
            start_date: "2026-01-01".into(),
            end_date: "2026-02-01".into(),
            status: "paid".into(),
            deadline_at_ms: None,
            caller_scope_sha256: None,
            deadline_ms: 10000,
        };
        (root, req)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn frozen_manifest_covers_each_commit_even_with_the_same_active_file() {
        let (root, req) = fixture();
        let (store, identity) = frozen_source(&req).await.unwrap();
        assert_eq!(identity["manifest_sha256"], OWNER_MANIFEST);
        for name in [LOG0, LOG1] {
            let path = root.path().join(name);
            let original = std::fs::read(&path).unwrap();
            // Equivalent JSON whitespace, with the same length, version and active file.
            let mut equivalent = original.clone();
            *equivalent.last_mut().unwrap() = b' ';
            std::fs::write(&path, equivalent).unwrap();
            let err = frozen_source(&req).await.unwrap_err();
            assert_eq!(err.to_string(), "SOURCE_IDENTITY_MISMATCH");
            let pinned = store
                .get(&name.into())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert_eq!(pinned.as_ref(), original);
            std::fs::write(&path, original).unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn scoped_freeze_charges_raw_bodies_and_kernel_log_reads_to_the_same_meter() {
        let (root, req) = fixture();
        let manifest = [LOG0, LOG1, FILE].map(|path| {
            let body = std::fs::read(root.path().join(path)).unwrap();
            axon_object_commit::synthetic::Entry {
                path: path.to_string(),
                byte_size: body.len(),
                sha256: sha256_hex(&body),
            }
        });
        let source_bytes = manifest
            .iter()
            .map(|entry| entry.byte_size as u64)
            .sum::<u64>();
        let ops = Arc::new(TableOps::default());
        let frozen = Arc::new(CountingObjectStore::bounded_memory(
            Arc::new(InMemory::new()),
            ops.clone(),
            MAX_SOURCE_BYTES,
        ));
        let mut remaining = MAX_SOURCE_BYTES;
        freeze(
            root.path(),
            req.delta_version,
            &req.active_snapshot_sha256,
            &req.manifest_sha256,
            frozen.clone(),
            &mut remaining,
            Some(ScopedBundle {
                manifest: &manifest,
                meter: &frozen,
                deadline_at_ms: None,
            }),
        )
        .await
        .unwrap();
        assert!(ops.snapshot().bytes_read > source_bytes);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn bundle_byte_and_version_caps_are_limit_refusals() {
        let (root, mut req) = fixture();
        let data = root.path().join(FILE);
        let size = 8 * 1024 * 1024;
        std::fs::OpenOptions::new()
            .write(true)
            .open(data)
            .unwrap()
            .set_len(size)
            .unwrap();
        let log = root.path().join(LOG0);
        let json = std::fs::read_to_string(&log)
            .unwrap()
            .replace("\"size\":548", &format!("\"size\":{size}"));
        std::fs::write(log, json).unwrap();
        assert_eq!(
            frozen_source(&req).await.unwrap_err().to_string(),
            "LIMIT_EXCEEDED"
        );
        req.delta_version = 16;
        assert_eq!(
            execute(req, None).await.unwrap_err().to_string(),
            "LIMIT_EXCEEDED"
        );
    }

    #[test]
    fn translates_only_recognized_front_door_refusals() {
        for (code, kind, expected) in [
            ("deadline_exceeded", "", Some("DEADLINE_EXCEEDED")),
            ("budget_exceeded", "", Some("LIMIT_EXCEEDED")),
            (
                "task_failed",
                "UnsupportedFeature",
                Some("UNSUPPORTED_ENFORCEMENT"),
            ),
            ("task_failed", "LimitExceeded", Some("LIMIT_EXCEEDED")),
            (
                "task_failed",
                "ArithmeticOverflow",
                Some("RESULT_TOO_LARGE"),
            ),
            ("task_failed", "Io", None),
            ("execution_failed", "", None),
            ("stopped", "", Some("STOPPED")),
            ("stop_unknown", "", Some("STOPPED")),
            ("hosted_not_authorized", "", Some("HOSTED_NOT_AUTHORIZED")),
        ] {
            assert_eq!(
                front_door_refusal(code, Some(&json!({"kind":kind}))).map(|e| e.0),
                expected
            );
        }
    }

    #[test]
    fn finalizes_counts_in_date_order_with_wide_intermediates_and_signed_bounds() {
        let batch = |days: Vec<i32>, cents: Vec<i64>, counts: Vec<i64>| {
            RecordBatch::try_from_iter([
                ("day", Arc::new(Date32Array::from(days)) as ArrayRef),
                (
                    "amount_cents",
                    Arc::new(Int64Array::from(cents)) as ArrayRef,
                ),
                ("n", Arc::new(Int64Array::from(counts)) as ArrayRef),
            ])
            .unwrap()
        };
        let result = daily(&batch(
            vec![1, 0, 1],
            vec![i64::MAX, -9, -i64::MAX],
            vec![2, 3, 2],
        ))
        .unwrap();
        assert_eq!(
            result,
            json!([
                {"day":"1970-01-01","total_cents":"-27","order_count":3},
                {"day":"1970-01-02","total_cents":"0","order_count":4},
            ])
            .as_array()
            .unwrap()
            .clone()
        );
        assert!(daily(&batch(vec![0], vec![i64::MAX], vec![2]))
            .unwrap_err()
            .is::<Refusal>());
    }
}
