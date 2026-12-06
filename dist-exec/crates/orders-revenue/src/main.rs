//! Private single-request local process. The caller supplies a verified, immutable Delta directory.
use arrow_array::{Array, Date32Array, Int64Array, RecordBatch};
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
}

fn date32(text: &str) -> Result<i32> {
    let date = NaiveDate::parse_from_str(text, "%Y-%m-%d")?;
    if text.len() != 10 || date.year() < 1 || date.to_string() != text {
        return Err("invalid date".into());
    }
    Ok(date.to_epoch_days())
}

async fn serve(router: axum::Router) -> Result<String> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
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
    let source = object_store::local::LocalFileSystem::new_with_prefix(&req.delta_directory)?;
    let frozen = Arc::new(InMemory::new());
    let mut remaining = 8 * 1024 * 1024;
    let mut owner_entries = Vec::new();
    for number in 0..=req.delta_version {
        let key = format!("_delta_log/{number:020}.json").into();
        let log = source.get(&key).await?;
        if log.meta.size > (256 * 1024).min(remaining) {
            return Err(Refusal("LIMIT_EXCEEDED").into());
        }
        let size = log.meta.size;
        let bytes = log.bytes().await?;
        if bytes.len() as u64 != size {
            return Err(MISMATCH.into());
        }
        remaining -= bytes.len() as u64;
        owner_entries
            .push(json!({"byte_size":size,"path":key.as_ref(),"sha256":sha256_hex(&bytes)}));
        frozen.put(&key, bytes.into()).await?;
    }
    let logs = frozen.clone();
    let pin = req.delta_version;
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
        let file = source.get(&key).await?;
        if file.meta.size > remaining {
            return Err(Refusal("LIMIT_EXCEEDED").into());
        }
        if Some(file.meta.size) != u64::try_from(size).ok() {
            return Err(MISMATCH.into());
        }
        let bytes = file.bytes().await?;
        if Some(bytes.len()) != usize::try_from(size).ok() {
            return Err(MISMATCH.into());
        }
        remaining -= bytes.len() as u64;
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
    if version != pin || sha != req.active_snapshot_sha256 || manifest_sha != req.manifest_sha256 {
        return Err(MISMATCH.into());
    }
    Ok((
        frozen,
        json!({"delta_version":version,"file_count":entries.len(),"sha256":sha,"manifest_sha256":manifest_sha}),
    ))
}

fn front_door_refusal(code: &str, detail: Option<&Value>) -> Option<Refusal> {
    match (code, detail.and_then(|v| v["kind"].as_str())) {
        ("deadline_exceeded", _) => Some(Refusal("DEADLINE_EXCEEDED")),
        ("budget_exceeded" | "global_budget_exhausted", _) => Some(Refusal("LIMIT_EXCEEDED")),
        ("task_failed", Some("UnsupportedFeature")) => Some(Refusal("UNSUPPORTED_ENFORCEMENT")),
        ("task_failed", Some("ArithmeticOverflow")) => Some(TOO_LARGE),
        ("task_failed", Some("LimitExceeded")) => Some(Refusal("LIMIT_EXCEEDED")),
        _ => None,
    }
}

async fn execute(req: OrdersRevenueV1) -> Result<Value> {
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
    let root = OutputRootV3::parse("s3://private-results/attempt/")?;
    let output: Arc<dyn CommitStore> = Arc::new(MemoryCommitStore::new(Arc::new(
        axon_object_commit::clock::SystemClock,
    )));
    let leaf_secret = uuid::Uuid::new_v4().to_string();
    let coordinator_secret = uuid::Uuid::new_v4().to_string();
    let mut native = axon_native_executor::Config::new(
        leaf_secret.clone(),
        axon_scan_leaf::ObjectStoreRangeReader::new(store.clone(), TABLE),
        TABLE.into(),
    );
    native.allow_root_prefix = true; // The store itself is rooted at this invocation's Delta directory.
    native.set_concurrency(1);
    native.max_buffered_bytes = MEMORY;
    native.output = Some(axon_native_executor::OutputConfig {
        root: root.clone(),
        store: output.clone(),
    });
    let endpoint = serve(axon_native_executor::app(Arc::new(native))).await?;
    let pool = Arc::new(axon_leaf_client::LeafClient::new(
        vec![endpoint.clone()],
        leaf_secret,
        1,
    )?);
    let table_ops = Arc::new(TableOps::default());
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
            table_store: Arc::new(CountingObjectStore::new(store, table_ops.clone())),
            output: Arc::new(CountingStore::new(output.clone(), output_ops.clone())),
            authorized: root.clone(),
            executor: axon_dist_harness::Executor::Http {
                leaf_pool: pool.clone(),
                native_pool: Some(pool),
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
    let door = serve(app(FrontDoor::new(config))).await?;
    let remaining = req
        .deadline_ms
        .saturating_sub(started.elapsed().as_millis() as u64);
    if remaining == 0 {
        return Err(Refusal("DEADLINE_EXCEEDED").into());
    }
    let query = json!({"execution_id":"revenue","deadline_ms":remaining,
        "budget":{"max_scan_bytes":8388608,"max_tasks":128,"max_retries":0},
        "query":{"kind":"aggregate","spec":{"input":{"table":"orders","projection":["day","status","amount_cents"],
            "snapshot_version":req.delta_version,"predicate":[{"column":"day","op":"ge","value":{"date32":start}},
            {"column":"day","op":"lt","value":{"date32":end}},{"column":"status","op":"eq","value":req.status}]},
            "group_by":["day","amount_cents"],"aggregates":[{"func":"count_star","alias":"n"}],"partitions":1}}});
    let response = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .post(format!("{door}/v1/queries"))
        .header(COORDINATOR_SECRET_HEADER, coordinator_secret)
        .json(&query)
        .send()
        .await?;
    if !response.status().is_success() {
        let status = response.status();
        let error: axon_front_door::api::ErrorBodyV1 = response.json().await?;
        if let Some(refusal) = front_door_refusal(&error.error, error.detail.as_ref()) {
            return Err(refusal.into());
        }
        return Err(format!("front door returned {status} ({})", error.error).into());
    }
    let answer: QueryResponseV1 = response.json().await?;
    if answer.estimate.snapshot_versions != [req.delta_version] {
        return Err(MISMATCH.into());
    }
    if answer.metrics.result_rows > 1_000_000 || answer.metrics.result_bytes > MEMORY {
        return Err(TOO_LARGE.into());
    }
    let ManifestRefV1::Reduce(seal) = answer.manifest else {
        return Err("unexpected stage".into());
    };
    let (batch, _, _) = axon_dist_harness::read_reduce(output.as_ref(), &seal, &root).await?;
    Ok(
        json!({"contract":req.contract,"rows":daily(&batch)?,"delta_version":answer.estimate.snapshot_versions[0],"resolved_source":resolved_source,
        "execution_config":{"engine":"axon/dist-exec","front_door":"POST /v1/queries","executor":"POST /v3/tasks",
        "plan_digest":seal.plan_digest,"seal_sha256":seal.seal.checksum.value,"stages":answer.metrics.stages}}),
    )
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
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
    let output =
        match tokio::time::timeout(Duration::from_millis(req.deadline_ms), execute(req)).await {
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

    const LOG0: &str = "_delta_log/00000000000000000000.json";
    const LOG1: &str = "_delta_log/00000000000000000001.json";
    const FILE: &str = "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet";
    // Independent compact-JSON SHA-256 vectors for the two logs followed by the data file.
    const OWNER_MANIFEST: &str = "9bbd8122efab041c3a190806fb562ec74f9728824adf18312fac50de34bf6fdf";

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
            execute(req).await.unwrap_err().to_string(),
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
