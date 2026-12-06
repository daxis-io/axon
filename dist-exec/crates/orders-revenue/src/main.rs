//! Private single-request local process. The caller supplies a verified, immutable Delta directory.
use arrow_array::{Array, Date32Array, Int64Array, RecordBatch};
use axon_front_door::ops::{CountingObjectStore, TableOps};
use axon_front_door::{
    app, Catalog, FrontDoor, FrontDoorConfig, ManifestRefV1, PlanDefaults, PricingV1,
    QueryResponseV1, RunContext, SpendGuardV1, COORDINATOR_SECRET_HEADER,
};
use axon_object_commit::{CommitStore, CountingStore, MemoryCommitStore, OpCounts};
use axon_scan_task::v3::OutputRootV3;
use chrono::{Datelike, NaiveDate};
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
struct ResultTooLarge;
impl std::fmt::Display for ResultTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("result outside the orders contract")
    }
}
impl std::error::Error for ResultTooLarge {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OrdersRevenueV1 {
    contract: String,
    delta_directory: PathBuf,
    delta_version: u64,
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
            return Err(ResultTooLarge.into());
        }
    }
    groups
        .into_iter()
        .map(|(day, (cents, count))| {
            Ok(json!({
                "day": NaiveDate::from_epoch_days(day).ok_or("day out of range")?.to_string(),
                "total_cents": i64::try_from(cents).map_err(|_| ResultTooLarge)?.to_string(), "order_count": count
            }))
        })
        .collect()
}

async fn execute(req: OrdersRevenueV1) -> Result<Value> {
    let start = date32(&req.start_date)?;
    let end = date32(&req.end_date)?;
    if req.contract != "orders_revenue_v1"
        || req.delta_version > 15
        || req.status.len() > 4096
        || !req.delta_directory.is_absolute()
    {
        return Err("invalid parameters".into());
    }
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        &req.delta_directory,
    )?);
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
    let query = json!({"execution_id":"revenue","deadline_ms":req.deadline_ms,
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
        return Err(format!("front door returned {}", response.status()).into());
    }
    let answer: QueryResponseV1 = response.json().await?;
    if answer.estimate.snapshot_versions != [req.delta_version]
        || answer.metrics.result_rows > 1_000_000
        || answer.metrics.result_bytes > MEMORY
    {
        return Err("unexpected pin or result size".into());
    }
    let ManifestRefV1::Reduce(seal) = answer.manifest else {
        return Err("unexpected stage".into());
    };
    let (batch, _, _) = axon_dist_harness::read_reduce(output.as_ref(), &seal, &root).await?;
    Ok(
        json!({"contract":req.contract,"rows":daily(&batch)?,"delta_version":req.delta_version,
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
            if proxy.scheme() != "http" || proxy.host_str() != Some("127.0.0.1") {
                return Err("a local executor requires a loopback proxy".into());
            }
        }
    }
    let output =
        match tokio::time::timeout(Duration::from_millis(req.deadline_ms), execute(req)).await {
            Ok(Ok(result)) => result,
            Ok(Err(e)) if e.is::<ResultTooLarge>() => json!({"error":"RESULT_TOO_LARGE"}),
            Ok(Err(e)) => return Err(e),
            Err(_) => json!({"error":"DEADLINE_EXCEEDED"}),
        };
    serde_json::to_writer(io::stdout().lock(), &output)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ArrayRef;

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
            .is::<ResultTooLarge>());
    }
}
