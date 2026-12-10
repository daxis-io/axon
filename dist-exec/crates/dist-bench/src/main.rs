//! `axon-dist-bench`: the scorecard harness.
//!
//! - `fixtures --dir D --rows N --files F`: writes `fact` (datagen, #161) and `dim` under `D`
//!   and `D/bench-dataset.json`.
//! - `run --target local|cloudflare|aws-vm …`: runs the workload matrix (W1 W2 W3 W4 J B S O K
//!   R) through the coordinator front door at concurrency 1 (N repetitions: cold, then warm)
//!   and 8 (one batch), checks **every** run against DataFusion (a mismatch is a failure),
//!   samples every component's object operations, and writes a JSON scorecard and a markdown
//!   table. `local` reaches loopback only. `cloudflare` and `aws-vm` are the same code against a
//!   hosted target and refuse unless every hosted guard is present (they are not run in this
//!   PR).
mod fixtures;
mod metrics;
mod oracle;
mod scorecard;
mod workloads;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use axon_front_door::hosted::{
    bucket_of, check_hosted, is_loopback_url, HostedGuardInput, HostedTarget,
};
use axon_front_door::{ManifestRefV1, PricingV1, UsageV1};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_task::v3::OutputRootV3;
use clap::{Parser, Subcommand, ValueEnum};
use object_store::ObjectStore;

use fixtures::Error;
use metrics::Source;
use scorecard::{RunRecord, WorkloadSummary};

#[derive(Parser)]
#[command(about = "dist-exec scorecard harness (local by default; hosted targets are guarded)")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Target {
    Local,
    Cloudflare,
    AwsVm,
}

#[derive(clap::Args)]
struct RunArgs {
    #[arg(long, value_enum, default_value = "local")]
    target: Target,
    /// The front door's base URL (the Worker, or the coordinator directly).
    #[arg(long)]
    front_door: String,
    /// `label=kind=url` per component (kind: front-door, worker, native).
    #[arg(long = "metrics")]
    metrics: Vec<String>,
    /// The table catalog, as the front door's (`fact=…,dim=…`).
    #[arg(long, default_value = "fact=s3://tables/fact/,dim=s3://tables/dim/")]
    catalog: String,
    /// A directory standing in for the tables bucket (local), for the oracle.
    #[arg(long)]
    tables_dir: Option<PathBuf>,
    /// The S3 endpoint of the tables bucket (hosted), credentials from AWS_*.
    #[arg(long)]
    tables_s3_endpoint: Option<String>,
    /// The front door's authorized output root (results are under `<root>x/<execution>/`).
    #[arg(long, default_value = "s3://exports/bench/")]
    output_root: String,
    /// The output bucket's S3 endpoint (credentials from BENCH_OUTPUT_ACCESS_KEY_ID and
    /// BENCH_OUTPUT_SECRET_ACCESS_KEY).
    #[arg(long)]
    output_s3_endpoint: String,
    /// A separate control bucket (execution, fence and seal records, the STOP record), on the
    /// same endpoint and credentials; without it control records share the output bucket.
    #[arg(long)]
    control_bucket: Option<String>,
    #[arg(long, value_delimiter = ',', default_value = "W1,W2,W3,W4,J,B,S,O,K,R")]
    workloads: Vec<String>,
    /// Repetitions at concurrency 1 (the first is the cold run).
    #[arg(long, default_value_t = 3)]
    reps: u32,
    #[arg(long, value_delimiter = ',', default_value = "1,8")]
    concurrency: Vec<u32>,
    #[arg(long, default_value_t = 600_000)]
    deadline_ms: u64,
    #[arg(long)]
    pricing: PathBuf,
    /// `bench-dataset.json` from `fixtures`, copied into the scorecard.
    #[arg(long)]
    dataset: Option<PathBuf>,
    #[arg(long, default_value = "LOCAL/DRY-RUN")]
    label: String,
    #[arg(long)]
    json: PathBuf,
    #[arg(long)]
    markdown: PathBuf,
    /// Keep published results instead of deleting each after its check.
    #[arg(long)]
    keep_results: bool,
    /// Where the run's state (local R2, logs) is kept when a run mismatches or is retained:
    /// named in the scorecard (`evidence_dir`) in that case.
    #[arg(long)]
    evidence_dir: Option<PathBuf>,
    // The hosted guard (required for cloudflare and aws-vm).
    #[arg(long)]
    allow_hosted: bool,
    /// The spend cap in USD: required (explicitly, no default) for hosted targets; locally only
    /// when given.
    #[arg(long)]
    spend_cap_usd: Option<f64>,
    #[arg(long)]
    stop_owner: Option<String>,
    #[arg(long, value_delimiter = ',')]
    bucket_allowlist: Vec<String>,
}

#[derive(Subcommand)]
enum Command {
    /// Generate the benchmark fixtures locally.
    Fixtures {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value_t = 200_000)]
        rows: u64,
        #[arg(long, default_value_t = 8)]
        files: u64,
    },
    /// Run the scorecard.
    Run(Box<RunArgs>),
}

fn env(name: &str) -> Result<String, Error> {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("{name} must be set (it is never printed)").into())
}

/// Refuses what the target may not reach. `local`: loopback only. Hosted: every guard.
fn check_target(args: &RunArgs, catalog: &axon_front_door::Catalog) -> Result<(), String> {
    let mut urls = vec![args.front_door.clone(), args.output_s3_endpoint.clone()];
    urls.extend(
        args.metrics
            .iter()
            .filter_map(|m| Source::parse(m).ok().map(|s| s.url)),
    );
    urls.extend(args.tables_s3_endpoint.clone());
    let target = match args.target {
        Target::Local => {
            if axon_front_door::deploy::remote_proxy(&|k| std::env::var(k).ok())
                || bucket_of(&args.output_root)
                    .iter()
                    .chain(args.control_bucket.iter())
                    .any(|b| b.ends_with("--x-s3"))
            {
                return Err(
                    "refusing: --target local has hosted proxy or S3 Express egress".into(),
                );
            }
            let remote: Vec<&String> = urls.iter().filter(|u| !is_loopback_url(u)).collect();
            if !remote.is_empty() || args.tables_dir.is_none() {
                return Err(format!(
                    "refusing: --target local reaches loopback endpoints and a local table \
                     directory only (non-loopback: {})",
                    remote
                        .iter()
                        .map(|u| axon_front_door::hosted::redact(u))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            return Ok(());
        }
        Target::Cloudflare => HostedTarget::Cloudflare,
        Target::AwsVm => HostedTarget::AwsVm,
    };
    if urls.iter().any(|u| u.contains('<')) || args.output_root.contains('<') {
        return Err("refusing: the hosted target configuration still holds placeholders".into());
    }
    let mut buckets: Vec<String> = catalog.uris().filter_map(bucket_of).collect();
    buckets.extend(bucket_of(&args.output_root));
    buckets.extend(args.control_bucket.clone());
    buckets.dedup();
    let input = HostedGuardInput {
        allow_hosted: args.allow_hosted,
        spend_cap_usd: args.spend_cap_usd,
        stop_owner: args.stop_owner.clone(),
        account_id: std::env::var(target.account_env()).ok(),
        bucket_allowlist: args.bucket_allowlist.clone(),
        buckets_in_use: buckets,
    };
    match check_hosted(target, &input) {
        Ok(guard) => {
            eprintln!(
                "HOSTED RUN: target={:?} account={} spend_cap_usd={} stop_owner={} buckets={}",
                guard.target,
                guard.account,
                guard.spend_cap_usd,
                guard.stop_owner,
                guard.buckets.join(",")
            );
            Ok(())
        }
        Err(missing) => Err(format!(
            "refusing --target {}: missing {}",
            match args.target {
                Target::Cloudflare => "cloudflare",
                _ => "aws-vm",
            },
            missing.join("; ")
        )),
    }
}

fn output_store(args: &RunArgs) -> Result<Arc<dyn CommitStore>, Error> {
    let bucket = bucket_of(&args.output_root).ok_or("--output-root must be s3:// or r2://")?;
    let s3 = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(&args.output_s3_endpoint)
        .with_bucket_name(bucket)
        .with_region("auto")
        .with_access_key_id(env("BENCH_OUTPUT_ACCESS_KEY_ID")?)
        .with_secret_access_key(env("BENCH_OUTPUT_SECRET_ACCESS_KEY")?)
        .with_allow_http(is_loopback_url(&args.output_s3_endpoint))
        .build()?;
    let data: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(s3)));
    let Some(control) = &args.control_bucket else {
        return Ok(data);
    };
    let s3 = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(&args.output_s3_endpoint)
        .with_bucket_name(control)
        .with_region("auto")
        .with_access_key_id(env("BENCH_OUTPUT_ACCESS_KEY_ID")?)
        .with_secret_access_key(env("BENCH_OUTPUT_SECRET_ACCESS_KEY")?)
        .with_allow_http(is_loopback_url(&args.output_s3_endpoint))
        .build()?;
    Ok(Arc::new(axon_object_commit::SplitStore::new(
        data,
        Arc::new(ObjectStoreCommitStore::new(Arc::new(s3))) as Arc<dyn CommitStore>,
    )))
}

fn table_store(
    args: &RunArgs,
    catalog: &axon_front_door::Catalog,
) -> Result<Arc<dyn ObjectStore>, Error> {
    if let Some(dir) = &args.tables_dir {
        return Ok(Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(dir)?,
        ));
    }
    let bucket = catalog
        .uris()
        .find_map(bucket_of)
        .ok_or("the catalog names no s3:// or r2:// table")?;
    let mut builder = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
    if let Some(endpoint) = &args.tables_s3_endpoint {
        builder = builder.with_endpoint(endpoint);
    }
    Ok(Arc::new(builder.build()?))
}

/// The latest snapshot version of `uri` (the front door pins the same one at planning).
async fn latest_version(store: Arc<dyn ObjectStore>, uri: &str) -> Result<u64, Error> {
    let engine = delta_kernel_default_engine::DefaultEngineBuilder::new(store).build();
    Ok(delta_kernel::Snapshot::builder_for(uri)
        .build(&engine)?
        .version())
}

/// `query` with every input pinned to the snapshot version resolved at the start of the run (an
/// input is an object naming a `table`: the single input and both sides of a join alike), so
/// estimates and executions read exactly the versions the oracle read, however the tables move.
fn pinned_query(
    query: &serde_json::Value,
    pinned: &[(&str, String, u64)],
) -> Result<serde_json::Value, Error> {
    fn walk(
        value: &mut serde_json::Value,
        pinned: &[(&str, String, u64)],
        found: &mut usize,
    ) -> Result<(), Error> {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(serde_json::Value::String(table)) = map.get("table") {
                    let version = pinned
                        .iter()
                        .find(|(name, _, _)| name == table)
                        .map(|(_, _, v)| *v)
                        .ok_or_else(|| format!("no pinned version for table {table}"))?;
                    map.insert("snapshot_version".into(), version.into());
                    *found += 1;
                }
                for child in map.values_mut() {
                    walk(child, pinned, found)?;
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    walk(item, pinned, found)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    let mut query = query.clone();
    let mut found = 0;
    walk(&mut query, pinned, &mut found)?;
    if found == 0 {
        return Err("a workload query with no table input".into());
    }
    Ok(query)
}

/// Checks the answer is this run's: the response's execution id, the submitted one and the
/// manifest's agree, and the manifest's output root is this execution's own run root.
fn owned(
    body: &serde_json::Value,
    manifest: &ManifestRefV1,
    authorized: &OutputRootV3,
    id: &str,
) -> Result<(), String> {
    let answered = body["execution_id"].as_str().unwrap_or("");
    if answered != id || manifest.execution_id() != id {
        return Err(format!(
            "execution ids disagree: submitted {id}, answered {answered}, manifest {}",
            manifest.execution_id()
        ));
    }
    // Equality with the canonical run root (never a prefix: a descendant root can never
    // authorize reading or deleting its parent).
    let root = axon_front_door::run::execution_root(authorized, id)?;
    let published = OutputRootV3::parse(manifest.output_root())
        .map_err(|e| format!("the manifest's output root is invalid: {e}"))?;
    if published.url() != root.url() {
        return Err(format!(
            "the manifest's output root {} is not this execution's run root {}",
            published.url(),
            root.url()
        ));
    }
    Ok(())
}

/// The HTTP client: requests carry the coordinator and leaf secrets, so it never follows a
/// redirect (a redirect could hand a secret to another host).
fn client() -> Result<reqwest::Client, Error> {
    Ok(reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

/// The workloads and concurrency levels asked for, validated before anything runs.
fn validate_matrix(args: &RunArgs) -> Result<(), Error> {
    let known: Vec<&str> = workloads::matrix().iter().map(|w| w.id).collect();
    let unknown: Vec<&String> = args
        .workloads
        .iter()
        .filter(|w| !known.contains(&w.as_str()))
        .collect();
    if !unknown.is_empty() {
        return Err(format!("unknown workloads {unknown:?} (known: {known:?})").into());
    }
    if args.workloads.is_empty() || args.concurrency.is_empty() {
        return Err("at least one workload and one concurrency level".into());
    }
    if args.concurrency.contains(&0) || args.reps == 0 || args.deadline_ms == 0 {
        return Err("--concurrency, --reps and --deadline-ms must be positive".into());
    }
    Ok(())
}

/// Whether a run's objects may be deleted: only a verified publication (`200`) of this run's own
/// execution whose result matched the oracle, and never under `--keep-results`. A transport
/// error (status 0), `409` in progress, any failure, a foreign or mismatched answer: kept for
/// reconciliation.
fn cleanup_allowed(status: u16, owned: bool, oracle: &str, keep_results: bool) -> bool {
    status == 200 && owned && oracle == "identical" && !keep_results
}

/// Deletes everything under a finished execution's run root.
async fn cleanup(store: &dyn CommitStore, authorized: &OutputRootV3, id: &str) {
    // The canonical run root of a valid execution id, exactly (never another's parent).
    let Ok(root) = axon_front_door::run::execution_root(authorized, id) else {
        return;
    };
    let prefix = root.object_prefix();
    if let Ok(objects) = store.list(&prefix).await {
        for object in objects {
            let _ = store.delete(&object.key).await;
        }
    }
}

struct Ctx {
    args: RunArgs,
    client: reqwest::Client,
    sources: Vec<Source>,
    coordinator_secret: String,
    leaf_secret: String,
    output: Arc<dyn CommitStore>,
    authorized: OutputRootV3,
    pricing: PricingV1,
    spent_usd: std::sync::Mutex<f64>,
}

impl Ctx {
    async fn post(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<(u16, serde_json::Value), Error> {
        let response = self
            .client
            .post(format!(
                "{}{path}",
                self.args.front_door.trim_end_matches('/')
            ))
            .header("x-axon-coordinator-secret", &self.coordinator_secret)
            .json(body)
            .send()
            .await?;
        let status = response.status().as_u16();
        Ok((
            status,
            response.json().await.unwrap_or(serde_json::Value::Null),
        ))
    }

    /// The client-side spend cap: refuses a batch whose worst case could pass the cap.
    async fn preflight(&self, request: &serde_json::Value, n: u32) -> Result<(f64, f64), Error> {
        let (status, estimate) = self.post("/v1/estimates", request).await?;
        if status != 200 {
            return Err(format!("estimate refused ({status}): {estimate}").into());
        }
        let cost = |field: &str| {
            estimate["estimate"][field]
                .as_f64()
                .filter(|v| v.is_finite() && *v >= 0.0)
                .ok_or_else(|| format!("invalid preflight estimate: {field}"))
        };
        let usd = cost("usd")?;
        let worst = cost("worst_case_usd")?;
        if worst < usd {
            return Err("invalid preflight bound".into());
        }
        if let Some(cap) = self.args.spend_cap_usd {
            let spent = *self.spent_usd.lock().unwrap();
            if spent + worst * f64::from(n) > cap {
                return Err(format!(
                    "spend cap: {spent:.4} USD spent + {n} × {worst:.4} worst case > {cap} USD"
                )
                .into());
            }
        } else if !matches!(self.args.target, Target::Local) {
            return Err("refusing: a hosted target needs --spend-cap-usd".into());
        }
        Ok((usd, worst))
    }

    fn usage(
        &self,
        answer: &serde_json::Value,
        wall_ms: u64,
        share: &metrics::Snapshot,
    ) -> UsageV1 {
        let total = share.total();
        let wall_s = wall_ms as f64 / 1000.0;
        UsageV1 {
            worker_requests: answer["metrics"]["leaf_invocations"].as_u64().unwrap_or(0) as f64,
            // Measured Worker bytes, modelled CPU (Workers do not report CPU time locally).
            worker_cpu_ms: share.workers.table_bytes_read as f64
                / self.pricing.model.leaf_bytes_per_cpu_ms,
            do_requests: 1.0,
            do_seconds: wall_s,
            r2_class_a: (total.put + total.list) as f64,
            r2_class_b: total.get as f64,
            // A write whose outcome is unknown may have stored its bytes: priced as stored.
            r2_bytes_stored: (total.bytes_written + total.bytes_ambiguous) as f64,
            // Native executor busy time (measured) plus the coordinator awake for the run.
            container_seconds: share.native.busy_ms as f64 / 1000.0 + wall_s,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_batch(
    ctx: &Ctx,
    workload: &workloads::Workload,
    query: &serde_json::Value,
    expected: &oracle::Digest,
    concurrency: u32,
    rep: u32,
    cold: bool,
    nonce: &str,
) -> Result<Vec<RunRecord>, Error> {
    let ids: Vec<String> = (0..concurrency)
        .map(|i| format!("bench-{}-c{concurrency}-r{rep}-{i}-{nonce}", workload.id))
        .collect();
    // Every input carries the pinned snapshot version (estimates and executions alike).
    let requests: Vec<serde_json::Value> = ids
        .iter()
        .map(|id| {
            serde_json::json!({"execution_id": id, "deadline_ms": ctx.args.deadline_ms,
                "query": query})
        })
        .collect();
    let (estimate_usd, worst) = ctx.preflight(&requests[0], concurrency).await?;
    let before = metrics::snapshot(
        &ctx.client,
        &ctx.sources,
        &ctx.coordinator_secret,
        &ctx.leaf_secret,
    )
    .await;
    let answers = futures::future::join_all(requests.iter().map(|request| async move {
        let started = Instant::now();
        let answer = ctx.post("/v1/queries", request).await;
        (answer, started.elapsed().as_millis() as u64)
    }))
    .await;
    // A failed sample after the batch never loses its answers: they are recorded with their
    // usage marked unavailable (and charged at their worst-case estimate).
    let delta = match before {
        Err(e) => Err(e),
        Ok(before) => metrics::snapshot(
            &ctx.client,
            &ctx.sources,
            &ctx.coordinator_secret,
            &ctx.leaf_secret,
        )
        .await
        .and_then(|after| metrics::Snapshot::delta(&ctx.sources, &before, &after)),
    };
    let mut records = Vec::new();
    for (index, ((answer, wall_ms), id)) in answers.into_iter().zip(&ids).enumerate() {
        let (status, body, error) = match answer {
            Ok((status, body)) => (status, body, None),
            Err(e) => (0, serde_json::Value::Null, Some(e.to_string())),
        };
        let m = &body["metrics"];
        let n = |v: &serde_json::Value| v.as_u64().unwrap_or(0);
        let stages = m["stages"].as_array().cloned().unwrap_or_default();
        let share = delta
            .as_ref()
            .ok()
            .map(|d| d.share(u64::from(concurrency), index as u64));
        let (usage_status, charge) = match (&delta, share, status) {
            (Ok(_), Some(s), 200)
                if m["leaf_invocations"].is_u64() && body["execution_id"] == id.as_str() =>
            {
                (
                    "measured".to_string(),
                    ctx.pricing.cost(&ctx.usage(&body, wall_ms, &s)).total,
                )
            }
            (Err(e), _, _) => (format!("unavailable: {e}"), worst),
            _ => (
                "unavailable: incomplete execution response".to_string(),
                worst,
            ),
        };
        *ctx.spent_usd.lock().unwrap() += charge;
        let mut record = RunRecord {
            workload: workload.id.into(),
            concurrency,
            rep,
            cold,
            execution_id: id.clone(),
            status,
            oracle: "failed".into(),
            wall_ms,
            queued_ms: n(&body["queued_ms"]),
            result_rows: n(&m["result_rows"]),
            retries: stages.iter().map(|s| n(&s["retries"])).sum(),
            http_resends: stages.iter().map(|s| n(&s["http_resends"])).sum(),
            peak_accounted_bytes: n(&m["peak_accounted_bytes"]),
            peak_pool_bytes: n(&m["peak_pool_bytes"]),
            spill_count: n(&m["spill_count"]),
            spilled_bytes: n(&m["spilled_bytes"]),
            leaf_invocations: n(&m["leaf_invocations"]),
            native_invocations: n(&m["native_invocations"]),
            usage: share.unwrap_or_default(),
            usage_status,
            estimate_usd,
            estimate_worst_case_usd: worst,
            measured_usd: charge,
            error,
            retained: true,
        };
        // Only a verified publication of this run's own execution is settled and ours to clean
        // up; anything else (a transport error, 409 in progress, a failure) is kept for
        // reconciliation.
        let mut settled_and_owned = false;
        if status == 200 {
            match serde_json::from_value::<ManifestRefV1>(body["manifest"].clone()) {
                Ok(manifest) => match owned(&body, &manifest, &ctx.authorized, id) {
                    Err(e) => record.error = Some(format!("ownership: {e}")),
                    Ok(()) => {
                        settled_and_owned = true;
                        match oracle::actual(
                            ctx.output.as_ref(),
                            &manifest,
                            &ctx.authorized,
                            workload.compare,
                        )
                        .await
                        {
                            Ok(actual)
                                if oracle::compare(&actual, expected)
                                    == oracle::Verdict::Identical =>
                            {
                                record.oracle = "identical".into()
                            }
                            Ok(actual) => {
                                record.oracle = oracle::compare(&actual, expected).as_str().into();
                                record.error = Some(format!(
                                    "rows {} vs oracle {}; digest {} vs {}; types {:?} vs {:?}",
                                    actual.rows,
                                    expected.rows,
                                    actual.value,
                                    expected.value,
                                    actual.types,
                                    expected.types
                                ));
                            }
                            Err(e) => record.error = Some(format!("readback: {e}")),
                        }
                    }
                },
                Err(e) => record.error = Some(format!("manifest: {e}")),
            }
        } else if record.error.is_none() {
            record.error = Some(format!("{status}: {body}"));
        }
        if cleanup_allowed(
            status,
            settled_and_owned,
            &record.oracle,
            ctx.args.keep_results,
        ) {
            cleanup(ctx.output.as_ref(), &ctx.authorized, id).await;
            record.retained = false;
        }
        println!(
            "bench workload={} c={} rep={} status={} oracle={} rows={} wall_ms={} retries={} measured_usd={:.6}{}",
            record.workload,
            concurrency,
            rep,
            record.status,
            record.oracle,
            record.result_rows,
            record.wall_ms,
            record.retries,
            record.measured_usd,
            record.error.as_deref().map(|e| format!(" error={e}")).unwrap_or_default()
        );
        records.push(record);
    }
    Ok(records)
}

async fn run(args: RunArgs) -> Result<bool, Error> {
    let catalog = axon_front_door::Catalog::parse(&args.catalog)?;
    validate_matrix(&args)?;
    check_target(&args, &catalog)?;
    let pricing = PricingV1::from_json(&std::fs::read_to_string(&args.pricing)?)?;
    let sources = args
        .metrics
        .iter()
        .map(|m| Source::parse(m))
        .collect::<Result<Vec<_>, _>>()?;
    let tables = table_store(&args, &catalog)?;
    let mut pinned = Vec::new();
    for name in ["fact", "dim"] {
        let uri = catalog
            .uri(name)
            .ok_or(format!("the catalog has no {name} table"))?;
        pinned.push((
            name,
            uri.to_string(),
            latest_version(tables.clone(), uri).await?,
        ));
    }
    eprintln!(
        "oracle: loading {} with Delta Kernel at {:?}",
        args.catalog,
        pinned.iter().map(|p| p.2).collect::<Vec<_>>()
    );
    let oracle = oracle::Oracle::new(
        tables,
        &pinned
            .iter()
            .map(|(n, u, v)| (*n, u.as_str(), *v))
            .collect::<Vec<_>>(),
    )
    .await?;
    let ctx = Ctx {
        client: client()?,
        sources,
        coordinator_secret: env("COORDINATOR_SECRET")?,
        leaf_secret: env("LEAF_SHARED_SECRET")?,
        output: output_store(&args)?,
        authorized: OutputRootV3::parse(&args.output_root)?,
        pricing,
        spent_usd: std::sync::Mutex::new(0.0),
        args,
    };
    let nonce = format!(
        "{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis()
            % 0xffff_ffff
    );
    let started = Instant::now();
    let mut summaries: Vec<WorkloadSummary> = Vec::new();
    let mut all_runs: Vec<serde_json::Value> = Vec::new();
    let mut stopped = None;
    'workloads: for workload in workloads::matrix() {
        if !ctx.args.workloads.iter().any(|w| w == workload.id) {
            continue;
        }
        let expected = oracle.expected(workload.sql, workload.compare).await?;
        let pins: Vec<(&str, String, u64)> =
            pinned.iter().map(|(n, u, v)| (*n, u.clone(), *v)).collect();
        let query = pinned_query(&workload.query, &pins)?;
        eprintln!(
            "workload {}: oracle rows={} {}",
            workload.id, expected.rows, expected.value
        );
        let mut runs = Vec::new();
        let mut batch_wall = None;
        for &c in &ctx.args.concurrency {
            let reps = if c == 1 { ctx.args.reps } else { 1 };
            for rep in 0..reps {
                let batch_started = Instant::now();
                match run_batch(
                    &ctx,
                    &workload,
                    &query,
                    &expected,
                    c,
                    rep,
                    c == 1 && rep == 0,
                    &nonce,
                )
                .await
                {
                    Ok(records) => runs.extend(records),
                    Err(e) => {
                        eprintln!("stopping the matrix: {e}");
                        stopped = Some(e.to_string());
                        summaries.push(scorecard::summarize(
                            workload.id,
                            workload.name,
                            workload.sql,
                            expected.rows,
                            &runs,
                        ));
                        // The runs this workload finished are in runs[] too, as the summary.
                        all_runs.extend(
                            runs.iter()
                                .map(|r| serde_json::to_value(r).unwrap_or_default()),
                        );
                        break 'workloads;
                    }
                }
                if c > 1 {
                    batch_wall = Some(batch_started.elapsed().as_millis() as u64);
                }
            }
        }
        let mut summary = scorecard::summarize(
            workload.id,
            workload.name,
            workload.sql,
            expected.rows,
            &runs,
        );
        summary.concurrent_batch_wall_ms = batch_wall;
        all_runs.extend(
            runs.iter()
                .map(|r| serde_json::to_value(r).unwrap_or_default()),
        );
        summaries.push(summary);
    }
    let all_identical = stopped.is_none() && summaries.iter().all(|s| s.all_identical);
    let dataset = match &ctx.args.dataset {
        Some(path) => serde_json::from_str(&std::fs::read_to_string(path)?)?,
        None => serde_json::Value::Null,
    };
    let document = serde_json::json!({
        "schema": "axon-dist-scorecard-v1",
        "label": ctx.args.label,
        "target": match ctx.args.target { Target::Local => "local", Target::Cloudflare => "cloudflare", Target::AwsVm => "aws-vm" },
        "generated_at_ms": std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis() as u64,
        "settings": {
            "workloads": ctx.args.workloads, "reps": ctx.args.reps,
            "concurrency": ctx.args.concurrency, "deadline_ms": ctx.args.deadline_ms,
            "catalog": ctx.args.catalog, "control_bucket": ctx.args.control_bucket, "spend_cap_usd": ctx.args.spend_cap_usd, "stop_owner": ctx.args.stop_owner, "pinned_versions": pinned.iter().map(|(n, _, v)| serde_json::json!({"table": n, "version": v})).collect::<Vec<_>>(),
        },
        "dataset": dataset,
        "pricing": {"source": ctx.pricing.source, "as_of": ctx.pricing.as_of, "path": ctx.args.pricing},
        "usage_notes": [
            "Object operations and bytes are sampled from every component's /v1/metrics before and after each batch; a query's share is the batch total divided by the concurrency.",
            "Worker CPU is modelled from measured Worker table bytes (pricing.model.leaf_bytes_per_cpu_ms); Container seconds are the native executors' measured busy time plus the coordinator awake for the run.",
            "Measured runs price their share of counters. When usage is unavailable the charge is the preflight worst-case USD, including requests whose response was lost.",
        ],
        "summaries": summaries,
        "runs": all_runs,
        "stopped": stopped,
        "evidence_dir": if all_identical && !all_runs.iter().any(|r| r["retained"] == true && r["oracle"] != "identical") {
            serde_json::Value::Null
        } else {
            serde_json::json!(ctx.args.evidence_dir)
        },
        "retained_for_reconciliation": all_runs
            .iter()
            .filter(|r| r["retained"] == true && r["oracle"] != "identical")
            .map(|r| r["execution_id"].clone())
            .collect::<Vec<_>>(),
        "verdict": {"all_identical": all_identical, "failures": summaries.iter().map(|s| s.failures).sum::<usize>(), "wall_s": started.elapsed().as_secs()},
    });
    std::fs::write(&ctx.args.json, serde_json::to_string_pretty(&document)?)?;
    std::fs::write(
        &ctx.args.markdown,
        scorecard::markdown(&ctx.args.label, &summaries),
    )?;
    println!(
        "scorecard {} workloads={} all_identical={all_identical} json={} markdown={}",
        ctx.args.label,
        summaries.len(),
        ctx.args.json.display(),
        ctx.args.markdown.display()
    );
    Ok(all_identical)
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let outcome: Result<bool, Error> = match cli.command {
        Command::Fixtures { dir, rows, files } => {
            async {
                let fact = fixtures::write_fact(&dir.join("fact"), rows, files).await?;
                let dim = fixtures::write_dim(&dir.join("dim"))?;
                let dataset = serde_json::json!({"fact": fact, "dim": dim,
                "generator": "axon-dist-datagen (seed 42, Zipf key, 1% DVs) + 256-row dim"});
                std::fs::write(
                    dir.join("bench-dataset.json"),
                    serde_json::to_string_pretty(&dataset)?,
                )?;
                println!("{dataset}");
                Ok(true)
            }
            .await
        }
        Command::Run(args) => run(*args).await,
    };
    match outcome {
        Ok(true) => {}
        Ok(false) => std::process::exit(1),
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(target: Target, front_door: &str) -> RunArgs {
        RunArgs {
            target,
            front_door: front_door.into(),
            metrics: vec![],
            catalog: "fact=s3://bench-tables/fact/,dim=s3://bench-tables/dim/".into(),
            tables_dir: Some(PathBuf::from("/tmp")),
            tables_s3_endpoint: None,
            output_root: "s3://bench-out/run/".into(),
            output_s3_endpoint: "http://127.0.0.1:9/cdn-cgi/local/r2/s3".into(),
            control_bucket: None,
            workloads: vec![],
            reps: 1,
            concurrency: vec![1],
            deadline_ms: 1,
            pricing: PathBuf::new(),
            dataset: None,
            label: String::new(),
            json: PathBuf::new(),
            markdown: PathBuf::new(),
            keep_results: false,
            evidence_dir: None,
            allow_hosted: false,
            spend_cap_usd: None,
            stop_owner: None,
            bucket_allowlist: vec![],
        }
    }

    #[test]
    fn local_reaches_loopback_only_and_hosted_targets_need_every_guard() {
        let catalog = axon_front_door::Catalog::parse(
            "fact=s3://bench-tables/fact/,dim=s3://bench-tables/dim/",
        )
        .unwrap();
        assert!(check_target(
            &args(Target::Local, "http://127.0.0.1:8787/front-door"),
            &catalog
        )
        .is_ok());
        let error = check_target(
            &args(Target::Local, "https://door.example.invalid"),
            &catalog,
        )
        .unwrap_err();
        assert!(error.contains("refusing"), "{error}");
        for target in [Target::Cloudflare, Target::AwsVm] {
            // Not one guard: refused, listing all of them (the account id is read from the
            // environment, which this test does not set).
            let error =
                check_target(&args(target, "https://door.example.invalid"), &catalog).unwrap_err();
            assert!(
                error.contains("--allow-hosted") && error.contains("stop owner"),
                "{error}"
            );
            // There is no default spend cap: an absent or invalid one is refused.
            assert!(
                error.contains("explicit positive spend cap"),
                "no silent default: {error}"
            );
            let mut bad_cap = args(target, "https://door.example.invalid");
            bad_cap.spend_cap_usd = Some(0.0);
            assert!(check_target(&bad_cap, &catalog)
                .unwrap_err()
                .contains("spend cap"));
            // Every flag but the account id: still refused.
            let mut a = args(target, "https://door.example.invalid");
            a.allow_hosted = true;
            a.spend_cap_usd = Some(5.0);
            a.stop_owner = Some("ops".into());
            a.bucket_allowlist = vec!["bench-tables".into(), "bench-out".into()];
            if std::env::var(HostedTarget::Cloudflare.account_env()).is_err()
                && std::env::var(HostedTarget::AwsVm.account_env()).is_err()
            {
                let error = check_target(&a, &catalog).unwrap_err();
                assert!(error.contains("ACCOUNT_ID"), "{error}");
            }
            // Placeholders are refused before any guard.
            let mut p = args(target, "https://<FRONT_DOOR_HOST>");
            p.allow_hosted = true;
            assert!(check_target(&p, &catalog)
                .unwrap_err()
                .contains("placeholders"));
        }
    }

    #[test]
    fn every_input_is_pinned_to_the_versions_resolved_at_the_start() {
        // The tables advanced after the start (latest 9 and 4): the requests still carry the
        // versions pinned then, for every input, both join sides included.
        let pinned = vec![
            ("fact", "s3://t/fact/".to_string(), 7),
            ("dim", "s3://t/dim/".to_string(), 3),
        ];
        let mut joins = 0;
        for workload in workloads::matrix() {
            let query = pinned_query(&workload.query, &pinned).unwrap();
            let mut inputs = Vec::new();
            fn collect<'a>(v: &'a serde_json::Value, out: &mut Vec<&'a serde_json::Value>) {
                match v {
                    serde_json::Value::Object(map) => {
                        if map.contains_key("table") {
                            out.push(v);
                        }
                        map.values().for_each(|c| collect(c, out));
                    }
                    serde_json::Value::Array(items) => items.iter().for_each(|c| collect(c, out)),
                    _ => {}
                }
            }
            collect(&query, &mut inputs);
            assert!(!inputs.is_empty(), "{}", workload.id);
            for input in &inputs {
                let expected = if input["table"] == "dim" { 3 } else { 7 };
                assert_eq!(
                    input["snapshot_version"], expected,
                    "{}: {input}",
                    workload.id
                );
            }
            if inputs.len() == 2 {
                joins += 1;
            }
        }
        assert!(joins >= 3, "J, B and S pin both sides");
        // An input naming a table with no pinned version is refused.
        let unknown = serde_json::json!({"kind": "export", "spec": {"input": {"table": "other"}}});
        assert!(pinned_query(&unknown, &pinned).is_err());
    }

    #[test]
    fn an_answer_counts_only_when_every_id_and_the_run_root_are_this_executions() {
        let authorized = OutputRootV3::parse("s3://exchange/bench/").unwrap();
        let manifest = |id: &str, root: &str| -> ManifestRefV1 {
            ManifestRefV1::Export(axon_dist_harness::SealedExport {
                execution_id: id.into(),
                plan_digest: "0".repeat(64),
                stage_id: "s".into(),
                output_root: root.into(),
                schema_fingerprint: "f".into(),
                seal: axon_scan_task::v3::ObjectRefV3 {
                    key: "k".into(),
                    bytes: 1,
                    checksum: axon_scan_task::v3::ChecksumV3 {
                        algorithm: axon_scan_task::v3::ChecksumAlgorithmV3::Sha256,
                        value: "0".repeat(64),
                    },
                },
            })
        };
        let body = |id: &str| serde_json::json!({"execution_id": id});
        let ours = "s3://exchange/bench/x/q-1/";
        assert!(owned(&body("q-1"), &manifest("q-1", ours), &authorized, "q-1").is_ok());
        // Another execution's answer or manifest, or another run root: not ours.
        assert!(owned(&body("q-2"), &manifest("q-1", ours), &authorized, "q-1").is_err());
        assert!(owned(&body("q-1"), &manifest("q-2", ours), &authorized, "q-1").is_err());
        assert!(owned(
            &body("q-1"),
            &manifest("q-1", "s3://exchange/bench/x/q-10/"),
            &authorized,
            "q-1"
        )
        .is_err());
        // A descendant of the run root is not the run root: equality, never a prefix.
        assert!(owned(
            &body("q-1"),
            &manifest("q-1", "s3://exchange/bench/x/q-1/out/"),
            &authorized,
            "q-1"
        )
        .is_err());
        // Nor is the authorized root (a parent).
        assert!(owned(
            &body("q-1"),
            &manifest("q-1", "s3://exchange/bench/"),
            &authorized,
            "q-1"
        )
        .is_err());
    }

    #[test]
    fn only_verified_owned_publications_are_cleaned_up() {
        assert!(cleanup_allowed(200, true, "identical", false));
        assert!(
            !cleanup_allowed(200, true, "identical", true),
            "--keep-results"
        );
        assert!(
            !cleanup_allowed(0, false, "failed", false),
            "transport error"
        );
        assert!(!cleanup_allowed(409, false, "failed", false), "in progress");
        assert!(!cleanup_allowed(503, false, "failed", false));
        assert!(!cleanup_allowed(200, false, "failed", false), "not ours");
        assert!(
            !cleanup_allowed(200, true, "mismatch", false),
            "kept to investigate"
        );
    }

    #[tokio::test]
    async fn the_client_never_follows_a_redirect_with_a_secret() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target.local_addr().unwrap();
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = reached.clone();
        tokio::spawn(async move {
            if target.accept().await.is_ok() {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        });
        let redirector = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", redirector.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut socket, _) = redirector.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = socket.read(&mut buf).await;
            let answer = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nlocation: http://{target_addr}/v1/queries\r\n\
                 content-length: 0\r\nconnection: close\r\n\r\n"
            );
            let _ = socket.write_all(answer.as_bytes()).await;
        });
        let response = client()
            .unwrap()
            .post(format!("{url}/v1/queries"))
            .header("x-axon-coordinator-secret", "a-secret")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 307);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            !reached.load(std::sync::atomic::Ordering::SeqCst),
            "never followed"
        );
    }

    #[test]
    fn the_matrix_is_validated_before_anything_runs() {
        let mut a = args(Target::Local, "http://127.0.0.1:1");
        a.workloads = vec!["W1".into()];
        a.concurrency = vec![1, 8];
        assert!(validate_matrix(&a).is_ok());
        a.workloads = vec!["W1".into(), "W9".into()];
        assert!(validate_matrix(&a).unwrap_err().to_string().contains("W9"));
        a.workloads = vec!["W1".into()];
        a.concurrency = vec![1, 0];
        assert!(validate_matrix(&a).is_err());
        a.concurrency = vec![1];
        a.reps = 0;
        assert!(validate_matrix(&a).is_err());
    }

    #[tokio::test]
    async fn a_failed_metrics_sample_after_the_batch_keeps_the_answers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // A fake front door: the first /v1/metrics answers, later ones fail; queries are busy.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut samples = 0;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut request = Vec::new();
                let mut buf = [0u8; 8192];
                // Read the head and any declared body.
                loop {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    request.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&request).to_string();
                    if let Some(end) = text.find("\r\n\r\n") {
                        let length = text
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        if request.len() >= end + 4 + length {
                            break;
                        }
                    }
                }
                let text = String::from_utf8_lossy(&request).to_string();
                let (status, body) = if text.starts_with("GET /v1/metrics") {
                    samples += 1;
                    if samples != 2 {
                        (
                            "200 OK",
                            r#"{"table_ops":{"get":0,"put":0,"list":0,"delete":0,"bytes_read":0},"output_ops":{"get":0,"put":0,"list":0,"delete":0,"bytes_read":0,"bytes_written":0,"bytes_ambiguous":0}}"#,
                        )
                    } else {
                        ("500 Internal Server Error", "{}")
                    }
                } else if text.starts_with("POST /v1/estimates") {
                    (
                        "200 OK",
                        r#"{"estimate":{"usd":0.25,"worst_case_usd":1.25}}"#,
                    )
                } else if text.contains("-lost") {
                    continue;
                } else {
                    ("503 Service Unavailable", "{\"error\":\"busy\"}")
                };
                let answer = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(answer.as_bytes()).await;
            }
        });
        let mut run_args = args(Target::Local, &url);
        run_args.workloads = vec!["W1".into()];
        let ctx = Ctx {
            args: run_args,
            client: client().unwrap(),
            sources: vec![Source::parse(&format!("door=front-door={url}")).unwrap()],
            coordinator_secret: "coordinator".into(),
            leaf_secret: "leaf".into(),
            output: Arc::new(axon_object_commit::MemoryCommitStore::new(Arc::new(
                axon_object_commit::ManualClock::new(1),
            ))),
            authorized: OutputRootV3::parse("s3://exports/bench/").unwrap(),
            pricing: PricingV1::from_json(include_str!("../../front-door/config/pricing.json"))
                .unwrap(),
            spent_usd: std::sync::Mutex::new(0.0),
        };
        let workload = workloads::matrix()
            .into_iter()
            .find(|w| w.id == "W1")
            .unwrap();
        let expected = oracle::Digest {
            rows: 0,
            value: String::new(),
            types: vec![],
        };
        let records = run_batch(&ctx, &workload, &workload.query, &expected, 2, 0, true, "t")
            .await
            .expect("the batch's answers are kept");
        assert_eq!(records.len(), 2);
        for record in &records {
            assert_eq!(record.status, 503, "{:?}", record.error);
            assert!(
                record.usage_status.starts_with("unavailable"),
                "{}",
                record.usage_status
            );
            assert_eq!(record.measured_usd, 1.25);
            assert!(record.retained, "an unsettled run is never cleaned up");
        }
        assert_eq!(*ctx.spent_usd.lock().unwrap(), 2.5);
        let mut ctx = ctx;
        let lost = run_batch(
            &ctx,
            &workload,
            &workload.query,
            &expected,
            1,
            0,
            false,
            "lost",
        )
        .await
        .unwrap();
        assert_eq!(lost[0].status, 0);
        assert_eq!(lost[0].measured_usd, 1.25);
        assert!(lost[0].usage_status.starts_with("unavailable"));
        ctx.sources.clear();
        let records = run_batch(
            &ctx,
            &workload,
            &workload.query,
            &expected,
            1,
            0,
            false,
            "empty",
        )
        .await
        .unwrap();
        assert!(records[0].usage_status.contains("no metrics sources"));
        assert_eq!(records[0].measured_usd, 1.25);
    }
}
