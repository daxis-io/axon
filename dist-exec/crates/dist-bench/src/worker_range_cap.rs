//! Qualification-only client for the existing local scan Worker.
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use axon_scan_coordinator::{Placement, ScanCoordinator, ScanRequest};
use axon_scan_task::{LeafPayloadV1, LeafResultV1, ScanTask, ScanTaskV1, TaskLimitsV2};
use base64::Engine as _;
use delta_kernel::{Expression, Predicate};
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::local::LocalFileSystem;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{fixtures, oracle, workloads::Compare, Error};

const FIXTURE_SHA: &str = "29f5fa0b90a83bba8e7d78d0126fce549235641cc35a5c9037d7a6241a69430b";
const TABLES: &str = "s3://axon-range-cap-fixtures/";
const SQL: &str = "SELECT id, bucket FROM fact WHERE id < 1024";
const CEILING: u64 = 16 << 20;
const DEADLINE_MS: u64 = 30_000;

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    tables_dir: PathBuf,
    #[arg(long)]
    scratch: PathBuf,
    /// Omit to verify the fixture, plan and DataFusion oracle without dispatching scans.
    #[arg(long)]
    worker_url: Option<url::Url>,
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "131072,327680,458752,655360,16777216"
    )]
    caps: Vec<u64>,
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(1..=20))]
    iterations: u32,
    #[arg(long)]
    receipt: PathBuf,
}

async fn prepare(args: &Args) -> Result<(ScanTaskV1, oracle::Digest, fixtures::Pins), Error> {
    let store = Arc::new(LocalFileSystem::new_with_prefix(
        args.tables_dir.canonicalize()?,
    )?);
    let fact = format!("{TABLES}fact/");
    let catalog = axon_front_door::Catalog::parse(&format!("fact={fact},dim={TABLES}dim/"))?;
    let (_, pins) = fixtures::verify(
        &args.tables_dir.join("bench-dataset.json"),
        FIXTURE_SHA,
        store.as_ref(),
        &catalog,
        "",
    )
    .await?;
    if pins.iter().any(|(_, _, version)| *version != 0) {
        return Err("both fixture snapshots must be version 0".into());
    }
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let plan = ScanCoordinator::new(fact, engine, store.clone())
        .plan_scan(ScanRequest {
            query_id: "worker-range-cap".into(),
            snapshot_version: Some(0),
            projection: vec!["id".into(), "bucket".into()],
            predicate: Some(Predicate::lt(
                Expression::column(["id"]),
                Expression::literal(1024i64),
            )),
            aggregate: None,
            output_partitions: None,
            // Keep each row group in its own task, regardless of the cap under test.
            target_task_bytes: 1,
            limits: TaskLimitsV2 {
                max_buffered_bytes: CEILING,
                max_groups: 1024,
                max_output_bytes: 1 << 20,
                deadline_ms: DEADLINE_MS,
                max_distinct_values: 1024,
            },
        })
        .await?;
    // The complete id < 1024 result is in the first group of the first file.
    let task = plan
        .tasks
        .into_iter()
        .find_map(|planned| {
            if planned.placement != Placement::Leaf {
                return None;
            }
            let ScanTask::V1(task) = planned.task else {
                return None;
            };
            let [file] = task.files.as_slice() else {
                return None;
            };
            let [group] = file.row_groups.as_slice() else {
                return None;
            };
            (file.path.strip_prefix(task.table.root_uri.as_str()) == Some("part-00000.parquet")
                && group.index == 0
                && group.first_row_index == 0
                && group.num_rows == 16_384)
                .then_some(task)
        })
        .ok_or("expected a v1 Worker task for the first projected row group")?;
    let oracle = oracle::Oracle::new(
        store,
        &pins,
        &args.scratch,
        oracle::DEFAULT_MEMORY_BYTES,
        oracle::DEFAULT_SPILL_BYTES,
    )
    .await?;
    let digest = oracle.execute(SQL, Compare::Multiset).await?.digest;
    if digest.rows == 0 {
        return Err("empty independent oracle result".into());
    }
    Ok((task, digest, pins))
}

#[derive(Deserialize)]
struct Counters {
    admitted: u64,
    table_get: u64,
    table_bytes_read: u64,
}

fn read_delta(before: Counters, after: Counters) -> Option<(u64, u64)> {
    if after.admitted.checked_sub(before.admitted) != Some(1) {
        return None;
    }
    Some((
        after.table_get.checked_sub(before.table_get)?,
        after
            .table_bytes_read
            .checked_sub(before.table_bytes_read)?,
    ))
}

struct Worker {
    client: reqwest::Client,
    url: url::Url,
    secret: String,
}

impl Worker {
    fn new(url: url::Url) -> Result<Self, Error> {
        if url.scheme() != "http"
            || url.host_str() != Some("127.0.0.1")
            || url.port().is_none()
            || url.path() != "/"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(
                "worker endpoint must be an HTTP 127.0.0.1 origin with an explicit port".into(),
            );
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(DEADLINE_MS + 5_000))
            .build()?;
        Ok(Self {
            client,
            url,
            secret: crate::env("LEAF_SHARED_SECRET")?,
        })
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, self.url.join(path).expect("fixed relative path"))
            .header("x-leaf-shared-secret", &self.secret)
    }

    async fn metrics(&self) -> Result<Counters, reqwest::Error> {
        self.request(reqwest::Method::GET, "v1/metrics")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
    }

    async fn scan(&self, payload: Vec<u8>) -> Result<reqwest::Response, reqwest::Error> {
        self.request(reqwest::Method::POST, "scan")
            .header("content-type", "application/json")
            .body(payload)
            .send()
            .await
    }

    async fn attempt(&self, task: &ScanTaskV1, expected: &oracle::Digest) -> Result<Value, Error> {
        let payload = serde_json::to_vec(task)?;
        let request_sha256 = fixtures::sha256(&payload);
        let before = self.metrics().await.ok();
        let started = Instant::now();
        let (status, body) = match self.scan(payload).await {
            Ok(response) => (Some(response.status()), response.bytes().await),
            Err(error) => (None, Err(error)),
        };
        let wall_us = started.elapsed().as_micros() as u64;
        let reads = self
            .metrics()
            .await
            .ok()
            .zip(before)
            .and_then(|(after, before)| read_delta(before, after));
        let mut record = json!({
            "request_sha256": request_sha256,
            "http_status": status.map(|status| status.as_u16()),
            "outcome": "ungraded",
            "wall_us": wall_us,
            "table_get_attempts": reads.map(|r| r.0),
            "table_completed_body_bytes": reads.map(|r| r.1),
            "worker_cpu_us": null,
        });
        // /scan serializes an admitted leaf's result, including LeafErrorV1, as HTTP 200.
        match body {
            Ok(body) if status == Some(reqwest::StatusCode::OK) => {
                match grade(task, expected, &body) {
                    Ok(result) => record.as_object_mut().unwrap().extend(result),
                    Err(error) => record["harness_error"] = json!(error.to_string()),
                }
            }
            Ok(body) => {
                record["http_body"] = json!(String::from_utf8_lossy(&body));
            }
            Err(error) => record["harness_error"] = json!(error.to_string()),
        }
        record["read_reconciliation"] =
            json!(match (reads, record["leaf_bytes_fetched"].as_u64()) {
                (Some((_, bytes)), Some(leaf)) if bytes == leaf => "reconciled",
                (Some(_), Some(_)) => "mismatch",
                _ => "unavailable",
            });
        Ok(record)
    }
}

fn grade(
    task: &ScanTaskV1,
    expected: &oracle::Digest,
    body: &[u8],
) -> Result<serde_json::Map<String, Value>, Error> {
    let result: LeafResultV1 = serde_json::from_slice(body)?;
    result.validate()?;
    if result.query_id != task.query_id
        || result.task_id != task.task_id
        || result.attempt != task.attempt
    {
        return Err("leaf result identity does not match the request".into());
    }
    let mut evidence = serde_json::Map::new();
    evidence.insert(
        "leaf_bytes_fetched".into(),
        json!(result.metrics.bytes_fetched),
    );
    match result.outcome {
        Ok(LeafPayloadV1::ArrowIpc { base64 }) => {
            let bytes = base64::engine::general_purpose::STANDARD.decode(base64)?;
            let reader = StreamReader::try_new(bytes.as_slice(), None)?;
            let mut batches = vec![RecordBatch::new_empty(reader.schema())];
            batches.extend(reader.collect::<Result<Vec<_>, _>>()?);
            let digest = oracle::digest(&batches, Compare::Multiset)?;
            evidence.insert("outcome".into(), json!("success"));
            evidence.insert(
                "typed_verdict".into(),
                json!(oracle::compare(&digest, expected).as_str()),
            );
            evidence.insert("typed_digest".into(), json!(digest));
            evidence.insert(
                "leaf_accounted_peak_bytes".into(),
                json!(result.metrics.peak_buffered_bytes),
            );
        }
        Ok(_) => return Err("expected a row projection payload".into()),
        Err(error) => {
            evidence.insert("outcome".into(), json!("refusal"));
            evidence.insert("leaf_error".into(), json!(error));
        }
    }
    Ok(evidence)
}

pub async fn run(args: Args) -> Result<bool, Error> {
    if args.caps.is_empty()
        || args.caps[0] == 0
        || args.caps.last() != Some(&CEILING)
        || !args.caps.windows(2).all(|pair| pair[0] < pair[1])
        || !args.scratch.is_dir()
    {
        return Err(
            "need an existing scratch directory and ascending positive caps ending at 16 MiB"
                .into(),
        );
    }
    let worker = args.worker_url.clone().map(Worker::new).transpose()?;
    let mut receipt = BufWriter::new(std::fs::File::create_new(&args.receipt)?);
    let (mut task, expected, pins) = prepare(&args).await?;
    let task_bytes = serde_json::to_vec(&task)?;
    let header = json!({
        "schema": "axon-worker-range-cap-v2",
        "target": "local_workerd_miniflare_r2",
        "source": fixtures::SourceIdentity::current()?,
        "fixture_sha256": FIXTURE_SHA,
        "fixture_seed": 42,
        "pins": pins,
        "task_sha256": fixtures::sha256(&task_bytes),
        "task": task,
        "sql": SQL,
        "native_oracle": expected,
        "caps_bytes": args.caps,
        "iterations": args.iterations,
    });
    serde_json::to_writer(&mut receipt, &header)?;
    writeln!(receipt)?;
    receipt.flush()?;
    if let Some(worker) = worker {
        for iteration in 1..=args.iterations {
            for &cap in &args.caps {
                task.limits.max_buffered_bytes = cap;
                let mut record = worker.attempt(&task, &expected).await?;
                record["iteration"] = json!(iteration);
                record["cap_bytes"] = json!(cap);
                serde_json::to_writer(&mut receipt, &record)?;
                writeln!(receipt)?;
                receipt.flush()?;
            }
        }
    }
    receipt.get_ref().sync_all()?;
    Ok(true)
}
