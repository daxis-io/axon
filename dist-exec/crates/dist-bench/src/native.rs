//! A one-machine SQL baseline. It never publishes exports or manages a VM.
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::{fixtures, oracle, workloads, Error};

#[derive(clap::Args)]
pub struct Args {
    #[arg(
        long,
        default_value = "fact=s3://axon-dist-bench-fixtures/fact/,dim=s3://axon-dist-bench-fixtures/dim/"
    )]
    catalog: String,
    #[arg(
        long,
        conflicts_with = "tables_s3_endpoint",
        required_unless_present = "tables_s3_endpoint"
    )]
    tables_dir: Option<PathBuf>,
    #[arg(long, requires = "allow_remote")]
    tables_s3_endpoint: Option<String>,
    /// Allow read-only fixture access over the explicitly selected HTTPS endpoint.
    #[arg(long)]
    allow_remote: bool,
    #[arg(long)]
    dataset: PathBuf,
    #[arg(long)]
    fixture_sha256: String,
    /// Trusted tier prefix within the fixture bucket (e.g. `tiny/`); required for remote reads.
    #[arg(long)]
    fixture_prefix: Option<String>,
    #[arg(long)]
    scratch: PathBuf,
    #[arg(long, default_value_t = oracle::DEFAULT_MEMORY_BYTES)]
    memory_bytes: usize,
    #[arg(long, default_value_t = oracle::DEFAULT_SPILL_BYTES)]
    spill_bytes: u64,
    /// Run only cold-requested W1 at concurrency 1 against the version-zero tiny tier.
    #[arg(long)]
    tiny_w1_smoke: bool,
    /// Run only J at concurrency 8, cold and warm, against the version-zero 1g tier.
    #[arg(long = "1g-j-c8-focus", conflicts_with = "tiny_w1_smoke")]
    join_focus: bool,
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "1,8",
        default_value_if("tiny_w1_smoke", "true", "1"),
        default_value_if("join_focus", "true", "8")
    )]
    concurrency: Vec<u32>,
    /// Warm-requested repetitions following the first batch at each concurrency.
    #[arg(
        long,
        default_value = "3",
        default_value_if("tiny_w1_smoke", "true", "0"),
        default_value_if("join_focus", "true", "1")
    )]
    reps: u32,
    /// Per-setup and per-cell deadline, including native SQL stream and digest.
    #[arg(long, default_value_t = 600_000, value_parser = clap::value_parser!(u64).range(1..=1_800_000))]
    deadline_ms: u64,
    #[arg(long)]
    receipt: PathBuf,
}

pub fn validate_schedule(concurrency: &[u32], reps: u32) -> Result<(), Error> {
    if concurrency.is_empty()
        || concurrency.iter().any(|c| !matches!(c, 1 | 8))
        || concurrency.len() > 2
        || (concurrency.len() == 2 && concurrency[0] == concurrency[1])
        || !(1..=20).contains(&reps)
    {
        return Err("use unique concurrency levels 1 and/or 8 and 1–20 warm reps".into());
    }
    Ok(())
}

pub const TINY_W1_SMOKE: &str = "tiny-w1-smoke";
const JOIN_FOCUS: &str = "1g-j-c8-focus";

pub fn validate_tiny_w1(
    concurrency: &[u32],
    reps: u32,
    fixture_prefix: Option<&str>,
) -> Result<(), Error> {
    if concurrency != [1] || reps != 0 {
        return Err("--tiny-w1-smoke requires concurrency 1 and zero warm reps".into());
    }
    if fixture_prefix != Some("tiny/") {
        return Err("--tiny-w1-smoke requires --fixture-prefix tiny/".into());
    }
    Ok(())
}

pub fn validate_tiny_pins(pins: &fixtures::Pins) -> Result<(), Error> {
    if pins.iter().any(|(_, _, version)| *version != 0) {
        return Err("--tiny-w1-smoke requires both snapshot pins at version 0".into());
    }
    Ok(())
}

fn validate_caps(memory: usize, spill: u64) -> Result<(), Error> {
    if !(1..=8 << 30).contains(&memory) || !(1..=64 << 30).contains(&spill) {
        return Err(
            "memory and spill caps must be positive and at most 8 GiB and 64 GiB respectively"
                .into(),
        );
    }
    Ok(())
}

pub fn phase(rep: u32) -> &'static str {
    if rep == 0 {
        "cold_requested"
    } else {
        "warm_requested"
    }
}

/// Check the destination before opening fixtures, and stage beside it for atomic publish.
pub fn stage_receipt(path: &Path) -> Result<(tempfile::NamedTempFile, std::fs::File), Error> {
    if path.file_name().is_none() || path.as_os_str().as_encoded_bytes().ends_with(b"/") {
        return Err("receipt destination must name a new file".into());
    }
    match path.symlink_metadata() {
        Ok(_) => {
            return Err(format!("receipt destination already exists: {}", path.display()).into())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let directory = std::fs::File::open(parent)?;
    directory.sync_all()?;
    Ok((tempfile::NamedTempFile::new_in(parent)?, directory))
}

pub fn publish_receipt(
    (mut staged, directory): (tempfile::NamedTempFile, std::fs::File),
    path: &Path,
    bytes: &[u8],
) -> Result<(), Error> {
    staged.write_all(bytes)?;
    staged.as_file().sync_all()?;
    if let Err(e) = staged.persist_noclobber(path) {
        let cause = e.error;
        let (_, retained) = e.file.keep()?;
        directory.sync_all()?;
        return Err(format!(
            "cannot publish attempt receipt: {cause}; retained at {}",
            retained.display()
        )
        .into());
    }
    directory.sync_all()?;
    Ok(())
}

async fn bounded<T>(
    deadline: tokio::time::Instant,
    future: impl std::future::Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match tokio::time::timeout_at(deadline, future).await {
        Ok(result) if tokio::time::Instant::now() < deadline => result,
        _ => Err("native deadline exceeded".into()),
    }
}

async fn measure(
    args: &Args,
    receipt: &mut Value,
    summaries: &mut Vec<Value>,
    source: &fixtures::SourceIdentity,
) -> Result<(), Error> {
    if args.tiny_w1_smoke {
        validate_tiny_w1(&args.concurrency, args.reps, args.fixture_prefix.as_deref())?;
    } else if args.join_focus {
        if args.concurrency != [8] || args.reps != 1 {
            return Err("--1g-j-c8-focus requires concurrency 8 and one warm rep".into());
        }
        if args.fixture_prefix.as_deref() != Some("1g/") {
            return Err("--1g-j-c8-focus requires --fixture-prefix 1g/".into());
        }
    } else {
        validate_schedule(&args.concurrency, args.reps)?;
    }
    validate_caps(args.memory_bytes, args.spill_bytes)?;
    if !args.scratch.is_dir() {
        return Err("native scratch must be an existing directory".into());
    }
    // No directory means table_store would build S3, including any endpoint from AWS_*.
    let remote = args.tables_dir.is_none();
    let fixture_prefix = fixtures::fixture_prefix(args.fixture_prefix.as_deref(), remote)?;
    if remote {
        if !args.allow_remote {
            return Err("native remote fixture access requires --allow-remote".into());
        }
        let endpoint = args
            .tables_s3_endpoint
            .as_deref()
            .ok_or("native remote fixture access requires an explicit --tables-s3-endpoint")?;
        source.require_clean()?;
        let url = url::Url::parse(endpoint)?;
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("native remote fixture endpoint must be credential-free HTTPS".into());
        }
    }
    let catalog = axon_front_door::Catalog::parse(&args.catalog)?;
    let store = crate::table_store(
        args.tables_dir.as_deref(),
        args.tables_s3_endpoint.as_deref(),
        &catalog,
    )?;
    let timeout = Duration::from_millis(args.deadline_ms);
    let setup_deadline = tokio::time::Instant::now() + timeout;
    let verified = Instant::now();
    let (_, pins) = bounded(
        setup_deadline,
        fixtures::verify(
            &args.dataset,
            &args.fixture_sha256,
            store.as_ref(),
            &catalog,
            fixture_prefix,
        ),
    )
    .await?;
    if args.tiny_w1_smoke {
        validate_tiny_pins(&pins)?;
    }
    if args.join_focus && pins.iter().any(|(_, _, version)| *version != 0) {
        return Err("--1g-j-c8-focus requires both snapshot pins at version 0".into());
    }
    receipt["fixture_verification_us"] = json!(verified.elapsed().as_micros() as u64);
    receipt["pins"] = json!(pins);
    let oracle = bounded(
        setup_deadline,
        oracle::Oracle::new(
            store,
            &pins,
            &args.scratch,
            args.memory_bytes,
            args.spill_bytes,
        ),
    )
    .await?;
    let attempts = receipt["attempts"].as_array_mut().unwrap();
    for w in workloads::matrix()
        .into_iter()
        .filter(|w| (!args.tiny_w1_smoke || w.id == "W1") && (!args.join_focus || w.id == "J"))
    {
        let sql_sha256 = fixtures::sha256(w.sql.as_bytes());
        let mut reference = None;
        let start_index = attempts.len();
        for &c in &args.concurrency {
            for rep in 0..=args.reps {
                let deadline = tokio::time::Instant::now() + timeout;
                let results = futures::future::join_all((0..c).map(|_| {
                    let oracle = oracle.clone();
                    tokio::spawn(async move {
                        bounded(deadline, oracle.execute(w.sql, w.compare)).await
                    })
                }))
                .await;
                let mut failed = false;
                for (i, result) in results.into_iter().enumerate() {
                    let mut attempt = json!({
                        "workload": w.id, "sql_sha256": sql_sha256, "concurrency": c,
                        "rep": rep, "index": i, "phase": phase(rep), "cache_state": "unverified",
                        "timing_scope": "native_sql_stream", "durable_export_parity": "not_measured",
                    });
                    match result.map_err(|e| -> Error { e.into() }).and_then(|r| r) {
                        Err(e) => {
                            failed = true;
                            attempt["error"] = json!(e.to_string());
                        }
                        Ok(result) => {
                            let expected = reference.get_or_insert_with(|| result.digest.clone());
                            let matches = oracle::compare(&result.digest, expected)
                                == oracle::Verdict::Identical;
                            failed |= !matches;
                            attempt["digest"] = json!(result.digest);
                            attempt["query_only_us"] = json!(result.query_time.as_micros() as u64);
                            attempt["digest_us"] = json!(result.digest_time.as_micros() as u64);
                            attempt["stream_wall_us"] =
                                json!(result.stream_wall.as_micros() as u64);
                            attempt["repeat_digest_match"] = json!(matches);
                        }
                    }
                    attempts.push(attempt);
                }
                if failed {
                    summaries.push(
                        json!({"workload": w.id, "sql_sha256": sql_sha256, "digest": reference,
                        "attempted": attempts.len() - start_index, "complete": false}),
                    );
                    return Err(format!(
                        "{} c{c} rep {rep}: SQL attempt failed or results differed",
                        w.id
                    )
                    .into());
                }
            }
        }
        summaries.push(
            json!({"workload": w.id, "sql_sha256": sql_sha256, "digest": reference,
            "attempted": attempts.len() - start_index, "complete": true}),
        );
    }
    Ok(())
}

pub async fn run(args: Args) -> Result<bool, Error> {
    let staged = stage_receipt(&args.receipt)?;
    let source = fixtures::SourceIdentity::current()?;
    let mut receipt = json!({
        "schema": "axon-native-baseline-attempts-v1", "fixture_sha256": args.fixture_sha256,
        "source": source, "catalog": args.catalog, "fixture_prefix": args.fixture_prefix,
        "concurrency": args.concurrency,
        "warm_reps": args.reps, "memory_bytes": args.memory_bytes, "spill_bytes": args.spill_bytes,
        "deadline_ms": args.deadline_ms, "attempts": [],
    });
    if args.tiny_w1_smoke {
        receipt["mode"] = json!(TINY_W1_SMOKE);
    } else if args.join_focus {
        receipt["mode"] = json!(JOIN_FOCUS);
    }
    let mut workloads = Vec::new();
    let result = measure(&args, &mut receipt, &mut workloads, &source).await;
    receipt["status"] = json!(if result.is_ok() {
        "completed"
    } else {
        "failed"
    });
    receipt["error"] = json!(result.as_ref().err().map(ToString::to_string));
    let bytes = serde_json::to_vec(&receipt)?;
    publish_receipt(staged, &args.receipt, &bytes)?;
    // SSM inline stdout has a fixed limit. Keep all attempt records in the VM-local
    // receipt and return only the bounded, checksum-bound terminal summary.
    let mut summary = json!({
        "schema": "axon-native-baseline-summary-v1", "source": source,
        "fixture_sha256": args.fixture_sha256, "status": receipt["status"],
        "fixture_prefix": receipt["fixture_prefix"],
        "attempt_count": receipt["attempts"].as_array().unwrap().len(),
        "concurrency": receipt["concurrency"], "warm_reps": receipt["warm_reps"],
        "deadline_ms": args.deadline_ms,
        "pins": receipt["pins"], "attempts_path": args.receipt,
        "attempts_sha256": fixtures::sha256(&bytes), "workloads": workloads,
    });
    if let Some(mode) = receipt.get("mode") {
        summary["mode"] = mode.clone();
    }
    if args.join_focus {
        summary["memory_bytes"] = receipt["memory_bytes"].clone();
        summary["spill_bytes"] = receipt["spill_bytes"].clone();
    }
    let line = serde_json::to_string(&summary)?;
    if line.len() > 16_384 {
        return Err("native receipt summary exceeded its transport bound".into());
    }
    println!("AXON_NATIVE_RECEIPT {line}");
    if let Err(e) = result {
        eprintln!("native baseline: {e}");
        return Ok(false);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn deadlines_fail_pending_and_overdue_work() {
        let expired = tokio::time::Instant::now() - Duration::from_millis(1);
        let overdue = bounded(expired, async { Ok(42) }).await.unwrap_err();
        assert_eq!(overdue.to_string(), "native deadline exceeded");
        let pending = bounded::<()>(expired, std::future::pending())
            .await
            .unwrap_err();
        assert_eq!(pending.to_string(), "native deadline exceeded");
    }

    #[test]
    fn receipt_preflight_refuses_existing_or_missing_parent() {
        let dir = tempfile::tempdir().unwrap();
        let receipt = dir.path().join("receipt");
        assert!(stage_receipt(&receipt).is_ok());
        std::fs::write(&receipt, b"previous").unwrap();
        assert!(stage_receipt(&receipt).is_err());
        assert_eq!(std::fs::read(&receipt).unwrap(), b"previous");
        assert!(stage_receipt(&dir.path().join("missing/receipt")).is_err());
    }

    #[test]
    fn caps_reject_unbounded_configurations() {
        assert!(validate_caps(1, 1).is_ok());
        assert!(validate_caps(0, 1).is_err());
        assert!(validate_caps(1, 0).is_err());
        assert!(validate_caps(8 << 30, 64 << 30).is_ok());
        assert!(validate_caps((8 << 30) + 1, 1).is_err());
        assert!(validate_schedule(&[1, 8], 1).is_ok());
        assert!(validate_schedule(&[9], 1).is_err());
        assert!(validate_schedule(&[1, 1], 1).is_err());
    }
}
