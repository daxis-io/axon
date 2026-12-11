//! A one-machine SQL baseline. It never publishes exports or manages a VM.
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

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
    #[arg(long)]
    scratch: PathBuf,
    #[arg(long, default_value_t = oracle::DEFAULT_MEMORY_BYTES)]
    memory_bytes: usize,
    #[arg(long, default_value_t = oracle::DEFAULT_SPILL_BYTES)]
    spill_bytes: u64,
    #[arg(long, value_delimiter = ',', default_value = "1,8")]
    concurrency: Vec<u32>,
    /// Warm-requested repetitions following the first batch at each concurrency.
    #[arg(long, default_value_t = 3)]
    reps: u32,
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

pub fn persist(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut staged = tempfile::NamedTempFile::new_in(parent)?;
    staged.write_all(bytes)?;
    staged.as_file().sync_all()?;
    staged.persist_noclobber(path)?;
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

async fn measure(
    args: &Args,
    receipt: &mut Value,
    summaries: &mut Vec<Value>,
) -> Result<(), Error> {
    validate_schedule(&args.concurrency, args.reps)?;
    validate_caps(args.memory_bytes, args.spill_bytes)?;
    if let Some(endpoint) = &args.tables_s3_endpoint {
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
    let verified = Instant::now();
    let (_, pins) = fixtures::verify(
        &args.dataset,
        &args.fixture_sha256,
        store.as_ref(),
        &catalog,
    )
    .await?;
    receipt["fixture_verification_us"] = json!(verified.elapsed().as_micros() as u64);
    receipt["pins"] = json!(pins);
    let oracle = oracle::Oracle::new(
        store,
        &pins,
        &args.scratch,
        args.memory_bytes,
        args.spill_bytes,
    )
    .await?;
    let attempts = receipt["attempts"].as_array_mut().unwrap();
    for w in workloads::matrix() {
        let sql_sha256 = fixtures::sha256(w.sql.as_bytes());
        let mut reference = None;
        let start_index = attempts.len();
        for &c in &args.concurrency {
            for rep in 0..=args.reps {
                let results =
                    futures::future::join_all((0..c).map(|_| oracle.execute(w.sql, w.compare)))
                        .await;
                let mut failed = false;
                for (i, result) in results.into_iter().enumerate() {
                    let mut attempt = json!({
                        "workload": w.id, "sql_sha256": sql_sha256, "concurrency": c,
                        "rep": rep, "index": i, "phase": phase(rep), "cache_state": "unverified",
                        "timing_scope": "native_sql_stream", "durable_export_parity": "not_measured",
                    });
                    match result {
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
    let source = fixtures::SourceIdentity::current()?;
    let mut receipt = json!({
        "schema": "axon-native-baseline-attempts-v1", "fixture_sha256": args.fixture_sha256,
        "source": source, "catalog": args.catalog, "concurrency": args.concurrency,
        "warm_reps": args.reps, "memory_bytes": args.memory_bytes, "spill_bytes": args.spill_bytes,
        "attempts": [],
    });
    let mut workloads = Vec::new();
    let result = measure(&args, &mut receipt, &mut workloads).await;
    receipt["status"] = json!(if result.is_ok() {
        "completed"
    } else {
        "failed"
    });
    receipt["error"] = json!(result.as_ref().err().map(ToString::to_string));
    let bytes = serde_json::to_vec(&receipt)?;
    persist(&args.receipt, &bytes)?;
    // SSM inline stdout has a fixed limit. Keep all attempt records in the VM-local
    // receipt and return only the bounded, checksum-bound terminal summary.
    let summary = json!({
        "schema": "axon-native-baseline-summary-v1", "source": source,
        "fixture_sha256": args.fixture_sha256, "status": receipt["status"],
        "attempt_count": receipt["attempts"].as_array().unwrap().len(),
        "concurrency": receipt["concurrency"], "warm_reps": receipt["warm_reps"],
        "pins": receipt["pins"], "attempts_path": args.receipt,
        "attempts_sha256": fixtures::sha256(&bytes), "workloads": workloads,
    });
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
