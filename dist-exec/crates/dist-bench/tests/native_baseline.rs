//! CLI controls on the same generated tiny fixture. This does not talk to a provider.
use std::path::Path;
use std::process::Command;
use std::{fs, str};

use serde_json::Value;
use sha2::{Digest, Sha256};

const BIN: &str = env!("CARGO_BIN_EXE_axon-dist-bench");

fn sha(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn rejected(
    dir: &Path,
    dataset: &Path,
    fixture: &str,
    name: &str,
    flags: &[&str],
    error: &str,
) -> Value {
    let receipt = dir.join(format!("{name}.json"));
    let output = Command::new(BIN)
        .arg("native-baseline")
        .arg("--tables-dir")
        .arg(dir)
        .arg("--dataset")
        .arg(dataset)
        .args(["--fixture-sha256", fixture])
        .arg("--scratch")
        .arg(dir)
        .arg("--receipt")
        .arg(&receipt)
        .args(flags)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{:?}", output);
    let bytes = fs::read(receipt).unwrap();
    let result: Value = serde_json::from_slice(&bytes).unwrap();
    let stdout = str::from_utf8(&output.stdout).unwrap();
    let summary: Value =
        serde_json::from_str(stdout.trim().strip_prefix("AXON_NATIVE_RECEIPT ").unwrap()).unwrap();
    assert_eq!(summary["attempts_sha256"], sha(&bytes));
    assert_eq!(summary["source"], result["source"]);
    assert_eq!(result["status"], "failed");
    assert_eq!(result["fixture_sha256"], fixture);
    assert!(
        str::from_utf8(&output.stderr).unwrap().contains(error),
        "{:?}",
        output
    );
    result
}

#[test]
fn wrong_identity_and_resource_caps_leave_failed_receipts() {
    let work = tempfile::tempdir().unwrap();
    let dir = work.path();
    let output = Command::new(BIN)
        .arg("fixtures")
        .arg("--dir")
        .arg(dir)
        .args(["--rows", "4000", "--files", "2"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    let dataset = dir.join("bench-dataset.json");
    let bytes = fs::read(&dataset).unwrap();
    let fixture = sha(&bytes);
    let misidentified = rejected(
        dir,
        &dataset,
        &"0".repeat(64),
        "wrong-sha",
        &[],
        "manifest SHA-256 mismatch",
    );
    assert_eq!(misidentified["attempts"], serde_json::json!([]));
    let mut altered: Value = serde_json::from_slice(&bytes).unwrap();
    altered["fact"]["snapshot_version"] = 999.into();
    let wrong_pin = dir.join("wrong-dataset.json");
    let altered = serde_json::to_vec(&altered).unwrap();
    fs::write(&wrong_pin, &altered).unwrap();
    let unpinned = rejected(
        dir,
        &wrong_pin,
        &sha(&altered),
        "wrong-version",
        &[],
        "pinned snapshot fact/_delta_log/",
    );
    assert_eq!(unpinned["attempts"], serde_json::json!([]));

    rejected(
        dir,
        &dataset,
        &fixture,
        "c9",
        &["--concurrency", "9"],
        "unique concurrency levels",
    );
    rejected(
        dir,
        &dataset,
        &fixture,
        "zero-spill",
        &["--spill-bytes", "0"],
        "memory and spill caps",
    );
    let capped = rejected(
        dir,
        &dataset,
        &fixture,
        "memory-cap",
        &["--concurrency", "8", "--memory-bytes", "1"],
        "SQL attempt failed",
    );
    let attempts = capped["attempts"].as_array().unwrap();
    assert_eq!(
        attempts.len(),
        8,
        "retain every result from the failing c8 batch"
    );
    assert!(
        attempts.iter().any(|r| r["error"]
            .as_str()
            .is_some_and(|e| e.contains("Resources exhausted"))),
        "{attempts:?}"
    );
    assert!(attempts.iter().all(|r| r["phase"] == "cold_requested"));

    let log = dir.join("dim/_delta_log/00000000000000000000.json");
    let original = fs::read(&log).unwrap();
    let mut tampered = original.clone();
    tampered[0] ^= 1;
    fs::write(&log, tampered).unwrap();
    let rejected_log = rejected(
        dir,
        &dataset,
        &fixture,
        "changed-dim-log",
        &[],
        "fixture object SHA-256 mismatch: dim/_delta_log/00000000000000000000.json",
    );
    assert_eq!(rejected_log["attempts"], serde_json::json!([]));
    fs::write(log, original).unwrap();

    let parquet = dir.join("dim/part-00000.parquet");
    let mut content = fs::read(&parquet).unwrap();
    content[40] ^= 1;
    fs::write(parquet, &content).unwrap();
    rejected(
        dir,
        &dataset,
        &fixture,
        "changed-parquet",
        &[],
        "fixture object SHA-256 mismatch",
    );
}
