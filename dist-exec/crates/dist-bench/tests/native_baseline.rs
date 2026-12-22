//! CLI controls against small generated fixtures, using local storage.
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

#[test]
fn environment_endpoint_cannot_select_native_remote_mode_or_bypass_its_tier() {
    let work = tempfile::tempdir().unwrap();
    let native = |flags: &[&str]| {
        Command::new(BIN)
            .env("AWS_ENDPOINT", "https://inherited.invalid")
            .env("AWS_ENDPOINT_URL_S3", "https://inherited.invalid")
            .arg("native-baseline")
            .args([
                "--fixture-sha256",
                &"a".repeat(64),
                "--dataset",
                "unused.json",
                "--scratch",
            ])
            .arg(work.path())
            .arg("--receipt")
            .arg(work.path().join("attempts.json"))
            .args(flags)
            .output()
            .unwrap()
    };
    let inherited = native(&["--allow-remote"]);
    assert_eq!(inherited.status.code(), Some(2));
    assert!(str::from_utf8(&inherited.stderr)
        .unwrap()
        .contains("--tables-dir"));
    let not_authorized = native(&["--tables-s3-endpoint", "https://explicit.invalid"]);
    assert_eq!(not_authorized.status.code(), Some(2));
    assert!(str::from_utf8(&not_authorized.stderr)
        .unwrap()
        .contains("--allow-remote"));
    let missing_tier = native(&[
        "--allow-remote",
        "--tables-s3-endpoint",
        "https://explicit.invalid",
    ]);
    assert_eq!(missing_tier.status.code(), Some(1));
    assert!(str::from_utf8(&missing_tier.stderr)
        .unwrap()
        .contains("--fixture-prefix"));
}

fn native_run(
    dir: &Path,
    dataset: &Path,
    fixture: &str,
    name: &str,
    flags: &[&str],
) -> (std::process::Output, Value, Value) {
    let receipt = dir.join(format!("{name}.json"));
    let output = Command::new(BIN)
        .args(["native-baseline", "--tables-dir"])
        .arg(dir)
        .arg("--dataset")
        .arg(dataset)
        .args(["--fixture-sha256", fixture, "--scratch"])
        .arg(dir)
        .arg("--receipt")
        .arg(&receipt)
        .args(flags)
        .output()
        .unwrap();
    let bytes = fs::read(receipt).unwrap_or_else(|error| panic!("{error}: {output:?}"));
    let attempts: Value = serde_json::from_slice(&bytes).unwrap();
    let stdout = str::from_utf8(&output.stdout).unwrap();
    let summary: Value =
        serde_json::from_str(stdout.trim().strip_prefix("AXON_NATIVE_RECEIPT ").unwrap()).unwrap();
    assert_eq!(summary["attempts_sha256"], sha(&bytes));
    assert_eq!(summary["source"], attempts["source"]);
    (output, attempts, summary)
}

fn rejected(
    dir: &Path,
    dataset: &Path,
    fixture: &str,
    name: &str,
    flags: &[&str],
    error: &str,
) -> Value {
    let (output, result, _) = native_run(dir, dataset, fixture, name, flags);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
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
fn tiny_w1_smoke_runs_one_cold_version_zero_attempt() {
    let work = tempfile::tempdir().unwrap();
    let dir = work.path();
    let tiny = dir.join("tiny");
    let output = Command::new(BIN)
        .args(["fixtures", "--dir"])
        .arg(&tiny)
        .args(["--rows", "4000", "--files", "2"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let dataset = tiny.join("bench-dataset.json");
    let fixture = sha(&fs::read(&dataset).unwrap());
    let flags = [
        "--tiny-w1-smoke",
        "--fixture-prefix",
        "tiny/",
        "--catalog",
        "fact=s3://axon-dist-bench-fixtures/tiny/fact/,dim=s3://axon-dist-bench-fixtures/tiny/dim/",
    ];
    let (output, attempts, summary) = native_run(dir, &dataset, &fixture, "attempts", &flags);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(summary["mode"], "tiny-w1-smoke");
    assert_eq!(summary["mode"], attempts["mode"]);
    assert_eq!(summary["status"], "completed");
    assert_eq!(summary["attempt_count"], 1);
    assert_eq!(summary["concurrency"], serde_json::json!([1]));
    assert_eq!(summary["warm_reps"], 0);
    assert_eq!(summary["pins"][0][2], 0);
    assert_eq!(summary["pins"][1][2], 0);
    let [attempt] = attempts["attempts"].as_array().unwrap().as_slice() else {
        panic!("expected one attempt: {attempts}");
    };
    assert_eq!(attempt["workload"], "W1");
    assert_eq!(attempt["phase"], "cold_requested");
    assert_eq!(attempt["cache_state"], "unverified");
    assert_eq!(attempt["concurrency"], 1);
    assert_eq!(attempt["rep"], 0);
    assert_eq!(
        summary["workloads"],
        serde_json::json!([{
            "workload": "W1", "attempted": 1, "complete": true, "digest": attempt["digest"],
            "sql_sha256": "afc9bb7162995efe8d07090cf2f56ff7f14ea509b0641298c9a6022c70a13f7f",
        }])
    );
    assert_eq!(
        attempt["digest"]["types"],
        serde_json::json!(["Int64", "Int64", "Int64"])
    );

    for (name, overrides) in [("c8", ["--concurrency", "8"]), ("warm", ["--reps", "1"])] {
        let failed = rejected(
            dir,
            &dataset,
            &fixture,
            name,
            &[flags.as_slice(), &overrides].concat(),
            "requires concurrency 1 and zero warm reps",
        );
        assert_eq!(failed["attempts"], serde_json::json!([]));
    }
    rejected(
        dir,
        &dataset,
        &fixture,
        "wrong-smoke-prefix",
        &["--tiny-w1-smoke", "--fixture-prefix", "1g/"],
        "requires --fixture-prefix tiny/",
    );
    rejected(
        dir,
        &dataset,
        &fixture,
        "matrix-zero-reps",
        &["--reps", "0"],
        "1–20 warm reps",
    );

    let fixture = move_fact_pin_to_one(&tiny, &dataset);
    let failed = rejected(
        dir,
        &dataset,
        &fixture,
        "nonzero-pin",
        &flags,
        "requires both snapshot pins at version 0",
    );
    assert_eq!(failed["attempts"], serde_json::json!([]));
}

fn move_fact_pin_to_one(tables: &Path, dataset: &Path) -> String {
    let mut manifest: Value = serde_json::from_slice(&fs::read(dataset).unwrap()).unwrap();
    let objects = manifest["objects"].as_array_mut().unwrap();
    let v0 = "fact/_delta_log/00000000000000000000.json";
    let v1 = "fact/_delta_log/00000000000000000001.json";
    let index = objects.iter().position(|o| o["key"] == v0).unwrap();
    let mut log = objects[index].clone();
    log["key"] = v1.into();
    objects.insert(index + 1, log);
    fs::copy(tables.join(v0), tables.join(v1)).unwrap();
    manifest["fact"]["snapshot_version"] = 1.into();
    let bytes = serde_json::to_vec(&manifest).unwrap();
    fs::write(dataset, &bytes).unwrap();
    sha(&bytes)
}

#[test]
fn join_focus_runs_only_j_at_c8_on_version_zero() {
    let work = tempfile::tempdir().unwrap();
    let dir = work.path();
    let tables = dir.join("1g");
    let output = Command::new(BIN)
        .args(["fixtures", "--dir"])
        .arg(&tables)
        .args(["--rows", "400", "--files", "2"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let dataset = tables.join("bench-dataset.json");
    let fixture = sha(&fs::read(&dataset).unwrap());
    let tier = [
        "--fixture-prefix",
        "1g/",
        "--catalog",
        "fact=s3://axon-dist-bench-fixtures/1g/fact/,dim=s3://axon-dist-bench-fixtures/1g/dim/",
    ];
    let mut flags = tier.to_vec();
    flags.extend([
        "--1g-j-c8-focus",
        "--memory-bytes",
        "2147483648",
        "--spill-bytes",
        "4294967296",
    ]);
    let (output, receipt, summary) = native_run(dir, &dataset, &fixture, "focus", &flags);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(receipt["mode"], "1g-j-c8-focus");
    assert_eq!(summary["mode"], receipt["mode"]);
    assert_eq!(summary["concurrency"], serde_json::json!([8]));
    assert_eq!(summary["warm_reps"], 1);
    assert_eq!(summary["memory_bytes"], 2_u64 << 30);
    assert_eq!(summary["spill_bytes"], 4_u64 << 30);
    assert_eq!(summary["pins"][0][2], 0);
    assert_eq!(summary["pins"][1][2], 0);
    assert_eq!(summary["attempt_count"], 16);
    let attempts = receipt["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 16);
    let digest = &attempts[0]["digest"];
    assert_eq!(
        digest["types"],
        serde_json::json!([
            "Int64",
            "Int64",
            "Decimal128(28, 4)",
            "Int64",
            "Int64",
            "Utf8"
        ])
    );
    assert_eq!(digest["rows"], 396);
    let sql = "343b205bc7bafa949ad29b11ff47c4c79fe37bb250791165537aa7b3693f0bac";
    for (slot, attempt) in attempts.iter().enumerate() {
        assert_eq!(attempt["workload"], "J");
        assert_eq!(attempt["sql_sha256"], sql);
        assert_eq!(attempt["concurrency"], 8);
        assert_eq!(attempt["index"], slot % 8);
        assert_eq!(attempt["rep"], slot / 8);
        assert_eq!(
            attempt["phase"],
            if slot < 8 {
                "cold_requested"
            } else {
                "warm_requested"
            }
        );
        assert_eq!(attempt["cache_state"], "unverified");
        assert_eq!(attempt["digest"], *digest);
        assert_eq!(attempt["repeat_digest_match"], true);
    }
    assert_eq!(
        summary["workloads"],
        serde_json::json!([{
            "workload": "J", "sql_sha256": sql, "digest": digest, "complete": true, "attempted": 16,
        }])
    );

    for (name, overrides) in [
        ("c1", ["--concurrency", "1"]),
        ("c1-and-c8", ["--concurrency", "1,8"]),
        ("cold-only", ["--reps", "0"]),
        ("extra-warm", ["--reps", "2"]),
    ] {
        let failed = rejected(
            dir,
            &dataset,
            &fixture,
            name,
            &[flags.as_slice(), &overrides].concat(),
            "requires concurrency 8 and one warm rep",
        );
        assert_eq!(failed["attempts"], serde_json::json!([]));
    }
    rejected(
        dir,
        &dataset,
        &fixture,
        "wrong-focus-prefix",
        &["--1g-j-c8-focus", "--fixture-prefix", "tiny/"],
        "requires --fixture-prefix 1g/",
    );
    let output = Command::new(BIN)
        .args(["native-baseline", "--tables-dir"])
        .arg(dir)
        .arg("--dataset")
        .arg(&dataset)
        .args(["--fixture-sha256", &fixture, "--scratch"])
        .arg(dir)
        .arg("--receipt")
        .arg(dir.join("conflicting-modes.json"))
        .args(["--1g-j-c8-focus", "--tiny-w1-smoke"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");

    let (output, receipt, summary) = native_run(
        dir,
        &dataset,
        &fixture,
        "matrix",
        &[tier.as_slice(), &["--concurrency", "1", "--reps", "1"]].concat(),
    );
    assert!(output.status.success(), "{output:?}");
    assert!(receipt.get("mode").is_none() && summary.get("mode").is_none());
    assert_eq!(summary["attempt_count"], 20);
    let ids: Vec<_> = summary["workloads"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| w["workload"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["W1", "W2", "W3", "W4", "J", "B", "S", "O", "K", "R"]);

    let fixture = move_fact_pin_to_one(&tables, &dataset);
    let failed = rejected(
        dir,
        &dataset,
        &fixture,
        "nonzero-focus-pin",
        &flags,
        "requires both snapshot pins at version 0",
    );
    assert_eq!(failed["attempts"], serde_json::json!([]));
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
    assert_eq!(misidentified["concurrency"], serde_json::json!([1, 8]));
    assert_eq!(misidentified["warm_reps"], 3);
    assert_eq!(misidentified["memory_bytes"], 512 << 20);
    assert_eq!(misidentified["spill_bytes"], 4_u64 << 30);
    assert!(misidentified.get("mode").is_none());
    let wrong_tier = rejected(
        dir,
        &dataset,
        &fixture,
        "wrong-tier",
        &["--fixture-prefix", "tiny/"],
        "exact fact/ and dim/",
    );
    assert_eq!(wrong_tier["attempts"], serde_json::json!([]));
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
