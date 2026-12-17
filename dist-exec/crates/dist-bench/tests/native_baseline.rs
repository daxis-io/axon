//! CLI controls on the same generated tiny fixture. This does not talk to a provider.
use std::path::Path;
use std::process::{Command, Output};
use std::{fs, str};

use arrow_array::{Decimal128Array, Int64Array};
use axon_dist_datagen::{Manifest, MANIFEST_NAME};
use axon_front_door::plan::{plan, Catalog, PlanDefaults, Planned};
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel_default_engine::storage::store_from_url;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use url::Url;

const BIN: &str = env!("CARGO_BIN_EXE_axon-dist-bench");

fn sha(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn baseline(dir: &Path, dataset: &Path, fixture: &str, receipt: &Path, flags: &[&str]) -> Output {
    Command::new(BIN)
        .arg("native-baseline")
        .arg("--tables-dir")
        .arg(dir)
        .arg("--dataset")
        .arg(dataset)
        .args(["--fixture-sha256", fixture])
        .arg("--scratch")
        .arg(dir)
        .arg("--receipt")
        .arg(receipt)
        .args(flags)
        .output()
        .unwrap()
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
    let output = baseline(dir, dataset, fixture, &receipt, flags);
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

fn fixtures(dir: &Path, rows: &str, files: &str) {
    let output = Command::new(BIN)
        .arg("fixtures")
        .arg("--dir")
        .arg(dir)
        .args(["--rows", rows, "--files", files])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
}

#[test]
fn wrong_identity_and_resource_caps_leave_failed_receipts() {
    let work = tempfile::tempdir().unwrap();
    let dir = work.path();
    fixtures(dir, "4000", "2");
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

const LOG: &str = "fact/_delta_log/00000000000000000000.json";
const DATASET: &str = "bench-dataset.json";

fn actions(root: &Path) -> Vec<Value> {
    fs::read_to_string(root.join(LOG))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn readback(root: &Path, dataset: &Path) -> Vec<Value> {
    let pin = sha(&fs::read(dataset).unwrap());
    let receipt = root.join("native.json");
    let output = baseline(
        root,
        dataset,
        &pin,
        &receipt,
        &["--concurrency", "1", "--reps", "1"],
    );
    assert!(output.status.success(), "{output:?}");
    let readback: Value = serde_json::from_slice(&fs::read(receipt).unwrap()).unwrap();
    assert_eq!(readback["status"], "completed");
    assert_eq!(readback["pins"][0][2], 0);
    assert_eq!(readback["pins"][1][2], 0);
    let attempts = readback["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 20);
    attempts
        .iter()
        .map(|attempt| {
            assert_eq!(attempt["repeat_digest_match"], true);
            json!([
                attempt["workload"],
                attempt["sql_sha256"],
                attempt["digest"]
            ])
        })
        .collect()
}

async fn local_filtered(url: &Url) -> Vec<(i64, i64, Option<i128>)> {
    use arrow_array::Array as _;

    let query = serde_json::from_value(json!({"kind": "export", "spec": {
        "input": {"table": "fact", "snapshot_version": 0,
            "projection": ["id", "key", "amount", "bucket"],
            "predicate": [{"column": "bucket", "op": "lt", "value": 8}]},
        "partitioning": {"scheme": "single"},
    }}))
    .unwrap();
    let store = store_from_url(url).unwrap();
    let catalog = Catalog::parse(&format!("fact={url}")).unwrap();
    let (Planned::Export { uri, request, .. }, shape) = plan(
        &query,
        "seeded-fact-filter",
        &catalog,
        &store,
        "exports/test",
        &PlanDefaults::default(),
        60_000,
    )
    .await
    .unwrap() else {
        panic!("expected a planned export");
    };
    assert_eq!(shape.snapshot_versions, [0]);
    let (batch, _) =
        axon_dist_harness::run_query_with_store(&uri, request, Default::default(), store)
            .await
            .unwrap();
    let integer = |i| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
    };
    let amount = batch
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert!(integer(3).values().iter().all(|&bucket| bucket < 8));
    let mut rows = (0..batch.num_rows())
        .map(|i| {
            (
                integer(0).value(i),
                integer(1).value(i),
                (!amount.is_null(i)).then(|| amount.value(i)),
            )
        })
        .collect::<Vec<_>>();
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn staged_seeded_fact_matches_the_legacy_fixture() {
    let work = tempfile::tempdir().unwrap();
    let fresh = work.path().join("fresh with space %");
    let second = work.path().join("second % fixture");
    let legacy = work.path().join("legacy");
    // At this density there are plain Adds, inline DVs and shared objects with multiple frames.
    for root in [&fresh, &second] {
        fixtures(root, "25000", "256");
        assert_eq!(
            fs::read_dir(root.join("fact/_delta_log")).unwrap().count(),
            1
        );
    }
    let dataset_path = fresh.join(DATASET);
    let bytes = fs::read(&dataset_path).unwrap();
    assert_eq!(fs::read(second.join(DATASET)).unwrap(), bytes);
    let mut inventory: Value = serde_json::from_slice(&bytes).unwrap();
    let manifest = Path::new("fact").join(MANIFEST_NAME);
    let oracle = fs::read(fresh.join(&manifest)).unwrap();
    assert_eq!(fs::read(second.join(&manifest)).unwrap(), oracle);
    let config = serde_json::from_slice::<Manifest>(&oracle).unwrap().config;
    fs::create_dir_all(legacy.join("fact")).unwrap();
    fs::create_dir_all(legacy.join("dim/_delta_log")).unwrap();
    let legacy_url = Url::from_directory_path(legacy.join("fact")).unwrap();
    axon_dist_datagen::generate(&legacy_url, &config)
        .await
        .unwrap();
    assert_eq!(fs::read(legacy.join(&manifest)).unwrap(), oracle);

    let new_actions = actions(&fresh);
    let old_actions = actions(&legacy);
    let action = |name: &str| {
        new_actions
            .iter()
            .find_map(|entry| entry.get(name))
            .unwrap()
    };
    assert_eq!(action("commitInfo")["operation"], "CREATE TABLE");
    assert_eq!(action("commitInfo")["timestamp"], 0);
    assert_eq!(action("metaData")["id"], old_actions[1]["metaData"]["id"]);
    assert_eq!(
        action("protocol")["readerFeatures"],
        json!(["deletionVectors"])
    );
    let writer = action("protocol")["writerFeatures"].as_array().unwrap();
    assert_eq!(writer.len(), 2);
    assert!(writer.contains(&json!("deletionVectors")) && writer.contains(&json!("invariants")));
    let new_adds = new_actions
        .iter()
        .filter_map(|a| a.get("add"))
        .collect::<Vec<_>>();
    let old_adds = old_actions
        .iter()
        .filter_map(|a| a.get("add"))
        .collect::<Vec<_>>();
    assert_eq!(new_adds.len(), 256);
    assert_eq!(new_adds.len(), old_adds.len());
    let descriptor = |add: &Value| {
        add.get("deletionVector")
            .filter(|v| !v.is_null())
            .map(|v| serde_json::from_value::<DeletionVectorDescriptor>(v.clone()).unwrap())
    };
    let mut kinds = std::collections::BTreeSet::new();
    let mut packed = std::collections::BTreeSet::new();
    let mut repeated_pack = false;
    for (new, old) in new_adds.into_iter().zip(old_adds) {
        for field in [
            "path",
            "size",
            "partitionValues",
            "modificationTime",
            "dataChange",
        ] {
            assert_eq!(new[field], old[field]);
        }
        let dv = descriptor(old);
        assert_eq!(descriptor(new), dv);
        kinds.insert(old["deletionVector"]["storageType"].as_str());
        if let Some(dv) = dv.as_ref().filter(|dv| dv.offset.is_some()) {
            repeated_pack |= !packed.insert(dv.path_or_inline_dv.clone());
        }
        let stats =
            |add: &Value| serde_json::from_str::<Value>(add["stats"].as_str().unwrap()).unwrap();
        assert_eq!(stats(new)["numRecords"], stats(old)["numRecords"]);
        assert_eq!(stats(new)["tightBounds"], dv.is_none());
    }
    assert_eq!(kinds, [None, Some("i"), Some("u")].into_iter().collect());
    assert!(repeated_pack);

    for object in inventory["objects"].as_array_mut().unwrap() {
        let key = object["key"].as_str().unwrap();
        let new = fs::read(fresh.join(key)).unwrap();
        assert_eq!(fs::read(second.join(key)).unwrap(), new, "{key}");
        if key.starts_with("dim/") {
            fs::write(legacy.join(key), &new).unwrap();
        }
        let old = fs::read(legacy.join(key)).unwrap();
        if key == LOG {
            assert_ne!(new, old);
            object["bytes"] = json!(old.len());
            object["sha256"] = json!(sha(&old));
        } else {
            assert_eq!(old, new, "{key}");
        }
    }
    let legacy_dataset = legacy.join(DATASET);
    fs::write(
        &legacy_dataset,
        serde_json::to_vec_pretty(&inventory).unwrap(),
    )
    .unwrap();
    let old = readback(&legacy, &legacy_dataset);
    let new = readback(&fresh, &dataset_path);
    assert_eq!(new, old);
    assert_eq!(
        new.iter().find(|a| a[0] == "W2").unwrap()[2]["rows"],
        24_750
    );
    let filtered = local_filtered(&Url::from_directory_path(fresh.join("fact")).unwrap()).await;
    assert!(!filtered.is_empty());
    assert_eq!(filtered, local_filtered(&legacy_url).await);
    assert_eq!(
        filtered.len(),
        serde_json::from_slice::<Manifest>(&oracle)
            .unwrap()
            .group_by_bucket
            .range(..8)
            .map(|(_, group)| group.count as usize)
            .sum::<usize>()
    );
    let crossed = rejected(
        &legacy,
        &dataset_path,
        &sha(&bytes),
        "cross-pair",
        &[],
        "fixture object ",
    );
    assert!(crossed["error"].as_str().unwrap().contains(LOG));
    assert_eq!(crossed["attempts"], json!([]));
}

#[tokio::test]
async fn first_seeded_delete_is_at_100_rows() {
    let work = tempfile::tempdir().unwrap();
    let below = work.path().join("rows99");
    let boundary = work.path().join("rows100");
    fixtures(&below, "99", "2");
    fixtures(&boundary, "100", "2");
    let manifest: Manifest =
        serde_json::from_slice(&fs::read(below.join("fact").join(MANIFEST_NAME)).unwrap()).unwrap();
    let legacy = work.path().join("legacy");
    fs::create_dir(&legacy).unwrap();
    axon_dist_datagen::generate(
        &Url::from_directory_path(&legacy).unwrap(),
        &manifest.config,
    )
    .await
    .unwrap();
    assert_eq!(
        fs::read(below.join(LOG)).unwrap(),
        fs::read(legacy.join("_delta_log/00000000000000000000.json")).unwrap()
    );
    let actions = actions(&boundary);
    let dvs = actions
        .iter()
        .filter_map(|action| action["add"].get("deletionVector"))
        .filter(|dv| !dv.is_null())
        .collect::<Vec<_>>();
    assert_eq!(dvs.len(), 1);
    assert_eq!(dvs[0]["storageType"], "i");
    assert_eq!(dvs[0]["cardinality"], 1);
    assert_eq!(
        fs::read_dir(boundary.join("fact/_delta_log"))
            .unwrap()
            .count(),
        1
    );
}
