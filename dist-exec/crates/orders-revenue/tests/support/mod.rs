use axon_object_commit::{checksum::sha256_hex, synthetic};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

pub const QUERY_BEARER: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

pub fn private_dir() -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
}

pub fn hosted_fixture(dir: &Path) -> io::Result<(Value, BTreeMap<&'static str, String>)> {
    let guard = dir.join("guard.json");
    std::fs::write(
        &guard,
        include_str!("../../../front-door/config/spend-guard.local.json"),
    )?;
    let pricing = dir.join("pricing.json");
    std::fs::write(
        &pricing,
        include_str!("../../../front-door/config/pricing.json"),
    )?;
    let file_hash = sha256_hex(b"x");
    let manifest_json = json!([
        {"byte_size":1,"path":"_delta_log/00000000000000000000.json","sha256":file_hash},
        {"byte_size":1,"path":"a.parquet","sha256":file_hash}
    ])
    .to_string();
    let manifest_sha256 = sha256_hex(manifest_json.as_bytes());
    let table_uri = format!(
        "r2://tables/{}{manifest_sha256}/{}/",
        synthetic::NAMESPACE,
        "b".repeat(64)
    );
    let output_root = format!("file://{}/", dir.display());
    let profile = json!({
        "port": 0,
        "bearer_sha256": sha256_hex(QUERY_BEARER.as_bytes()),
        "source_directory": dir.join("missing-source"),
        "manifest_json": manifest_json,
        "binding": {
            "execution_id": "a".repeat(64),
            "enforcement_owner": "owner",
            "scope_id": "scope",
            "policy_decision_id": "policy",
            "resource": {
                "connection_id": "connection",
                "provider_namespace": "tables",
                "provider_object_id": "fixture"
            },
            "table_uri": table_uri,
            "delta_version": 0,
            "active_snapshot_sha256": sha256_hex(json!([0, [["a.parquet", 1, file_hash]]]).to_string().as_bytes()),
            "manifest_sha256": manifest_sha256
        },
        "deadline_at_ms": SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64 + 60_000,
        "max_scan_bytes": synthetic::MAX_MANIFEST as u64 + 3,
        "max_arrow_ipc_bytes": 4096,
        "hosted": {
            "plan": "one_wasm_scan_one_native_count_reducer",
            "planning_read_bytes": 2,
            "output_root": output_root,
            "control_bucket": "control"
        }
    });
    let config = BTreeMap::from([
        ("TABLES", format!("orders={table_uri}")),
        ("OUTPUT_URI_PREFIX", output_root),
        ("CONTROL_BUCKET", "control".into()),
        ("ENABLE_TEST_LOCAL_STORE", "1".into()),
        ("CONTROL_LOCAL_STORE_ROOT", dir.display().to_string()),
        ("LEAF_ENDPOINTS", "http://127.0.0.1:9/leaf".into()),
        ("NATIVE_ENDPOINTS", "http://127.0.0.1:9/native".into()),
        ("LEAF_SHARED_SECRET", "test-secret".into()),
        ("COUNT_DISPATCH_HMAC_KEY", "a".repeat(64)),
        ("PRICING_CONFIG", pricing.display().to_string()),
        ("SPEND_GUARD_CONFIG", guard.display().to_string()),
    ]);
    Ok((profile, config))
}

pub fn write_profile(file: &Path, profile: &impl Serialize) -> io::Result<String> {
    let bytes = serde_json::to_vec(profile)?;
    std::fs::OpenOptions::new()
        .mode(0o600)
        .create(true)
        .truncate(true)
        .write(true)
        .open(file)?
        .write_all(&bytes)?;
    Ok(sha256_hex(&bytes))
}
