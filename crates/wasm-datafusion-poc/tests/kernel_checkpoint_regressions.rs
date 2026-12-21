#![cfg(not(target_arch = "wasm32"))]

//! Kernel-path regressions for multipart checkpoint selection and log-object identity.
//!
//! These cases replay scenarios that the legacy resolver covers in
//! `wasm-delta-snapshot/tests/checkpoints.rs` and `tests/http_storage.rs`:
//!
//! * Selection (leftover sets, competing complete sets, hints) runs through the staged
//!   `open_canonical_checkpoint_table` entry point, and the rows are compared with the committed
//!   `independent-oracle.json`. The legacy resolver runs over the same bytes as a differential.
//! * Log identity (ETag) runs through `resolve_kernel_snapshot`, the manifest entry point that the
//!   browser's `resolve_delta_snapshot_from_manifest` calls, against loopback HTTP objects.
//!
//! The fixture's table enables deletion vectors, so the browser manifest path refuses it at the
//! capability gate after loading. The identity cases therefore assert that a changed ETag fails
//! before that gate, and that matching ETags reach it.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use arrow_array::{cast::AsArray, Int64Array, RecordBatch};
use query_contract::{
    CapabilityKey, QueryError, QueryErrorCode, ResolvedSnapshotDescriptor,
    SnapshotResolutionRequest,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use wasm_datafusion_poc::{resolve_kernel_snapshot, ManifestLogObject, WasmDataFusionEngine};
use wasm_delta_snapshot::{
    BrowserDeltaLogManifest, BrowserDeltaLogObject, BrowserHttpDeltaLogStorageHandler,
    DefaultJsonHandler, DefaultParquetHandler, SnapshotResolver,
};

#[allow(dead_code)]
mod support;
use support::RequestCapturingServer;

const FIXTURE: &str = "canonical-checkpoint-multipart";
const TABLE_URI: &str = "https://example.test/canonical-checkpoint-multipart/";
const CHECKPOINT_VERSION: i64 = 5;
const ETAG: &str = "\"v1\"";

/// One `_delta_log` object. The manifest declares `manifest_etag`, and the server answers with
/// `served_etag`, where `None` means the response exposes no ETag header.
#[derive(Clone)]
struct LogObject {
    relative_path: String,
    bytes: Vec<u8>,
    manifest_etag: &'static str,
    served_etag: Option<&'static str>,
}

impl LogObject {
    fn current(relative_path: impl Into<String>, bytes: Vec<u8>) -> Self {
        Self {
            relative_path: relative_path.into(),
            bytes,
            manifest_etag: ETAG,
            served_etag: Some(ETAG),
        }
    }
}

/// Loopback servers for a manifest. They stay alive for as long as the value does.
struct ServedManifest {
    _servers: Vec<RequestCapturingServer>,
    rows: Vec<(String, String, u64, &'static str)>,
}

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../apps/axon-web/tests/fixtures")
        .join(FIXTURE)
}

fn checkpoint_part_path(part: u32, parts: u32) -> String {
    format!("_delta_log/{CHECKPOINT_VERSION:020}.checkpoint.{part:010}.{parts:010}.parquet")
}

/// Bytes of part `part` of the committed three-part checkpoint at version 5.
fn fixture_part(part: u32) -> Vec<u8> {
    let path = fixture_dir().join(format!("table/{}", checkpoint_part_path(part, 3)));
    fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// The complete three-part set exactly as the fixture publishes it.
fn complete_three_part_set() -> Vec<LogObject> {
    (1..=3)
        .map(|part| LogObject::current(checkpoint_part_path(part, 3), fixture_part(part)))
        .collect()
}

fn fixture_manifest() -> Value {
    serde_json::from_slice(
        &fs::read(fixture_dir().join("fixture-manifest.json")).expect("fixture manifest"),
    )
    .expect("fixture manifest should parse")
}

/// The native oracle's rows for the complete set, as `(id, value)` strings.
fn oracle_rows() -> Vec<Vec<String>> {
    let oracle: Value = serde_json::from_slice(
        &fs::read(fixture_dir().join("independent-oracle.json")).expect("oracle"),
    )
    .expect("oracle should parse");
    let case = oracle["cases"]
        .as_array()
        .expect("oracle cases")
        .iter()
        .find(|case| case["id"] == "multipart-checkpoint-latest-5")
        .expect("latest multipart case");
    case["expected_rows"]
        .as_array()
        .expect("expected rows")
        .iter()
        .map(|row| {
            row.as_array()
                .expect("row")
                .iter()
                .map(|cell| cell.as_str().expect("cell").to_owned())
                .collect()
        })
        .collect()
}

/// The five active data files that the checkpoint adds, as the legacy reader reports them. The
/// checkpoint stores URL-encoded paths, so `%` in the manifest name appears as `%25`.
fn expected_active_paths() -> BTreeSet<String> {
    fixture_manifest()["objects"]
        .as_array()
        .expect("fixture objects")
        .iter()
        .filter_map(|object| object["relative_path"].as_str())
        .filter(|path| !path.starts_with("_delta_log/"))
        .map(|path| path.replace('%', "%25"))
        .collect()
}

fn pinned_sha256(relative_path: &str) -> String {
    fixture_manifest()["objects"]
        .as_array()
        .expect("fixture objects")
        .iter()
        .find(|object| object["relative_path"] == relative_path)
        .and_then(|object| object["sha256"].as_str())
        .expect("checkpoint part should be pinned")
        .to_owned()
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Staged JSON in the shape `open_canonical_checkpoint_table` admits.
fn staged_json(objects: &[LogObject]) -> String {
    let staged: Vec<Value> = objects
        .iter()
        .map(|object| {
            json!({
                "relative_path": object.relative_path,
                "sha256": sha256_hex(&object.bytes),
                "size_bytes": object.bytes.len(),
                "last_modified_ms": 1_704_067_200_000i64,
                "bytes": object.bytes,
            })
        })
        .collect();
    serde_json::to_string(&staged).expect("staged objects should serialize")
}

/// The five data files the checkpoint adds. The staged input must carry them so that the SQL rows
/// can be read, even though admission registers only the `_delta_log` objects.
fn data_objects() -> Vec<LogObject> {
    fixture_manifest()["objects"]
        .as_array()
        .expect("fixture objects")
        .iter()
        .filter_map(|object| object["relative_path"].as_str())
        .filter(|path| !path.starts_with("_delta_log/"))
        .map(|path| {
            let bytes = fs::read(fixture_dir().join("table").join(path))
                .unwrap_or_else(|error| panic!("{path}: {error}"));
            LogObject::current(path, bytes)
        })
        .collect()
}

/// Opens the staged objects through the canonical facade and returns the version and SQL rows.
async fn kernel_open_rows(objects: &[LogObject]) -> Result<(u64, Vec<Vec<String>>), QueryError> {
    let mut staged = objects.to_vec();
    staged.extend(data_objects());
    let mut engine = WasmDataFusionEngine::new();
    let version = engine
        .open_canonical_checkpoint_table(
            "fixture".to_owned(),
            TABLE_URI,
            None,
            &staged_json(&staged),
        )
        .await?;
    let (_schema, batches) = engine
        .sql_to_record_batches("SELECT id, value FROM fixture ORDER BY id")
        .await?;
    Ok((version, rows(&batches)))
}

fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id should be Int64");
            let values = batch.column(1).as_string::<i32>();
            (0..batch.num_rows())
                .map(move |index| {
                    vec![ids.value(index).to_string(), values.value(index).to_owned()]
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn serve(objects: &[LogObject]) -> ServedManifest {
    let mut servers = Vec::new();
    let mut rows = Vec::new();
    for object in objects {
        let server = RequestCapturingServer::new_with_etag(
            object.bytes.clone(),
            object.served_etag.map(str::to_owned),
        );
        rows.push((
            object.relative_path.clone(),
            server.url(),
            object.bytes.len() as u64,
            object.manifest_etag,
        ));
        servers.push(server);
    }
    ServedManifest {
        _servers: servers,
        rows,
    }
}

async fn kernel_manifest_descriptor(
    manifest: &ServedManifest,
) -> Result<ResolvedSnapshotDescriptor, QueryError> {
    let objects = manifest
        .rows
        .iter()
        .map(|(path, url, size, etag)| {
            serde_json::from_value::<ManifestLogObject>(json!({
                "relative_path": path,
                "url": url,
                "size_bytes": size,
                "etag": etag,
            }))
            .expect("manifest object should deserialize")
        })
        .collect();
    resolve_kernel_snapshot(TABLE_URI.to_owned(), None, objects)
        .await
        .map(|(descriptor, _schema, _usage)| descriptor)
}

async fn legacy_manifest_descriptor(
    manifest: &ServedManifest,
) -> Result<ResolvedSnapshotDescriptor, QueryError> {
    let objects = manifest
        .rows
        .iter()
        .map(|(path, url, size, etag)| {
            BrowserDeltaLogObject::new(path.clone(), url.clone())
                .with_metadata(Some(*size), Some((*etag).to_owned()))
        })
        .collect();
    let manifest =
        BrowserDeltaLogManifest::new(TABLE_URI, objects).expect("legacy manifest should validate");
    SnapshotResolver::new(
        BrowserHttpDeltaLogStorageHandler::new(manifest),
        DefaultJsonHandler,
        DefaultParquetHandler,
    )
    .resolve_snapshot(SnapshotResolutionRequest {
        table_uri: TABLE_URI.to_owned(),
        snapshot_version: None,
    })
    .await
}

fn active_paths(descriptor: &ResolvedSnapshotDescriptor) -> BTreeSet<String> {
    descriptor
        .active_files
        .iter()
        .map(|file| file.path.clone())
        .collect()
}

#[test]
fn fixture_parts_match_the_pinned_digests() {
    // The regressions replay these exact bytes, so drift in the committed fixture must fail here
    // before a selection result is misread.
    for part in 1..=3 {
        let path = checkpoint_part_path(part, 3);
        assert_eq!(
            sha256_hex(&fixture_part(part)),
            pinned_sha256(&path),
            "{path}"
        );
    }
}

#[tokio::test]
async fn kernel_ignores_leftover_multipart_sets_with_more_parts() {
    // A failed checkpoint attempt can leave a larger, incomplete set beside the complete one.
    // Parts of the two sets must never be combined into the selected checkpoint.
    for (label, leftover_parts) in [
        ("two of four parts", vec![1, 3]),
        ("first part of four", vec![1]),
    ] {
        let mut objects = complete_three_part_set();
        for part in leftover_parts {
            objects.push(LogObject::current(
                checkpoint_part_path(part, 4),
                fixture_part(part),
            ));
        }

        // Baseline: the complete set alone answers with the oracle rows. Part 1 as a complete
        // single-part set answers differently, so a selection that drew on the leftover parts
        // would change the rows and fail below.
        let (_, complete_rows) = kernel_open_rows(&complete_three_part_set())
            .await
            .expect("the complete set is admissible on its own");
        assert_eq!(complete_rows, oracle_rows(), "{label}");
        let part_one_alone = vec![LogObject::current(
            checkpoint_part_path(1, 1),
            fixture_part(1),
        )];
        let (_, part_one_rows) = kernel_open_rows(&part_one_alone)
            .await
            .expect("a complete single-part set is admissible on its own");
        assert_ne!(part_one_rows, oracle_rows(), "{label}");

        let (version, kernel) = kernel_open_rows(&objects)
            .await
            .unwrap_or_else(|error| panic!("{label}: Kernel rejected the complete set: {error:?}"));
        assert_eq!(version, CHECKPOINT_VERSION as u64, "{label}");
        assert_eq!(kernel, oracle_rows(), "{label}");

        let legacy = legacy_manifest_descriptor(&serve(&objects))
            .await
            .unwrap_or_else(|error| panic!("{label}: legacy rejected the complete set: {error:?}"));
        assert_eq!(legacy.snapshot_version, CHECKPOINT_VERSION, "{label}");
        assert_eq!(active_paths(&legacy), expected_active_paths(), "{label}");
    }
}

/// A classic single-file checkpoint and a complete three-part set both claim version 5. The classic
/// file holds only part 1's adds, so the two candidates answer with different rows.
fn competing_classic_and_multipart() -> Vec<LogObject> {
    let classic = LogObject::current(
        format!("_delta_log/{CHECKPOINT_VERSION:020}.checkpoint.parquet"),
        fixture_part(1),
    );
    let mut objects = vec![classic];
    objects.extend(complete_three_part_set());
    objects
}

#[tokio::test]
async fn kernel_selects_the_multipart_set_over_a_classic_checkpoint_at_the_same_version() {
    // Pins the shipped Kernel choice. The discriminator proves the classic file answers differently,
    // so selecting it would fail this test.
    let objects = competing_classic_and_multipart();
    let (_, classic_rows) = kernel_open_rows(&objects[..1])
        .await
        .expect("the classic checkpoint is complete on its own");
    assert_ne!(
        classic_rows,
        oracle_rows(),
        "classic rows must differ from the oracle"
    );

    let (version, kernel) = kernel_open_rows(&objects)
        .await
        .expect("Kernel should select a complete set");
    assert_eq!(version, CHECKPOINT_VERSION as u64);
    assert_eq!(
        kernel,
        oracle_rows(),
        "Kernel must not select the classic checkpoint"
    );
}

#[tokio::test]
#[ignore = "known legacy/Kernel selection mismatch; run with --ignored to reproduce"]
async fn legacy_selection_matches_kernel_when_classic_and_multipart_compete() {
    // Reproduces the mismatch that the Kernel test above does not cover. The legacy reader
    // (`SnapshotResolver` over `BrowserHttpDeltaLogStorageHandler`) selects the classic file when
    // it and a complete three-part set both claim version 5. It then reports the two active files
    // of part 1, while Kernel reports the five files of the oracle. Remove the ignore when the
    // selection contract is settled, and make both readers agree.
    let objects = competing_classic_and_multipart();
    let legacy = legacy_manifest_descriptor(&serve(&objects))
        .await
        .expect("legacy should select a complete set");
    assert_eq!(active_paths(&legacy), expected_active_paths());
}

#[tokio::test]
async fn kernel_checkpoint_hints_are_not_selection_authority() {
    // `_last_checkpoint` is stored for the staged input but never registered as a log object, so
    // a hint naming a leftover set, a smaller complete set, or no set must not change selection.
    for hint_parts in [None, Some(2), Some(3), Some(4), Some(5)] {
        let mut hint = json!({"version": CHECKPOINT_VERSION, "size": 1});
        if let Some(parts) = hint_parts {
            hint["parts"] = json!(parts);
        }
        let mut objects = complete_three_part_set();
        objects.push(LogObject::current(
            checkpoint_part_path(1, 4),
            fixture_part(1),
        ));
        objects.push(LogObject::current(
            "_delta_log/_last_checkpoint",
            hint.to_string().into_bytes(),
        ));

        let (version, kernel) = kernel_open_rows(&objects)
            .await
            .unwrap_or_else(|error| panic!("hint {hint_parts:?}: {error:?}"));
        assert_eq!(version, CHECKPOINT_VERSION as u64, "hint {hint_parts:?}");
        assert_eq!(kernel, oracle_rows(), "hint {hint_parts:?}");
    }
}

#[tokio::test]
async fn kernel_log_identity_mismatch_fails_before_the_capability_gate() {
    // Manifest identity is strong ETag plus size. A checkpoint part answered with a different ETag,
    // or with none, is stale and must fail with a typed protocol error. The gate for this table's
    // deletion vectors runs only after the identity check passes, so it must not be reached.
    for served_etag in [Some("\"v2\""), None] {
        let mut objects = complete_three_part_set();
        objects[1].served_etag = served_etag;
        let manifest = serve(&objects);

        let kernel = kernel_manifest_descriptor(&manifest)
            .await
            .expect_err("a changed log identity must not produce a snapshot");
        assert_eq!(
            kernel.code,
            QueryErrorCode::ObjectStoreProtocol,
            "{served_etag:?}"
        );
        assert!(
            kernel.message.contains("identity or size changed"),
            "{served_etag:?}: {}",
            kernel.message
        );
        assert!(kernel.fallback_reason.is_none(), "{served_etag:?}");

        let legacy = legacy_manifest_descriptor(&manifest)
            .await
            .expect_err("legacy must reject the same changed identity");
        assert_eq!(
            legacy.code,
            QueryErrorCode::ObjectStoreProtocol,
            "{served_etag:?}"
        );
    }
}

#[tokio::test]
async fn kernel_matching_log_identity_reaches_the_capability_gate() {
    // Control for the mismatch case. Matching identity passes admission and loading, so the only
    // refusal left is this table's deletion-vector capability gate.
    let manifest = serve(&complete_three_part_set());
    let error = kernel_manifest_descriptor(&manifest)
        .await
        .expect_err("the fixture's deletion-vector gate should refuse the browser manifest path");
    assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
    assert!(matches!(
        error.fallback_reason,
        Some(query_contract::FallbackReason::CapabilityGate {
            capability: CapabilityKey::DeletionVectors,
            ..
        })
    ));

    let legacy = legacy_manifest_descriptor(&manifest)
        .await
        .expect("legacy reports the capability instead of refusing it");
    assert_eq!(active_paths(&legacy), expected_active_paths());
}
