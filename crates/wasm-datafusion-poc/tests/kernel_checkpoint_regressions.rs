#![cfg(not(target_arch = "wasm32"))]

//! Kernel-path regressions for multipart checkpoint selection and log-object identity.
//!
//! These cases replay scenarios that the legacy resolver covers in
//! `wasm-delta-snapshot/tests/checkpoints.rs` and `tests/http_storage.rs`.
//!
//! * Selection runs through the staged `open_canonical_checkpoint_table` entry point. Expected rows
//!   are derived from the committed checkpoint bytes (the active adds) and the committed data-file
//!   bytes, and the committed `independent-oracle.json` is checked against that derivation. The
//!   legacy resolver is a differential over the same bytes.
//! * Log identity (ETag) runs through `resolve_kernel_snapshot`, the manifest entry point that the
//!   browser's `resolve_delta_snapshot_from_manifest` calls, against loopback HTTP objects.
//!
//! Competing and leftover sets are built from the fixture's own checkpoint bytes. A competitor is a
//! complete two-part set whose part 1 drops the first add of the fixture's part 1. Every leftover or
//! competing part is a distinct, valid parquet file, so a substitution changes the active files and
//! rows rather than reproducing the oracle.
//!
//! The Kernel task path that the staged facade uses never reads `_last_checkpoint`. Hints are
//! therefore inert on both entry points here. The hint cases prove only that a hint cannot change
//! the selection; they do not exercise hint-driven selection, which the legacy reader has.
//!
//! The fixture's table enables deletion vectors, so the browser manifest path refuses it at the
//! capability gate after loading. The identity cases assert that a changed ETag fails before that
//! gate, and that matching ETags reach it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

use arrow_array::{cast::AsArray, Array, Int64Array, RecordBatch, StructArray};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use query_contract::{
    CapabilityKey, ExecutionTarget, QueryError, QueryErrorCode, ResolvedSnapshotDescriptor,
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
    servers: Vec<RequestCapturingServer>,
    rows: Vec<(String, String, u64, &'static str)>,
}

impl ServedManifest {
    /// Requests the loopback server received for each manifest object, keyed by relative path.
    fn reads_by_path(&self) -> BTreeMap<String, usize> {
        self.rows
            .iter()
            .zip(&self.servers)
            .map(|((path, _, _, _), server)| (path.clone(), server.recorded_requests().len()))
            .collect()
    }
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

fn fixture_manifest() -> Value {
    serde_json::from_slice(
        &fs::read(fixture_dir().join("fixture-manifest.json")).expect("fixture manifest"),
    )
    .expect("fixture manifest should parse")
}

/// The committed three-part set (the target), exactly as the fixture publishes it.
fn complete_three_part_set() -> Vec<LogObject> {
    (1..=3)
        .map(|part| LogObject::current(checkpoint_part_path(part, 3), fixture_part(part)))
        .collect()
}

/// The native oracle's rows for the complete three-part set, as `[id, value]` strings.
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

/// The five data-file names that the fixture manifest pins, as the manifest spells them.
fn manifest_data_names() -> BTreeSet<String> {
    fixture_manifest()["objects"]
        .as_array()
        .expect("fixture objects")
        .iter()
        .filter_map(|object| object["relative_path"].as_str())
        .filter(|path| !path.starts_with("_delta_log/"))
        .map(str::to_owned)
        .collect()
}

/// The legacy reader's spelling of the active files: checkpoint adds store URL-encoded paths, so
/// `%` appears as `%25`.
fn expected_active_paths() -> BTreeSet<String> {
    manifest_data_names()
        .into_iter()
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

fn read_batches(bytes: &[u8]) -> (SchemaRef, Vec<RecordBatch>) {
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .expect("parquet footer should parse");
    let schema = builder.schema().clone();
    let batches = builder
        .build()
        .expect("parquet reader should build")
        .collect::<Result<Vec<_>, _>>()
        .expect("parquet batches should decode");
    (schema, batches)
}

fn write_batches(schema: SchemaRef, batches: &[RecordBatch]) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut bytes, schema, None).expect("parquet writer should open");
    for batch in batches {
        writer.write(batch).expect("batch should write");
    }
    writer.close().expect("parquet file should close");
    bytes
}

/// `(batch index, row index)` of every checkpoint row that carries an `add` action, in file order.
fn add_rows(batches: &[RecordBatch]) -> Vec<(usize, usize)> {
    let mut rows = Vec::new();
    for (batch_index, batch) in batches.iter().enumerate() {
        let add = batch
            .column_by_name("add")
            .expect("checkpoint should have an add column")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("add should be a struct");
        for row in 0..batch.num_rows() {
            if !add.is_null(row) {
                rows.push((batch_index, row));
            }
        }
    }
    rows
}

/// Decoded data-file paths of every `add` action in a checkpoint part, in file order.
fn add_paths(bytes: &[u8]) -> Vec<String> {
    let (_, batches) = read_batches(bytes);
    let mut paths = Vec::new();
    for batch in &batches {
        let add = batch
            .column_by_name("add")
            .expect("add column")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("add struct");
        let path = add
            .column_by_name("path")
            .expect("add.path")
            .as_string::<i32>();
        for row in 0..batch.num_rows() {
            if !add.is_null(row) {
                paths.push(path.value(row).replace("%25", "%"));
            }
        }
    }
    paths
}

/// The fixture part with its first `add` action removed. Every other row is kept, so the result is
/// a valid checkpoint part whose active files differ from the committed bytes. Only parts that
/// carry adds qualify; part 3 of the committed set has none.
fn without_first_add(bytes: &[u8]) -> Vec<u8> {
    let (schema, batches) = read_batches(bytes);
    let (target_batch, target_row) = *add_rows(&batches)
        .first()
        .expect("the part must carry an add to remove");

    let mut kept = Vec::new();
    for (index, batch) in batches.iter().enumerate() {
        if index != target_batch {
            kept.push(batch.clone());
            continue;
        }
        if target_row > 0 {
            kept.push(batch.slice(0, target_row));
        }
        let after = batch.num_rows() - target_row - 1;
        if after > 0 {
            kept.push(batch.slice(target_row + 1, after));
        }
    }
    write_batches(schema, &kept)
}

/// A distinct, valid variant of fixture part `part`: the same checkpoint with one add removed.
fn variant_part(part: u32) -> Vec<u8> {
    let variant = without_first_add(&fixture_part(part));
    assert_ne!(variant, fixture_part(part), "variant {part} must differ");
    variant
}

fn batch_rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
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

/// Rows `[id, value]` of the named data files, sorted by id. Read from the committed data bytes,
/// independently of Kernel.
fn data_rows(names: &BTreeSet<String>) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for name in names {
        let bytes = fs::read(fixture_dir().join("table").join(name))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let (_, batches) = read_batches(&bytes);
        rows.extend(batch_rows(&batches));
    }
    rows.sort_by_key(|row| row[0].parse::<i64>().expect("id should be numeric"));
    rows
}

/// Rows that a set of checkpoint parts selects: the union of the data files its adds name.
fn expected_rows_for(parts: &[&[u8]]) -> Vec<Vec<String>> {
    let names: BTreeSet<String> = parts.iter().flat_map(|part| add_paths(part)).collect();
    data_rows(&names)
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
    manifest_data_names()
        .into_iter()
        .map(|path| {
            let bytes = fs::read(fixture_dir().join("table").join(&path))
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
    Ok((version, batch_rows(&batches)))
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
    ServedManifest { servers, rows }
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
        .map(|(descriptor, _schema, _partition_columns, _usage)| descriptor)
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

/// Two-part competitor at version 5: part 1 is the fixture's part 1 without its first add, and part
/// 2 is the fixture's part 2 unchanged. Both parts exist, so the set is complete.
fn competitor_two_part_set() -> Vec<LogObject> {
    vec![
        LogObject::current(checkpoint_part_path(1, 2), variant_part(1)),
        LogObject::current(checkpoint_part_path(2, 2), fixture_part(2)),
    ]
}

/// Leftover parts of a larger, incomplete set. Each part is a distinct variant of the fixture part
/// with the same number, so none of them can be mistaken for the committed bytes.
fn leftover_objects(parts: &[u32]) -> Vec<LogObject> {
    parts
        .iter()
        .map(|&part| LogObject::current(checkpoint_part_path(part, 4), variant_part(part)))
        .collect()
}

/// A rejected log identity is a typed `ObjectStoreProtocol` on the browser target, with no
/// capability gate, and its message must contain one of the fragments accepted for this fixture.
fn assert_identity_rejection(error: &QueryError, fragments: &[&str], label: &str) {
    assert_eq!(
        error.code,
        QueryErrorCode::ObjectStoreProtocol,
        "{label}: {}",
        error.message
    );
    assert_eq!(error.target, ExecutionTarget::BrowserWasm, "{label}");
    assert!(error.fallback_reason.is_none(), "{label}");
    assert!(
        fragments
            .iter()
            .any(|fragment| error.message.contains(fragment)),
        "{label}: unrelated protocol error, expected one of {fragments:?}: {}",
        error.message
    );
}

fn with_hint(mut objects: Vec<LogObject>, hint: Value) -> Vec<LogObject> {
    objects.push(LogObject::current(
        "_delta_log/_last_checkpoint",
        hint.to_string().into_bytes(),
    ));
    objects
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

#[test]
fn derived_expectations_match_the_native_oracle() {
    // Anchors the derivation. Rows computed from the three-part checkpoint bytes and the data-file
    // bytes must equal the committed oracle, so the competitor expectations rest on the same
    // derivation.
    let parts: Vec<Vec<u8>> = (1..=3).map(fixture_part).collect();
    let refs: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
    assert_eq!(expected_rows_for(&refs), oracle_rows());
    let adds: BTreeSet<String> = parts.iter().flat_map(|part| add_paths(part)).collect();
    assert_eq!(adds, manifest_data_names());
}

#[tokio::test]
async fn kernel_selects_the_three_part_set_when_a_two_part_set_at_the_same_version_is_complete() {
    // Both sets are complete at version 5. Kernel takes the greatest complete checkpoint of one
    // version, and a multi-part instance orders by its part count, so the three-part set wins.
    let three = complete_three_part_set();
    let two = competitor_two_part_set();
    let oracle = oracle_rows();
    let competitor_parts: Vec<&[u8]> = two.iter().map(|object| object.bytes.as_slice()).collect();
    let competitor = expected_rows_for(&competitor_parts);
    assert_ne!(
        competitor, oracle,
        "the competitor must answer differently from the oracle"
    );

    // Each set opens alone, so a wrong choice in the combined case cannot hide behind the other set.
    let (version, rows) = kernel_open_rows(&two)
        .await
        .expect("the two-part competitor is complete on its own");
    assert_eq!(version, CHECKPOINT_VERSION as u64);
    assert_eq!(rows, competitor, "competitor rows, opened alone");

    let (version, rows) = kernel_open_rows(&three)
        .await
        .expect("the three-part set is complete on its own");
    assert_eq!(version, CHECKPOINT_VERSION as u64);
    assert_eq!(rows, oracle, "target rows, opened alone");

    // Both present, no hint.
    let mut both = three.clone();
    both.extend(two.clone());
    let (version, rows) = kernel_open_rows(&both)
        .await
        .expect("Kernel should select a complete set");
    assert_eq!(version, CHECKPOINT_VERSION as u64);
    assert_eq!(
        rows, oracle,
        "combined selection must be the three-part set"
    );

    // Hints naming the competitor, the target, and no set. The task path never reads
    // `_last_checkpoint`, so each hint must leave the selection on the three-part set.
    for hint in [
        json!({"version": CHECKPOINT_VERSION, "size": 1, "parts": 2}),
        json!({"version": CHECKPOINT_VERSION, "size": 1, "parts": 3}),
        json!({"version": CHECKPOINT_VERSION, "size": 1}),
    ] {
        let (version, rows) = kernel_open_rows(&with_hint(both.clone(), hint.clone()))
            .await
            .unwrap_or_else(|error| panic!("hint {hint}: {error:?}"));
        assert_eq!(version, CHECKPOINT_VERSION as u64, "hint {hint}");
        assert_eq!(rows, oracle, "hint {hint}");
    }

    // Observed reads: the manifest path loads the selected checkpoint and never fetches the
    // competitor. The gate that refuses this table runs after loading, so it reports the reads.
    let manifest = serve(&both);
    let error = kernel_manifest_descriptor(&manifest)
        .await
        .expect_err("the deletion-vector gate runs after the load");
    assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
    let reads = manifest.reads_by_path();
    for object in &three {
        assert!(
            reads[&object.relative_path] >= 1,
            "target {} must be read",
            object.relative_path
        );
    }
    for object in &two {
        assert_eq!(
            reads[&object.relative_path], 0,
            "competitor {} must not be read",
            object.relative_path
        );
    }
}

#[tokio::test]
async fn legacy_resolver_agrees_with_kernel_on_the_three_part_set_over_a_two_part_competitor() {
    // The legacy reader's tie-break for two complete multi-part sets, over the same served bytes.
    let mut both = complete_three_part_set();
    both.extend(competitor_two_part_set());
    let legacy = legacy_manifest_descriptor(&serve(&both))
        .await
        .expect("legacy should select a complete set");
    assert_eq!(legacy.snapshot_version, CHECKPOINT_VERSION);
    assert_eq!(active_paths(&legacy), expected_active_paths());
}

#[tokio::test]
async fn kernel_ignores_leftover_parts_and_a_substituted_part_changes_the_rows() {
    // A failed checkpoint attempt can leave a larger, incomplete set beside the complete one. Its
    // parts are distinct valid bytes, so combining them with the target would change the rows.
    let oracle = oracle_rows();
    for (label, leftover) in [
        ("two of four parts", vec![1, 2]),
        ("first part of four", vec![1]),
    ] {
        let three = complete_three_part_set();
        let leftover_objects = leftover_objects(&leftover);
        for object in &leftover_objects {
            assert_ne!(
                object.bytes,
                fixture_part(1),
                "{label}: leftover bytes must be distinct"
            );
        }

        // Each leftover part, substituted for the target's part of the same number, must change
        // the rows. A swap that reads leftover bytes therefore cannot pass the oracle.
        for &part in &leftover {
            let mut swapped = three.clone();
            swapped[(part - 1) as usize] =
                LogObject::current(checkpoint_part_path(part, 3), variant_part(part));
            let (version, rows) = kernel_open_rows(&swapped)
                .await
                .unwrap_or_else(|error| panic!("{label}: swap {part}: {error:?}"));
            assert_eq!(version, CHECKPOINT_VERSION as u64, "{label}: swap {part}");
            assert_ne!(
                rows, oracle,
                "{label}: substituting leftover part {part} must be observable"
            );
        }

        let mut objects = three.clone();
        objects.extend(leftover_objects.clone());
        let (version, rows) = kernel_open_rows(&objects)
            .await
            .unwrap_or_else(|error| panic!("{label}: Kernel rejected the complete set: {error:?}"));
        assert_eq!(version, CHECKPOINT_VERSION as u64, "{label}");
        assert_eq!(rows, oracle, "{label}");

        // Hints naming a leftover set, and a missing one, are inert on this path.
        for hint in [
            json!({"version": CHECKPOINT_VERSION, "size": 1, "parts": 4}),
            json!({"version": CHECKPOINT_VERSION, "size": 1}),
        ] {
            let (_, rows) = kernel_open_rows(&with_hint(objects.clone(), hint.clone()))
                .await
                .unwrap_or_else(|error| panic!("{label}: hint {hint}: {error:?}"));
            assert_eq!(rows, oracle, "{label}: hint {hint}");
        }

        // The leftover objects must never be fetched; the target must be.
        let manifest = serve(&objects);
        let error = kernel_manifest_descriptor(&manifest)
            .await
            .expect_err("the deletion-vector gate runs after the load");
        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature, "{label}");
        let reads = manifest.reads_by_path();
        for object in &leftover_objects {
            assert_eq!(
                reads[&object.relative_path], 0,
                "{label}: leftover {} must not be read",
                object.relative_path
            );
        }
        for object in &three {
            assert!(
                reads[&object.relative_path] >= 1,
                "{label}: target {} must be read",
                object.relative_path
            );
        }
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
async fn kernel_log_identity_mismatch_fails_before_the_capability_gate() {
    // Manifest identity is strong ETag plus size. A checkpoint part answered with a different ETag,
    // or with none, is stale and must fail with a typed protocol error. The gate for this table's
    // deletion vectors runs only after the identity check passes, so it must not be reached.
    // Each fixture accepts an explicit, identity-specific fragment per reader. Any other protocol
    // error (size, sequence, transport) fails the fragment check, so it is not accepted by accident.
    // The exact transport wording is owned by the transport task; these fragments are the contract.
    for (label, served_etag, kernel_fragments, legacy_fragments) in [
        (
            "changed",
            Some("\"v2\""),
            &["identity"][..],
            &["expected ETag"][..],
        ),
        (
            "missing",
            None,
            &["identity"][..],
            &["exposed ETag header"][..],
        ),
    ] {
        let mut objects = complete_three_part_set();
        objects[1].served_etag = served_etag;
        let manifest = serve(&objects);

        let kernel = kernel_manifest_descriptor(&manifest)
            .await
            .expect_err("a changed log identity must not produce a snapshot");
        assert_identity_rejection(&kernel, kernel_fragments, &format!("kernel {label}"));

        let legacy = legacy_manifest_descriptor(&manifest)
            .await
            .expect_err("legacy must reject the same changed identity");
        assert_identity_rejection(&legacy, legacy_fragments, &format!("legacy {label}"));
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
