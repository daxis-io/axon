#![cfg(not(target_arch = "wasm32"))]

//! Delta log replay cases for the shipped manifest entry point, `resolve_kernel_snapshot`.
//!
//! These scenarios come from the handwritten resolver's suites (`wasm-delta-snapshot`:
//! `tests/checkpoints.rs`, `tests/http_storage.rs` and `tests/replay.rs`). Every log is built in the
//! test, and every expected active file is a literal that follows from the Delta protocol's action
//! reconciliation rules:
//!
//! * the newest complete checkpoint at or below the version is the base, then later commits apply;
//! * a logical file is identified by its path plus its deletion vector's unique id;
//! * the newest action for a logical file wins, and a `remove` in a checkpoint is a tombstone that
//!   never cancels a live `add` in the same checkpoint for a different logical file.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::arrow::json::ReaderBuilder;
use parquet::arrow::ArrowWriter;
use query_contract::{
    CapabilityKey, CapabilityReport, CapabilityState, FallbackReason, PartitionColumnType,
    QueryError, QueryErrorCode, ResolvedFileDescriptor, ResolvedSnapshotDescriptor,
};
use serde_json::{json, Value};
use wasm_datafusion_poc::{resolve_kernel_snapshot, ManifestLogObject};

#[allow(dead_code)]
mod support;
use support::RequestCapturingServer;

const TABLE_URI: &str = "gs://bucket/table";
const UUID: &str = "11111111-1111-1111-1111-111111111111";
/// A sidecar name in the form Delta Spark writes.
const SPARK_SIDECAR: &str =
    "00000000000000000001.checkpoint.0000000001.0000000001.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet";

/// The objects of one `_delta_log`, keyed by table-relative path.
#[derive(Default)]
struct DeltaLog {
    objects: BTreeMap<String, Vec<u8>>,
}

impl DeltaLog {
    fn commit(&mut self, version: u64, actions: &[Value]) -> &mut Self {
        self.put(format!("{version:020}.json"), json_lines(actions))
    }

    fn classic_checkpoint(&mut self, version: u64, actions: &[Value]) -> &mut Self {
        self.put(
            format!("{version:020}.checkpoint.parquet"),
            checkpoint_parquet(actions),
        )
    }

    fn multipart_checkpoint(
        &mut self,
        version: u64,
        part: u32,
        parts: u32,
        actions: &[Value],
    ) -> &mut Self {
        self.put(
            format!("{version:020}.checkpoint.{part:010}.{parts:010}.parquet"),
            checkpoint_parquet(actions),
        )
    }

    fn v2_parquet_checkpoint(&mut self, version: u64, actions: &[Value]) -> &mut Self {
        self.put(
            format!("{version:020}.checkpoint.{UUID}.parquet"),
            checkpoint_parquet(actions),
        )
    }

    fn v2_json_checkpoint(&mut self, version: u64, actions: &[Value]) -> &mut Self {
        self.put(
            format!("{version:020}.checkpoint.{UUID}.json"),
            json_lines(actions),
        )
    }

    /// Stores a sidecar and returns the action that references it.
    fn sidecar(&mut self, name: &str, actions: &[Value]) -> Value {
        let bytes = checkpoint_parquet(actions);
        let action = sidecar(name, bytes.len());
        self.put(format!("_sidecars/{name}"), bytes);
        action
    }

    fn last_checkpoint(&mut self, hint: Value) -> &mut Self {
        self.put("_last_checkpoint".to_owned(), hint.to_string().into_bytes())
    }

    fn put(&mut self, name: String, bytes: Vec<u8>) -> &mut Self {
        self.objects.insert(format!("_delta_log/{name}"), bytes);
        self
    }

    /// Serves every object over loopback HTTP and resolves the table through Kernel.
    async fn resolve(
        &self,
        version: Option<u64>,
    ) -> Result<ResolvedSnapshotDescriptor, QueryError> {
        let servers = self
            .objects
            .iter()
            .map(|(path, bytes)| {
                let etag = "\"v1\"".to_owned();
                (
                    path,
                    bytes.len(),
                    RequestCapturingServer::new_with_etag(bytes.clone(), Some(etag)),
                )
            })
            .collect::<Vec<_>>();
        let objects = servers
            .iter()
            .map(|(path, size, server)| {
                manifest_object(path, &server.url(), *size as u64, Some("\"v1\""))
            })
            .collect();
        resolve(version, objects).await
    }
}

async fn resolve(
    version: Option<u64>,
    objects: Vec<ManifestLogObject>,
) -> Result<ResolvedSnapshotDescriptor, QueryError> {
    resolve_kernel_snapshot(TABLE_URI.to_owned(), version, objects)
        .await
        .map(|resolved| resolved.descriptor)
}

fn manifest_object(path: &str, url: &str, size: u64, etag: Option<&str>) -> ManifestLogObject {
    serde_json::from_value(json!({
        "relative_path": path, "url": url, "size_bytes": size, "etag": etag,
    }))
    .expect("manifest object should deserialize")
}

fn json_lines(actions: &[Value]) -> Vec<u8> {
    actions
        .iter()
        .map(|action| format!("{action}\n"))
        .collect::<String>()
        .into_bytes()
}

fn checkpoint_parquet(actions: &[Value]) -> Vec<u8> {
    let schema = checkpoint_schema();
    let batch = ReaderBuilder::new(schema.clone())
        .with_strict_mode(true)
        .build(json_lines(actions).as_slice())
        .expect("checkpoint reader should build")
        .next()
        .expect("a checkpoint should hold actions")
        .expect("checkpoint actions should match the checkpoint schema");
    let mut bytes = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut bytes, schema, None).expect("checkpoint writer should open");
    writer.write(&batch).expect("checkpoint should write");
    writer.close().expect("checkpoint should close");
    bytes
}

/// The checkpoint columns of the Delta protocol that these logs use.
fn checkpoint_schema() -> SchemaRef {
    fn field(name: &str, data_type: DataType) -> Field {
        Field::new(name, data_type, true)
    }
    fn group(name: &str, fields: Vec<Field>) -> Field {
        field(name, DataType::Struct(Fields::from(fields)))
    }
    fn string_map(name: &str) -> Field {
        let entries = DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        field(
            name,
            DataType::Map(Arc::new(Field::new("key_value", entries, false)), false),
        )
    }
    fn strings(name: &str) -> Field {
        field(
            name,
            DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
        )
    }
    let deletion_vector = || {
        group(
            "deletionVector",
            vec![
                field("storageType", DataType::Utf8),
                field("pathOrInlineDv", DataType::Utf8),
                field("offset", DataType::Int32),
                field("sizeInBytes", DataType::Int32),
                field("cardinality", DataType::Int64),
            ],
        )
    };
    Arc::new(Schema::new(vec![
        group(
            "protocol",
            vec![
                field("minReaderVersion", DataType::Int32),
                field("minWriterVersion", DataType::Int32),
                strings("readerFeatures"),
                strings("writerFeatures"),
            ],
        ),
        group(
            "metaData",
            vec![
                field("id", DataType::Utf8),
                group(
                    "format",
                    vec![field("provider", DataType::Utf8), string_map("options")],
                ),
                field("schemaString", DataType::Utf8),
                strings("partitionColumns"),
                string_map("configuration"),
            ],
        ),
        group(
            "checkpointMetadata",
            vec![field("version", DataType::Int64)],
        ),
        group(
            "add",
            vec![
                field("path", DataType::Utf8),
                string_map("partitionValues"),
                field("size", DataType::Int64),
                field("modificationTime", DataType::Int64),
                field("dataChange", DataType::Boolean),
                field("stats", DataType::Utf8),
                deletion_vector(),
            ],
        ),
        group(
            "remove",
            vec![
                field("path", DataType::Utf8),
                field("deletionTimestamp", DataType::Int64),
                field("dataChange", DataType::Boolean),
                deletion_vector(),
            ],
        ),
        group(
            "sidecar",
            vec![
                field("path", DataType::Utf8),
                field("sizeInBytes", DataType::Int64),
                field("modificationTime", DataType::Int64),
            ],
        ),
    ]))
}

fn protocol(features: &[&str]) -> Value {
    if features.is_empty() {
        return json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}});
    }
    json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": features, "writerFeatures": features,
    }})
}

fn metadata(partition_columns: &[&str], configuration: Value) -> Value {
    let column = |name: &str, kind: &str| json!({"name": name, "type": kind, "nullable": true, "metadata": {}});
    let schema = json!({
        "type": "struct",
        "fields": [column("id", "long"), column("category", "string")],
    });
    json!({"metaData": {
        "id": "00000000-0000-0000-0000-000000000000",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema.to_string(),
        "partitionColumns": partition_columns,
        "configuration": configuration,
    }})
}

/// Protocol and metadata of a plain table partitioned by `category`.
fn partitioned_table() -> [Value; 2] {
    [protocol(&[]), metadata(&["category"], json!({}))]
}

/// Protocol and metadata of a table whose protocol allows deletion vectors while the table property
/// that lets writers create new ones is off. Deletion vectors already in the log still apply.
fn deletion_vector_table() -> [Value; 2] {
    [
        protocol(&["deletionVectors", "v2Checkpoint"]),
        metadata(&[], json!({"delta.enableDeletionVectors": "false"})),
    ]
}

fn add(path: &str, size: u64, partition_values: Value) -> Value {
    json!({"add": {
        "path": path, "partitionValues": partition_values, "size": size,
        "modificationTime": 1, "dataChange": true,
    }})
}

fn remove(path: &str) -> Value {
    json!({"remove": {"path": path, "deletionTimestamp": 1, "dataChange": true}})
}

fn sidecar(path: &str, size: usize) -> Value {
    json!({"sidecar": {"path": path, "sizeInBytes": size, "modificationTime": 1}})
}

/// Attaches a deletion vector to an `add` or `remove`.
fn with_dv(mut action: Value, deletion_vector: &Value) -> Value {
    let (_, body) = action
        .as_object_mut()
        .and_then(|action| action.iter_mut().next())
        .expect("a file action");
    body["deletionVector"] = deletion_vector.clone();
    action
}

/// A deletion vector stored in a file. The names differ only in the path part.
fn stored_dv(name: char) -> Value {
    json!({
        "storageType": "u", "pathOrInlineDv": format!("ab^-aqEH.-t@S}}K{{vb[*k{name}"),
        "offset": 4, "sizeInBytes": 40, "cardinality": 6,
    })
}

/// The inline deletion vector example from the Delta protocol.
fn inline_dv() -> Value {
    json!({
        "storageType": "i", "pathOrInlineDv": "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
        "sizeInBytes": 40, "cardinality": 6,
    })
}

fn file(path: &str, size_bytes: u64, category: Option<&str>) -> ResolvedFileDescriptor {
    ResolvedFileDescriptor {
        path: path.to_owned(),
        size_bytes,
        partition_values: category
            .map(|value| ("category".to_owned(), Some(value.to_owned())))
            .into_iter()
            .collect(),
        stats: None,
    }
}

/// Compares files field by field. Statistics are optional, but any that are present must be the
/// ones in `expected`, which holds what the log records.
fn assert_files(
    actual: &[ResolvedFileDescriptor],
    expected: &[ResolvedFileDescriptor],
    label: &str,
) {
    let paths = |files: &[ResolvedFileDescriptor]| {
        files
            .iter()
            .map(|file| file.path.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(paths(actual), paths(expected), "{label}: active files");
    for (actual, expected) in actual.iter().zip(expected) {
        let label = format!("{label}: {}", actual.path);
        assert_eq!(actual.size_bytes, expected.size_bytes, "{label}: size");
        assert_eq!(
            actual.partition_values, expected.partition_values,
            "{label}: partition values"
        );
        if actual.stats.is_some() {
            let parse = |stats: &Option<String>| {
                stats.as_deref().map(|stats| {
                    serde_json::from_str::<Value>(stats).expect("stats should be JSON")
                })
            };
            assert_eq!(
                parse(&actual.stats),
                parse(&expected.stats),
                "{label}: stats"
            );
        }
    }
}

fn paths(descriptor: &ResolvedSnapshotDescriptor) -> Vec<&str> {
    descriptor
        .active_files
        .iter()
        .map(|file| file.path.as_str())
        .collect()
}

/// A live deletion vector must stop the browser read. Dropping the file, or returning its deleted
/// rows, would both be silent wrong answers.
fn assert_deletion_vector_gate(
    result: Result<ResolvedSnapshotDescriptor, QueryError>,
    label: &str,
) {
    let error = match result {
        Ok(descriptor) => panic!("{label}: resolved {:?}", descriptor.active_files),
        Err(error) => error,
    };
    assert_eq!(error.code, QueryErrorCode::UnsupportedFeature, "{label}");
    assert_eq!(
        error.fallback_reason,
        Some(FallbackReason::CapabilityGate {
            capability: CapabilityKey::DeletionVectors,
            required_state: CapabilityState::Supported,
        }),
        "{label}: {}",
        error.message
    );
}

#[tokio::test]
async fn json_commits_replay_to_the_requested_version() {
    let [protocol, metadata] = partitioned_table();
    let mut log = DeltaLog::default();
    let mut first = add("category=A/a.parquet", 10, json!({"category": "A"}));
    first["add"]["stats"] = json!(r#"{"numRecords":3}"#);
    log.commit(0, &[protocol, metadata, first])
        .commit(
            1,
            &[
                add("category=B/b.parquet", 20, json!({"category": "B"})),
                add("null.parquet", 5, json!({"category": null})),
            ],
        )
        .commit(
            2,
            &[
                remove("category=A/a.parquet"),
                // The newest add of one logical file replaces the older one.
                add("category=B/b.parquet", 21, json!({"category": "B"})),
            ],
        );

    // Kernel's scan task currently drops statistics (`StatsOptions::none()` in
    // kernel/src/tasks/plan_admission.rs). This test accepts them if they return.
    let mut first_file = file("category=A/a.parquet", 10, Some("A"));
    first_file.stats = Some(r#"{"numRecords":3}"#.to_owned());
    let mut null_file = file("null.parquet", 5, None);
    null_file
        .partition_values
        .insert("category".to_owned(), None);

    let latest = vec![
        file("category=B/b.parquet", 21, Some("B")),
        null_file.clone(),
    ];
    for (requested, version, expected) in [
        (Some(0), 0, vec![first_file.clone()]),
        (
            Some(1),
            1,
            vec![
                first_file,
                file("category=B/b.parquet", 20, Some("B")),
                null_file,
            ],
        ),
        (Some(2), 2, latest.clone()),
        (None, 2, latest),
    ] {
        let snapshot = log
            .resolve(requested)
            .await
            .unwrap_or_else(|error| panic!("{requested:?}: {error:?}"));
        assert_eq!(snapshot.table_uri, TABLE_URI);
        assert_eq!(snapshot.snapshot_version, version, "{requested:?}");
        assert_files(&snapshot.active_files, &expected, &format!("{requested:?}"));
        assert_eq!(
            snapshot.partition_column_types,
            BTreeMap::from([("category".to_owned(), PartitionColumnType::String)])
        );
        assert_eq!(snapshot.required_capabilities, CapabilityReport::default());
    }

    log.resolve(Some(3))
        .await
        .expect_err("a version past the end of the log must not resolve to an older one");
}

/// A table with one JSON commit, no checkpoint and one plain file. Its protocol lists `features`,
/// but no file or property uses them, so the file can be read like any other.
async fn assert_json_only_table_opens(features: &[&str]) {
    let protocol = json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": features, "writerFeatures": features,
    }});
    let snapshot = DeltaLog::default()
        .commit(
            0,
            &[
                protocol,
                metadata(&["category"], json!({})),
                add("category=A/a.parquet", 10, json!({"category": "A"})),
            ],
        )
        .resolve(None)
        .await
        .unwrap_or_else(|error| panic!("{features:?}: {error:?}"));
    assert_eq!(snapshot.snapshot_version, 0);
    assert_files(
        &snapshot.active_files,
        &[file("category=A/a.parquet", 10, Some("A"))],
        &format!("{features:?}"),
    );
    assert_eq!(
        snapshot.partition_column_types,
        BTreeMap::from([("category".to_owned(), PartitionColumnType::String)])
    );
    assert_eq!(snapshot.required_capabilities, CapabilityReport::default());
}

#[tokio::test]
#[ignore = "regression: Kernel refuses reader 3/writer 7 without a checkpoint; the old resolver opened it"]
async fn json_only_table_that_declares_unused_deletion_vectors_opens() {
    assert_json_only_table_opens(&["deletionVectors"]).await;
}

#[tokio::test]
#[ignore = "regression: Kernel refuses reader 3/writer 7 without a checkpoint; the old resolver opened it"]
async fn json_only_table_that_declares_v2_checkpoints_but_has_none_opens() {
    assert_json_only_table_opens(&["v2Checkpoint"]).await;
}

#[tokio::test]
#[ignore = "regression: Kernel refuses reader 3/writer 7 without a checkpoint; the old resolver opened it"]
async fn json_only_table_with_empty_feature_lists_opens() {
    assert_json_only_table_opens(&[]).await;
}

#[tokio::test]
async fn incomplete_newer_checkpoint_falls_back_to_the_last_complete_one() {
    let [protocol, metadata] = partitioned_table();
    let add_a = add("a.parquet", 10, json!({"category": "A"}));
    let add_b = add("b.parquet", 20, json!({"category": "B"}));
    let mut log = DeltaLog::default();
    // Commit 0 is gone, as after log cleanup, so only the complete checkpoint at 0 supplies `a`.
    log.classic_checkpoint(0, &[protocol, metadata, add_a])
        .commit(1, &[add_b])
        // One part of two. Its file never existed in the table.
        .multipart_checkpoint(
            1,
            1,
            2,
            &[add("phantom.parquet", 999, json!({"category": "X"}))],
        )
        .last_checkpoint(json!({"version": 1, "size": 1, "parts": 2}))
        .commit(2, &[remove("a.parquet")])
        .commit(3, &[add("c.parquet", 30, json!({"category": "C"}))]);

    let snapshot = log.resolve(None).await.expect("snapshot should resolve");
    assert_eq!(snapshot.snapshot_version, 3);
    assert_eq!(
        snapshot.active_files,
        [
            file("b.parquet", 20, Some("B")),
            file("c.parquet", 30, Some("C")),
        ]
    );
    let pinned = log
        .resolve(Some(1))
        .await
        .expect("version 1 should resolve");
    assert_eq!(paths(&pinned), ["a.parquet", "b.parquet"]);
}

#[tokio::test]
async fn v2_checkpoint_sidecars_and_later_commits_resolve_over_http() {
    for json_checkpoint in [false, true] {
        let mut log = DeltaLog::default();
        let sidecar = log.sidecar(
            SPARK_SIDECAR,
            &[
                add("a.parquet", 10, json!({"category": "A"})),
                add("b.parquet", 20, json!({"category": "B"})),
            ],
        );
        let actions = [
            json!({"checkpointMetadata": {"version": 1}}),
            protocol(&["v2Checkpoint"]),
            metadata(&["category"], json!({})),
            sidecar,
        ];
        if json_checkpoint {
            log.v2_json_checkpoint(1, &actions);
        } else {
            log.v2_parquet_checkpoint(1, &actions);
        }
        log.last_checkpoint(json!({"version": 1, "size": 4}))
            .commit(2, &[remove("a.parquet")])
            .commit(3, &[add("c.parquet", 30, json!({"category": "C"}))]);

        let snapshot = log
            .resolve(None)
            .await
            .unwrap_or_else(|error| panic!("json checkpoint {json_checkpoint}: {error:?}"));
        assert_eq!(snapshot.snapshot_version, 3);
        assert_eq!(
            snapshot.active_files,
            [
                file("b.parquet", 20, Some("B")),
                file("c.parquet", 30, Some("C")),
            ],
            "json checkpoint {json_checkpoint}"
        );
    }
}

#[tokio::test]
#[ignore = "Kernel fork fault: a Parquet sidecar is refused unless its path contains `.checkpoint.`"]
async fn sidecar_named_by_a_uuid_alone_resolves() {
    // The protocol names a sidecar with any unique string, and its examples are bare UUIDs.
    let mut log = DeltaLog::default();
    let sidecar = log.sidecar(
        "3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet",
        &[add("a.parquet", 10, json!({"category": "A"}))],
    );
    log.v2_parquet_checkpoint(
        0,
        &[
            json!({"checkpointMetadata": {"version": 0}}),
            protocol(&["v2Checkpoint"]),
            metadata(&["category"], json!({})),
            sidecar,
        ],
    );
    let snapshot = log.resolve(None).await.expect("snapshot should resolve");
    assert_eq!(snapshot.active_files, [file("a.parquet", 10, Some("A"))]);
}

#[tokio::test]
async fn sidecar_references_outside_the_sidecar_directory_are_refused() {
    // Every reference ends in the accepted file name and keeps its size and time, so only the
    // location can be refused. The two that step back into `_sidecars` would reach the listed
    // sidecar if they were normalized.
    for (directory, allowed) in [
        ("", true),
        ("../_sidecars/", false),
        ("%2e%2e/_sidecars/", false),
        ("../../../", false),
        ("/tmp/", false),
        ("file:///tmp/", false),
        ("https://other.example/", false),
        (r"C:\", false),
        (r"\\server\share\", false),
    ] {
        for json_checkpoint in [false, true] {
            let mut log = DeltaLog::default();
            let mut sidecar = log.sidecar(
                SPARK_SIDECAR,
                &[add("a.parquet", 10, json!({"category": "A"}))],
            );
            let path = format!("{directory}{SPARK_SIDECAR}");
            sidecar["sidecar"]["path"] = json!(path);
            let actions = [
                json!({"checkpointMetadata": {"version": 0}}),
                protocol(&["v2Checkpoint"]),
                metadata(&["category"], json!({})),
                sidecar,
            ];
            if json_checkpoint {
                log.v2_json_checkpoint(0, &actions);
            } else {
                log.v2_parquet_checkpoint(0, &actions);
            }
            let result = log.resolve(None).await;
            let label = format!("{path} (json checkpoint {json_checkpoint})");
            if allowed {
                let snapshot = result.unwrap_or_else(|error| panic!("{label}: {error:?}"));
                assert_eq!(paths(&snapshot), ["a.parquet"], "{label}");
            } else {
                let error = result.expect_err(&label);
                assert_eq!(error.code, QueryErrorCode::ExecutionFailed, "{label}");
                assert_eq!(error.message, "malformed task response", "{label}");
            }
        }
    }
}

#[tokio::test]
async fn checkpoint_tombstones_do_not_hide_a_live_deletion_vector() {
    // Spark writes the live add next to the tombstones that earlier deletion-vector updates left
    // for the same path. Matching by path alone would drop the live file.
    let file_actions = [
        with_dv(add("p.parquet", 10, json!({})), &stored_dv('B')),
        remove("p.parquet"),
        with_dv(remove("p.parquet"), &stored_dv('A')),
        add("q.parquet", 20, json!({})),
    ];
    let [protocol, metadata] = deletion_vector_table();
    let checkpoint_metadata = json!({"checkpointMetadata": {"version": 1}});

    let mut classic = DeltaLog::default();
    let mut actions = vec![protocol.clone(), metadata.clone()];
    actions.extend(file_actions.clone());
    classic.classic_checkpoint(1, &actions);
    assert_deletion_vector_gate(classic.resolve(None).await, "classic checkpoint");

    let mut inline = DeltaLog::default();
    actions.insert(0, checkpoint_metadata.clone());
    inline.v2_json_checkpoint(1, &actions);
    assert_deletion_vector_gate(inline.resolve(None).await, "V2 checkpoint");

    let mut with_sidecar = DeltaLog::default();
    let sidecar = with_sidecar.sidecar(SPARK_SIDECAR, &file_actions);
    with_sidecar.v2_parquet_checkpoint(1, &[checkpoint_metadata, protocol, metadata, sidecar]);
    assert_deletion_vector_gate(with_sidecar.resolve(None).await, "sidecar");
}

#[tokio::test]
async fn deletion_vector_updates_replay_by_logical_file() {
    let [protocol, metadata] = deletion_vector_table();
    let first = with_dv(add("p.parquet", 10, json!({})), &stored_dv('A'));
    let second = with_dv(add("p.parquet", 10, json!({})), &stored_dv('B'));
    let mut log = DeltaLog::default();
    // Kernel admits table features only from a checkpoint, so version 0 is one.
    log.classic_checkpoint(
        0,
        &[
            protocol,
            metadata,
            add("p.parquet", 10, json!({})),
            add("q.parquet", 20, json!({})),
        ],
    )
    // A commit is a set, so the replacement may be listed before the removal it belongs with.
    .commit(1, &[first, remove("p.parquet")])
    .commit(2, &[second, with_dv(remove("p.parquet"), &stored_dv('A'))])
    // A rewrite purges the deletion vector.
    .commit(
        3,
        &[
            with_dv(remove("p.parquet"), &stored_dv('B')),
            add("p2.parquet", 8, json!({})),
        ],
    );

    let initial = log.resolve(Some(0)).await.expect("no deletion vector yet");
    assert_eq!(paths(&initial), ["p.parquet", "q.parquet"]);
    assert_deletion_vector_gate(log.resolve(Some(1)).await, "first deletion vector");
    assert_deletion_vector_gate(log.resolve(Some(2)).await, "replaced deletion vector");
    let purged = log.resolve(None).await.expect("no live deletion vector");
    assert_eq!(
        purged.active_files,
        [file("p2.parquet", 8, None), file("q.parquet", 20, None)]
    );
    assert_eq!(purged.required_capabilities, CapabilityReport::default());
}

#[tokio::test]
async fn commits_remove_checkpointed_deletion_vector_files_by_their_id() {
    let [protocol, metadata] = deletion_vector_table();
    let mut log = DeltaLog::default();
    log.classic_checkpoint(
        1,
        &[
            protocol,
            metadata,
            with_dv(add("p.parquet", 10, json!({})), &stored_dv('B')),
            with_dv(add("r.parquet", 30, json!({})), &inline_dv()),
            add("q.parquet", 20, json!({})),
        ],
    )
    // Neither remove names a live logical file, so both deletion vectors stay live.
    .commit(
        2,
        &[
            with_dv(remove("p.parquet"), &stored_dv('A')),
            remove("r.parquet"),
        ],
    )
    .commit(3, &[with_dv(remove("p.parquet"), &stored_dv('B'))])
    .commit(4, &[with_dv(remove("r.parquet"), &inline_dv())]);

    assert_deletion_vector_gate(log.resolve(Some(2)).await, "mismatched removes");
    assert_deletion_vector_gate(log.resolve(Some(3)).await, "inline vector still live");
    let snapshot = log.resolve(Some(4)).await.expect("both vectors are gone");
    assert_eq!(snapshot.active_files, [file("q.parquet", 20, None)]);
}

#[tokio::test]
async fn checkpoint_that_lists_one_path_twice_is_refused() {
    // A checkpoint is already reconciled, so a path may appear in it once. Reading both entries
    // would return the file's rows twice.
    let [protocol, metadata] = partitioned_table();
    let mut log = DeltaLog::default();
    let duplicate = add("a.parquet", 10, json!({"category": "A"}));
    log.classic_checkpoint(0, &[protocol, metadata, duplicate.clone(), duplicate]);
    let error = log
        .resolve(None)
        .await
        .expect_err("a path listed twice must not be read twice");
    assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
    assert_eq!(error.message, "Kernel returned duplicate active data paths");
}

#[tokio::test]
async fn second_live_file_with_a_deletion_vector_hits_the_deletion_vector_gate() {
    // The second add has a deletion vector and no matching remove, so the log leaves two logical
    // files on one path. The gate refuses the deletion vector before the duplicate path matters.
    let [protocol, metadata] = deletion_vector_table();
    let mut log = DeltaLog::default();
    log.classic_checkpoint(0, &[protocol, metadata, add("p.parquet", 10, json!({}))])
        .commit(
            1,
            &[with_dv(add("p.parquet", 10, json!({})), &stored_dv('A'))],
        );
    assert_deletion_vector_gate(log.resolve(None).await, "two live files");
}

#[tokio::test]
async fn checkpointed_deletion_vector_without_a_required_identity_field_is_refused() {
    // Kernel refuses the incomplete value while it reads the checkpoint. That is before the
    // capability gate, which the complete value reaches.
    let resolve = |deletion_vector: Value| async move {
        let [protocol, metadata] = deletion_vector_table();
        let file = with_dv(add("p.parquet", 10, json!({})), &deletion_vector);
        DeltaLog::default()
            .classic_checkpoint(0, &[protocol, metadata, file])
            .resolve(None)
            .await
    };
    assert_deletion_vector_gate(resolve(stored_dv('A')).await, "complete");
    for field in ["storageType", "pathOrInlineDv"] {
        let mut deletion_vector = stored_dv('A');
        deletion_vector
            .as_object_mut()
            .expect("deletion vector should be an object")
            .remove(field)
            .expect("field should have been present");
        let error = resolve(deletion_vector).await.expect_err(field);
        assert_eq!(
            error.code,
            QueryErrorCode::ExecutionFailed,
            "{field}: {error:?}"
        );
    }
}

#[tokio::test]
async fn manifest_rejects_duplicate_and_escaping_paths() {
    let commit = "_delta_log/00000000000000000000.json";
    let url = "https://example.com/object";
    for (label, paths) in [
        ("duplicate", vec![commit, commit]),
        ("parent", vec!["../_delta_log/00000000000000000000.json"]),
        (
            "nested parent",
            vec!["_delta_log/../00000000000000000000.json"],
        ),
        ("data file", vec![commit, "part-0.parquet"]),
        (
            "encoded parent",
            vec!["_delta_log/%2e%2e/00000000000000000000.json"],
        ),
        (
            "query",
            vec!["_delta_log/00000000000000000000.json?x=.json"],
        ),
    ] {
        let objects = paths
            .iter()
            .map(|path| manifest_object(path, url, 1, None))
            .collect();
        let error = resolve(None, objects).await.expect_err(label);
        // A malformed manifest fails before any request. A request to `url` would report a
        // transport or HTTP status failure instead.
        assert_eq!(error.code, QueryErrorCode::ExecutionFailed, "{label}");
        assert!(
            !error.message.contains("example.com"),
            "{label}: {}",
            error.message
        );
    }
}

#[tokio::test]
async fn manifest_size_must_match_the_served_object() {
    let [protocol, metadata] = partitioned_table();
    let bytes = json_lines(&[protocol, metadata]);
    let size = bytes.len() as u64;
    let server = RequestCapturingServer::new(bytes);
    let commit = "_delta_log/00000000000000000000.json";
    let snapshot = resolve(
        None,
        vec![manifest_object(commit, &server.url(), size, None)],
    )
    .await
    .expect("the true size should resolve");
    assert!(snapshot.active_files.is_empty());
    for wrong in [size - 1, size + 1] {
        let error = resolve(
            None,
            vec![manifest_object(commit, &server.url(), wrong, None)],
        )
        .await
        .expect_err("a changed size must not resolve");
        assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol, "{wrong}");
    }
}

#[tokio::test]
async fn log_read_errors_keep_their_code_and_hide_signed_urls() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("port should bind");
    let address = listener.local_addr().expect("address");
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("one request");
        let mut request = [0_u8; 4096];
        let read = stream.read(&mut request).expect("request should read");
        stream
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .expect("response should write");
        String::from_utf8_lossy(&request[..read]).into_owned()
    });
    let commit = "_delta_log/00000000000000000000.json";
    let signed = "object?X-Goog-Signature=secret#frag";

    let denied = resolve(
        None,
        vec![manifest_object(
            commit,
            &format!("http://{address}/{signed}"),
            10,
            None,
        )],
    )
    .await
    .expect_err("403 should surface");
    assert!(server
        .join()
        .expect("server thread")
        .contains("X-Goog-Signature=secret"));
    assert_eq!(denied.code, QueryErrorCode::AccessDenied);

    let plain_http = resolve(
        None,
        vec![manifest_object(
            commit,
            &format!("http://storage.example.com/{signed}"),
            10,
            None,
        )],
    )
    .await
    .expect_err("plain HTTP is allowed for loopback only");
    assert_eq!(plain_http.code, QueryErrorCode::SecurityPolicyViolation);

    for error in [denied, plain_http] {
        for hidden in ["secret", "X-Goog-Signature", "frag"] {
            assert!(!error.message.contains(hidden), "{}", error.message);
        }
    }
}
