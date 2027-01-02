#![cfg(not(target_arch = "wasm32"))]

use std::{collections::BTreeMap, fs, path::Path};

use arrow_array::{cast::AsArray, types::Int64Type};
use bytes::Bytes;
use datafusion::arrow::json::ReaderBuilder;
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use wasm_datafusion_poc::{resolve_kernel_snapshot, WasmDataFusionEngine};

#[allow(dead_code)]
mod support;
use support::RequestCapturingServer;

const URI: &str = "https://example.test/sidecars/";
const UUID: &str = "99cabe18-f541-4a52-b8fb-3f488d113032";
const LOG: &str = "_delta_log/00000000000000000005";
type Table = BTreeMap<String, Vec<u8>>;

fn fixture(name: &str) -> Table {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../apps/axon-web/tests/fixtures")
        .join(format!("canonical-checkpoint-v2-{name}"));
    let manifest: Value =
        serde_json::from_slice(&fs::read(root.join("fixture-manifest.json")).unwrap()).unwrap();
    manifest["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|object| {
            let path = object["relative_path"].as_str().unwrap();
            (
                path.to_owned(),
                fs::read(root.join("table").join(path)).unwrap(),
            )
        })
        .collect()
}

// Use the real V2 checkpoint schema for the same actions as the JSON variant.
fn parquet(actions: &[Value]) -> Vec<u8> {
    let (_, bytes) = fixture("sidecar")
        .into_iter()
        .find(|(p, _)| p.starts_with(LOG))
        .unwrap();
    let schema = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
        .unwrap()
        .schema()
        .clone();
    let mut decoder = ReaderBuilder::new(schema.clone()).build_decoder().unwrap();
    decoder.serialize(actions).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&decoder.flush().unwrap().unwrap()).unwrap();
    writer.into_inner().unwrap()
}

#[derive(Clone, Copy, PartialEq)]
enum Top {
    Json,
    Parquet,
    Multipart,
}

async fn check(top: Top, two: bool, tail: bool) {
    let mut table = fixture(if two {
        "json-multi-sidecar-tail"
    } else {
        "json-sidecar-tail"
    });
    let add = table
        .remove("_delta_log/00000000000000000007.json")
        .unwrap();
    let remove = "_delta_log/00000000000000000006.json";
    let removed: Value = serde_json::from_slice(&table[remove]).unwrap();
    if !tail {
        table.remove(remove);
    }
    if two {
        // The fixture re-adds the fifth file at version 7. Retain that add as commit 5.
        table.insert(format!("{LOG}.json"), add);
    }
    let checkpoint = table
        .keys()
        .find(|p| p.starts_with(LOG) && p.contains(".checkpoint."))
        .unwrap()
        .clone();
    let mut actions: Vec<Value> =
        serde_json::Deserializer::from_slice(&table.remove(&checkpoint).unwrap())
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
    for (i, action) in actions.iter_mut().enumerate() {
        // These files have no DVs. Disable the unrelated manifest capability gate.
        if let Some(protocol) = action.get_mut("protocol") {
            protocol["readerFeatures"] = json!(["v2Checkpoint"]);
            protocol["writerFeatures"] = json!(["v2Checkpoint"]);
        }
        if let Some(metadata) = action.get_mut("metaData") {
            metadata["configuration"] = json!({"delta.checkpointPolicy":"v2"});
        }
        if let Some(sidecar) = action.get_mut("sidecar") {
            let old = sidecar["path"].as_str().unwrap();
            // Keep Spark names for the malformed case so the old name check cannot mask it.
            if top != Top::Multipart {
                let bytes = table
                    .remove(&format!("_delta_log/_sidecars/{old}"))
                    .unwrap();
                let name = format!("aec23d5c-e86d-4012-adcc-d4f08ad6723{i}.parquet");
                table.insert(format!("_delta_log/_sidecars/{name}"), bytes);
                sidecar["path"] = json!(name);
            }
        }
    }
    match top {
        Top::Json => {
            let lines: String = actions.iter().map(|a| format!("{a}\n")).collect();
            table.insert(checkpoint, lines.into_bytes());
        }
        Top::Parquet => {
            table.insert(
                format!("{LOG}.checkpoint.{UUID}.parquet"),
                parquet(&actions),
            );
        }
        Top::Multipart => {
            table.insert(
                format!("{LOG}.checkpoint.0000000001.0000000002.parquet"),
                parquet(&actions),
            );
            table.insert(
                format!("{LOG}.checkpoint.0000000002.0000000002.parquet"),
                parquet(&[json!({"txn":{"appId":"other","version":1}})]),
            );
        }
    }

    let mut servers = Vec::new();
    let mut manifest = Vec::new();
    let mut staged = Vec::new();
    let mut expected = Vec::new();
    for (path, bytes) in table {
        if path.starts_with("_delta_log/") {
            let server =
                RequestCapturingServer::new_with_etag(bytes.clone(), Some("\"v1\"".into()));
            manifest.push(serde_json::from_value(json!({
                "relative_path":path, "url":server.url(), "size_bytes":bytes.len(), "etag":"\"v1\""
            })).unwrap());
            servers.push(server);
        } else {
            let encoded = path.replace('%', "%25");
            if !tail || removed["remove"]["path"] != encoded {
                expected.push(encoded);
            }
        }
        staged.push(
            json!({"relative_path":path, "sha256":format!("{:x}",Sha256::digest(&bytes)),
            "size_bytes":bytes.len(), "last_modified_ms":1_704_067_200_000i64, "bytes":bytes}),
        );
    }
    let version = if tail { 6 } else { 5 };
    let selection = two.then_some(version);
    let mut engine = WasmDataFusionEngine::new();
    let opened = engine
        .open_canonical_checkpoint_table(
            "fixture".into(),
            URI,
            selection,
            &json!(staged).to_string(),
        )
        .await;
    let resolved = resolve_kernel_snapshot(URI.into(), selection, manifest)
        .await
        .map(|r| r.descriptor);
    if top == Top::Multipart {
        assert!(
            opened.is_err() && resolved.is_err(),
            "staged: {opened:?}, manifest: {resolved:?}"
        );
        return;
    }
    assert_eq!(opened.unwrap(), version);
    let snapshot = resolved.unwrap();
    assert_eq!(snapshot.snapshot_version, version as i64);
    assert_eq!(
        snapshot
            .active_files
            .into_iter()
            .map(|f| f.path)
            .collect::<Vec<_>>(),
        expected
    );
    let (_, batches) = engine
        .sql_to_record_batches("SELECT id, value FROM fixture ORDER BY id")
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch.column(0).as_primitive::<Int64Type>();
        let values = batch.column(1).as_string::<i32>();
        rows.extend((0..batch.num_rows()).map(|i| (ids.value(i), values.value(i).to_owned())));
    }
    let count = if tail { 4 } else { 5 };
    assert_eq!(
        rows,
        (1..=count)
            .map(|id| (id, format!("value_{id}")))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn uuid_json() {
    check(Top::Json, false, false).await;
}
#[tokio::test]
async fn uuid_json_with_tail() {
    check(Top::Json, false, true).await;
}
#[tokio::test]
async fn uuid_parquet() {
    check(Top::Parquet, false, false).await;
}
#[tokio::test]
async fn uuid_parquet_with_tail() {
    check(Top::Parquet, false, true).await;
}
#[tokio::test]
async fn two_uuids_at_checkpoint_with_own_commit() {
    check(Top::Json, true, false).await;
}
#[tokio::test]
async fn refuses_sidecars_only_in_first_part() {
    check(Top::Multipart, true, false).await;
}
