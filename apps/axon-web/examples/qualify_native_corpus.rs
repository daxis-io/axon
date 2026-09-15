//! Baseline-only fixture verification using the pinned native Delta reader.
//! Expected values come from the independent arithmetic corpus, not this engine.
use std::{
    collections::BTreeSet,
    env,
    error::Error,
    fs::{self, File},
    io,
    path::{Component, Path},
};

use arrow_array::{Array, Float64Array};
use arrow_schema::DataType;
use deltalake::datafusion::prelude::SessionContext;
use deltalake::parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().collect();
    if args.len() != 3 {
        return Err("usage: qualify_native_corpus <fixture-root> <new-report.json>".into());
    }
    let root = Path::new(&args[1]);
    let manifest_bytes = fs::read(root.join("fixture-manifest.json"))?;
    let manifest: Value = serde_json::from_slice(&manifest_bytes)?;
    let versions = json!([0, 1, 256, 511, 1022, 1023]);
    if manifest["fixture_revision"] != "full-stack-replay-1024-v1"
        || manifest["commit_count"] != 1024
        || manifest["latest_version"] != 1023
        || manifest["selected_versions"] != versions
    {
        return Err("expected declared 1024-commit replay fixture".into());
    }
    let oracle_bytes = fs::read(root.join("arithmetic-oracle.json"))?;
    let expected: Vec<Value> = serde_json::from_slice(&oracle_bytes)?;
    if json!(
        expected
            .iter()
            .map(|o| o["version"].clone())
            .collect::<Vec<_>>()
    ) != versions
    {
        return Err("expected all six declared historical oracles in order".into());
    }
    let table_root = root.join("table");
    if !fs::symlink_metadata(&table_root)?.is_dir() {
        return Err("table root must be a real directory".into());
    }
    let mut paths = BTreeSet::new();
    for object in manifest["objects"].as_array().ok_or("missing objects")? {
        let relative = object["relative_path"].as_str().ok_or("missing path")?;
        if relative.is_empty()
            || !paths.insert(relative)
            || Path::new(relative)
                .components()
                .any(|c| !matches!(c, Component::Normal(_)))
        {
            return Err("object path must be unique and relative without traversal".into());
        }
        let mut path = table_root.clone();
        for component in Path::new(relative).components() {
            path.push(component);
            if fs::symlink_metadata(&path)?.file_type().is_symlink() {
                return Err("fixture paths cannot contain symlinks".into());
            }
        }
        let metadata = fs::metadata(&path)?;
        if !metadata.is_file() || Some(metadata.len()) != object["size_bytes"].as_u64() {
            return Err("fixture object type or size mismatch".into());
        }
        let mut hash = Sha256::new();
        io::copy(&mut File::open(path)?, &mut hash)?;
        if object["sha256"].as_str() != Some(format!("{:x}", hash.finalize()).as_str()) {
            return Err("fixture object SHA-256 mismatch".into());
        }
    }
    if paths.is_empty() {
        return Err("empty fixture object inventory".into());
    }
    let mut files = Vec::new();
    for object in manifest["objects"].as_array().ok_or("missing objects")? {
        let relative = object["relative_path"].as_str().ok_or("missing path")?;
        if !relative.ends_with(".parquet") {
            continue;
        }
        let reader = SerializedFileReader::new(File::open(table_root.join(relative))?)?;
        let metadata = reader.metadata();
        files.push(json!({"path":relative, "rows":metadata.file_metadata().num_rows(),
            "row_group_rows":metadata.row_groups().iter().map(|g|g.num_rows()).collect::<Vec<_>>() }));
    }
    let mut queries = Vec::new();
    for oracle in expected {
        let version = oracle["version"].as_u64().ok_or("missing version")?;
        let uri = deltalake::ensure_table_uri(table_root.to_string_lossy())?;
        let table = deltalake::open_table_with_version(uri, version).await?;
        if table.version() != Some(version) {
            return Err("loaded snapshot differs from requested version".into());
        }
        let session = SessionContext::new();
        table.update_datafusion_session(&session.state())?;
        session.register_table("spill_conformance", table.table_provider().await?)?;
        let batches = session
            .sql(oracle["sql"].as_str().ok_or("missing SQL")?)
            .await?
            .collect()
            .await?;
        let schema = batches.first().ok_or("missing result batch")?.schema();
        let columns: Vec<_> = schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        let mut rows = Vec::new();
        for batch in batches {
            for row_index in 0..batch.num_rows() {
                let mut row = Vec::new();
                for column in batch.columns() {
                    row.push(if column.is_null(row_index) {
                        None
                    } else if column.data_type() == &DataType::Float64 {
                        Some(
                            column
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .ok_or("float downcast")?
                                .value(row_index)
                                .to_string(),
                        )
                    } else {
                        Some(deltalake::arrow::util::display::array_value_to_string(
                            column.as_ref(),
                            row_index,
                        )?)
                    });
                }
                rows.push(row);
            }
        }
        let result = json!({"version":version,"columns":columns,"rows":rows});
        if result["columns"] != oracle["columns"] || result["rows"] != oracle["rows"] {
            return Err(
                format!("independent oracle mismatch at version {version}: {result}").into(),
            );
        }
        queries.push(result);
    }
    let report = json!({"schema_version":1,"scope":"fixture layout and native historical-query correctness, not performance",
        "fixture_manifest_sha256":format!("{:x}", Sha256::digest(&manifest_bytes)),
        "arithmetic_oracle_sha256":format!("{:x}", Sha256::digest(&oracle_bytes)),
        "reader":"pinned Axon native deltalake with DataFusion",
        "query_engine_independence":"Python arithmetic expected values are independent; reader is not an Axon-native-stack differential",
        "verified_object_count":paths.len(),"fixture_revision":manifest["fixture_revision"],"parquet_files":files,"historical_queries":queries,"passed":true});
    serde_json::to_writer_pretty(
        File::options()
            .write(true)
            .create_new(true)
            .open(&args[2])?,
        &report,
    )?;
    Ok(())
}
