//! Benchmark fixtures: the `fact` table from `axon-dist-datagen` (#161: deterministic, with
//! deletion vectors and a Zipf `key`) and a 256-row `dim` table (one row per `key`, so every
//! join of `fact.key = dim.key` keeps exactly the fact's live rows).
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_datagen::{Config, Encoding, Mapping, Shape, Skew};
use parquet::arrow::ArrowWriter;
use serde_json::json;

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// The fact table's generator settings for `rows` physical rows in `files` files.
pub fn fact_config(rows: u64, files: u64) -> Config {
    Config {
        seed: 42,
        rows: Some(rows),
        target_bytes: None,
        files: Some(files),
        target_file_bytes: 32 << 20,
        // Row groups well under the leaf floor (16 MiB), so scans place on Workers.
        row_group_rows: 16_384,
        shape: Shape::Narrow,
        encoding: Encoding::Uncompressed,
        payload_bytes: 256,
        partition_by: vec![],
        mapping: Mapping::None,
        delete_percent: 1,
        skew: Skew::Zipf,
        null_percent: 5,
        float_edges: true,
        remove: false,
        checkpoint: false,
        allow_remote: false,
    }
}

/// Generates `fact` with the datagen library (local destinations only: its `--allow-remote`
/// guard stays off) and returns its manifest as JSON.
pub async fn write_fact(dir: &Path, rows: u64, files: u64) -> Result<serde_json::Value, Error> {
    std::fs::create_dir_all(dir)?;
    let url = url::Url::from_directory_path(dir.canonicalize()?)
        .map_err(|()| format!("{} is not an absolute directory", dir.display()))?;
    let manifest = axon_dist_datagen::generate(&url, &fact_config(rows, files)).await?;
    Ok(serde_json::json!({
        "snapshot_version": manifest.snapshot_version,
        "files": manifest.files.len(),
        "physical_rows": manifest.physical_rows,
        "live_rows": manifest.live_rows,
        "parquet_bytes": manifest.parquet_bytes,
        "config": manifest.config,
    }))
}

/// Writes `dim`: `key` 0..=255 (one row each), `kname`, `weight`.
pub fn write_dim(dir: &Path) -> Result<serde_json::Value, Error> {
    std::fs::create_dir_all(dir.join("_delta_log"))?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("kname", DataType::Utf8, false),
        Field::new("weight", DataType::Int64, false),
    ]));
    let keys: Vec<i64> = (0..256).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(keys.clone())),
            Arc::new(StringArray::from_iter_values(
                keys.iter().map(|k| format!("key-{k:03}")),
            )),
            Arc::new(Int64Array::from_iter_values(keys.iter().map(|k| k * 3 + 1))),
        ],
    )?;
    let path = "part-00000.parquet";
    let mut writer = ArrowWriter::try_new(std::fs::File::create(dir.join(path))?, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    let size = std::fs::metadata(dir.join(path))?.len();
    let field =
        |name: &str, ty: &str| json!({"name": name, "type": ty, "nullable": false, "metadata": {}});
    let schema_string = json!({"type": "struct", "fields": [
        field("key", "long"), field("kname", "string"), field("weight", "long")
    ]})
    .to_string();
    let actions = [
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {"id": "axon-bench-dim", "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string, "partitionColumns": [], "configuration": {},
            "createdTime": 0}}),
        json!({"add": {"path": path, "partitionValues": {}, "size": size, "modificationTime": 0,
            "dataChange": true, "stats": json!({"numRecords": 256}).to_string()}}),
    ];
    let log: String = actions.iter().map(|a| format!("{a}\n")).collect();
    std::fs::write(dir.join("_delta_log/00000000000000000000.json"), log)?;
    Ok(json!({"snapshot_version": 0, "files": 1, "live_rows": 256, "parquet_bytes": size}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fixtures_are_deterministic_delta_tables() {
        let dir = tempfile::tempdir().unwrap();
        let fact = write_fact(&dir.path().join("fact"), 4_000, 2)
            .await
            .unwrap();
        assert_eq!(fact["physical_rows"], 4_000);
        assert_eq!(fact["live_rows"], 4_000 - 40);
        let dim = write_dim(&dir.path().join("dim")).unwrap();
        assert_eq!(dim["live_rows"], 256);
        assert!(dir
            .path()
            .join("dim/_delta_log/00000000000000000000.json")
            .is_file());
        // The same seed and settings write the same objects.
        let again = write_fact(&dir.path().join("fact-2"), 4_000, 2)
            .await
            .unwrap();
        assert_eq!(again["parquet_bytes"], fact["parquet_bytes"]);
    }
}
