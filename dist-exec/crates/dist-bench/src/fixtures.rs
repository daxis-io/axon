//! Benchmark fixtures: the `fact` table from `axon-dist-datagen` (#161: deterministic, with
//! deletion vectors and a Zipf `key`) and a 256-row `dim` table (one row per `key`, so every
//! join of `fact.key = dim.key` keeps exactly the fact's live rows).
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_datagen::{Config, Encoding, Mapping, Shape, Skew};
use delta_kernel::{
    committer::FileSystemCommitter, engine::arrow_conversion::TryFromArrow, schema::StructType,
    transaction::create_table::create_table, FileMeta,
};
use delta_kernel_default_engine::{
    build_add_file_metadata, parquet::DataFileMetadata, storage::store_from_url,
    DefaultEngineBuilder,
};
use object_store::ObjectStoreExt;
use parquet::arrow::ArrowWriter;
use serde_json::json;
use uuid::Uuid;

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
    const ROWS: i64 = 256;
    const PATH: &str = "part-00000.parquet";
    // Fixed identities for independent copies of this immutable fixture.
    const TABLE_ID: Uuid = Uuid::from_u128(0x24193f82_e2f1_44a5_badb_b0b4d95536ab);
    const COMMIT_ID: Uuid = Uuid::from_u128(0x9d4721d5_b422_4042_9e40_f9900578dd0a);
    const CREATED_TIME_MS: i64 = 0;
    const COMMIT_TIMESTAMP_MS: i64 = 0;

    std::fs::create_dir_all(dir)?;
    let url = url::Url::from_directory_path(dir.canonicalize()?)
        .map_err(|()| format!("{} is not an absolute directory", dir.display()))?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("kname", DataType::Utf8, false),
        Field::new("weight", DataType::Int64, false),
    ]));
    let delta_schema = Arc::new(StructType::try_from_arrow(schema.clone())?);
    let engine = DefaultEngineBuilder::new(store_from_url(&url)?).build();
    let mut txn = create_table(
        url.as_str(),
        delta_schema,
        "axon-dist-bench",
        /* data_change */ true,
    )
    .with_deterministic_create_metadata(TABLE_ID, CREATED_TIME_MS, COMMIT_ID, COMMIT_TIMESTAMP_MS)
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    let write_context = txn.write_state()?.write_context_builder().build()?;

    let keys: Vec<i64> = (0..ROWS).collect();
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
    let parquet_path = dir.join(PATH);
    let mut writer = ArrowWriter::try_new(std::fs::File::create_new(&parquet_path)?, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    let size = std::fs::metadata(parquet_path)?.len();
    let file = FileMeta {
        location: url.join(PATH)?,
        last_modified: 0,
        size,
    };
    let stats = StructArray::from(vec![(
        Arc::new(Field::new("numRecords", DataType::Int64, true)),
        Arc::new(Int64Array::from(vec![ROWS])) as ArrayRef,
    )]);
    txn.add_files(build_add_file_metadata(
        DataFileMetadata::new(file, stats),
        &write_context,
    )?);
    let outcome = txn.commit(&engine)?;
    if !outcome.is_committed() {
        return Err(format!("dimension CREATE did not commit: {outcome:?}").into());
    }
    Ok(json!({"snapshot_version": 0, "files": 1, "live_rows": ROWS, "parquet_bytes": size}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use delta_kernel::{
        arrow::compute::concat_batches, engine::arrow_data::ArrowEngineData, Snapshot,
    };

    #[tokio::test]
    async fn fixtures_are_deterministic_delta_tables() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = dir.path().join("fixture %");
        let fact = write_fact(&fixture.join("fact"), 4_000, 2).await.unwrap();
        assert_eq!(fact["physical_rows"], 4_000);
        assert_eq!(fact["live_rows"], 4_000 - 40);
        let dim_dir = fixture.join("dim");
        let dim = write_dim(&dim_dir).unwrap();
        let log = "_delta_log/00000000000000000000.json";
        let parquet = "part-00000.parquet";
        let log_bytes = std::fs::read(dim_dir.join(log)).unwrap();
        let parquet_bytes = std::fs::read(dim_dir.join(parquet)).unwrap();
        assert_eq!(
            dim,
            json!({"snapshot_version": 0, "files": 1, "live_rows": 256, "parquet_bytes": parquet_bytes.len()})
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("kname", DataType::Utf8, false),
            Field::new("weight", DataType::Int64, false),
        ]));
        let actions: Vec<serde_json::Value> = std::str::from_utf8(&log_bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let action = |name: &str| {
            let mut matches = actions.iter().filter_map(|entry| entry.get(name));
            let only = matches.next().unwrap();
            assert!(matches.next().is_none(), "duplicate {name} action");
            only
        };
        let protocol = action("protocol");
        assert_eq!(protocol["minReaderVersion"], 3);
        assert_eq!(protocol["minWriterVersion"], 7);
        assert_eq!(protocol["readerFeatures"], json!([]));
        assert_eq!(protocol["writerFeatures"], json!(["invariants"]));
        let metadata = action("metaData");
        assert_eq!(metadata["id"], "24193f82-e2f1-44a5-badb-b0b4d95536ab");
        assert_eq!(metadata["createdTime"], 0);
        assert_eq!(metadata["format"]["provider"], "parquet");
        assert_eq!(metadata["format"]["options"], json!({}));
        assert_eq!(metadata["partitionColumns"], json!([]));
        assert_eq!(metadata["configuration"], json!({}));
        assert_eq!(
            serde_json::from_str::<StructType>(metadata["schemaString"].as_str().unwrap()).unwrap(),
            StructType::try_from_arrow(schema.clone()).unwrap()
        );
        let commit = action("commitInfo");
        assert_eq!(commit["operation"], "CREATE TABLE");
        assert_eq!(commit["txnId"], "9d4721d5-b422-4042-9e40-f9900578dd0a");
        assert_eq!(commit["timestamp"], 0);
        let add = action("add");
        assert_eq!(add["path"], parquet);
        assert_eq!(add["size"], parquet_bytes.len());
        assert_eq!(add["partitionValues"], json!({}));
        assert_eq!(add["modificationTime"], 0);
        assert_eq!(add["dataChange"], true);
        assert!(add.get("deletionVector").is_none());
        let stats: serde_json::Value =
            serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
        assert_eq!(stats["numRecords"], 256);

        let other = dir.path().join("dim-2");
        assert_eq!(write_dim(&other).unwrap(), dim);
        assert!(write_dim(&dim_dir).is_err());
        for root in [&dim_dir, &other] {
            assert_eq!(std::fs::read_dir(root).unwrap().count(), 2);
            assert_eq!(
                std::fs::read_dir(root.join("_delta_log")).unwrap().count(),
                1
            );
            assert_eq!(std::fs::read(root.join(log)).unwrap(), log_bytes);
            assert_eq!(std::fs::read(root.join(parquet)).unwrap(), parquet_bytes);
        }
        let orphan = dir.path().join("orphan");
        std::fs::create_dir(&orphan).unwrap();
        std::fs::write(orphan.join(parquet), b"existing").unwrap();
        assert!(write_dim(&orphan).is_err());
        assert_eq!(std::fs::read(orphan.join(parquet)).unwrap(), b"existing");
        assert!(!orphan.join(log).exists());

        let url = url::Url::from_directory_path(dim_dir.canonicalize().unwrap()).unwrap();
        let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
        let snapshot = Snapshot::builder_for(url)
            .at_version(0)
            .build(engine.as_ref())
            .unwrap();
        assert_eq!(snapshot.version(), 0);
        let batches: Vec<RecordBatch> = snapshot
            .scan_builder()
            .build()
            .unwrap()
            .execute(engine)
            .unwrap()
            .map(|batch| {
                RecordBatch::from(*ArrowEngineData::try_from_engine_data(batch.unwrap()).unwrap())
            })
            .collect();
        assert_eq!(batches[0].schema(), schema);
        let readback = concat_batches(&schema, &batches).unwrap();
        assert_eq!(readback.num_rows(), 256);
        let keys = readback
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let names = readback
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let weights = readback
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for (i, key) in (0..256).enumerate() {
            assert_eq!(keys.value(i), key);
            assert_eq!(names.value(i), format!("key-{key:03}"));
            assert_eq!(weights.value(i), key * 3 + 1);
        }
        // The same seed and settings write the same objects.
        let again = write_fact(&dir.path().join("fact-2"), 4_000, 2)
            .await
            .unwrap();
        assert_eq!(again["parquet_bytes"], fact["parquet_bytes"]);
    }
}

const MANIFEST_LIMIT: u64 = 4 << 20;
const OBJECT_LIMIT: u64 = 256 << 20;

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct ObjectPin {
    key: String,
    bytes: u64,
    sha256: String,
}

#[derive(serde::Deserialize)]
struct TablePin {
    snapshot_version: u64,
}

#[derive(serde::Deserialize)]
struct Dataset {
    schema: String,
    fact: TablePin,
    dim: TablePin,
    objects: Vec<ObjectPin>,
}

pub type Pins = Vec<(&'static str, String, u64)>;

pub fn sha256(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex(&sha2::Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn file_sha256(path: &Path) -> Result<String, Error> {
    use sha2::Digest;
    use std::io::Read;
    let mut hash = sha2::Sha256::new();
    let mut file = std::fs::File::open(path)?;
    let mut buf = [0; 64 << 10];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    Ok(hex(&hash.finalize()))
}

pub fn inventory(dir: &Path) -> Result<Vec<ObjectPin>, Error> {
    fn visit(dir: &Path, relative: &str, objects: &mut Vec<ObjectPin>) -> Result<(), Error> {
        for entry in std::fs::read_dir(dir.join(relative))? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| "non-UTF-8 fixture path")?;
            let key = format!("{relative}/{name}");
            if entry.file_type()?.is_dir() {
                visit(dir, &key, objects)?;
            } else if name != "datagen-manifest.json" {
                if !entry.file_type()?.is_file() {
                    return Err(format!("not a regular fixture object: {key}").into());
                }
                objects.push(ObjectPin {
                    key,
                    bytes: entry.metadata()?.len(),
                    sha256: file_sha256(&entry.path())?,
                });
            }
        }
        Ok(())
    }
    let mut objects = Vec::new();
    for name in ["fact", "dim"] {
        visit(dir, name, &mut objects)?;
    }
    objects.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    Ok(objects)
}

/// Check both the externally supplied manifest identity and every fixture object, one at a time.
pub async fn verify(
    path: &Path,
    expected: &str,
    store: &dyn object_store::ObjectStore,
    catalog: &axon_front_door::Catalog,
) -> Result<(serde_json::Value, Pins), Error> {
    use futures::TryStreamExt;
    use sha2::Digest;
    use std::io::Read;

    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MANIFEST_LIMIT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MANIFEST_LIMIT || sha256(&bytes) != expected {
        return Err("fixture manifest SHA-256 mismatch or size limit exceeded".into());
    }
    let data: Dataset = serde_json::from_slice(&bytes)?;
    if data.schema != "axon-bench-fixture-v1"
        || data.objects.is_empty()
        || !data.objects.windows(2).all(|w| w[0].key < w[1].key)
    {
        return Err("unsupported or empty fixture inventory".into());
    }

    let mut pins = Vec::new();
    let mut bucket = None;
    for (name, version) in [
        ("fact", data.fact.snapshot_version),
        ("dim", data.dim.snapshot_version),
    ] {
        let uri = catalog
            .uri(name)
            .ok_or_else(|| format!("no {name} table in catalog"))?;
        let url = url::Url::parse(uri)?;
        let table_bucket =
            axon_front_door::hosted::bucket_of(uri).ok_or("expected an object-store catalog")?;
        if url.path() != format!("/{name}/")
            || url.query().is_some()
            || url.fragment().is_some()
            || bucket.as_ref().is_some_and(|b| b != &table_bucket)
        {
            return Err("catalog must name fact/ and dim/ in one fixture bucket".into());
        }
        bucket = Some(table_bucket);
        let log = format!("{name}/_delta_log/{version:020}.json");
        if !data.objects.iter().any(|object| object.key == log) {
            return Err(format!("fixture inventory does not contain pinned snapshot {log}").into());
        }
        pins.push((name, uri.to_string(), version));
    }

    // Generated fixtures have immutable object keys. Reject unlisted objects under either table:
    // an alternative log/checkpoint could otherwise change replay at the very same version.
    for name in ["fact", "dim"] {
        let prefix = object_store::path::Path::parse(name)?;
        let mut listing = store.list(Some(&prefix));
        while let Some(meta) = listing.try_next().await? {
            let key = meta.location.as_ref();
            if key == format!("{name}/datagen-manifest.json") {
                continue;
            }
            if data
                .objects
                .binary_search_by(|o| o.key.as_str().cmp(key))
                .is_err()
            {
                return Err(format!("unlisted fixture object {key}").into());
            }
        }
    }
    for object in &data.objects {
        let key = &object.key;
        let location = object_store::path::Path::parse(key)?;
        if location.as_ref() != key
            || !(key.starts_with("fact/") || key.starts_with("dim/"))
            || object.bytes > OBJECT_LIMIT
        {
            return Err(format!("invalid or oversized fixture object {key}").into());
        }
        let got = store.get(&location).await?;
        if got.meta.size != object.bytes {
            return Err(format!("fixture object size mismatch: {key}").into());
        }
        let mut stream = got.into_stream();
        let mut hash = sha2::Sha256::new();
        let mut count = 0;
        while let Some(chunk) = stream.try_next().await? {
            count += chunk.len() as u64;
            if count > object.bytes {
                return Err(format!("fixture object exceeded its pinned size: {key}").into());
            }
            hash.update(chunk);
        }
        if count != object.bytes || hex(&hash.finalize()) != object.sha256 {
            return Err(format!("fixture object SHA-256 mismatch: {key}").into());
        }
    }
    Ok((serde_json::from_slice(&bytes)?, pins))
}

#[derive(Clone, Default, serde::Serialize)]
pub struct SourceIdentity {
    revision: &'static str,
    binary_sha256: String,
}

impl SourceIdentity {
    pub fn current() -> Result<Self, Error> {
        Ok(Self {
            revision: env!("AXON_BENCH_REVISION"),
            binary_sha256: file_sha256(&std::env::current_exe()?)?,
        })
    }
}
