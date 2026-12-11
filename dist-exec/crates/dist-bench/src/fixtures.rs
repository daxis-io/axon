//! Benchmark fixtures: the `fact` table from `axon-dist-datagen` (#161: deterministic, with
//! deletion vectors and a Zipf `key`) and a 256-row `dim` table (one row per `key`, so every
//! join of `fact.key = dim.key` keeps exactly the fact's live rows).
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_datagen::{Config, Encoding, Mapping, Shape, Skew};
use object_store::ObjectStoreExt;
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

    #[test]
    fn hosted_source_requires_known_clean_tracked_tree() {
        for (revision, tracked_tree, allowed) in [
            ("abc", "clean", true),
            ("abc", "dirty", false),
            ("abc", "unverified", false),
            ("unknown", "clean", false),
        ] {
            let source = SourceIdentity {
                revision,
                tracked_tree,
                binary_sha256: String::new(),
            };
            assert_eq!(source.require_clean().is_ok(), allowed);
        }
    }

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

    #[tokio::test]
    async fn tier_verification_binds_only_the_exact_tables_objects_and_snapshots() {
        use axon_front_door::Catalog;
        use object_store::{memory::InMemory, path::Path as ObjectPath};

        async fn load(store: &InMemory, dir: &Path, tier: &str) -> Vec<ObjectPin> {
            let objects = inventory(dir).unwrap();
            for object in &objects {
                store
                    .put(
                        &ObjectPath::parse(format!("{tier}{}", object.key)).unwrap(),
                        std::fs::read(dir.join(&object.key)).unwrap().into(),
                    )
                    .await
                    .unwrap();
            }
            objects
        }

        let bucket = tempfile::tempdir().unwrap();
        // Delta Kernel expects lexicographically ordered listings for hosted-shaped URIs.
        let store = Arc::new(InMemory::new());
        for invalid in ["", "/", "tiny", "tiny//", "../tiny/", "%74iny/", "tiny/\n"] {
            assert!(fixture_prefix(Some(invalid), false).is_err(), "{invalid:?}");
        }
        assert!(fixture_prefix(None, true).is_err());
        assert_eq!(fixture_prefix(None, false).unwrap(), "");

        // A sibling that would be visible to an over-broad listing.
        store
            .put(
                &ObjectPath::from("tiny-extra/fact/unlisted"),
                b"outside the selected tier".to_vec().into(),
            )
            .await
            .unwrap();
        // A real bucket-root decoy detects accidental key rebasing, not just missing keys.
        write_fact(&bucket.path().join("fact"), 200, 1)
            .await
            .unwrap();
        write_dim(&bucket.path().join("dim")).unwrap();
        load(&store, bucket.path(), "").await;
        for (tier, rows) in [("tiny/", 400), ("10g/", 600)] {
            let prefix = fixture_prefix(Some(tier), true).unwrap();
            let dir = bucket.path().join(prefix);
            let fact = write_fact(&dir.join("fact"), rows, 2).await.unwrap();
            let dim = write_dim(&dir.join("dim")).unwrap();
            // Latest dim is empty. Its verified earlier pin still has all 256 rows.
            std::fs::write(
                dir.join("dim/_delta_log/00000000000000000001.json"),
                concat!(
                    r#"{"remove":{"path":"part-00000.parquet","dataChange":true}}"#,
                    "\n"
                ),
            )
            .unwrap();
            store
                .put(
                    &ObjectPath::from(format!("{tier}fact-extra/unlisted")),
                    b"outside the fact table".to_vec().into(),
                )
                .await
                .unwrap();
            let mut data = json!({
                "schema": "axon-bench-fixture-v1", "fact": fact, "dim": dim,
                "objects": load(&store, &dir, tier).await,
            });
            let manifest = dir.join("bench-dataset.json");
            let bytes = serde_json::to_vec(&data).unwrap();
            let hash = sha256(&bytes);
            std::fs::write(&manifest, bytes).unwrap();
            for scheme in ["r2", "s3"] {
                let catalog = Catalog::parse(&format!(
                    "fact={scheme}://fixtures/{tier}fact/,dim={scheme}://fixtures/{tier}dim/"
                ))
                .unwrap();
                let (_, pins) = verify(&manifest, &hash, store.as_ref(), &catalog, prefix)
                    .await
                    .unwrap();
                assert_eq!(pins[0].1, format!("{scheme}://fixtures/{tier}fact/"));
                assert_eq!(
                    pins[0].2,
                    data["fact"]["snapshot_version"].as_u64().unwrap()
                );
                assert_eq!(pins[1].2, 0);
                // The oracle must open the verified subtree at the pinned versions.
                let oracle = crate::oracle::Oracle::new(
                    store.clone(),
                    &pins,
                    bucket.path(),
                    crate::oracle::DEFAULT_MEMORY_BYTES,
                    crate::oracle::DEFAULT_SPILL_BYTES,
                )
                .await
                .unwrap();
                for (sql, expected_rows) in [
                    (
                        "SELECT id FROM fact",
                        data["fact"]["live_rows"].as_u64().unwrap(),
                    ),
                    ("SELECT key FROM dim", 256),
                ] {
                    let result = oracle
                        .execute(sql, crate::workloads::Compare::Multiset)
                        .await
                        .unwrap();
                    assert_eq!(result.digest.rows, expected_rows, "{scheme} {tier} {sql}");
                }
                let mut latest = pins;
                latest[1].2 = 1;
                let latest = crate::oracle::Oracle::new(
                    store.clone(),
                    &latest,
                    bucket.path(),
                    crate::oracle::DEFAULT_MEMORY_BYTES,
                    crate::oracle::DEFAULT_SPILL_BYTES,
                )
                .await
                .unwrap();
                assert_eq!(
                    latest
                        .execute("SELECT key FROM dim", crate::workloads::Compare::Multiset)
                        .await
                        .unwrap()
                        .digest
                        .rows,
                    0
                );
            }

            let fact_uri = format!("r2://fixtures/{tier}fact/");
            for bad_dim in [
                "r2://fixtures/dim/".to_owned(),
                "r2://fixtures/tiny-extra/dim/".to_owned(),
                format!("r2://other/{tier}dim/"),
                format!("r2://fixtures/{tier}nested/dim/"),
                format!("r2://fixtures/{tier}%64im/"),
            ] {
                let catalog = Catalog::parse(&format!("fact={fact_uri},dim={bad_dim}")).unwrap();
                assert!(verify(&manifest, &hash, store.as_ref(), &catalog, prefix)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("exact fact/ and dim/"));
            }

            let catalog =
                Catalog::parse(&format!("fact={fact_uri},dim=r2://fixtures/{tier}dim/")).unwrap();
            store
                .put(
                    &ObjectPath::from(format!("{tier}dim/unlisted")),
                    b"unexpected object".to_vec().into(),
                )
                .await
                .unwrap();
            assert!(verify(&manifest, &hash, store.as_ref(), &catalog, prefix)
                .await
                .unwrap_err()
                .to_string()
                .contains("unlisted fixture object dim/unlisted"));
            data["fact"]["snapshot_version"] = 999.into();
            let wrong_pin = serde_json::to_vec(&data).unwrap();
            std::fs::write(&manifest, &wrong_pin).unwrap();
            assert!(verify(
                &manifest,
                &sha256(&wrong_pin),
                store.as_ref(),
                &catalog,
                prefix
            )
            .await
            .unwrap_err()
            .to_string()
            .contains("does not contain pinned snapshot fact/_delta_log/"));
        }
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

pub fn fixture_prefix(prefix: Option<&str>, required: bool) -> Result<&str, Error> {
    match prefix {
        None if !required => return Ok(""),
        Some(prefix) => {
            if let Some(tier) = prefix.strip_suffix('/') {
                let allowed = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
                if tier.len() <= 63
                    && tier.bytes().next().is_some_and(allowed)
                    && tier.bytes().all(|b| allowed(b) || matches!(b, b'-' | b'_'))
                {
                    return Ok(prefix);
                }
            }
        }
        None => {}
    }
    Err("--fixture-prefix must be one lowercase tier segment ending in '/' (e.g. tiny/)".into())
}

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
    fixture_prefix: &str,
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

    if catalog.uris().count() != 2 {
        return Err("benchmark fixture catalog must contain only fact and dim".into());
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
        if !url.username().is_empty()
            || url.password().is_some()
            || url.path() != format!("/{fixture_prefix}{name}/")
            || url.host_str() != Some(table_bucket.as_str())
            || url.query().is_some()
            || url.fragment().is_some()
            || bucket.as_ref().is_some_and(|b| b != &table_bucket)
        {
            return Err("catalog must name exact fact/ and dim/ roots under the selected fixture prefix in one bucket".into());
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
        let table = format!("{fixture_prefix}{name}/");
        // ObjectStore lists by path segment, including the delimiter in the S3 request.
        let prefix = object_store::path::Path::parse(&table)?;
        let mut listing = store.list(Some(&prefix));
        while let Some(meta) = listing.try_next().await? {
            let location = meta.location.as_ref();
            if !location.starts_with(&table) {
                return Err("listing returned an object outside the fixture table".into());
            }
            let key = &location[fixture_prefix.len()..];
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
        let location = object_store::path::Path::parse(format!("{fixture_prefix}{key}"))?;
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
    tracked_tree: &'static str,
    binary_sha256: String,
}

impl SourceIdentity {
    pub fn require_clean(&self) -> Result<(), Error> {
        if self.tracked_tree != "clean" || self.revision == "unknown" {
            return Err(
                "hosted benchmark requires a clean tracked build source and known revision".into(),
            );
        }
        Ok(())
    }

    pub fn current() -> Result<Self, Error> {
        Ok(Self {
            revision: env!("AXON_BENCH_REVISION"),
            tracked_tree: env!("AXON_BENCH_TRACKED_TREE"),
            binary_sha256: file_sha256(&std::env::current_exe()?)?,
        })
    }
}
