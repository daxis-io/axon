use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::{
    actions::deletion_vector_writer::StreamingDeletionVectorWriter,
    checkpoint::LastCheckpointHintStats,
};
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::TryStreamExt;
use object_store::{
    memory::InMemory, path::Path, DynObjectStore, ObjectStoreExt, ObjectStoreScheme, PutMode,
};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use url::Url;

use crate::{
    config::{GIB, MAX_FILE_BYTES},
    delta::{self, Checkpoint, LAST_CHECKPOINT},
    oracle::{DataFile, Manifest, Oracle, MANIFEST_NAME},
    rows::{parquet_properties, Layout, Rows},
    Config, Encoding, Mapping, Result, Shape, Skew,
};

struct Destination {
    store: Arc<DynObjectStore>,
    prefix: Path,
    remaining: Option<u64>,
}

impl Destination {
    async fn ensure_empty(&self) -> Result<()> {
        if self
            .store
            .list(Some(&self.prefix))
            .try_next()
            .await?
            .is_some()
        {
            return Err("destination prefix is not empty; use a new table prefix".into());
        }
        Ok(())
    }

    fn key(&self, path: &str) -> Result<Path> {
        Ok(Path::parse(format!("{}/{path}", self.prefix))?)
    }

    async fn put(&mut self, path: &str, bytes: impl Into<Bytes>) -> Result<()> {
        let bytes = bytes.into();
        if let Some(remaining) = self.remaining.as_mut() {
            *remaining = remaining
                .checked_sub(bytes.len() as u64)
                .ok_or("file:// output would exceed the 1 GiB limit")?;
        }
        self.store
            .put_opts(&self.key(path)?, bytes.into(), PutMode::Create.into())
            .await?;
        Ok(())
    }

    async fn publish(&mut self, checkpoint: Option<Checkpoint>, manifest: &Manifest) -> Result<()> {
        if let Some(Checkpoint {
            path,
            staged_hint_key,
            bytes,
            writer,
            state,
        }) = checkpoint
        {
            let size = bytes.len() as u64;
            self.put(path.as_ref(), bytes).await?;

            // Kernel overwrites the hint, so stage it privately and publish through create-only PUT.
            let staged = Arc::new(InMemory::new());
            let store = staged.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                let stats = LastCheckpointHintStats::from_reconciliation_state(state, size, 0)?;
                writer.finalize(&DefaultEngineBuilder::new(store).build(), &stats)?;
                Ok(())
            })
            .await??;
            let hint = staged.get(&staged_hint_key).await?.bytes().await?;
            self.put(LAST_CHECKPOINT, hint).await?;
        }
        self.put(MANIFEST_NAME, serde_json::to_vec_pretty(manifest)?)
            .await
    }
}

fn ndjson(actions: impl IntoIterator<Item = Value>) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    for action in actions {
        serde_json::to_writer(&mut buf, &action)?;
        buf.push(b'\n');
    }
    Ok(buf)
}

fn destination_path(url: &Url) -> Result<(Url, Path)> {
    if url.cannot_be_a_base()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.password().is_some()
        || (!url.username().is_empty() && !matches!(url.scheme(), "abfs" | "abfss"))
    {
        return Err("provide a table URL without credentials, a query, or a fragment".into());
    }
    let mut url = url.clone();
    if !url.path().ends_with('/') {
        url.path_segments_mut()
            .map_err(|()| "table URL cannot be used as a directory")?
            .push("");
    }
    let (scheme, prefix) = ObjectStoreScheme::parse(&url)?;
    if prefix.as_ref().is_empty() || scheme == ObjectStoreScheme::Memory {
        return Err("use a non-root, persistent table destination".into());
    }
    Ok((url, prefix))
}

/// Generate the fixed, local dist-bench fact profile. Below 100 rows the seeded
/// 1% deletes produce no DV, so retain that profile's legacy v0 log.
pub async fn generate_bench_fact(url: &Url, rows: u64, files: u64) -> Result<Manifest> {
    if url.scheme() != "file" {
        return Err("benchmark fact generation requires a file:// destination".into());
    }
    let config = Config {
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
    };
    generate_inner(url, &config, rows >= 100).await
}

/// Generate one fixture into an empty prefix. The manifest is published last.
/// All elapsed time, destination information, and credentials are excluded from the fixture.
pub async fn generate(url: &Url, config: &Config) -> Result<Manifest> {
    generate_inner(url, config, false).await
}

async fn generate_inner(url: &Url, config: &Config, kernel_create: bool) -> Result<Manifest> {
    let local = url.scheme() == "file";
    config.validate(local)?;
    let (url, prefix) = destination_path(url)?;
    let env = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)));
    let (store, _) = object_store::parse_url_opts(&url, env)?;
    let mut dest = Destination {
        store: Arc::from(store),
        prefix,
        remaining: local.then_some(GIB),
    };
    dest.ensure_empty().await?;

    let layout = Layout::new(config)?;
    let generator = Rows::new(config, &layout);
    let properties = parquet_properties(config);
    let schema = layout.parquet_schema()?;
    let sample_rows = config
        .rows
        .unwrap_or(8_192)
        .min(config.row_group_rows as u64)
        .min(8_192);
    let (_, parts) = layout.partitions(config, 0);
    let sample = generator
        .batch(0, sample_rows as usize, &parts)?
        .project(&layout.data_columns)?;
    let mut probe = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties.clone()))?;
    probe.write(&sample)?;
    let sample_bytes = probe.into_inner()?.len() as u64;
    let (rows, files) = config.layout(sample_rows, sample_bytes, local)?;

    let mut oracle = Oracle::default();
    let mut manifest = Manifest {
        format_version: 1,
        seed: config.seed,
        config: config.clone(),
        snapshot_version: u64::from(config.remove),
        physical_rows: rows,
        live_rows: 0,
        parquet_bytes: 0,
        files: Vec::new(),
        removed_files: Vec::new(),
        columns: Default::default(),
        group_by_bucket: Default::default(),
        group_by_key: Default::default(),
        group_by_region: Default::default(),
    };

    let mut actions = Vec::new();
    let mut descriptors = Vec::new();
    if !kernel_create {
        actions.extend(delta::header(config, &layout, rows, files)?);
    }
    let mut first = 0;
    let mut remove = None;
    let estimated_file_bytes = (rows.div_ceil(files) * sample_bytes).div_ceil(sample_rows);
    let mut buffer = Vec::with_capacity(estimated_file_bytes.min(MAX_FILE_BYTES) as usize);
    let total = files + u64::from(config.remove);
    let mut start = 0_u64;
    while start < total {
        // Every sixteenth file owns a DV object. Other packs hold up to four DVs.
        let end = (if start.is_multiple_of(16) {
            start + 1
        } else {
            (start / 4 + 1) * 4
        })
        .min(total);
        let uuid = delta::dv_id(config.seed, start);
        let shared_path = format!("deletion_vector_{uuid}.bin");
        let mut dv_bytes = Vec::new();
        let mut dv_writer = StreamingDeletionVectorWriter::new(&mut dv_bytes);
        for file in start..end {
            let removed = file == files;
            let file_rows = if removed {
                1
            } else {
                rows / files + u64::from(file < rows % files)
            };
            let (dir, partitions) = layout.partitions(config, file);
            let path = format!("{dir}part-{file:05}.parquet");
            let mut writer =
                ArrowWriter::try_new(&mut buffer, schema.clone(), Some(properties.clone()))?;
            let bitmap = if removed {
                Default::default()
            } else {
                delta::deleted_rows(config, file, first, file_rows)
            };
            for offset in (0..file_rows).step_by(config.row_group_rows) {
                let len = (file_rows - offset).min(config.row_group_rows as u64) as usize;
                let batch = generator.batch(first + offset, len, &partitions)?;
                if !removed {
                    oracle.add(&layout.logical, &batch, offset, &bitmap);
                }
                writer.write(&batch.project(&layout.data_columns)?)?;
                if writer.bytes_written() as u64 > MAX_FILE_BYTES {
                    return Err("Parquet file exceeds 256 MiB, increase --files".into());
                }
            }
            writer.close()?;
            let bytes = Bytes::from(buffer);
            let size = bytes.len() as u64;
            if size > MAX_FILE_BYTES {
                return Err("Parquet file exceeds 256 MiB, increase --files".into());
            }
            // Keep ownership across the create-only PUT so the next file reuses this allocation.
            dest.put(&path, bytes.clone()).await?;
            buffer = Vec::from(bytes);
            buffer.clear();
            let dv = delta::encode_dv(file, &bitmap, &uuid, &mut dv_writer)?;
            let dv_storage = dv.as_ref().map(|(kind, _)| *kind);
            let dv_path = (dv_storage == Some('u')).then(|| shared_path.clone());
            if kernel_create {
                descriptors.push(
                    dv.map(|(_, descriptor)| serde_json::from_value(descriptor))
                        .transpose()?,
                );
            } else {
                let mut add = json!({
                    "path": path, "partitionValues": partitions, "size": size, "modificationTime": 0,
                    "dataChange": true, "stats": json!({"numRecords": file_rows}).to_string(),
                });
                if let Some((_, descriptor)) = dv {
                    add["deletionVector"] = descriptor;
                }
                actions.push(json!({"add": add}));
            }
            let record = DataFile {
                path,
                parquet_bytes: size,
                rows: file_rows,
                deleted_rows: bitmap.len(),
                dv_storage,
                dv_path,
                partition_values: serde_json::from_value(partitions)?,
            };
            if removed {
                remove = Some(json!({"remove": {
                    "path": record.path, "partitionValues": record.partition_values, "size": size,
                    // Stable across runs and far enough in the future to retain the tombstone in checkpoints.
                    "deletionTimestamp": 4_070_908_800_000_i64,
                    "extendedFileMetadata": true, "dataChange": true,
                }}));
                manifest.removed_files.push(record);
            } else {
                manifest.parquet_bytes += size;
                manifest.files.push(record);
            }
            first += file_rows;
        }
        dv_writer.finalize()?;
        if !dv_bytes.is_empty() {
            dest.put(&shared_path, dv_bytes).await?;
        }
        start = end;
    }
    manifest.live_rows = oracle.live_rows;
    manifest.columns = oracle.columns();
    manifest.group_by_bucket = oracle.buckets;
    manifest.group_by_key = oracle.keys;
    manifest.group_by_region = oracle.regions;
    if kernel_create {
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        let log_budget = dest
            .remaining
            .and_then(|remaining| remaining.checked_sub(bytes.len() as u64))
            .ok_or("file:// output would exceed the 1 GiB limit")?;
        let store = dest.store.clone();
        let schema = serde_json::from_value(layout.delta)?;
        let ids = delta::table_ids(config, rows, files)?;
        let manifest = tokio::task::spawn_blocking(move || -> Result<_> {
            crate::seeded_create::commit(
                &url,
                store,
                schema,
                ids,
                &manifest.files,
                descriptors,
                log_budget,
            )?;
            Ok(manifest)
        })
        .await??;
        dest.put(MANIFEST_NAME, bytes).await?;
        return Ok(manifest);
    }
    dest.put("_delta_log/00000000000000000000.json", ndjson(actions)?)
        .await?;
    if let Some(remove) = remove {
        dest.put("_delta_log/00000000000000000001.json", ndjson([remove])?)
            .await?;
    }
    let checkpoint = if config.checkpoint {
        let version = manifest.snapshot_version;
        let prefix = dest.prefix.clone();
        let store = dest.store.clone();
        Some(
            tokio::task::spawn_blocking(move || delta::checkpoint(url, &prefix, store, version))
                .await??,
        )
    } else {
        None
    };
    dest.publish(checkpoint, &manifest).await?;
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn checkpoint_publication_fails_closed_after_preflight() {
        const COMMIT: &str = "_delta_log/00000000000000000000.json";
        let source = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(source.path()).unwrap();
        let manifest = generate(
            &url,
            &Config {
                rows: Some(8),
                target_bytes: None,
                files: Some(2),
                ..Config::default()
            },
        )
        .await
        .unwrap();
        let commit = Bytes::from(std::fs::read(source.path().join(COMMIT)).unwrap());

        for scenario in [
            "checkpoint collision",
            "hint collision",
            "missing hint",
            "local cap",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (url, prefix) =
                destination_path(&Url::from_directory_path(dir.path()).unwrap()).unwrap();
            let (store, _) = object_store::parse_url(&url).unwrap();
            let mut dest = Destination {
                store: Arc::from(store),
                prefix: prefix.clone(),
                remaining: Some(GIB),
            };
            dest.ensure_empty().await.unwrap();
            dest.put(COMMIT, commit.clone()).await.unwrap();
            let hint_key = dest.key(LAST_CHECKPOINT).unwrap();
            let newer = Bytes::from_static(b"{\"version\":1,\"size\":0}\n");
            if scenario == "missing hint" {
                // A newer hint seen by the snapshot makes Kernel skip its staged write.
                dest.store
                    .put(&hint_key, newer.clone().into())
                    .await
                    .unwrap();
            }

            let store = dest.store.clone();
            let checkpoint =
                tokio::task::spawn_blocking(move || delta::checkpoint(url, &prefix, store, 0))
                    .await
                    .unwrap()
                    .unwrap();
            let checkpoint_key = dest.key(checkpoint.path.as_ref()).unwrap();
            let competitor = Bytes::from_static(b"competing bytes");
            let collision = match scenario {
                "checkpoint collision" => Some(&checkpoint_key),
                "hint collision" => Some(&hint_key),
                _ => None,
            };
            if let Some(key) = collision {
                dest.store
                    .put(key, competitor.clone().into())
                    .await
                    .unwrap();
            } else if scenario == "local cap" {
                dest.remaining = Some(checkpoint.bytes.len() as u64);
            }
            let expected_checkpoint = Bytes::copy_from_slice(&checkpoint.bytes);
            let error = dest.publish(Some(checkpoint), &manifest).await.unwrap_err();
            let checkpoint_bytes = dest
                .store
                .get(&checkpoint_key)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let store_error = error.downcast_ref::<object_store::Error>();
            assert_eq!(
                checkpoint_bytes,
                if scenario == "checkpoint collision" {
                    competitor.clone()
                } else {
                    expected_checkpoint
                }
            );
            let hint_path = dir.path().join(LAST_CHECKPOINT);
            if collision.is_some() {
                assert!(
                    matches!(store_error, Some(object_store::Error::AlreadyExists { .. })),
                    "{scenario}: {error}"
                );
            }
            match scenario {
                "hint collision" => assert_eq!(std::fs::read(hint_path).unwrap(), competitor),
                "missing hint" => {
                    assert!(
                        matches!(store_error, Some(object_store::Error::NotFound { .. })),
                        "{error}"
                    );
                    assert_eq!(std::fs::read(hint_path).unwrap(), newer);
                }
                "local cap" => {
                    assert!(error.to_string().contains("1 GiB"), "{error}");
                    assert!(!hint_path.exists());
                }
                _ => assert!(!hint_path.exists()),
            }
            assert!(!dir.path().join(MANIFEST_NAME).exists(), "{scenario}");
        }
    }

    #[test]
    fn abfss_container_is_part_of_the_store_authority() {
        let url = Url::parse("abfss://fixtures@acct.dfs.core.windows.net/run").unwrap();
        let (url, prefix) = destination_path(&url).unwrap();
        assert_eq!(url.username(), "fixtures");
        assert_eq!(prefix.as_ref(), "run");
        object_store::parse_url(&url).unwrap();
        for url in [
            "abfss://user:pass@acct.dfs.core.windows.net/run",
            "s3://user@bucket/run",
        ] {
            assert!(destination_path(&Url::parse(url).unwrap()).is_err());
        }
    }
}
