//! Private, preprovisioned qualification catalog. No endpoint or table URI comes from a query.
use super::*;
use axon_scan_task::v3::{ObjectRefV3, SealedInputRefV3};

pub(super) fn private_file(meta: &std::fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.is_file() && meta.permissions().mode() & 0o077 == 0
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        false
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Fixture {
    pub delta_directory: PathBuf,
    pub delta_version: u64,
    pub active_snapshot_sha256: String,
    pub manifest_sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LocalWorker {
    pub port: u16,
    pub coordinator_secret: String,
    pub output_key: String,
    pub output_secret: String,
    pub fixtures: BTreeMap<String, Fixture>,
}

impl LocalWorker {
    pub fn load(path: &str, expected_sha: &str) -> Result<Self> {
        let meta = std::fs::symlink_metadata(path)?;
        if !private_file(&meta) || meta.len() > 65536 {
            return Err("expected private fixture catalog".into());
        }
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(65537)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 65536 || sha256_hex(&bytes) != expected_sha {
            return Err(MISMATCH.into());
        }
        let catalog: Self = serde_json::from_slice(&bytes)?;
        if catalog.port == 0
            || !(1..=4).contains(&catalog.fixtures.len())
            || catalog.coordinator_secret.is_empty()
            || catalog.output_key.is_empty()
            || catalog.output_secret.is_empty()
            || catalog.fixtures.iter().any(|(id, f)| {
                id.len() != 64
                    || !id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    || f.delta_version > 15
                    || !f.delta_directory.is_absolute()
            })
        {
            return Err("invalid fixture catalog".into());
        }
        Ok(catalog)
    }

    pub fn execution_id(
        &self,
        req: &OrdersRevenueV1,
        snapshot: &str,
        invocation: &str,
    ) -> Result<String> {
        let fixture = self.fixtures.get(snapshot).ok_or(MISMATCH)?;
        bound_execution_id(
            req,
            snapshot,
            invocation,
            (
                fixture.delta_version,
                &fixture.active_snapshot_sha256,
                &fixture.manifest_sha256,
            ),
        )
    }

    pub fn output(&self) -> Result<(OutputRootV3, Arc<dyn CommitStore>)> {
        let endpoint = format!("http://127.0.0.1:{}/cdn-cgi/local/r2/s3", self.port);
        let (root, store, _) = axon_front_door::deploy::output_only(&|key| {
            Some(match key {
                "OUTPUT_URI_PREFIX" => "s3://exchange/revenue/".into(),
                "OUTPUT_AWS_ENDPOINT" => endpoint.clone(),
                "OUTPUT_AWS_REGION" => "auto".into(),
                "OUTPUT_AWS_ALLOW_HTTP" => "true".into(),
                "OUTPUT_AWS_ACCESS_KEY_ID" => self.output_key.clone(),
                "OUTPUT_AWS_SECRET_ACCESS_KEY" => self.output_secret.clone(),
                _ => return None,
            })
        })?;
        Ok((root, store))
    }

    pub async fn serve(self) -> Result<()> {
        let tables = Arc::new(InMemory::new());
        let mut entries = Vec::new();
        for (id, f) in &self.fixtures {
            let dest = object_store::prefix::PrefixStore::new(tables.clone(), id.as_str());
            let mut remaining = MAX_SOURCE_BYTES;
            freeze(
                &f.delta_directory,
                f.delta_version,
                &f.active_snapshot_sha256,
                &f.manifest_sha256,
                Arc::new(dest),
                &mut remaining,
                None,
            )
            .await?;
            entries.push(format!("{id}=s3://tables/{id}/"));
        }
        let (mut cfg, reach) = axon_front_door::deploy::from_env(&|key| match key {
            "TABLES" => Some(entries.join(",")),
            "COORDINATOR_SECRET" => Some(self.coordinator_secret.clone()),
            _ => std::env::var(key).ok(),
        })?;
        if reach.is_hosted() {
            return Err("expected local fixture services".into());
        }
        cfg.run.table_store = Arc::new(CountingObjectStore::new(tables, cfg.table_ops.clone()));
        cfg.defaults.max_groups = 1_000_000;
        let port: u16 = std::env::var("FIXTURE_COORDINATOR_PORT")?.parse()?;
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
        let door = FrontDoor::new(cfg);
        tokio::spawn(door.clone().watch_stop());
        axum::serve(listener, app(door)).await?;
        Ok(())
    }
}

/// The execution ID binds the contract, invocation, admitted snapshot and typed inputs, once the
/// request's version and both source digests equal the preprovisioned snapshot's.
pub(super) fn bound_execution_id(
    req: &OrdersRevenueV1,
    snapshot: &str,
    invocation: &str,
    (version, active, manifest): (u64, &str, &str),
) -> Result<String> {
    if invocation.is_empty()
        || invocation.len() > 256
        || req.delta_version != version
        || req.active_snapshot_sha256 != active
        || req.manifest_sha256 != manifest
    {
        return Err(MISMATCH.into());
    }
    Ok(sha256_hex(&serde_json::to_vec(&(
        req.contract.as_str(),
        invocation,
        snapshot,
        &req.start_date,
        &req.end_date,
        &req.status,
    ))?))
}

fn check_result_size(rows: u64, bytes: u64, parts: u64) -> Result<()> {
    if rows > 1_000_000 || bytes > MEMORY || parts > 128 {
        return Err(TOO_LARGE.into());
    }
    Ok(())
}

// Bound the immutable manifest walk before read_reduce fetches or decodes any Parquet part.
pub(super) async fn result_refs(
    store: &dyn CommitStore,
    root: &OutputRootV3,
    seal: &axon_dist_harness::SealedReduce,
) -> Result<Vec<ObjectRefV3>> {
    let input = SealedInputRefV3 {
        port: 0,
        input_root: seal.output_root.clone(),
        stage_id: seal.final_stage_id.clone(),
        partition: 0,
        schema_fingerprint: seal.output_fingerprint.clone(),
        seal: seal.seal.clone(),
    };
    let stage = axon_object_commit::SealedInput::open(
        store,
        &input,
        &seal.execution_id,
        &seal.plan_digest,
        root,
    )
    .await?;
    let totals = stage.seal().totals;
    check_result_size(totals.rows, totals.bytes, totals.parts)?;
    if totals.tasks != 1 {
        return Err(MISMATCH.into());
    }
    let mut entries = stage.entries();
    let mut refs = Vec::new();
    let (mut rows, mut bytes) = (0u64, 0u64);
    while let Some((_, entry)) = entries.next_budgeted(|_, _| Ok(())).await? {
        rows = rows.checked_add(entry.rows).ok_or(TOO_LARGE)?;
        bytes = bytes.checked_add(entry.bytes).ok_or(TOO_LARGE)?;
        check_result_size(rows, bytes, refs.len() as u64 + 1)?;
        refs.push(ObjectRefV3 {
            key: entry.key,
            bytes: entry.bytes,
            checksum: entry.checksum,
        });
    }
    if (rows, bytes, refs.len() as u64) != (totals.rows, totals.bytes, totals.parts) {
        return Err(MISMATCH.into());
    }
    Ok(refs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_a_different_private_catalog_before_using_its_port() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"{}").unwrap();
        let refusal = LocalWorker::load(file.path().to_str().unwrap(), &"0".repeat(64))
            .err()
            .unwrap();
        assert_eq!(refusal.to_string(), "SOURCE_IDENTITY_MISMATCH");
    }

    #[test]
    fn limits_result_metadata_before_fetching_parts() {
        assert!(check_result_size(1_000_000, MEMORY, 128).is_ok());
        for (rows, bytes, parts) in [(1_000_001, 1, 1), (1, MEMORY + 1, 1), (1, 1, 129)] {
            assert_eq!(
                check_result_size(rows, bytes, parts)
                    .unwrap_err()
                    .to_string(),
                "RESULT_TOO_LARGE"
            );
        }
    }
}
