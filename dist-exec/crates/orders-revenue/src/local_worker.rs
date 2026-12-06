//! Private, preprovisioned qualification catalog. No endpoint or table URI comes from a query.
use super::*;
use std::os::unix::fs::PermissionsExt;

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
    pub fn load(path: &str) -> Result<Self> {
        let meta = std::fs::symlink_metadata(path)?;
        if !meta.is_file() || meta.permissions().mode() & 0o077 != 0 || meta.len() > 65536 {
            return Err("expected private fixture catalog".into());
        }
        let catalog: Self = serde_json::from_slice(&std::fs::read(path)?)?;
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
        if invocation.is_empty()
            || invocation.len() > 256
            || req.delta_version != fixture.delta_version
            || req.active_snapshot_sha256 != fixture.active_snapshot_sha256
            || req.manifest_sha256 != fixture.manifest_sha256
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
            freeze(
                &f.delta_directory,
                f.delta_version,
                &f.active_snapshot_sha256,
                &f.manifest_sha256,
                Arc::new(dest),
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
