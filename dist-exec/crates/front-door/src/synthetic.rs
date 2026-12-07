use crate::{ops::CountingObjectStore, FrontDoorConfig};
use std::sync::Arc;
/// Freeze a synthetic-only catalog after the hosted guard and before opening the listener.
/// Planning, including Delta log listing and Parquet footers, then sees only verified bytes.
pub async fn freeze(cfg: &mut FrontDoorConfig) -> Result<(), String> {
    use axon_object_commit::synthetic::{self, MANIFEST, MAX_MANIFEST};
    use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
    let roots = cfg
        .catalog
        .uris()
        .map(axon_scan_task::location::TableRoot::parse)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    if !roots
        .iter()
        .any(|r| r.object_prefix().starts_with(synthetic::NAMESPACE))
    {
        return Ok(());
    }
    if roots.len() > 4 {
        return Err("too many synthetic fixtures".into());
    }
    let source = &cfg.run.table_store;
    let frozen = InMemory::new();
    for root in roots {
        let prefix = root.object_prefix();
        let (digest, id, tail) = synthetic::split(&prefix)?.ok_or("mixed synthetic catalog")?;
        if !tail.is_empty() || cfg.catalog.uri(id) != Some(root.url().as_str()) {
            return Err("invalid synthetic catalog".into());
        }
        let prefix = prefix.as_str();
        let get = |name: String, limit: usize| async move {
            let key = Path::from(format!("{prefix}{name}"));
            let got = source.get(&key).await.map_err(|e| e.to_string())?;
            if got.meta.size > limit as u64 {
                return Err("fixture size limit".to_string());
            }
            let bytes = got.bytes().await.map_err(|e| e.to_string())?;
            Ok((key, bytes))
        };
        let (_, manifest) = get(MANIFEST.into(), MAX_MANIFEST).await?;
        for entry in synthetic::entries(&manifest, digest)? {
            let (key, bytes) = get(entry.path.clone(), entry.byte_size).await?;
            entry.verify(&bytes)?;
            frozen
                .put(&key, bytes.into())
                .await
                .map_err(|e| e.to_string())?;
        }
    }
    cfg.defaults.max_groups = 1_000_000;
    cfg.run.table_store = Arc::new(CountingObjectStore::new(
        Arc::new(frozen),
        cfg.table_ops.clone(),
    ));
    Ok(())
}
