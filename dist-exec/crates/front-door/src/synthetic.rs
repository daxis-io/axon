use crate::{ops::CountingObjectStore, FrontDoorConfig};
use std::sync::Arc;
/// A reserved fixture is identified from the resolved catalog URI, never a request-supplied URI.
pub(crate) fn is_fixture(uri: &str) -> bool {
    axon_scan_task::location::TableRoot::parse(uri).is_ok_and(|root| {
        root.object_prefix()
            .starts_with(axon_object_commit::synthetic::NAMESPACE)
    })
}

/// The tiny fixture groups two fixed-width keys and a count. Allow at most 10,000 groups
/// and reserve 1 KiB per group against the tighter existing task byte ceiling.
pub(crate) fn group_limit(uri: &str, defaults: &crate::PlanDefaults) -> u64 {
    if !is_fixture(uri) {
        return defaults.max_groups;
    }
    defaults.max_groups.min(10_000).min(
        defaults
            .leaf_max_buffered_bytes
            .min(defaults.max_output_bytes)
            / 1024,
    )
}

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
    cfg.run.table_store = Arc::new(CountingObjectStore::new(
        Arc::new(frozen),
        cfg.table_ops.clone(),
    ));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PlanDefaults;

    #[test]
    fn only_the_reserved_fixture_gets_the_task_group_cap() {
        let uri = "r2://tables/synthetic-orders-v1/digest/snapshot/";
        let defaults = PlanDefaults::default();
        assert_eq!(group_limit(uri, &defaults), 10_000);
        assert_eq!(
            group_limit("r2://tables/ordinary/", &defaults),
            defaults.max_groups
        );
        assert_eq!(
            group_limit(
                uri,
                &PlanDefaults {
                    max_output_bytes: 2048,
                    ..defaults.clone()
                }
            ),
            2
        );
        assert_eq!(
            group_limit(
                uri,
                &PlanDefaults {
                    max_groups: 3,
                    ..defaults
                }
            ),
            3
        );
    }
}
