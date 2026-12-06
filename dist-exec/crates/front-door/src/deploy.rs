//! The coordinator's deployment settings, read from the environment (secrets only ever from the
//! environment), and the classification of a configuration as **local** (every endpoint and
//! store on loopback or the local filesystem) or **hosted** (anything else, which needs the
//! hosted guard).
use std::sync::Arc;
use std::time::Duration;

use axon_dist_harness::Executor;
use axon_leaf_client::LeafClient;
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{CommitStore, CountingStore, OpCounts};
use axon_scan_task::v3::OutputRootV3;
use object_store::aws::AmazonS3Builder;
use object_store::ObjectStore;

use crate::budget::{PricingV1, SpendGuardV1};
use crate::hosted::{bucket_of, is_loopback_url, redact};
use crate::ops::{CountingObjectStore, TableOps};
use crate::plan::{Catalog, PlanDefaults};
use crate::run::RunContext;
use crate::server::FrontDoorConfig;

/// An environment lookup (the process environment in production, a map in tests).
pub type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

fn var(env: Lookup<'_>, name: &str) -> Option<String> {
    env(name).filter(|v| !v.is_empty())
}

fn parse<T: std::str::FromStr>(env: Lookup<'_>, name: &str, default: T) -> Result<T, String> {
    match var(env, name) {
        Some(v) => v.parse().map_err(|_| format!("invalid {name}")),
        None => Ok(default),
    }
}

fn list(env: Lookup<'_>, name: &str) -> Vec<String> {
    var(env, name)
        .map(|v| {
            v.split(',')
                .map(|s| s.trim().trim_end_matches('/').to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// Where a configuration would reach.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reach {
    /// Non-loopback endpoints or stores (each named, never with credentials).
    pub hosted: Vec<String>,
    /// Every bucket the tables and the output live in.
    pub buckets: Vec<String>,
}

impl Reach {
    pub fn is_hosted(&self) -> bool {
        !self.hosted.is_empty()
    }
}

/// The output store's settings (`OUTPUT_URI_PREFIX`, `OUTPUT_AWS_*`, `OUTPUT_LOCAL_STORE_ROOT`).
pub fn output_reach(env: Lookup<'_>, reach: &mut Reach) -> Result<OutputRootV3, String> {
    let uri = var(env, "OUTPUT_URI_PREFIX").ok_or("OUTPUT_URI_PREFIX is required")?;
    let root = OutputRootV3::parse(&uri).map_err(|e| format!("invalid OUTPUT_URI_PREFIX: {e}"))?;
    if uri.starts_with("file:///") {
        return Ok(root);
    }
    let bucket = bucket_of(&uri).ok_or("OUTPUT_URI_PREFIX must be file:///, s3:// or r2://")?;
    reach.buckets.push(bucket);
    let local = var(env, "ENABLE_TEST_LOCAL_STORE").as_deref() == Some("1")
        && var(env, "OUTPUT_LOCAL_STORE_ROOT").is_some();
    let endpoint = var(env, "OUTPUT_AWS_ENDPOINT").or_else(|| var(env, "AWS_ENDPOINT"));
    if !local && !endpoint.as_deref().is_some_and(is_loopback_url) {
        reach.hosted.push(redact(&format!(
            "output store {uri} at {}",
            endpoint.as_deref().unwrap_or("AWS S3")
        )));
    }
    if let Some(control) = var(env, "CONTROL_BUCKET") {
        let local = var(env, "ENABLE_TEST_LOCAL_STORE").as_deref() == Some("1")
            && var(env, "CONTROL_LOCAL_STORE_ROOT").is_some();
        let endpoint = var(env, "CONTROL_AWS_ENDPOINT").or(endpoint);
        if !local && !endpoint.as_deref().is_some_and(is_loopback_url) {
            reach.hosted.push(redact(&format!(
                "control store {control} at {}",
                endpoint.as_deref().unwrap_or("AWS S3")
            )));
        }
        if !reach.buckets.contains(&control) {
            reach.buckets.push(control);
        }
    }
    Ok(root)
}

fn output_store(env: Lookup<'_>, root: &OutputRootV3) -> Result<Arc<dyn CommitStore>, String> {
    let uri = root.url();
    let store: Arc<dyn ObjectStore> = if uri.starts_with("file:///") {
        Arc::new(object_store::local::LocalFileSystem::new())
    } else {
        let bucket = bucket_of(&uri).ok_or("missing output bucket")?;
        if var(env, "ENABLE_TEST_LOCAL_STORE").as_deref() == Some("1") {
            if let Some(dir) = var(env, "OUTPUT_LOCAL_STORE_ROOT") {
                let dir = std::path::Path::new(&dir).join(&bucket);
                std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
                let local = object_store::local::LocalFileSystem::new_with_prefix(dir)
                    .map_err(|e| e.to_string())?;
                return with_control(env, Arc::new(ObjectStoreCommitStore::new(Arc::new(local))));
            }
        }
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(&bucket);
        if let Some(v) = var(env, "OUTPUT_AWS_ENDPOINT") {
            builder = builder.with_endpoint(v);
        }
        if let Some(v) = var(env, "OUTPUT_AWS_REGION") {
            builder = builder.with_region(v);
        }
        if let Some(v) = var(env, "OUTPUT_AWS_ACCESS_KEY_ID") {
            builder = builder.with_access_key_id(v);
        }
        if let Some(v) = var(env, "OUTPUT_AWS_SECRET_ACCESS_KEY") {
            builder = builder.with_secret_access_key(v);
        }
        if var(env, "OUTPUT_AWS_ALLOW_HTTP").as_deref() == Some("true") {
            builder = builder.with_allow_http(true);
        }
        Arc::new(
            builder
                .build()
                .map_err(|_| "invalid output S3 configuration")?,
        )
    };
    with_control(env, Arc::new(ObjectStoreCommitStore::new(store)))
}

/// `CONTROL_BUCKET`: control records (`_control/`, `_ops/`) in their own bucket, under the same
/// keys (`CONTROL_AWS_*`, each falling back to `OUTPUT_AWS_*`; `CONTROL_LOCAL_STORE_ROOT` in
/// test mode). Without it, control records share the output store.
fn with_control(
    env: Lookup<'_>,
    data: Arc<dyn CommitStore>,
) -> Result<Arc<dyn CommitStore>, String> {
    let Some(bucket) = var(env, "CONTROL_BUCKET") else {
        return Ok(data);
    };
    let control: Arc<dyn ObjectStore> = match (
        var(env, "ENABLE_TEST_LOCAL_STORE").as_deref(),
        var(env, "CONTROL_LOCAL_STORE_ROOT"),
    ) {
        (Some("1"), Some(dir)) => {
            let dir = std::path::Path::new(&dir).join(&bucket);
            std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
            Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir)
                    .map_err(|e| e.to_string())?,
            )
        }
        _ => {
            let setting = |name: &str| {
                var(env, &format!("CONTROL_AWS_{name}"))
                    .or_else(|| var(env, &format!("OUTPUT_AWS_{name}")))
            };
            let mut builder = AmazonS3Builder::from_env().with_bucket_name(&bucket);
            if let Some(v) = setting("ENDPOINT") {
                builder = builder.with_endpoint(v);
            }
            if let Some(v) = setting("REGION") {
                builder = builder.with_region(v);
            }
            if let Some(v) = setting("ACCESS_KEY_ID") {
                builder = builder.with_access_key_id(v);
            }
            if let Some(v) = setting("SECRET_ACCESS_KEY") {
                builder = builder.with_secret_access_key(v);
            }
            if setting("ALLOW_HTTP").as_deref() == Some("true") {
                builder = builder.with_allow_http(true);
            }
            Arc::new(
                builder
                    .build()
                    .map_err(|_| "invalid control S3 configuration")?,
            )
        }
    };
    Ok(Arc::new(axon_object_commit::SplitStore::new(
        data,
        Arc::new(ObjectStoreCommitStore::new(control)) as Arc<dyn CommitStore>,
    )))
}

/// The output store alone (for `stop`, `resume`, `status`), counted.
pub fn output_only(env: Lookup<'_>) -> Result<(OutputRootV3, Arc<dyn CommitStore>, Reach), String> {
    let mut reach = Reach::default();
    let root = output_reach(env, &mut reach)?;
    let store = output_store(env, &root)?;
    Ok((root, store, reach))
}

/// Reads the whole coordinator configuration. Returns it with its [`Reach`]; the caller refuses
/// a hosted reach without the hosted guard **before** serving anything.
pub fn from_env(env: Lookup<'_>) -> Result<(FrontDoorConfig, Reach), String> {
    let coordinator_secret =
        var(env, "COORDINATOR_SECRET").ok_or("COORDINATOR_SECRET is required (non-empty)")?;
    let leaf_secret =
        var(env, "LEAF_SHARED_SECRET").ok_or("LEAF_SHARED_SECRET is required (non-empty)")?;
    if coordinator_secret == leaf_secret {
        return Err("COORDINATOR_SECRET must differ from LEAF_SHARED_SECRET".into());
    }
    let catalog = Catalog::parse(&var(env, "TABLES").ok_or("TABLES is required (name=uri,...)")?)?;
    let mut reach = Reach::default();
    let authorized = output_reach(env, &mut reach)?;
    // The table store: a local directory standing in for the tables bucket (test only), or S3
    // with read-only credentials from the standard AWS_* settings.
    let table_store: Arc<dyn ObjectStore> = match (
        var(env, "ENABLE_TEST_LOCAL_STORE").as_deref(),
        var(env, "TABLE_LOCAL_STORE_ROOT"),
    ) {
        (Some("1"), Some(dir)) => Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(dir)
                .map_err(|e| format!("invalid TABLE_LOCAL_STORE_ROOT: {e}"))?,
        ),
        _ => {
            let buckets: Vec<String> = catalog.uris().filter_map(bucket_of).collect();
            let bucket = buckets
                .first()
                .cloned()
                .ok_or("the catalog's tables must be s3:// or r2:// without a local store")?;
            if buckets.iter().any(|b| b != &bucket) {
                return Err("every catalog table must be in one bucket".into());
            }
            let endpoint = var(env, "AWS_ENDPOINT");
            if !endpoint.as_deref().is_some_and(is_loopback_url) {
                reach.hosted.push(redact(&format!(
                    "table store {bucket} at {}",
                    endpoint.as_deref().unwrap_or("AWS S3")
                )));
            }
            Arc::new(
                AmazonS3Builder::from_env()
                    .with_bucket_name(&bucket)
                    .build()
                    .map_err(|_| "invalid table S3 configuration")?,
            )
        }
    };
    for uri in catalog.uris() {
        if let Some(bucket) = bucket_of(uri) {
            if !reach.buckets.contains(&bucket) {
                reach.buckets.push(bucket);
            }
        }
    }
    let leaf_endpoints = list(env, "LEAF_ENDPOINTS");
    let native_endpoints = list(env, "NATIVE_ENDPOINTS");
    if leaf_endpoints.is_empty() || native_endpoints.is_empty() {
        return Err("LEAF_ENDPOINTS and NATIVE_ENDPOINTS are required".into());
    }
    for endpoint in leaf_endpoints.iter().chain(&native_endpoints) {
        if !is_loopback_url(endpoint) {
            reach
                .hosted
                .push(redact(&format!("executor endpoint {endpoint}")));
        }
    }
    let leaf_pool = LeafClient::new(
        leaf_endpoints.clone(),
        leaf_secret.clone(),
        parse(env, "LEAF_CONCURRENCY", 1usize)?,
    )
    .map_err(|e| e.to_string())?;
    let native_pool = LeafClient::new(
        native_endpoints,
        leaf_secret,
        parse(env, "NATIVE_CONCURRENCY", 2usize)?,
    )
    .map_err(|e| e.to_string())?;
    let pricing = PricingV1::from_json(
        &std::fs::read_to_string(var(env, "PRICING_CONFIG").ok_or("PRICING_CONFIG is required")?)
            .map_err(|e| format!("PRICING_CONFIG: {e}"))?,
    )?;
    let guard = SpendGuardV1::from_json(
        &std::fs::read_to_string(
            var(env, "SPEND_GUARD_CONFIG").ok_or("SPEND_GUARD_CONFIG is required")?,
        )
        .map_err(|e| format!("SPEND_GUARD_CONFIG: {e}"))?,
    )?;
    let table_ops = Arc::new(TableOps::default());
    let output_ops = Arc::new(OpCounts::default());
    let output: Arc<dyn CommitStore> = Arc::new(CountingStore::new(
        output_store(env, &authorized)?,
        output_ops.clone(),
    ));
    let run = RunContext {
        table_store: Arc::new(CountingObjectStore::new(table_store, table_ops.clone())),
        output,
        authorized,
        executor: Executor::Http {
            leaf_pool: Arc::new(leaf_pool),
            native_pool: Some(Arc::new(native_pool)),
        },
        leaf_endpoints,
        max_concurrency: parse(env, "MAX_TASKS_IN_FLIGHT", 8usize)?,
        task_concurrency: parse(env, "MAX_NATIVE_TASKS_IN_FLIGHT", 4usize)?,
        native_max_buffered_bytes: parse(env, "NATIVE_MAX_BUFFERED_BYTES", 256u64 << 20)?,
        scratch_root: None,
    };
    let config = FrontDoorConfig {
        coordinator_secret,
        catalog,
        defaults: PlanDefaults {
            leaf_max_buffered_bytes: parse(env, "LEAF_MAX_BUFFERED_BYTES", 16u64 << 20)?,
            target_task_bytes: parse(env, "TARGET_TASK_BYTES", 32u64 << 20)?,
            ..PlanDefaults::default()
        },
        pricing,
        guard,
        run,
        max_running: parse(env, "MAX_CONCURRENT_EXECUTIONS", 4usize)?,
        max_queued: parse(env, "MAX_QUEUED_EXECUTIONS", 8usize)?,
        queue_wait: Duration::from_millis(parse(env, "QUEUE_WAIT_MS", 30_000u64)?),
        retry_after_secs: parse(env, "RETRY_AFTER_SECS", 2u64)?,
        max_planning: parse(env, "MAX_PLANNING", 4usize)?,
        stop_poll: Duration::from_millis(parse(env, "STOP_POLL_MS", 500u64)?),
        table_ops,
        output_ops,
        stop_owner: None,
    };
    if config.max_running == 0
        || config.run.max_concurrency == 0
        || config.run.task_concurrency == 0
    {
        return Err("concurrency settings must be positive".into());
    }
    Ok((config, reach))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| map.get(k).cloned()
    }

    fn local() -> Vec<(&'static str, &'static str)> {
        vec![
            ("COORDINATOR_SECRET", "coordinator-secret"),
            ("LEAF_SHARED_SECRET", "leaf-secret"),
            ("TABLES", "fact=s3://tables/fact/"),
            ("ENABLE_TEST_LOCAL_STORE", "1"),
            ("TABLE_LOCAL_STORE_ROOT", "/tmp"),
            ("OUTPUT_URI_PREFIX", "s3://exports/q/"),
            (
                "OUTPUT_AWS_ENDPOINT",
                "http://127.0.0.1:9/cdn-cgi/local/r2/s3",
            ),
            ("OUTPUT_AWS_ACCESS_KEY_ID", "k"),
            ("OUTPUT_AWS_SECRET_ACCESS_KEY", "s"),
            ("OUTPUT_AWS_REGION", "auto"),
            ("OUTPUT_AWS_ALLOW_HTTP", "true"),
            (
                "LEAF_ENDPOINTS",
                "http://127.0.0.1:8787/leaf-0,http://127.0.0.1:8787/leaf-1",
            ),
            (
                "NATIVE_ENDPOINTS",
                "http://127.0.0.1:8787/front-door/native",
            ),
            (
                "PRICING_CONFIG",
                concat!(env!("CARGO_MANIFEST_DIR"), "/config/pricing.json"),
            ),
            (
                "SPEND_GUARD_CONFIG",
                concat!(env!("CARGO_MANIFEST_DIR"), "/config/spend-guard.local.json"),
            ),
        ]
    }

    #[test]
    fn a_loopback_configuration_is_local_and_anything_else_is_hosted() {
        let pairs = local();
        let (config, reach) = from_env(&env(&pairs)).unwrap();
        assert!(!reach.is_hosted(), "{reach:?}");
        assert_eq!(
            reach.buckets,
            vec!["exports".to_string(), "tables".to_string()]
        );
        // A separate control bucket is in reach too, and local when its endpoint is loopback.
        let mut pairs = local();
        pairs.push(("CONTROL_BUCKET", "control"));
        let (_, reach) = from_env(&env(&pairs)).unwrap();
        assert!(!reach.is_hosted(), "{reach:?}");
        assert!(reach.buckets.contains(&"control".to_string()));
        pairs.push((
            "CONTROL_AWS_ENDPOINT",
            "https://0123.r2.cloudflarestorage.com",
        ));
        assert!(from_env(&env(&pairs)).unwrap().1.is_hosted());
        assert_eq!(config.max_running, 4);
        for (name, value) in [
            ("LEAF_ENDPOINTS", "https://axon-leaf.example.workers.dev"),
            ("NATIVE_ENDPOINTS", "http://10.0.0.7:8080"),
            (
                "OUTPUT_AWS_ENDPOINT",
                "https://0123.r2.cloudflarestorage.com",
            ),
        ] {
            let mut pairs = local();
            pairs.retain(|(k, _)| *k != name);
            pairs.push((name, value));
            let (_, reach) = from_env(&env(&pairs)).unwrap();
            assert!(reach.is_hosted(), "{name}");
        }
        let mut pairs = local();
        pairs.retain(|(k, _)| *k != "TABLE_LOCAL_STORE_ROOT");
        let (_, reach) = from_env(&env(&pairs)).unwrap();
        assert!(
            reach.hosted.iter().any(|h| h.contains("table store")),
            "{reach:?}"
        );
    }

    #[test]
    fn secrets_are_required_and_distinct() {
        for missing in ["COORDINATOR_SECRET", "LEAF_SHARED_SECRET"] {
            let mut pairs = local();
            pairs.retain(|(k, _)| *k != missing);
            let error = from_env(&env(&pairs)).err().unwrap();
            assert!(error.contains(missing), "{error}");
        }
        let mut pairs = local();
        pairs.retain(|(k, _)| *k != "COORDINATOR_SECRET");
        pairs.push(("COORDINATOR_SECRET", "leaf-secret"));
        assert!(from_env(&env(&pairs)).err().unwrap().contains("differ"));
    }
}
