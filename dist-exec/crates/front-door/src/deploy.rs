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
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::ObjectStore;

use crate::budget::{PricingV1, SpendGuardV1};
use crate::hosted::{bucket_of, is_loopback_url, redact};
use crate::ops::{CountingObjectStore, TableOps};
use crate::plan::{Catalog, PlanDefaults};
use crate::private_export::Transport;
use crate::run::RunContext;
use crate::server::FrontDoorConfig;

/// The longest interval between the coordinator's STOP reads (`STOP_POLL_MS` above it is
/// refused).
pub const MAX_STOP_POLL: Duration = Duration::from_secs(2);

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

/// Every `AWS_*` setting `AmazonS3Builder::from_env` applies (object_store 0.14: each alias its
/// `AmazonS3ConfigKey` parser accepts, client settings included). Stores are built from these
/// through the same [`Lookup`] the classification reads, so what is classified is what does the
/// I/O; [`unapplied_aws_settings`] refuses a process environment holding any other one.
pub const AWS_SETTINGS: &[&str] = &[
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_DEFAULT_REGION",
    "AWS_REGION",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT",
    "AWS_ENDPOINT_URL_S3",
    "AWS_SESSION_TOKEN",
    "AWS_TOKEN",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
    "AWS_S3_EXPRESS",
    "AWS_IMDSV1_FALLBACK",
    "AWS_METADATA_ENDPOINT",
    "AWS_UNSIGNED_PAYLOAD",
    "AWS_CHECKSUM_ALGORITHM",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_ENDPOINT_URL_STS",
    "AWS_SKIP_SIGNATURE",
    "AWS_COPY_IF_NOT_EXISTS",
    "AWS_CONDITIONAL_PUT",
    "AWS_DISABLE_TAGGING",
    "AWS_DISABLE_BULK_DELETE",
    "AWS_REQUEST_PAYER",
    "AWS_SERVER_SIDE_ENCRYPTION",
    "AWS_SSE_KMS_KEY_ID",
    "AWS_SSE_BUCKET_KEY_ENABLED",
    "AWS_SSE_CUSTOMER_KEY_BASE64",
    "AWS_ALLOW_HTTP",
    "AWS_ALLOW_INVALID_CERTIFICATES",
    "AWS_DISABLE_SYSTEM_CERTIFICATES",
    "AWS_CONNECT_TIMEOUT",
    "AWS_DEFAULT_CONTENT_TYPE",
    "AWS_HTTP1_ONLY",
    "AWS_HTTP2_ONLY",
    "AWS_HTTP2_KEEP_ALIVE_INTERVAL",
    "AWS_HTTP2_KEEP_ALIVE_TIMEOUT",
    "AWS_HTTP2_KEEP_ALIVE_WHILE_IDLE",
    "AWS_HTTP2_MAX_FRAME_SIZE",
    "AWS_POOL_IDLE_TIMEOUT",
    "AWS_POOL_MAX_IDLE_PER_HOST",
    "AWS_PROXY_URL",
    "AWS_PROXY_CA_CERTIFICATE",
    "AWS_PROXY_EXCLUDES",
    "AWS_RANDOMIZE_ADDRESSES",
    "AWS_READ_TIMEOUT",
    "AWS_TIMEOUT",
    "AWS_USER_AGENT",
];

/// The `AWS_*` variables in `vars` that object_store would apply but [`AWS_SETTINGS`] does not
/// (a newer object_store): the coordinator refuses to start with any, rather than classify a
/// store it does not fully see.
pub fn unapplied_aws_settings(vars: impl Iterator<Item = (String, String)>) -> Vec<String> {
    vars.filter(|(k, _)| k.starts_with("AWS_") && !AWS_SETTINGS.contains(&k.as_str()))
        .filter(|(k, _)| k.to_ascii_lowercase().parse::<AmazonS3ConfigKey>().is_ok())
        .map(|(k, _)| k)
        .collect()
}

/// Settings that make a store's credentials come from a provider that reaches beyond the
/// process (web identity / STS, assumed roles, container or instance metadata, SSO and profile
/// discovery): any of them classifies the store as hosted.
pub const CREDENTIAL_DISCOVERY: &[&str] = &[
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_ENDPOINT_URL_STS",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_METADATA_ENDPOINT",
    "AWS_IMDSV1_FALLBACK",
    "AWS_EC2_METADATA_SERVICE_ENDPOINT",
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CONFIG_FILE",
    "AWS_SSO_SESSION",
    "AWS_SSO_START_URL",
];

/// The instance-metadata endpoint every store is pinned to unless one is configured (which is
/// itself hosted): a closed loopback port, so no credential lookup can reach a metadata service.
pub const NO_METADATA_ENDPOINT: &str = "http://127.0.0.1:9";

/// Be conservative about bypass rules: a configured non-loopback proxy requires the hosted guard.
pub fn remote_proxy(env: Lookup<'_>) -> bool {
    [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ]
    .iter()
    .any(|name| var(env, name).is_some_and(|v| !is_loopback_url(&v)))
}

/// An S3 store's effective settings: the builder that does the I/O and the endpoint it will use.
pub struct S3Settings {
    remote_egress: bool,
    builder: AmazonS3Builder,
    /// `AWS_ENDPOINT_URL_S3` takes precedence over the other endpoint settings at build time;
    /// this is that resolved value (`None`: AWS S3 itself).
    pub endpoint: Option<String>,
    /// Static credentials (an access key id and a secret) are configured: no provider chain.
    pub static_credentials: bool,
    /// The credential-discovery settings present ([`CREDENTIAL_DISCOVERY`]).
    pub discovery: Vec<&'static str>,
}

impl S3Settings {
    /// `AWS_*` from `env`, then each override prefix in order (`<P>_AWS_ENDPOINT`, `_REGION`,
    /// `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_ALLOW_HTTP`; an endpoint override replaces both
    /// endpoint settings so it wins).
    pub fn resolve(env: Lookup<'_>, bucket: &str, overrides: &[&str]) -> Self {
        let mut builder = AmazonS3Builder::new();
        for name in AWS_SETTINGS {
            if let (Some(value), Ok(key)) = (
                var(env, name),
                name.to_ascii_lowercase().parse::<AmazonS3ConfigKey>(),
            ) {
                builder = builder.with_config(key, value);
            }
        }
        for prefix in overrides {
            if let Some(v) = var(env, &format!("{prefix}_AWS_ENDPOINT")) {
                builder = builder
                    .with_config(AmazonS3ConfigKey::Endpoint, &v)
                    .with_config(AmazonS3ConfigKey::S3Endpoint, v);
            }
            if let Some(v) = var(env, &format!("{prefix}_AWS_REGION")) {
                builder = builder.with_region(v);
            }
            if let Some(v) = var(env, &format!("{prefix}_AWS_ACCESS_KEY_ID")) {
                builder = builder.with_access_key_id(v);
            }
            if let Some(v) = var(env, &format!("{prefix}_AWS_SECRET_ACCESS_KEY")) {
                builder = builder.with_secret_access_key(v);
            }
            if var(env, &format!("{prefix}_AWS_ALLOW_HTTP")).as_deref() == Some("true") {
                builder = builder.with_allow_http(true);
            }
        }
        let mut builder = builder.with_bucket_name(bucket);
        let discovery: Vec<&'static str> = CREDENTIAL_DISCOVERY
            .iter()
            .copied()
            .filter(|name| var(env, name).is_some())
            .collect();
        if var(env, "AWS_METADATA_ENDPOINT").is_none() {
            builder =
                builder.with_config(AmazonS3ConfigKey::MetadataEndpoint, NO_METADATA_ENDPOINT);
        }
        let endpoint = builder
            .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
            .or_else(|| builder.get_config_value(&AmazonS3ConfigKey::Endpoint))
            .filter(|e| !e.is_empty());
        let present = |key| {
            builder
                .get_config_value(&key)
                .is_some_and(|v| !v.is_empty())
        };
        let static_credentials =
            present(AmazonS3ConfigKey::AccessKeyId) && present(AmazonS3ConfigKey::SecretAccessKey);
        Self {
            remote_egress: bucket.ends_with("--x-s3")
                || var(env, "AWS_S3_EXPRESS").is_some_and(|v| !v.eq_ignore_ascii_case("false"))
                || var(env, "AWS_PROXY_URL").is_some_and(|v| !is_loopback_url(&v))
                || remote_proxy(env),
            builder,
            endpoint,
            static_credentials,
            discovery,
        }
    }

    /// Records the store as hosted unless it is provably local: a loopback endpoint **and**
    /// static credentials **and** no credential-discovery setting (anything else could reach a
    /// remote service: the endpoint, or a credential provider).
    fn classify(&self, what: &str, reach: &mut Reach) {
        let at = self.endpoint.as_deref().unwrap_or("AWS S3");
        if !self.endpoint.as_deref().is_some_and(is_loopback_url) {
            reach.hosted.push(redact(&format!("{what} at {at}")));
        } else if self.remote_egress {
            reach
                .hosted
                .push(format!("{what}: S3 Express or proxy egress configured"));
        } else if !self.static_credentials {
            reach.hosted.push(redact(&format!(
                "{what} at {at} without static credentials (a provider chain could reach \
                 a metadata or STS service)"
            )));
        } else if !self.discovery.is_empty() {
            reach.hosted.push(redact(&format!(
                "{what} at {at} with credential discovery configured ({})",
                self.discovery.join(", ")
            )));
        }
    }

    fn build_with(
        self,
        what: &str,
        transport: Option<&Transport>,
    ) -> Result<Arc<dyn ObjectStore>, String> {
        let builder = if let Some(transport) = transport {
            if !transport.allows(self.endpoint.as_deref())
                || !self.static_credentials
                || self.remote_egress
                || !self.discovery.is_empty()
            {
                return Err(format!("invalid private export {what} S3 configuration"));
            }
            self.builder
                .with_virtual_hosted_style_request(false)
                .with_retry(object_store::RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                })
                .with_http_connector(transport.clone())
        } else {
            self.builder
        };
        Ok(Arc::new(
            builder
                .build()
                .map_err(|_| format!("invalid {what} S3 configuration"))?,
        ))
    }
}

fn test_local(env: Lookup<'_>, root: &str) -> Option<String> {
    (var(env, "ENABLE_TEST_LOCAL_STORE").as_deref() == Some("1"))
        .then(|| var(env, root))
        .flatten()
}

/// The output store's settings (`OUTPUT_URI_PREFIX`, `OUTPUT_AWS_*`, `OUTPUT_LOCAL_STORE_ROOT`)
/// and the control store's (`CONTROL_BUCKET`, `CONTROL_AWS_*`, `CONTROL_LOCAL_STORE_ROOT`),
/// classified exactly as [`output_only`] builds them: a `file:///` output with a real control
/// bucket is hosted.
pub fn output_reach(env: Lookup<'_>, reach: &mut Reach) -> Result<OutputRootV3, String> {
    let uri = var(env, "OUTPUT_URI_PREFIX").ok_or("OUTPUT_URI_PREFIX is required")?;
    let root = OutputRootV3::parse(&uri).map_err(|e| format!("invalid OUTPUT_URI_PREFIX: {e}"))?;
    if !uri.starts_with("file:///") {
        let bucket = bucket_of(&uri).ok_or("OUTPUT_URI_PREFIX must be file:///, s3:// or r2://")?;
        if test_local(env, "OUTPUT_LOCAL_STORE_ROOT").is_none() {
            S3Settings::resolve(env, &bucket, &["OUTPUT"])
                .classify(&format!("output store {uri}"), reach);
        }
        reach.buckets.push(bucket);
    }
    if let Some(control) = var(env, "CONTROL_BUCKET") {
        if test_local(env, "CONTROL_LOCAL_STORE_ROOT").is_none() {
            S3Settings::resolve(env, &control, &["OUTPUT", "CONTROL"])
                .classify(&format!("control store {control}"), reach);
        }
        if !reach.buckets.contains(&control) {
            reach.buckets.push(control);
        }
    }
    Ok(root)
}

fn output_store(
    env: Lookup<'_>,
    root: &OutputRootV3,
    transport: Option<&Transport>,
) -> Result<Arc<dyn CommitStore>, String> {
    let uri = root.url();
    let control_bucket = var(env, "CONTROL_BUCKET");
    let mut ledger_builder = None;
    let store: Arc<dyn ObjectStore> = if uri.starts_with("file:///") && transport.is_none() {
        Arc::new(object_store::local::LocalFileSystem::new())
    } else {
        let bucket = bucket_of(&uri).ok_or("missing output bucket")?;
        if let Some(dir) =
            test_local(env, "OUTPUT_LOCAL_STORE_ROOT").filter(|_| transport.is_none())
        {
            let dir = std::path::Path::new(&dir).join(&bucket);
            std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
            Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir)
                    .map_err(|e| e.to_string())?,
            )
        } else {
            let settings = S3Settings::resolve(env, &bucket, &["OUTPUT"]);
            if transport.is_none() && control_bucket.is_none() {
                ledger_builder = Some(settings.builder.clone());
            }
            settings.build_with("output", transport)?
        }
    };
    let data: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(store));
    // Control records use the same keys in CONTROL_BUCKET. CONTROL_AWS_* falls
    // back to OUTPUT_AWS_*. Without a separate bucket they share the data store.
    let output = if let Some(bucket) = control_bucket {
        let control: Arc<dyn ObjectStore> =
            match test_local(env, "CONTROL_LOCAL_STORE_ROOT").filter(|_| transport.is_none()) {
                Some(dir) => {
                    let dir = std::path::Path::new(&dir).join(&bucket);
                    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
                    Arc::new(
                        object_store::local::LocalFileSystem::new_with_prefix(dir)
                            .map_err(|e| e.to_string())?,
                    )
                }
                None => {
                    let settings = S3Settings::resolve(env, &bucket, &["OUTPUT", "CONTROL"]);
                    if transport.is_none() {
                        ledger_builder = Some(settings.builder.clone());
                    }
                    settings.build_with("control", transport)?
                }
            };
        Arc::new(axon_object_commit::SplitStore::new(
            data,
            Arc::new(ObjectStoreCommitStore::new(control)) as Arc<dyn CommitStore>,
        )) as Arc<dyn CommitStore>
    } else {
        data
    };
    match ledger_builder {
        Some(builder) => crate::budget::ledger_store::with_ledger_writer(output, root, builder),
        // Private export's bounded transport already disables retries. Never bypass it.
        None => Ok(output),
    }
}

/// The output store alone (for `stop`, `resume`, `status`), counted.
pub fn output_only(env: Lookup<'_>) -> Result<(OutputRootV3, Arc<dyn CommitStore>, Reach), String> {
    let mut reach = Reach::default();
    let root = output_reach(env, &mut reach)?;
    let store = output_store(env, &root, None)?;
    Ok((root, store, reach))
}

/// Reads the whole coordinator configuration. Returns it with its [`Reach`]; the caller refuses
/// a hosted reach without the hosted guard **before** serving anything.
pub fn from_env(env: Lookup<'_>) -> Result<(FrontDoorConfig, Reach), String> {
    build(env, None, None)
}

pub fn for_private_export(
    env: Lookup<'_>,
    launch_deadline_at_ms: u64,
) -> Result<(FrontDoorConfig, Reach, crate::server::PrivateExport), String> {
    let execution_id = var(env, "PRIVATE_EXPORT_EXECUTION_ID")
        .filter(|id| crate::api::valid_execution_id(id))
        .ok_or("missing private export execution id")?;
    // Match the Worker launch profile's STOP reserve.
    let work_deadline_at_ms = launch_deadline_at_ms
        .checked_sub(60_000)
        .ok_or("invalid private export launch deadline")?;
    let transport = Transport::new(env)?;
    if var(env, "CONTROL_BUCKET").is_none() {
        return Err("private export requires a separate control bucket".into());
    }
    let (config, reach) = build(env, None, Some(&transport))?;
    let fence = transport.fence();
    let profile = crate::server::PrivateExport {
        execution_id,
        work_deadline_at_ms,
        work: transport.budget,
        cleanup: output_store(env, &config.run.authorized, Some(&fence))?,
        fence: fence.budget,
        stop_requested: Default::default(),
        stop: Default::default(),
    };
    Ok((config, reach, profile))
}

/// Configures the private COUNT coordinator with its invocation-scoped memory store.
pub fn for_count(
    env: Lookup<'_>,
    table_store: Arc<CountingObjectStore>,
    table_ops: Arc<TableOps>,
    leaf_bytes: u64,
    owner_sha: String,
    profile_sha: &str,
) -> Result<FrontDoorConfig, String> {
    let (config, reach) = build(
        env,
        Some(CountConfig {
            table_store,
            table_ops,
            leaf_bytes,
            owner_sha,
            profile_sha,
        }),
        None,
    )?;
    if !reach.hosted.is_empty() {
        return Err("private COUNT requires local task, control and exchange transport".into());
    }
    Ok(config)
}

struct CountConfig<'a> {
    table_store: Arc<CountingObjectStore>,
    table_ops: Arc<TableOps>,
    leaf_bytes: u64,
    owner_sha: String,
    profile_sha: &'a str,
}

fn build(
    env: Lookup<'_>,
    count: Option<CountConfig<'_>>,
    transport: Option<&Transport>,
) -> Result<(FrontDoorConfig, Reach), String> {
    let coordinator_secret =
        var(env, "COORDINATOR_SECRET").ok_or("COORDINATOR_SECRET is required (non-empty)")?;
    let leaf_secret =
        var(env, "LEAF_SHARED_SECRET").ok_or("LEAF_SHARED_SECRET is required (non-empty)")?;
    if coordinator_secret == leaf_secret {
        return Err("COORDINATOR_SECRET must differ from LEAF_SHARED_SECRET".into());
    }
    let mut catalog =
        Catalog::parse(&var(env, "TABLES").ok_or("TABLES is required (name=uri,...)")?)?;
    if let Some(limit) = var(env, "MAX_OUTSTANDING_PER_TABLE") {
        catalog = catalog.with_max_outstanding_per_table(
            limit
                .parse()
                .map_err(|_| "invalid MAX_OUTSTANDING_PER_TABLE")?,
        )?;
    }
    let mut reach = Reach::default();
    let authorized = output_reach(env, &mut reach)?;
    // The table store: a local directory standing in for the tables bucket (test only), or S3
    // with read-only credentials from the standard AWS_* settings.
    let (table_store, table_ops) = if let Some(count) = &count {
        (count.table_store.clone(), count.table_ops.clone())
    } else {
        let inner: Arc<dyn ObjectStore> = match (
            var(env, "ENABLE_TEST_LOCAL_STORE").as_deref(),
            var(env, "TABLE_LOCAL_STORE_ROOT"),
        ) {
            (Some("1"), Some(dir)) if transport.is_none() => Arc::new(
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
                let settings = S3Settings::resolve(env, &bucket, &[]);
                settings.classify(&format!("table store {bucket}"), &mut reach);
                settings.build_with("table", transport)?
            }
        };
        let ops = Arc::new(TableOps::default());
        (Arc::new(CountingObjectStore::new(inner, ops.clone())), ops)
    };
    for uri in catalog.uris() {
        if let Some(bucket) = bucket_of(uri) {
            if !reach.buckets.contains(&bucket) {
                reach.buckets.push(bucket);
            }
        }
    }
    if remote_proxy(env) {
        reach.hosted.push("executor HTTP proxy".into());
    }
    let leaf_endpoints = list(env, "LEAF_ENDPOINTS");
    let native_endpoints = list(env, "NATIVE_ENDPOINTS");
    if leaf_endpoints.is_empty() || (transport.is_none() && native_endpoints.is_empty()) {
        return Err("LEAF_ENDPOINTS and NATIVE_ENDPOINTS are required".into());
    }
    for endpoint in leaf_endpoints.iter().chain(&native_endpoints) {
        if !is_loopback_url(endpoint) {
            reach
                .hosted
                .push(redact(&format!("executor endpoint {endpoint}")));
        }
    }
    let is_count = count.is_some();
    let leaf_pool = if let Some(count) = count {
        let [leaf] = leaf_endpoints.as_slice() else {
            return Err("private COUNT requires one leaf endpoint".into());
        };
        if native_endpoints.len() != 1 || native_endpoints[0] == *leaf {
            return Err("private COUNT requires a distinct native endpoint".into());
        }
        let key =
            var(env, "COUNT_DISPATCH_HMAC_KEY").ok_or("COUNT_DISPATCH_HMAC_KEY is required")?;
        LeafClient::count(
            leaf.clone(),
            leaf_secret.clone(),
            count.leaf_bytes,
            &key,
            count.owner_sha,
            count.profile_sha,
        )
    } else if let Some(transport) = transport {
        if leaf_endpoints != ["http://axon-leaf.internal"] || !native_endpoints.is_empty() {
            return Err("private export requires only the pinned leaf endpoint".into());
        }
        LeafClient::private_export(
            leaf_endpoints[0].clone(),
            leaf_secret.clone(),
            parse(env, "LEAF_CONCURRENCY", 1usize)?,
            transport.budget.clone(),
        )
    } else {
        LeafClient::new(
            leaf_endpoints.clone(),
            leaf_secret.clone(),
            parse(env, "LEAF_CONCURRENCY", 1usize)?,
        )
    }
    .map_err(|e| e.to_string())?;
    let native_pool = if transport.is_none() {
        let mut client = LeafClient::new(
            native_endpoints,
            leaf_secret,
            parse(env, "NATIVE_CONCURRENCY", 2usize)?,
        )
        .map_err(|e| e.to_string())?;
        if is_count {
            client.max_retries = 0;
        }
        Some(Arc::new(client))
    } else {
        None
    };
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
    let output_ops = Arc::new(OpCounts::default());
    let output: Arc<dyn CommitStore> = Arc::new(CountingStore::new(
        output_store(env, &authorized, transport)?,
        output_ops.clone(),
    ));
    let run = RunContext {
        table_store,
        output,
        authorized,
        executor: Executor::Http {
            leaf_pool: Arc::new(leaf_pool),
            native_pool,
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
            small_parquet_reads: match var(env, "AXON_SMALL_PARQUET_READS").as_deref() {
                None | Some("0") => false,
                Some("1") => true,
                _ => return Err("AXON_SMALL_PARQUET_READS must be 0 or 1".into()),
            },
            adaptive_reducer_bytes: parse(
                env,
                "ADAPTIVE_REDUCER_BYTES",
                PlanDefaults::default()
                    .adaptive_reducer_bytes
                    .min(run.native_max_buffered_bytes),
            )?,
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
    if config.stop_poll > MAX_STOP_POLL || config.stop_poll.is_zero() {
        return Err(format!(
            "STOP_POLL_MS must be in 1..={} (a STOP takes effect within it)",
            MAX_STOP_POLL.as_millis()
        ));
    }
    if config.defaults.target_task_bytes == 0 || config.defaults.leaf_max_buffered_bytes == 0 {
        return Err("TARGET_TASK_BYTES and LEAF_MAX_BUFFERED_BYTES must be positive".into());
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

    #[tokio::test]
    async fn small_parquet_reservations_require_explicit_opt_in() {
        for (setting, expected) in [(None, false), (Some("0"), false), (Some("1"), true)] {
            let mut vars = local();
            if let Some(v) = setting {
                vars.push(("AXON_SMALL_PARQUET_READS", v));
            }
            let (cfg, _) = from_env(&env(&vars)).unwrap();
            assert_eq!(cfg.defaults.small_parquet_reads, expected);
        }
        let mut vars = local();
        vars.push(("AXON_SMALL_PARQUET_READS", "yes"));
        assert!(from_env(&env(&vars)).is_err());
    }

    #[tokio::test]
    async fn private_export_stop_fences_with_work_allowance_exhausted() {
        let (mut config, _) = from_env(&env(&local())).unwrap();
        config.stop_owner = Some("offline-operator".into());
        let authorized = config.run.authorized.clone();
        let store = Arc::new(axon_object_commit::MemoryCommitStore::new(Arc::new(
            axon_object_commit::clock::SystemClock,
        )));
        let marker = axon_object_commit::RunningMarkerV1 {
            version: 1,
            execution_id: "w2-fence".into(),
            execution_root: crate::run::execution_root(&authorized, "w2-fence")
                .unwrap()
                .url(),
            owner: "0123456789abcdef0123456789abcdef".into(),
            at_ms: 1,
        };
        axon_object_commit::mark_running(store.as_ref(), &authorized, &marker)
            .await
            .unwrap();
        let work = Arc::new(axon_leaf_client::SendBudget::new(0, 0));
        let cleanup = Arc::new(
            axon_object_commit::FaultyStore::new(store.clone()).with_rule(
                axon_object_commit::FaultRule::new(
                    axon_object_commit::Op::PutIfAbsent,
                    "_ops/stop.json",
                    axon_object_commit::Fault::FailAfter,
                ),
            ),
        );
        let profile = crate::server::PrivateExport {
            execution_id: marker.execution_id.clone(),
            work_deadline_at_ms: u64::MAX,
            work,
            cleanup: cleanup.clone(),
            fence: Arc::new(axon_leaf_client::SendBudget::new(128, 8 << 20)),
            stop_requested: Default::default(),
            stop: Default::default(),
        };
        let door = crate::FrontDoor::with_private_export(config, Some(profile));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/v1/private-export/stop",
            listener.local_addr().unwrap()
        );
        let server = tokio::spawn(async { axum::serve(listener, crate::app(door)).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let post = || {
            client
                .post(&url)
                .header("x-axon-coordinator-secret", "coordinator-secret")
                .send()
        };
        assert_eq!(post().await.unwrap().status(), 503);
        let landed = axon_object_commit::read_stop(store.as_ref(), &authorized)
            .await
            .unwrap()
            .expect("the STOP write landed despite the lost acknowledgement");
        let (response, joined) = tokio::join!(post(), post());
        let response = response.unwrap();
        assert_eq!(response.status(), 200);
        let receipt: serde_json::Value = response.json().await.unwrap();
        let joined = joined.unwrap();
        assert_eq!(joined.status(), 200);
        assert_eq!(joined.json::<serde_json::Value>().await.unwrap(), receipt);
        assert_eq!(
            cleanup
                .log()
                .iter()
                .filter(|entry| entry.op == axon_object_commit::Op::List)
                .count(),
            1
        );
        assert_eq!(receipt["publication_fenced"], true);
        assert_eq!(
            receipt["fence"]["tombstoned"],
            serde_json::json!(["w2-fence"])
        );
        assert_eq!(
            axon_object_commit::read_stop(store.as_ref(), &authorized)
                .await
                .unwrap()
                .unwrap(),
            landed
        );
        let count = cleanup.log().len();
        let repeated = post().await.unwrap();
        assert_eq!(repeated.status(), 200);
        assert_eq!(repeated.json::<serde_json::Value>().await.unwrap(), receipt);
        assert_eq!(
            cleanup.log().len(),
            count,
            "a lost HTTP reply cannot repeat a confirmed fence"
        );
        server.abort();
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
    fn table_admission_is_opt_in_and_rejects_invalid_limits() {
        let mut pairs = local();
        assert_eq!(
            from_env(&env(&pairs))
                .unwrap()
                .0
                .catalog
                .max_outstanding_per_table,
            None
        );
        for value in ["0", "-1", "invalid"] {
            pairs.push(("MAX_OUTSTANDING_PER_TABLE", value));
            assert!(from_env(&env(&pairs)).is_err());
            pairs.pop();
        }
        pairs.push(("MAX_OUTSTANDING_PER_TABLE", "2"));
        assert_eq!(
            from_env(&env(&pairs))
                .unwrap()
                .0
                .catalog
                .max_outstanding_per_table,
            Some(2)
        );
    }

    #[test]
    fn the_effective_store_configuration_is_classified() {
        let r2 = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com";
        // AWS_ENDPOINT_URL_S3 wins over AWS_ENDPOINT at build time: a loopback AWS_ENDPOINT
        // with a real AWS_ENDPOINT_URL_S3 reaches the real one, for the output and the tables.
        let mut pairs = local();
        pairs.retain(|(k, _)| *k != "OUTPUT_AWS_ENDPOINT" && *k != "TABLE_LOCAL_STORE_ROOT");
        pairs.push(("AWS_ENDPOINT", "http://127.0.0.1:9/cdn-cgi/local/r2/s3"));
        pairs.push(("AWS_ENDPOINT_URL_S3", r2));
        let (_, reach) = from_env(&env(&pairs)).unwrap();
        assert!(
            reach.hosted.iter().any(|h| h.starts_with("output store")),
            "{reach:?}"
        );
        assert!(
            reach.hosted.iter().any(|h| h.starts_with("table store")),
            "{reach:?}"
        );
        assert!(reach
            .hosted
            .iter()
            .all(|h| !h.contains("0123456789abcdef0")));
        let settings = S3Settings::resolve(&env(&pairs), "exports", &["OUTPUT"]);
        assert_eq!(settings.endpoint.as_deref(), Some(r2));
        // An explicit OUTPUT_AWS_ENDPOINT overrides both endpoint settings, so the loopback
        // endpoint is the one the store uses (and it is classified local).
        let mut pairs = local();
        pairs.push(("AWS_ENDPOINT_URL_S3", r2));
        let settings = S3Settings::resolve(&env(&pairs), "exports", &["OUTPUT"]);
        assert_eq!(
            settings.endpoint.as_deref(),
            Some("http://127.0.0.1:9/cdn-cgi/local/r2/s3")
        );
        let mut reach = Reach::default();
        output_reach(&env(&pairs), &mut reach).unwrap();
        assert!(!reach.is_hosted(), "{reach:?}");
        // The AWS_ENDPOINT_URL alias counts like AWS_ENDPOINT.
        let mut pairs = local();
        pairs.retain(|(k, _)| *k != "OUTPUT_AWS_ENDPOINT");
        pairs.push(("AWS_ENDPOINT_URL", r2));
        let mut reach = Reach::default();
        output_reach(&env(&pairs), &mut reach).unwrap();
        assert!(reach.is_hosted(), "{reach:?}");
    }

    #[test]
    fn express_and_proxy_egress_require_the_hosted_guard() {
        for (bucket, name, value, hosted) in [
            ("exports", "AWS_S3_EXPRESS", "true", true),
            ("exports--zone--x-s3", "AWS_S3_EXPRESS", "false", true),
            ("exports", "AWS_PROXY_URL", "https://example.invalid", true),
            ("exports", "HTTP_PROXY", "https://example.invalid", true),
            ("exports", "https_proxy", "https://example.invalid", true),
            ("exports", "ALL_PROXY", "https://example.invalid", true),
            ("exports", "all_proxy", "http://127.0.0.1:8080", false),
        ] {
            let mut pairs = local();
            pairs.push((name, value));
            let mut reach = Reach::default();
            S3Settings::resolve(&env(&pairs), bucket, &["OUTPUT"]).classify("output", &mut reach);
            assert_eq!(reach.is_hosted(), hosted, "{bucket} {name}");
        }
    }

    #[test]
    fn credential_discovery_or_missing_static_credentials_is_hosted() {
        let (_, reach) = from_env(&env(&local())).unwrap();
        assert!(!reach.is_hosted(), "{reach:?}");
        for name in CREDENTIAL_DISCOVERY {
            let mut pairs = local();
            pairs.push((name, "x"));
            let mut reach = Reach::default();
            output_reach(&env(&pairs), &mut reach).unwrap();
            assert!(
                reach.hosted.iter().any(|h| h.contains(name)),
                "{name}: {reach:?}"
            );
        }
        // No static credentials at a loopback endpoint: the provider chain could reach
        // instance metadata or STS.
        let mut pairs = local();
        pairs.retain(|(k, _)| *k != "OUTPUT_AWS_SECRET_ACCESS_KEY");
        let mut reach = Reach::default();
        output_reach(&env(&pairs), &mut reach).unwrap();
        assert!(
            reach
                .hosted
                .iter()
                .any(|h| h.contains("without static credentials")),
            "{reach:?}"
        );
        // Every store's metadata endpoint is pinned to a closed loopback port.
        let settings = S3Settings::resolve(&env(&local()), "exports", &["OUTPUT"]);
        assert_eq!(
            settings
                .builder
                .get_config_value(&AmazonS3ConfigKey::MetadataEndpoint)
                .as_deref(),
            Some(NO_METADATA_ENDPOINT)
        );
    }

    #[test]
    fn a_file_output_with_a_real_control_bucket_is_hosted() {
        let base = [
            ("OUTPUT_URI_PREFIX", "file:///tmp/axon-out/"),
            ("CONTROL_BUCKET", "axon-dist-bench-control"),
        ];
        let mut reach = Reach::default();
        output_reach(&env(&base), &mut reach).unwrap();
        assert!(
            reach.hosted.iter().any(|h| h.starts_with("control store")),
            "{reach:?}"
        );
        assert_eq!(reach.buckets, vec!["axon-dist-bench-control".to_string()]);
        // Locally (a loopback endpoint, or the test-mode directory) it is not.
        let mut pairs = base.to_vec();
        pairs.extend([
            ("CONTROL_AWS_ENDPOINT", "http://127.0.0.1:9/s3"),
            ("CONTROL_AWS_ACCESS_KEY_ID", "local-key"),
            ("CONTROL_AWS_SECRET_ACCESS_KEY", "local-secret"),
        ]);
        let mut reach = Reach::default();
        output_reach(&env(&pairs), &mut reach).unwrap();
        assert!(!reach.is_hosted(), "{reach:?}");
        let mut pairs = base.to_vec();
        pairs.extend([
            ("ENABLE_TEST_LOCAL_STORE", "1"),
            ("CONTROL_LOCAL_STORE_ROOT", "/tmp"),
        ]);
        let mut reach = Reach::default();
        output_reach(&env(&pairs), &mut reach).unwrap();
        assert!(!reach.is_hosted(), "{reach:?}");
    }

    #[test]
    fn the_aws_settings_list_matches_object_store() {
        let vars = [
            ("AWS_REGION", "auto"),
            ("AWS_ENDPOINT_URL_S3", "x"),
            ("AWS_PROFILE", "default"),
            ("HOME", "/root"),
        ];
        let owned = || vars.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        assert!(unapplied_aws_settings(owned()).is_empty());
        for name in AWS_SETTINGS {
            assert!(
                name.to_ascii_lowercase()
                    .parse::<AmazonS3ConfigKey>()
                    .is_ok(),
                "{name}"
            );
        }
    }

    #[test]
    fn the_stop_poll_is_capped_and_task_sizes_are_positive() {
        for (name, value) in [
            ("STOP_POLL_MS", "5000"),
            ("STOP_POLL_MS", "0"),
            ("TARGET_TASK_BYTES", "0"),
        ] {
            let mut pairs = local();
            pairs.push((name, value));
            let error = from_env(&env(&pairs)).err().unwrap();
            assert!(error.contains(name), "{name}={value}: {error}");
        }
        let mut pairs = local();
        pairs.push(("STOP_POLL_MS", "2000"));
        assert!(from_env(&env(&pairs)).is_ok());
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
