#[cfg(feature = "count-exchange-qualification")]
mod count_exchange;

mod process_limit;
mod server;
use axon_native_executor::{app, output_prefix_setting, validate_prefix, Config, OutputConfig};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_scan_leaf::ObjectStoreRangeReader;
use object_store::aws::AmazonS3Builder;
use std::{env, error::Error, sync::Arc, time::Duration};

/// Descriptors kept free for everything but accepted connections: stdio, the listener, the
/// runtime, and object-store reads (local files or S3 connections).
const FD_HEADROOM: u64 = 64;

/// The open-file limit leaves no descriptors for connections once [`FD_HEADROOM`] is reserved.
#[derive(Debug, PartialEq, Eq)]
struct NoConnectionCapacity {
    open_files: u64,
}
impl std::fmt::Display for NoConnectionCapacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the open-file limit (RLIMIT_NOFILE) of {} leaves no connections after the {} \
             descriptors reserved for the listener, stdio and object-store reads; raise it \
             (ulimit -n) above {}",
            self.open_files, FD_HEADROOM, FD_HEADROOM
        )
    }
}
impl Error for NoConnectionCapacity {}

/// `requested` connections, at most the open-file limit less [`FD_HEADROOM`], so accepting
/// connections cannot exhaust the descriptors that scans need. A known limit that leaves no
/// connection at all is an error, never a cap that eats into the reserve.
fn connection_cap(
    requested: usize,
    open_files: Option<u64>,
) -> Result<usize, NoConnectionCapacity> {
    let Some(limit) = open_files else {
        return Ok(requested);
    };
    match limit.saturating_sub(FD_HEADROOM) {
        0 => Err(NoConnectionCapacity { open_files: limit }),
        usable => Ok(requested.min(usize::try_from(usable).unwrap_or(usize::MAX))),
    }
}

/// An `rlim_t` as `u64`: it is unsigned on Linux and macOS but `i64` on FreeBSD, where a
/// negative value is not a usable limit.
#[cfg(unix)]
fn rlim_to_u64(value: impl TryInto<u64>) -> Option<u64> {
    value.try_into().ok()
}

/// The soft `RLIMIT_NOFILE`, or `None` when it is unlimited or unknown.
#[cfg(unix)]
fn open_file_limit() -> Option<u64> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes one `rlimit` through a valid, exclusive pointer.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0
        || limit.rlim_cur == libc::RLIM_INFINITY
    {
        return None;
    }
    rlim_to_u64(limit.rlim_cur)
}
#[cfg(not(unix))]
fn open_file_limit() -> Option<u64> {
    None
}

fn setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T, Box<dyn Error>> {
    match env::var(name) {
        Ok(s) => s.parse().map_err(|_| format!("invalid {name}").into()),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(format!("invalid {name}").into()),
    }
}
/// `OUTPUT_URI_PREFIX` for `POST /v3/tasks`: the authorized output root, separate from (and not
/// overlapping) `TABLE_URI_PREFIX`. `file:///` roots use the local filesystem; `s3://` and
/// `r2://` roots use S3 with the standard `AWS_*` settings, each overridable for the output
/// store alone by `OUTPUT_AWS_ENDPOINT`, `OUTPUT_AWS_REGION`, `OUTPUT_AWS_ACCESS_KEY_ID`,
/// `OUTPUT_AWS_SECRET_ACCESS_KEY` and `OUTPUT_AWS_ALLOW_HTTP`, so the output can use its own
/// read-write credentials while the tables stay read-only. With `ENABLE_TEST_LOCAL_STORE=1`,
/// `OUTPUT_LOCAL_STORE_ROOT` maps the output bucket to a local directory.
fn output_config_for_mode(table_prefix: &str) -> Result<Option<OutputConfig>, Box<dyn Error>> {
    if let Some(endpoint) = env::var_os("AXON_COUNT_REDUCER_STORE_ENDPOINT") {
        #[cfg(feature = "count-exchange-qualification")]
        return count_exchange::configure(endpoint, table_prefix).map(Some);
        #[cfg(not(feature = "count-exchange-qualification"))]
        {
            let _ = endpoint;
            return Err("COUNT reducer Store qualification is disabled".into());
        }
    }
    output_config(table_prefix)
}

/// Keep worker accounting out of both the exchange and coordinator
/// namespaces. Never fall back to those roles or ambient S3 credentials.
fn configure_attempts(config: &mut Config) -> Result<(), &'static str> {
    const INVALID: &str = "AXON_WORKER_TENANTS requires a dedicated attempt bucket and credentials";
    if env::var_os("AXON_WORKER_TENANTS").is_none()
        && !env::vars_os().any(|(key, _)| key.to_string_lossy().starts_with("AXON_ATTEMPT_"))
    {
        return Ok(());
    }
    if env::var_os("AXON_COUNT_REDUCER_STORE_ENDPOINT").is_some() {
        return Err("AXON_WORKER_TENANTS is incompatible with COUNT qualification");
    }
    let required = |key| {
        env::var(key)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .ok_or(INVALID)
    };
    let policy = required("AXON_WORKER_TENANTS")?;
    let bucket = required("AXON_ATTEMPT_BUCKET")?;
    let same_bucket = |uri: &str| {
        uri.split_once("://")
            .and_then(|(_, path)| path.split('/').next())
            .is_some_and(|b| b.eq_ignore_ascii_case(&bucket))
    };
    if !(3..=63).contains(&bucket.len())
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.'))
        || same_bucket(&config.prefix)
        || config
            .output
            .as_ref()
            .is_none_or(|out| same_bucket(&out.root.url()))
        || env::var("CONTROL_BUCKET").is_ok_and(|b| b.eq_ignore_ascii_case(&bucket))
    {
        return Err(INVALID);
    }
    let mut builder = AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_region(required("AXON_ATTEMPT_AWS_REGION")?)
        .with_access_key_id(required("AXON_ATTEMPT_AWS_ACCESS_KEY_ID")?)
        .with_secret_access_key(required("AXON_ATTEMPT_AWS_SECRET_ACCESS_KEY")?);
    if env::var_os("AXON_ATTEMPT_AWS_SESSION_TOKEN").is_some() {
        builder = builder.with_token(required("AXON_ATTEMPT_AWS_SESSION_TOKEN")?);
    }
    let store = builder.build().map_err(|_| INVALID)?;
    config.set_worker_tenants(
        &policy,
        Arc::new(ObjectStoreCommitStore::new(Arc::new(store))),
    )
}

fn output_config(table_prefix: &str) -> Result<Option<OutputConfig>, Box<dyn Error>> {
    let uri = env::var("OUTPUT_URI_PREFIX").ok();
    let allow_root = env::var("ALLOW_OUTPUT_ROOT_PREFIX").is_ok_and(|s| s == "1");
    // Unset or empty is "not configured", as on the Worker.
    let Some(root) = output_prefix_setting(uri.as_deref(), table_prefix, allow_root).map_err(
        |_| "invalid OUTPUT_URI_PREFIX (it must be a valid root sharing no objects with TABLE_URI_PREFIX)",
    )?
    else {
        return Ok(None);
    };
    let uri = uri.unwrap_or_default();
    let var = |name: &str| env::var(name).ok().filter(|v| !v.is_empty());
    let store: Arc<dyn object_store::ObjectStore> = if uri.starts_with("file:///") {
        Arc::new(object_store::local::LocalFileSystem::new())
    } else {
        let rest = uri
            .strip_prefix("s3://")
            .or_else(|| uri.strip_prefix("r2://"))
            .ok_or("OUTPUT_URI_PREFIX must be file:///, s3:// or r2://")?;
        let bucket = rest
            .split('/')
            .next()
            .filter(|s| !s.is_empty())
            .ok_or("missing output bucket")?;
        if env::var("ENABLE_TEST_LOCAL_STORE").is_ok_and(|s| s == "1") {
            if let Some(local) = var("OUTPUT_LOCAL_STORE_ROOT") {
                let dir = std::path::Path::new(&local).join(bucket);
                std::fs::create_dir_all(&dir).map_err(|_| "invalid OUTPUT_LOCAL_STORE_ROOT")?;
                let store = object_store::local::LocalFileSystem::new_with_prefix(dir)
                    .map_err(|_| "invalid OUTPUT_LOCAL_STORE_ROOT")?;
                return Ok(Some(OutputConfig {
                    root,
                    store: with_control(Arc::new(ObjectStoreCommitStore::new(Arc::new(store))))?,
                }));
            }
        }
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
        if let Some(v) = var("OUTPUT_AWS_ENDPOINT") {
            builder = builder.with_endpoint(v);
        }
        if let Some(v) = var("OUTPUT_AWS_REGION") {
            builder = builder.with_region(v);
        }
        if let Some(v) = var("OUTPUT_AWS_ACCESS_KEY_ID") {
            builder = builder.with_access_key_id(v);
        }
        if let Some(v) = var("OUTPUT_AWS_SECRET_ACCESS_KEY") {
            builder = builder.with_secret_access_key(v);
        }
        if var("OUTPUT_AWS_ALLOW_HTTP").is_some_and(|v| v == "true") {
            builder = builder.with_allow_http(true);
        }
        let explicit = ["ACCESS_KEY_ID", "SECRET_ACCESS_KEY"].iter().all(|key| {
            var(&format!("OUTPUT_AWS_{key}")).is_some() || var(&format!("AWS_{key}")).is_some()
        });
        if !explicit && !env::var("ALLOW_AWS_METADATA_CREDENTIALS").is_ok_and(|s| s == "1") {
            return Err(
                "explicit output AWS credentials required; metadata credentials require opt-in"
                    .into(),
            );
        }
        Arc::new(
            builder
                .build()
                .map_err(|_| "invalid output S3 configuration")?,
        )
    };
    Ok(Some(OutputConfig {
        root,
        store: with_control(Arc::new(ObjectStoreCommitStore::new(store)))?,
    }))
}

/// With `CONTROL_BUCKET` set, control records (`_control/` and `_ops/` segments: seals, fences,
/// execution records, the STOP record) live in that bucket under the same keys, apart from the
/// data this executor writes. `CONTROL_AWS_ENDPOINT`, `CONTROL_AWS_REGION`,
/// `CONTROL_AWS_ACCESS_KEY_ID`, `CONTROL_AWS_SECRET_ACCESS_KEY` and `CONTROL_AWS_ALLOW_HTTP`
/// (each falling back to its `OUTPUT_AWS_*` setting) reach it; executors need only read
/// access there. With `ENABLE_TEST_LOCAL_STORE=1`, `CONTROL_LOCAL_STORE_ROOT` maps it to a
/// local directory.
fn with_control(
    data: Arc<dyn axon_object_commit::CommitStore>,
) -> Result<Arc<dyn axon_object_commit::CommitStore>, Box<dyn Error>> {
    let var = |name: &str| env::var(name).ok().filter(|v| !v.is_empty());
    let Some(bucket) = var("CONTROL_BUCKET") else {
        return Ok(data);
    };
    let control: Arc<dyn object_store::ObjectStore> = match (
        env::var("ENABLE_TEST_LOCAL_STORE").is_ok_and(|s| s == "1"),
        var("CONTROL_LOCAL_STORE_ROOT"),
    ) {
        (true, Some(local)) => {
            let dir = std::path::Path::new(&local).join(&bucket);
            std::fs::create_dir_all(&dir).map_err(|_| "invalid CONTROL_LOCAL_STORE_ROOT")?;
            Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir)
                    .map_err(|_| "invalid CONTROL_LOCAL_STORE_ROOT")?,
            )
        }
        _ => {
            let setting = |name: &str| {
                var(&format!("CONTROL_AWS_{name}")).or_else(|| var(&format!("OUTPUT_AWS_{name}")))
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
            if setting("ALLOW_HTTP").is_some_and(|v| v == "true") {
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
        Arc::new(ObjectStoreCommitStore::new(control)) as Arc<dyn axon_object_commit::CommitStore>,
    )))
}

fn main() -> Result<(), Box<dyn Error>> {
    let buffered = setting(
        "MAX_BUFFERED_BYTES",
        axon_native_executor::DEFAULT_MAX_BUFFERED_BYTES,
    )?;
    // Install the process-wide ceiling before Tokio starts any worker threads.
    let limit = if env::var_os("MAX_PROCESS_BYTES").is_some() {
        Some(process_limit::install(
            setting("MAX_PROCESS_BYTES", 0u64)?,
            buffered,
        )?)
    } else {
        None
    };
    run(buffered, limit)
}

#[tokio::main]
async fn run(buffered: u64, limit: Option<u64>) -> Result<(), Box<dyn Error>> {
    let secret =
        env::var("LEAF_SHARED_SECRET").map_err(|_| "LEAF_SHARED_SECRET missing or invalid")?;
    if secret.is_empty() {
        return Err("LEAF_SHARED_SECRET must not be empty".into());
    }
    let uri = env::var("TABLE_URI_PREFIX").map_err(|_| "TABLE_URI_PREFIX missing or invalid")?;
    if env::var_os("AXON_COUNT_REDUCER_STORE_ENDPOINT").is_some() && !uri.starts_with("file:///") {
        return Err("COUNT reducer qualification requires a local table reader".into());
    }
    let allow_root = env::var("ALLOW_ROOT_PREFIX").is_ok_and(|s| s == "1");
    if validate_prefix(&uri, allow_root).is_none() {
        return Err("invalid TABLE_URI_PREFIX".into());
    }
    let reader = if env::var("ENABLE_TEST_LOCAL_STORE").is_ok_and(|s| s == "1") {
        let local =
            env::var("LOCAL_STORE_ROOT").map_err(|_| "LOCAL_STORE_ROOT missing or invalid")?;
        let rest = uri
            .strip_prefix("s3://")
            .or_else(|| uri.strip_prefix("r2://"))
            .ok_or("LOCAL_STORE_ROOT requires an s3 or r2 URI")?;
        let bucket = rest
            .split('/')
            .next()
            .filter(|s| !s.is_empty())
            .ok_or("missing bucket")?;
        let store = object_store::local::LocalFileSystem::new_with_prefix(local)
            .map_err(|_| "invalid local store")?;
        ObjectStoreRangeReader::new(
            Arc::new(store),
            format!(
                "{}{bucket}/",
                if uri.starts_with("r2://") {
                    "r2://"
                } else {
                    "s3://"
                }
            ),
        )
    } else if uri.starts_with("file:///") {
        ObjectStoreRangeReader::local()
    } else if let Some(rest) = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("r2://"))
    {
        let explicit = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"]
            .iter()
            .all(|key| env::var(key).is_ok_and(|v| !v.is_empty()));
        if !explicit && !env::var("ALLOW_AWS_METADATA_CREDENTIALS").is_ok_and(|s| s == "1") {
            return Err(
                "explicit AWS credentials required; metadata credentials require opt-in".into(),
            );
        }
        let bucket = rest
            .split('/')
            .next()
            .filter(|s| !s.is_empty())
            .ok_or("missing bucket")?;
        let store = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()
            .map_err(|_| "invalid S3 configuration")?;
        ObjectStoreRangeReader::new(
            Arc::new(store),
            format!(
                "{}{bucket}/",
                if uri.starts_with("r2://") {
                    "r2://"
                } else {
                    "s3://"
                }
            ),
        )
    } else {
        return Err("TABLE_URI_PREFIX must be file:///, s3:// or r2://".into());
    };
    // The output holds the STOP record. A configured but unusable output fails every task route
    // closed (503 stop_unknown); an executor with no output at all must say it is scan-only.
    let output = output_config_for_mode(&uri);
    let scan_only = env::var("SCAN_ONLY").is_ok_and(|s| s == "1");
    let mut config = Config::new(secret, reader, uri);
    config.allow_root_prefix = allow_root;
    match output {
        Ok(Some(output)) if scan_only => {
            drop(output);
            return Err("SCAN_ONLY=1 and OUTPUT_URI_PREFIX are mutually exclusive".into());
        }
        Ok(Some(output)) => config.output = Some(output),
        Ok(None) if scan_only => {
            eprintln!("scan-only executor (SCAN_ONLY=1): /v3/tasks is disabled, no STOP record");
        }
        Ok(None) => {
            return Err(
                "OUTPUT_URI_PREFIX is required (the STOP record and exports live under \
                        it); set SCAN_ONLY=1 for a scan-only executor"
                    .into(),
            )
        }
        Err(e) => {
            eprintln!("the output configuration is unusable: every task is refused (503): {e}");
            config.output_error = Some(e.to_string());
        }
    }
    let concurrency = setting("MAX_CONCURRENT_SCANS", config.concurrency())?;
    config.set_concurrency(concurrency);
    config.max_buffered_bytes = buffered;
    config.max_body_bytes = setting("MAX_BODY_BYTES", config.max_body_bytes)?;
    config.timeout = Duration::from_millis(setting("REQUEST_TIMEOUT_MS", 120_000)?);
    // The scratch root is dedicated to Axon: `SCRATCH_DIR`, or
    // `<OS temporary directory>/axon-scratch-<uid>` (created 0700; refused at startup when it is
    // a symbolic link or another user's).
    let scratch_root = match env::var_os("SCRATCH_DIR") {
        Some(root) => std::path::PathBuf::from(root),
        None => axon_sort_task::scratch::default_root()
            .map_err(|e| format!("the default scratch root: {e}"))?,
    };
    config.scratch_root = Some(scratch_root.clone());
    // Spill directories of sort tasks a killed executor left behind (no live attempt holds
    // their lock) are reclaimed before this one serves; live attempts' are never touched.
    match axon_sort_task::sweep_abandoned_scratch(&scratch_root) {
        Ok(report) => {
            if !report.removed.is_empty() || !report.failed.is_empty() {
                eprintln!(
                    "scratch {}: reclaimed {} abandoned sort directories, {} could not be removed",
                    scratch_root.display(),
                    report.removed.len(),
                    report.failed.len()
                );
            }
        }
        Err(e) => eprintln!("scratch {}: sweep failed: {e}", scratch_root.display()),
    }
    config.max_queued = setting("MAX_QUEUED_TASKS", config.max_queued)?;
    config.queue_wait = Duration::from_millis(setting("QUEUE_WAIT_MS", 1_000)?);
    config.retry_after_secs = setting("RETRY_AFTER_SECS", config.retry_after_secs)?;
    config.stop_check = Duration::from_millis(setting("STOP_CHECK_MS", 1_000)?);
    if config.stop_check > axon_native_executor::MAX_STOP_CHECK {
        return Err(format!(
            "STOP_CHECK_MS must be at most {} (a STOP takes effect within it)",
            axon_native_executor::MAX_STOP_CHECK.as_millis()
        )
        .into());
    }
    configure_attempts(&mut config)?;
    if env::var_os("MAX_SCRATCH_BYTES").is_some() {
        config.max_scratch_bytes = Some(setting("MAX_SCRATCH_BYTES", 0u64)?);
    }
    if concurrency == 0
        || config.max_buffered_bytes < concurrency as u64
        || config.max_body_bytes == 0
        || config.timeout.is_zero()
    {
        return Err("invalid executor limits".into());
    }
    if let Some(limit) = limit {
        // Mappings for Tokio, object stores and worker stacks now exist. Check again
        // before serving, including one request body per execution slot.
        let size = process_limit::verify(limit, buffered, concurrency, config.max_body_bytes)?;
        eprintln!(
            "MAX_PROCESS_BYTES effective={limit} mapped={size} MAX_BUFFERED_BYTES={buffered} slots={concurrency}"
        );
    }
    let listener = tokio::net::TcpListener::bind(
        env::var("LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into()),
    )
    .await
    .map_err(|_| "listener bind failed")?;
    #[cfg(feature = "count-exchange-qualification")]
    if env::var_os("AXON_COUNT_REDUCER_STORE_ENDPOINT").is_some() {
        let address = listener.local_addr()?;
        if !address.ip().is_loopback() {
            return Err("COUNT reducer qualification requires a loopback listener".into());
        }
        println!("{address}");
    }
    let requested_connections: usize = setting("MAX_CONNECTIONS", 1024)?;
    let header_timeout: u64 = setting("HEADER_TIMEOUT_MS", 10_000)?;
    let drain_timeout: u64 = setting(
        "SHUTDOWN_DRAIN_MS",
        config.timeout.as_millis().min(u64::MAX as u128) as u64,
    )?;
    if requested_connections == 0 || header_timeout == 0 || drain_timeout == 0 {
        return Err("invalid connection limits".into());
    }
    let open_files = open_file_limit();
    let max_connections =
        connection_cap(requested_connections, open_files).map_err(|e| e.to_string())?;
    if let Some(limit) = open_files.filter(|_| max_connections < requested_connections) {
        eprintln!(
            "MAX_CONNECTIONS {requested_connections} exceeds the open-file limit {limit} less \
             {FD_HEADROOM} reserved descriptors; accepting at most {max_connections} connections"
        );
    }
    let router = app(Arc::new(config));
    #[cfg(feature = "count-exchange-qualification")]
    let router = if env::var_os("AXON_COUNT_REDUCER_STORE_ENDPOINT").is_some() {
        router.layer(axum::middleware::from_fn(count_exchange::bind_task))
    } else {
        router
    };
    let log_scans = env::var("LEAF_LOG_LEVEL").is_ok_and(|v| v == "debug");
    let router = router.layer(axum::middleware::from_fn(
        move |request: axum::extract::Request, next: axum::middleware::Next| async move {
            let scan =
                request.uri().path() == "/scan" && request.method() == axum::http::Method::POST;
            let response = next.run(request).await;
            if log_scans && scan && response.status().is_success() {
                eprintln!("scan completed");
            }
            response
        },
    ));
    server::serve(
        listener,
        router,
        shutdown(),
        max_connections,
        Duration::from_millis(header_timeout),
        Duration::from_millis(drain_timeout),
    )
    .await;
    Ok(())
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod server_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn connections_stay_within_the_open_file_limit() {
        assert_eq!(connection_cap(1024, None), Ok(1024));
        assert_eq!(connection_cap(1024, Some(1 << 20)), Ok(1024));
        assert_eq!(
            connection_cap(1024, Some(256)),
            Ok(256 - FD_HEADROOM as usize)
        );
        assert_eq!(connection_cap(1024, Some(1024 + FD_HEADROOM)), Ok(1024));
        // The boundary: one descriptor above the reserve is one connection; at or below the
        // reserve there is no capacity, and startup fails instead of eating into the reserve.
        assert_eq!(connection_cap(1024, Some(FD_HEADROOM + 1)), Ok(1));
        for limit in [FD_HEADROOM, FD_HEADROOM - 1, 0] {
            assert_eq!(
                connection_cap(1024, Some(limit)),
                Err(NoConnectionCapacity { open_files: limit })
            );
        }
        let message = connection_cap(1024, Some(FD_HEADROOM))
            .unwrap_err()
            .to_string();
        assert!(
            message.contains("RLIMIT_NOFILE") && message.contains("64"),
            "{message}"
        );
        #[cfg(unix)]
        {
            assert!(open_file_limit().is_none_or(|limit| limit > 0));
            assert_eq!(rlim_to_u64(65u64), Some(65));
            assert_eq!(rlim_to_u64(65i64), Some(65));
            assert_eq!(rlim_to_u64(-1i64), None);
        }
    }

    #[tokio::test]
    async fn accept_error_does_not_stop_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, signal) = tokio::sync::oneshot::channel();
        let acceptor = server::FailOnce::new(listener);
        let task = tokio::spawn(server::serve(
            acceptor,
            axum::Router::new().route("/", axum::routing::get(|| async { "ok" })),
            async {
                let _ = signal.await;
            },
            1,
            Duration::from_secs(1),
            Duration::from_secs(1),
        ));
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"));
        stop.send(()).unwrap();
        task.await.unwrap();
    }
    #[tokio::test]
    async fn shutdown_closes_listener_and_keepalive_but_drains_inflight() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let router = axum::Router::new()
            .route("/", axum::routing::get(|| async { "ok" }))
            .route(
                "/hold",
                axum::routing::get({
                    let started = started.clone();
                    let release = release.clone();
                    let calls = calls.clone();
                    move || {
                        let started = started.clone();
                        let release = release.clone();
                        let calls = calls.clone();
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            started.notify_one();
                            release.notified().await;
                            "finished"
                        }
                    }
                }),
            );
        let (stop, signal) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(server::serve(
            listener,
            router,
            async {
                let _ = signal.await;
            },
            4,
            Duration::from_secs(1),
            Duration::from_secs(2),
        ));
        let mut idle = tokio::net::TcpStream::connect(addr).await.unwrap();
        idle.write_all(b"GET / HTTP/1.1\r\nhost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0; 1024];
        let mut initial = Vec::new();
        while !initial.ends_with(b"\r\n\r\nok") {
            let n = tokio::time::timeout(Duration::from_secs(1), idle.read(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_ne!(n, 0);
            initial.extend_from_slice(&buf[..n]);
        }
        assert!(std::str::from_utf8(&initial)
            .unwrap()
            .starts_with("HTTP/1.1 200"));
        let mut inflight = tokio::net::TcpStream::connect(addr).await.unwrap();
        inflight
            .write_all(b"GET /hold HTTP/1.1\r\nhost: localhost\r\n\r\n")
            .await
            .unwrap();
        started.notified().await;
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if tokio::net::TcpStream::connect(addr).await.is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let _ = idle
            .write_all(b"GET /hold HTTP/1.1\r\nhost: localhost\r\n\r\n")
            .await;
        let n = tokio::time::timeout(Duration::from_secs(1), idle.read(&mut buf))
            .await
            .unwrap()
            .unwrap_or(0);
        assert_eq!(n, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        release.notify_one();
        let n = tokio::time::timeout(Duration::from_secs(1), inflight.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(std::str::from_utf8(&buf[..n])
            .unwrap()
            .starts_with("HTTP/1.1 200"));
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn connection_cap_and_header_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, signal) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(server::serve(
            listener,
            axum::Router::new().route("/", axum::routing::get(|| async { "ok" })),
            async {
                let _ = signal.await;
            },
            1,
            Duration::from_millis(250),
            Duration::from_secs(1),
        ));
        let mut first = tokio::net::TcpStream::connect(addr).await.unwrap();
        first.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
        let mut second = tokio::net::TcpStream::connect(addr).await.unwrap();
        second
            .write_all(b"GET / HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0; 1024];
        assert!(
            tokio::time::timeout(Duration::from_millis(100), second.read(&mut buf))
                .await
                .is_err()
        );
        let n = tokio::time::timeout(Duration::from_secs(2), first.read(&mut buf))
            .await
            .unwrap()
            .unwrap_or(0);
        assert!(
            n == 0
                || !std::str::from_utf8(&buf[..n])
                    .unwrap()
                    .starts_with("HTTP/1.1 200")
        );
        let n = tokio::time::timeout(Duration::from_secs(2), second.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(std::str::from_utf8(&buf[..n])
            .unwrap()
            .starts_with("HTTP/1.1 200"));
        stop.send(()).unwrap();
        task.await.unwrap();
    }
    #[tokio::test]
    async fn header_timeout_closes_silent_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, signal) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(server::serve(
            listener,
            axum::Router::new(),
            async {
                let _ = signal.await;
            },
            1,
            Duration::from_millis(250),
            Duration::from_secs(1),
        ));
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut buf = [0; 1024];
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
            .await
            .expect("silent connection was not closed")
            .unwrap_or(0);
        assert!(
            n == 0
                || !std::str::from_utf8(&buf[..n])
                    .unwrap()
                    .starts_with("HTTP/1.1 200")
        );
        stop.send(()).unwrap();
        task.await.unwrap();
    }
}
