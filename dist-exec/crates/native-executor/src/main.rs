use axon_native_executor::{app, validate_prefix, Config};
use axon_scan_leaf::ObjectStoreRangeReader;
use object_store::aws::AmazonS3Builder;
use std::{env, error::Error, sync::Arc, time::Duration};

fn setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T, Box<dyn Error>> {
    match env::var(name) {
        Ok(s) => s.parse().map_err(|_| format!("invalid {name}").into()),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(format!("invalid {name}").into()),
    }
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let secret =
        env::var("LEAF_SHARED_SECRET").map_err(|_| "LEAF_SHARED_SECRET missing or invalid")?;
    if secret.is_empty() {
        return Err("LEAF_SHARED_SECRET must not be empty".into());
    }
    let uri = env::var("TABLE_URI_PREFIX").map_err(|_| "TABLE_URI_PREFIX missing or invalid")?;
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
    let mut config = Config::new(secret, reader, uri);
    config.allow_root_prefix = allow_root;
    let concurrency = setting("MAX_CONCURRENT_SCANS", config.concurrency())?;
    config.set_concurrency(concurrency);
    config.max_buffered_bytes = setting("MAX_BUFFERED_BYTES", config.max_buffered_bytes)?;
    config.max_body_bytes = setting("MAX_BODY_BYTES", config.max_body_bytes)?;
    config.timeout = Duration::from_millis(setting("REQUEST_TIMEOUT_MS", 120_000)?);
    if concurrency == 0
        || config.max_buffered_bytes < concurrency as u64
        || config.max_body_bytes == 0
        || config.timeout.is_zero()
    {
        return Err("invalid executor limits".into());
    }
    let listener = tokio::net::TcpListener::bind(
        env::var("LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into()),
    )
    .await
    .map_err(|_| "listener bind failed")?;
    let max_connections: usize = setting("MAX_CONNECTIONS", 1024)?;
    let header_timeout: u64 = setting("HEADER_TIMEOUT_MS", 10_000)?;
    let drain_timeout: u64 = setting("SHUTDOWN_DRAIN_MS", 30_000)?;
    if max_connections == 0 || header_timeout == 0 || drain_timeout == 0 {
        return Err("invalid connection limits".into());
    }
    let gate = Arc::new(tokio::sync::Semaphore::new(max_connections));
    let router = app(Arc::new(config));
    let mut tasks = tokio::task::JoinSet::new();
    let signal = shutdown();
    tokio::pin!(signal);
    loop {
        tokio::select! {
            _ = &mut signal => break,
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let Ok(permit) = gate.clone().try_acquire_owned() else { continue; };
                let service = hyper_util::service::TowerToHyperService::new(router.clone());
                tasks.spawn(async move {
                    let _permit = permit;
                    let mut builder = hyper::server::conn::http1::Builder::new();
                    builder.timer(hyper_util::rt::TokioTimer::new()).header_read_timeout(Duration::from_millis(header_timeout));
                    let _ = builder.serve_connection(hyper_util::rt::TokioIo::new(stream), service).await;
                });
            }
        }
    }
    if tokio::time::timeout(Duration::from_millis(drain_timeout), async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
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
