use axon_native_executor::{app, Config};
use axon_scan_leaf::ObjectStoreRangeReader;
use object_store::aws::AmazonS3Builder;
use std::{env, error::Error, sync::Arc, time::Duration};

fn setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T, Box<dyn Error>> {
    match env::var(name) {
        Ok(s) => s.parse().map_err(|_| format!("invalid {name}").into()),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(e) => Err(e.into()),
    }
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let secret = env::var("LEAF_SHARED_SECRET")?;
    if secret.is_empty() {
        return Err("LEAF_SHARED_SECRET must not be empty".into());
    }
    let uri = env::var("TABLE_URI_PREFIX")?;
    let reader = if let Ok(local) = env::var("LOCAL_STORE_ROOT") {
        let rest = uri
            .strip_prefix("s3://")
            .ok_or("LOCAL_STORE_ROOT requires an s3 URI")?;
        let bucket = rest
            .split('/')
            .next()
            .filter(|s| !s.is_empty())
            .ok_or("missing bucket")?;
        let store = object_store::local::LocalFileSystem::new_with_prefix(local)?;
        ObjectStoreRangeReader::new(Arc::new(store), format!("s3://{bucket}/"))
    } else if uri.starts_with("file:///") {
        ObjectStoreRangeReader::local()
    } else if let Some(rest) = uri.strip_prefix("s3://") {
        let bucket = rest
            .split('/')
            .next()
            .filter(|s| !s.is_empty())
            .ok_or("missing bucket")?;
        let store = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()?;
        ObjectStoreRangeReader::new(Arc::new(store), format!("s3://{bucket}/"))
    } else {
        return Err("TABLE_URI_PREFIX must be file:/// or s3://bucket/".into());
    };
    if !uri.ends_with('/') || axon_scan_task::location::TableRoot::parse(&uri).is_err() {
        return Err("invalid TABLE_URI_PREFIX".into());
    }
    let mut config = Config::new(secret, reader);
    config.prefix = uri;
    let concurrency = setting("MAX_CONCURRENT_SCANS", config.concurrency)?;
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
    .await?;
    axum::serve(listener, app(Arc::new(config)))
        .with_graceful_shutdown(shutdown())
        .await?;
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
