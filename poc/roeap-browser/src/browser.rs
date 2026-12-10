use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::Engine;
use deltalake::delta_datafusion::DeltaScanNext;
use deltalake::kernel::transaction::TransactionError;
use deltalake::logstore::{
    CommitOrBytes, LogStore, LogStoreConfig, LogStoreFactory, LogStoreRef, ObjectStoreFactory,
    ObjectStoreRef, StorageConfig, default_logstore, logstore_factories, object_store_factories,
};
use deltalake::{DeltaResult, DeltaTableError, ObjectMeta, Path};
use deltalake_wasm::{FetchObjectStore, LogSource, PrimedStore};
use futures::TryStreamExt;
use js_sys::{Function, Uint8Array};
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;
use wasm_bindgen::prelude::*;

/// Control for URL discovery on the unmodified deltalake facade.
#[wasm_bindgen]
pub async fn facade_version(table_url: String, version: u64) -> Result<u64, JsError> {
    let table = deltalake::open_table_with_version(Url::parse(&table_url)?, version).await?;
    let _provider = table.table_provider().await?;
    Ok(table.snapshot()?.version())
}

// Each proof worker opens one table. Bind only its logical URL to the HTTP
// transport, so another URL cannot resolve to this table's primed log.
struct BrowserFactory {
    location: Url,
    store: Arc<PrimedStore>,
    engine: Arc<dyn Engine>,
}

impl ObjectStoreFactory for BrowserFactory {
    fn parse_url_opts(&self, url: &Url, _: &StorageConfig) -> DeltaResult<(ObjectStoreRef, Path)> {
        if deltalake::table::normalize_table_url(url) != self.location {
            return Err(DeltaTableError::InvalidTableLocation(url.to_string()));
        }
        let path = Path::from_url_path(url.path())
            .map_err(|err| DeltaTableError::generic(err.to_string()))?;
        Ok((self.store.clone(), path))
    }
}

impl LogStoreFactory for BrowserFactory {
    fn with_options(
        &self,
        prefixed: ObjectStoreRef,
        root: ObjectStoreRef,
        url: &Url,
        options: &StorageConfig,
    ) -> DeltaResult<LogStoreRef> {
        Ok(Arc::new(BrowserLogStore {
            inner: default_logstore(prefixed, root, url, options),
            engine: self.engine.clone(),
        }))
    }
}

// Delegate storage semantics to delta-rs. Its default wasm engine constructor
// is a stub, so supply Roeap's DataFusionEngine through the public LogStore hook.
struct BrowserLogStore {
    inner: LogStoreRef,
    engine: Arc<dyn Engine>,
}

#[async_trait::async_trait]
impl LogStore for BrowserLogStore {
    fn name(&self) -> String {
        "BrowserLogStore".into()
    }

    fn engine(&self, _: Option<Uuid>) -> Arc<dyn Engine> {
        self.engine.clone()
    }

    fn config(&self) -> &LogStoreConfig {
        self.inner.config()
    }

    fn object_store(&self, id: Option<Uuid>) -> ObjectStoreRef {
        self.inner.object_store(id)
    }

    fn root_object_store(&self, id: Option<Uuid>) -> ObjectStoreRef {
        self.inner.root_object_store(id)
    }

    async fn read_commit_entry(&self, version: u64) -> DeltaResult<Option<Bytes>> {
        self.inner.read_commit_entry(version).await
    }

    async fn get_latest_version(&self, start: u64) -> DeltaResult<u64> {
        self.inner.get_latest_version(start).await
    }

    async fn write_commit_entry(
        &self,
        version: u64,
        commit: CommitOrBytes,
        id: Uuid,
    ) -> Result<(), TransactionError> {
        self.inner.write_commit_entry(version, commit, id).await
    }

    async fn abort_commit_entry(
        &self,
        version: u64,
        commit: CommitOrBytes,
        id: Uuid,
    ) -> Result<(), TransactionError> {
        self.inner.abort_commit_entry(version, commit, id).await
    }
}

#[derive(Deserialize)]
struct Entry {
    path: String,
    size: u64,
}

#[derive(Serialize)]
struct Receipt {
    version: u64,
    provider: &'static str,
    schema: serde_json::Value,
}

#[wasm_bindgen]
pub async fn facade_query(
    http_url: String,
    version: Option<u64>,
    manifest: JsValue,
    sql: String,
    batch: Function,
) -> Result<JsValue, JsError> {
    let transport = Url::parse(&http_url)?;
    let location = Url::parse(&format!("delta+{transport}"))?;
    let inner = Arc::new(FetchObjectStore::try_new(transport)?);
    let store = Arc::new(PrimedStore::try_new(inner, &location)?);
    let entries: Vec<Entry> = serde_wasm_bindgen::from_value(manifest)?;
    let mut objects = Vec::with_capacity(entries.len());
    for entry in entries {
        let path = Path::parse(entry.path)?;
        if !path.prefix_matches(&Path::from("_delta_log")) {
            return Err(JsError::new("expected a log object in the manifest"));
        }
        objects.push(ObjectMeta {
            location: path,
            last_modified: std::time::SystemTime::UNIX_EPOCH.into(),
            size: entry.size,
            e_tag: None,
            version: None,
        });
    }
    store
        .prime(LogSource::Manifest(objects))
        .await
        .map_err(|e| JsError::new(&format!("prime: {e}")))?;
    let ctx = deltalake_wasm::session(store.clone(), &location)?;
    let factory = Arc::new(BrowserFactory {
        location: deltalake::table::normalize_table_url(&location),
        store,
        engine: deltalake_wasm::engine_for_context(ctx.task_ctx()),
    });
    let key = Url::parse(&format!("{}://", location.scheme()))?;
    object_store_factories().insert(key.clone(), factory.clone());
    logstore_factories().insert(key, factory);

    let table = match version {
        Some(v) => deltalake::open_table_with_version(location, v).await,
        None => deltalake::open_table(location).await,
    }
    .map_err(|e| JsError::new(&format!("open: {e}")))?;
    let provider = table.table_provider().await?;
    let scan = provider
        .downcast_ref::<DeltaScanNext>()
        .ok_or_else(|| JsError::new("unexpected deltalake provider"))?;
    let receipt = Receipt {
        provider: std::any::type_name_of_val(scan),
        version: table.snapshot()?.version(),
        schema: serde_json::to_value(table.snapshot()?.schema().as_ref())?,
    };
    ctx.register_table("fixture", provider)?;
    let mut stream = deltalake_wasm::query_ipc(&ctx, &sql).await?;
    while let Some(bytes) = stream.try_next().await? {
        batch
            .call1(&JsValue::NULL, &Uint8Array::from(bytes.as_slice()))
            .map_err(|e| JsError::new(&format!("IPC callback: {e:?}")))?;
    }
    Ok(receipt.serialize(&serde_wasm_bindgen::Serializer::json_compatible())?)
}
