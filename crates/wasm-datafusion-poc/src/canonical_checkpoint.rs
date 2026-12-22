//! Bounded public fixture authority for the first checkpoint browser slice.
//! All source bytes are pinned before Kernel discovery; no broker grant is inferred.

use std::collections::{BTreeMap, BTreeSet};
use std::future;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use datafusion::arrow::array::{Array, Int64Array, StringArray, StructArray};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_datasource_parquet::{
    DefaultParquetFileReaderFactory, ParquetFileReaderFactoryResolver,
};
use datafusion_executor::log_storage::{
    AdmittedJsonLogStorage, AdmittedParquetInput, JsonLogReadLimits, JsonLogStorageRegistry,
    LogStorageFuture,
};
use delta_kernel::engine::arrow_conversion::TryFromArrow;
use delta_kernel::tasks::{
    AdmittedFooter, AdmittedHead, AdmittedListingPage, AdmittedRead, AsyncOperationDriver,
    CpuSlice, FailureKind, FileDescriptor, FooterLimits, ObjectIdentity, OperationFailure,
    OperationTask, Resource, ResourceExhausted, ScanMetadataTask, SnapshotLoadTask, TaskLimits,
    TaskStep, TaskUsage,
};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::{ParquetMetaDataLimits, ParquetMetaDataOptions};
use query_contract::{
    validate_browser_object_url, BrowserObjectUrlPolicy, QueryError, QueryErrorCode, QueryResource,
    QueryResourceDetails, QueryResourceReason, ResolvedFileDescriptor, ResolvedSnapshotDescriptor,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use wasm_http_object_store::HttpRangeReader;

const MAX_OBJECTS: usize = 64;
const MAX_MANIFEST_OBJECTS: usize = 50_000;
const MAX_UNVERSIONED_LOG_CACHE_BYTES: usize = 32 << 20;
const MAX_LIVE_CHECKPOINT_BYTES: usize = 64 << 20;
const LOG_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_STAGED_BYTES: usize = 8 << 20;
const MAX_REQUEST_JSON_BYTES: usize = 32 << 20;
static NEXT_NAMESPACE: AtomicU64 = AtomicU64::new(0);

pub(crate) struct CheckpointRegistration {
    pub(crate) root: url::Url,
    runtime: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
}

impl CheckpointRegistration {
    fn register(
        runtime: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        root: url::Url,
        store: Arc<dyn ObjectStore>,
    ) -> Result<Self, OperationFailure> {
        if let Some(previous) = runtime.register_object_store(&root, store) {
            runtime.register_object_store(&root, previous);
            return Err(OperationFailure::malformed_response());
        }
        Ok(Self { root, runtime })
    }
}

impl Drop for CheckpointRegistration {
    fn drop(&mut self) {
        let _ = self.runtime.deregister_object_store(&self.root);
    }
}

#[derive(Deserialize)]
pub(crate) struct StagedObject {
    relative_path: String,
    size_bytes: usize,
    sha256: String,
    last_modified_ms: i64,
    bytes: Vec<u8>,
}

struct LogObject {
    descriptor: FileDescriptor,
    bytes: Vec<u8>,
    live: Option<LiveLogObject>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestLogObject {
    relative_path: String,
    url: String,
    size_bytes: Option<u64>,
    etag: Option<String>,
}

struct LiveLogObject {
    url: String,
    etag: Option<String>,
    unversioned: Option<UnversionedLogObject>,
}

struct UnversionedLogObject {
    fingerprint: OnceLock<[u8; 32]>,
    bytes: OnceLock<Bytes>,
    retained_bytes: Arc<AtomicUsize>,
}

impl LiveLogObject {
    async fn read(&self, size: usize) -> Result<Bytes, OperationFailure> {
        let fetch = || async {
            HttpRangeReader::new()
                .read_bounded_log_object(&self.url, size, self.etag.as_deref(), LOG_TIMEOUT)
                .await
                .map_err(transport_error)
        };
        let Some(unversioned) = &self.unversioned else {
            return fetch().await;
        };
        if let Some(bytes) = unversioned.bytes.get() {
            return Ok(bytes.clone());
        }
        unversioned.pin(fetch().await?)
    }
}

impl UnversionedLogObject {
    fn pin(&self, bytes: Bytes) -> Result<Bytes, OperationFailure> {
        // Retain small histories in memory. Beyond the cache capacity, pin the first
        // bounded read by content so later Kernel effects cannot observe changed bytes.
        let size = bytes.len();
        let fingerprint: [u8; 32] = Sha256::digest(&bytes).into();
        if *self.fingerprint.get_or_init(|| fingerprint) != fingerprint {
            return Err(transport_error(QueryError::new(
                QueryErrorCode::ObjectStoreProtocol,
                "Delta log content changed between reads without a strong ETag",
                crate::runtime_target(),
            )));
        }
        if self
            .retained_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current
                    .checked_add(size)
                    .filter(|next| *next <= MAX_UNVERSIONED_LOG_CACHE_BYTES)
            })
            .is_ok()
            && self.bytes.set(bytes.clone()).is_err()
        {
            self.retained_bytes.fetch_sub(size, Ordering::Relaxed);
        }
        Ok(bytes)
    }
}

impl LogObject {
    async fn read(&self, bound: usize) -> Result<Bytes, OperationFailure> {
        let size = usize::try_from(self.descriptor.size)
            .map_err(|_| OperationFailure::malformed_response())?;
        if size > bound {
            return Err(ResourceExhausted {
                resource: Resource::ReadPayloadBytes,
                limit: bound,
                observed: size,
            }
            .into());
        }
        match &self.live {
            Some(source) => source.read(size).await,
            None => Ok(Bytes::copy_from_slice(&self.bytes)),
        }
    }
}

#[derive(Debug)]
struct SnapshotTransportError(QueryError);

impl std::fmt::Display for SnapshotTransportError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0.message)
    }
}

impl std::error::Error for SnapshotTransportError {}

fn transport_error(error: QueryError) -> OperationFailure {
    OperationFailure::new(
        FailureKind::Engine,
        delta_kernel::Error::generic_err(SnapshotTransportError(error)),
    )
}

#[derive(Deserialize)]
struct SidecarAction {
    #[serde(default)]
    sidecar: Option<SidecarReference>,
    #[serde(default)]
    add: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    remove: Option<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SidecarReference {
    path: String,
    size_in_bytes: i64,
    modification_time: i64,
}

pub(crate) struct StagedAuthority {
    logs: Vec<LogObject>,
    sidecars: Vec<LogObject>,
    live_checkpoints: Option<LiveCheckpoints>,
}

struct LiveCheckpoints {
    store: Arc<object_store::memory::InMemory>,
    retained_bytes: AtomicUsize,
}

impl StagedAuthority {
    pub(crate) async fn install(
        session: &datafusion::prelude::SessionContext,
        table_uri: &str,
        staged_json: &str,
    ) -> Result<CheckpointRegistration, OperationFailure> {
        if staged_json.len() > MAX_REQUEST_JSON_BYTES {
            return Err(OperationFailure::malformed_response());
        }
        let objects: Vec<StagedObject> = serde_json::from_str(staged_json)
            .map_err(|_| OperationFailure::malformed_response())?;
        if objects.is_empty() || objects.len() > MAX_OBJECTS {
            return Err(OperationFailure::malformed_response());
        }
        let mut total = 0usize;
        let mut seen = BTreeSet::new();
        let mut checked = Vec::with_capacity(objects.len());
        for object in objects {
            let path = &object.relative_path;
            if path.is_empty()
                || path.starts_with('/')
                || path
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == "..")
                || path.contains(['?', '#', '\\'])
                || !seen.insert(path.clone())
                || object.bytes.len() != object.size_bytes
            {
                return Err(OperationFailure::malformed_response());
            }
            total = total
                .checked_add(object.bytes.len())
                .ok_or_else(OperationFailure::malformed_response)?;
            if total > MAX_STAGED_BYTES
                || object.sha256 != hex_digest(&Sha256::digest(&object.bytes))
            {
                return Err(OperationFailure::malformed_response());
            }
            checked.push(object);
        }
        let source =
            url::Url::parse(table_uri).map_err(|_| OperationFailure::malformed_response())?;
        if source.scheme() != "https"
            || !source.path().ends_with('/')
            || !source.username().is_empty()
            || source.password().is_some()
            || source.query().is_some()
            || source.fragment().is_some()
        {
            return Err(OperationFailure::malformed_response());
        }
        let mut digest = Sha256::new();
        digest.update(table_uri.as_bytes());
        // A replacement must not overwrite the live table's registration before admission.
        let nonce = NEXT_NAMESPACE
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| OperationFailure::malformed_response())?;
        digest.update(nonce.to_le_bytes());
        let namespace = hex_digest(&digest.finalize());
        let root = url::Url::parse(&format!("memory://{namespace}/table/"))
            .map_err(|_| OperationFailure::malformed_response())?;
        let origin = ObjectStoreUrl::parse(&format!("memory://{namespace}/"))
            .map_err(|_| OperationFailure::malformed_response())?;
        let store = Arc::new(object_store::memory::InMemory::new());
        let mut logs = Vec::new();
        let mut sidecars = Vec::new();
        for object in checked {
            let location = Path::parse(format!("table/{}", object.relative_path))
                .map_err(|_| OperationFailure::malformed_response())?;
            store
                .put(&location, Bytes::copy_from_slice(&object.bytes).into())
                .await
                .map_err(|_| OperationFailure::malformed_response())?;
            let log = object
                .relative_path
                .strip_prefix("_delta_log/")
                .is_some_and(|name| !name.contains('/'))
                && (object.relative_path.ends_with(".json")
                    || (object.relative_path.contains(".checkpoint.")
                        && object.relative_path.ends_with(".parquet")));
            let sidecar = object.relative_path.starts_with("_delta_log/_sidecars/")
                && object.relative_path.ends_with(".parquet");
            if log || sidecar {
                let mut hash = [0u8; 32];
                hash.copy_from_slice(&Sha256::digest(&object.bytes));
                let retained = LogObject {
                    descriptor: FileDescriptor {
                        path: format!("{root}{}", object.relative_path),
                        size: object.size_bytes as u64,
                        modification_time: object.last_modified_ms,
                        identity: ObjectIdentity::new(hash),
                    },
                    bytes: object.bytes,
                    live: None,
                };
                if log {
                    logs.push(retained);
                } else {
                    sidecars.push(retained);
                }
            }
        }
        Self {
            logs,
            sidecars,
            live_checkpoints: None,
        }
        .register(session, root, origin, store)
    }

    pub(crate) async fn install_manifest(
        session: &datafusion::prelude::SessionContext,
        objects: Vec<ManifestLogObject>,
    ) -> Result<CheckpointRegistration, OperationFailure> {
        if objects.is_empty() || objects.len() > MAX_MANIFEST_OBJECTS {
            return Err(OperationFailure::malformed_response());
        }
        // Kernel sees a synthetic table root. Browser URLs and grants never enter its path space.
        let namespace = NEXT_NAMESPACE
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| OperationFailure::malformed_response())?;
        let root = url::Url::parse(&format!("memory://axon-manifest-{namespace}/table/"))
            .map_err(|_| OperationFailure::malformed_response())?;
        let origin = ObjectStoreUrl::parse(format!("memory://axon-manifest-{namespace}/"))
            .map_err(|_| OperationFailure::malformed_response())?;
        let store = Arc::new(object_store::memory::InMemory::new());
        let mut authority = Self {
            logs: Vec::new(),
            sidecars: Vec::new(),
            live_checkpoints: Some(LiveCheckpoints {
                store: store.clone(),
                retained_bytes: AtomicUsize::new(0),
            }),
        };
        let mut seen = BTreeSet::new();
        let retained_bytes = Arc::new(AtomicUsize::new(0));
        for object in objects {
            let Some(log_path) = object.relative_path.strip_prefix("_delta_log/") else {
                return Err(OperationFailure::malformed_response());
            };
            if log_path
                .split('/')
                .any(|part| part.is_empty() || matches!(part, "." | ".."))
                || log_path.contains(['?', '#', '\\', '%'])
                || !seen.insert(object.relative_path.clone())
            {
                return Err(OperationFailure::malformed_response());
            }
            let sidecar = log_path
                .strip_prefix("_sidecars/")
                .is_some_and(|name| !name.contains('/') && name.ends_with(".parquet"));
            let log = !log_path.contains('/')
                && (log_path.ends_with(".json")
                    || (log_path.contains(".checkpoint.") && log_path.ends_with(".parquet")));
            if !sidecar && !log {
                continue;
            }
            validate_browser_object_url(
                &object.url,
                crate::runtime_target(),
                BrowserObjectUrlPolicy::HttpsOrLoopbackHttpForHostTestsOrBrowserLocalBlob,
                "Delta log object URL",
            )
            .map_err(transport_error)?;
            let local = object.url.starts_with("blob:");
            let strong = object.etag.as_deref().filter(|tag| {
                wasm_http_object_store::RangeCacheIdentity::strong(&object.relative_path, *tag, 0)
                    .is_some()
            });
            let size = object
                .size_bytes
                .ok_or_else(OperationFailure::malformed_response)?;
            let etag = strong.map(str::to_owned);
            let unversioned = (!local && etag.is_none()).then(|| UnversionedLogObject {
                fingerprint: OnceLock::new(),
                bytes: OnceLock::new(),
                retained_bytes: retained_bytes.clone(),
            });
            let path = format!("{root}{}", object.relative_path);
            let mut identity = Sha256::new();
            identity.update(path.as_bytes());
            identity.update(size.to_be_bytes());
            identity.update(etag.as_deref().unwrap_or(&object.url).as_bytes());
            let retained = LogObject {
                descriptor: FileDescriptor {
                    path,
                    size,
                    modification_time: 0,
                    identity: ObjectIdentity::new(identity.finalize().into()),
                },
                bytes: Vec::new(),
                live: Some(LiveLogObject {
                    url: object.url,
                    etag,
                    unversioned,
                }),
            };
            if sidecar {
                authority.sidecars.push(retained);
            } else {
                authority.logs.push(retained);
            }
        }
        authority.register(session, root, origin, store)
    }

    fn register(
        mut self,
        session: &datafusion::prelude::SessionContext,
        root: url::Url,
        origin: ObjectStoreUrl,
        store: Arc<object_store::memory::InMemory>,
    ) -> Result<CheckpointRegistration, OperationFailure> {
        self.logs
            .sort_by(|a, b| a.descriptor.path.cmp(&b.descriptor.path));
        if self.logs.is_empty() {
            return Err(OperationFailure::malformed_response());
        }
        let ordinary: Arc<dyn ObjectStore> = store.clone();
        let registration =
            CheckpointRegistration::register(session.runtime_env(), root, ordinary.clone())?;
        let mut registry = JsonLogStorageRegistry::default();
        registry.register(origin, ordinary, Arc::new(self));
        let state = session.state_ref();
        let mut state = state.write();
        state.config_mut().set_extension(Arc::new(registry));
        state
            .config_mut()
            .set_extension(Arc::new(ParquetFileReaderFactoryResolver::new(Arc::new(
                DefaultParquetFileReaderFactory::new(store),
            ))));
        Ok(registration)
    }

    fn object(&self, path: &str) -> Result<&LogObject, OperationFailure> {
        self.logs
            .iter()
            .chain(&self.sidecars)
            .find(|object| object.descriptor.path == path)
            .ok_or_else(OperationFailure::malformed_response)
    }

    fn sidecar_descriptor(
        &self,
        checkpoint_path: &str,
        name: &str,
        claimed_size: i64,
        claimed_modified: i64,
        limits: TaskLimits,
    ) -> Result<FileDescriptor, OperationFailure> {
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
            || !name.ends_with(".parquet")
            || claimed_size <= 0
            || claimed_modified < 0
        {
            return Err(OperationFailure::malformed_response());
        }
        let log_root = checkpoint_path
            .rsplit_once('/')
            .ok_or_else(OperationFailure::malformed_response)?
            .0;
        let length = log_root
            .len()
            .checked_add("/_sidecars/".len())
            .and_then(|bytes| bytes.checked_add(name.len()))
            .ok_or_else(OperationFailure::malformed_response)?;
        if length > limits.limit(Resource::ListingDescriptorBytes) {
            return Err(ResourceExhausted {
                resource: Resource::ListingDescriptorBytes,
                limit: limits.limit(Resource::ListingDescriptorBytes),
                observed: length,
            }
            .into());
        }
        let path = format!("{log_root}/_sidecars/{name}");
        let observed = self.object(&path)?;
        if observed.descriptor.size != claimed_size as u64 {
            return Err(OperationFailure::malformed_response());
        }
        Ok(FileDescriptor {
            path,
            size: observed.descriptor.size,
            modification_time: claimed_modified,
            identity: observed.descriptor.identity,
        })
    }

    fn append_sidecar(
        &self,
        found: &mut Vec<FileDescriptor>,
        checkpoint_path: &str,
        name: &str,
        claimed_size: i64,
        claimed_modified: i64,
        limits: TaskLimits,
    ) -> Result<(), OperationFailure> {
        let count = found
            .len()
            .checked_add(1)
            .ok_or_else(OperationFailure::malformed_response)?;
        if count > limits.limit(Resource::ListingEntries) {
            return Err(ResourceExhausted {
                resource: Resource::ListingEntries,
                limit: limits.limit(Resource::ListingEntries),
                observed: count,
            }
            .into());
        }
        let descriptor = self.sidecar_descriptor(
            checkpoint_path,
            name,
            claimed_size,
            claimed_modified,
            limits,
        )?;
        if found.iter().any(|file| file.path == descriptor.path) {
            return Err(OperationFailure::malformed_response());
        }
        let descriptor_bytes = found
            .iter()
            .chain(std::iter::once(&descriptor))
            .try_fold(0usize, |bytes, file| {
                bytes
                    .checked_add(size_of::<FileDescriptor>())?
                    .checked_add(file.path.capacity())
            })
            .ok_or_else(OperationFailure::malformed_response)?;
        for (resource, observed) in [
            (Resource::ListingDescriptorBytes, descriptor_bytes),
            (Resource::TaskStateBytes, descriptor_bytes.saturating_mul(2)),
        ] {
            if observed > limits.limit(resource) {
                return Err(ResourceExhausted {
                    resource,
                    limit: limits.limit(resource),
                    observed,
                }
                .into());
            }
        }
        found.try_reserve_exact(1).map_err(|error| {
            OperationFailure::new(
                delta_kernel::tasks::FailureKind::Engine,
                delta_kernel::Error::generic_err(error),
            )
        })?;
        found.push(descriptor);
        Ok(())
    }

    fn metadata(
        &self,
        bytes: &Bytes,
        limits: FooterLimits,
    ) -> Result<ArrowReaderMetadata, OperationFailure> {
        if bytes.len() > limits.footer_bytes {
            return Err(OperationFailure::malformed_response());
        }
        let bounded = ParquetMetaDataLimits::builder()
            .with_footer_bytes(limits.footer_bytes)
            .with_schema_elements(limits.schema_nodes)
            .with_schema_depth(limits.schema_depth)
            .with_row_groups(limits.row_groups)
            .with_column_chunks_per_row_group(limits.column_chunks)
            .with_column_chunks(limits.column_chunks)
            .with_collection_elements(limits.metadata_allocated_bytes)
            .with_variable_width_bytes(limits.metadata_allocated_bytes)
            .with_total_variable_width_bytes(limits.metadata_allocated_bytes)
            .with_decoded_bytes(limits.metadata_allocated_bytes)
            .with_page_index_bytes(limits.page_index_bytes)
            .with_page_index_entries(limits.page_index_entries)
            .build()
            .map_err(|_| OperationFailure::malformed_response())?;
        let options = ArrowReaderOptions::new()
            .with_skip_arrow_metadata(true)
            .with_metadata_options(ParquetMetaDataOptions::new().with_limits(bounded));
        ArrowReaderMetadata::load(bytes, options)
            .map_err(|_| OperationFailure::malformed_response())
    }
}

fn hex_digest(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(result, "{byte:02x}");
    }
    result
}

impl AdmittedJsonLogStorage for StagedAuthority {
    fn list<'a>(
        &'a self,
        root: &'a str,
        continuation: Option<&'a str>,
        entries: usize,
        descriptor_bytes: usize,
        continuation_bytes: usize,
    ) -> LogStorageFuture<'a, AdmittedListingPage> {
        Box::pin(future::ready((|| {
            if entries == 0
                || !self
                    .logs
                    .iter()
                    .all(|log| log.descriptor.path.starts_with(root))
            {
                return Err(OperationFailure::malformed_response());
            }
            let start = match continuation {
                None => 0,
                Some(path) => self
                    .logs
                    .iter()
                    .position(|log| log.descriptor.path == path)
                    .map(|index| index + 1)
                    .ok_or_else(OperationFailure::malformed_response)?,
            };
            let end = start.saturating_add(entries).min(self.logs.len());
            let slice = &self.logs[start..end];
            let backing = slice
                .iter()
                .try_fold(0usize, |bytes, log| {
                    bytes.checked_add(
                        std::mem::size_of::<FileDescriptor>() + log.descriptor.path.len(),
                    )
                })
                .ok_or_else(OperationFailure::malformed_response)?;
            if backing > descriptor_bytes {
                return Err(ResourceExhausted {
                    resource: Resource::ListingDescriptorBytes,
                    limit: descriptor_bytes,
                    observed: backing,
                }
                .into());
            }
            let files = slice
                .iter()
                .map(|log| FileDescriptor {
                    path: log.descriptor.path.clone(),
                    size: log.descriptor.size,
                    modification_time: log.descriptor.modification_time,
                    identity: log.descriptor.identity,
                })
                .collect::<Vec<_>>();
            // Kernel requires a cursor on every full page, even when the next page is empty.
            let continuation = if slice.len() == entries {
                let path = &self.logs[end - 1].descriptor.path;
                if path.len() > continuation_bytes / 2 {
                    return Err(OperationFailure::malformed_response());
                }
                Some(path.clone())
            } else {
                None
            };
            Ok(AdmittedListingPage {
                files,
                binding: continuation.clone(),
                continuation,
            })
        })()))
    }

    fn read_log<'a>(
        &'a self,
        file: &'a FileDescriptor,
        limits: JsonLogReadLimits,
    ) -> LogStorageFuture<'a, AdmittedRead> {
        Box::pin(async move {
            let object = self.object(&file.path)?;
            if object.descriptor.identity != file.identity
                || !file.path.ends_with(".json")
                || limits.exact_bytes as u64 != object.descriptor.size
            {
                return Err(OperationFailure::malformed_response());
            }
            let bound = limits
                .remaining_requested_bytes
                .min(limits.decoder_input_bytes)
                .min(
                    limits
                        .response_backing_bytes
                        .saturating_sub(size_of::<AdmittedRead>()),
                )
                .min(
                    limits
                        .retained_log_bytes
                        .saturating_sub(size_of::<AdmittedRead>()),
                );
            Ok(AdmittedRead {
                identity: file.identity,
                offset: 0,
                bytes: object.read(bound).await?.into(),
                eof: true,
            })
        })
    }

    fn head<'a>(&'a self, path: &'a str) -> LogStorageFuture<'a, AdmittedHead> {
        Box::pin(future::ready(self.object(path).map(|object| {
            AdmittedHead {
                identity: object.descriptor.identity,
                size: object.descriptor.size,
            }
        })))
    }

    fn footer<'a>(
        &'a self,
        path: &'a str,
        expected_identity: ObjectIdentity,
        size: u64,
        limits: FooterLimits,
    ) -> LogStorageFuture<'a, AdmittedFooter> {
        Box::pin(async move {
            let object = self.object(path)?;
            if object.descriptor.identity != expected_identity || object.descriptor.size != size {
                return Err(OperationFailure::malformed_response());
            }
            let bytes = object.read(limits.footer_bytes).await?;
            let metadata = self.metadata(&bytes, limits)?;
            let schema =
                delta_kernel::schema::StructType::try_from_arrow(metadata.schema().as_ref())
                    .map_err(|_| OperationFailure::malformed_response())?;
            Ok(AdmittedFooter {
                identity: expected_identity,
                size,
                footer: delta_kernel::ParquetFooter {
                    schema: Arc::new(schema),
                },
            })
        })
    }

    fn probe_sidecar<'a>(
        &'a self,
        path: &'a str,
        expected_identity: ObjectIdentity,
        size: u64,
        limits: TaskLimits,
    ) -> LogStorageFuture<'a, Vec<FileDescriptor>> {
        Box::pin(async move {
            let object = self.object(path)?;
            if object.descriptor.identity != expected_identity || object.descriptor.size != size {
                return Err(OperationFailure::malformed_response());
            }
            if path.ends_with(".json") {
                let bytes = object
                    .read(
                        limits
                            .limit(Resource::InputBytes)
                            .min(limits.limit(Resource::ReadPayloadBytes)),
                    )
                    .await?;
                for resource in [Resource::InputBytes, Resource::ReadPayloadBytes] {
                    if bytes.len() > limits.limit(resource) {
                        return Err(ResourceExhausted {
                            resource,
                            limit: limits.limit(resource),
                            observed: bytes.len(),
                        }
                        .into());
                    }
                }
                let mut rows = 0usize;
                let mut found = Vec::new();
                let mut inline_file_actions = false;
                for line in bytes
                    .split(|byte| *byte == b'\n')
                    .filter(|line| !line.is_empty())
                {
                    rows += 1;
                    if rows > limits.limit(Resource::EvaluationRows) {
                        return Err(ResourceExhausted {
                            resource: Resource::EvaluationRows,
                            limit: limits.limit(Resource::EvaluationRows),
                            observed: rows,
                        }
                        .into());
                    }
                    let action: SidecarAction = serde_json::from_slice(line)
                        .map_err(|_| OperationFailure::malformed_response())?;
                    inline_file_actions |= action.add.is_some() || action.remove.is_some();
                    if let Some(sidecar) = action.sidecar {
                        self.append_sidecar(
                            &mut found,
                            path,
                            &sidecar.path,
                            sidecar.size_in_bytes,
                            sidecar.modification_time,
                            limits,
                        )?;
                    }
                }
                if !found.is_empty() && inline_file_actions {
                    return Err(OperationFailure::new(
                        delta_kernel::tasks::FailureKind::Engine,
                        delta_kernel::Error::unsupported(
                            "mixed inline and sidecar actions are outside this task",
                        ),
                    ));
                }
                return Ok(found);
            }
            let bytes = object.read(limits.footer_limits().footer_bytes).await?;
            let metadata = self.metadata(&bytes, limits.footer_limits())?;
            let sidecar = metadata
                .schema()
                .index_of("sidecar")
                .map_err(|_| OperationFailure::malformed_response())?;
            let add = metadata.schema().index_of("add").ok();
            let remove = metadata.schema().index_of("remove").ok();
            let mut rows = 0usize;
            let mut decoded = 0usize;
            for group in metadata.metadata().row_groups() {
                rows = rows
                    .checked_add(
                        usize::try_from(group.num_rows())
                            .map_err(|_| OperationFailure::malformed_response())?,
                    )
                    .ok_or_else(OperationFailure::malformed_response)?;
                for column in group.columns() {
                    if column
                        .column_path()
                        .parts()
                        .first()
                        .is_some_and(|part| matches!(part.as_str(), "sidecar" | "add" | "remove"))
                    {
                        decoded = decoded
                            .checked_add(
                                usize::try_from(column.uncompressed_size())
                                    .map_err(|_| OperationFailure::malformed_response())?,
                            )
                            .ok_or_else(OperationFailure::malformed_response)?;
                    }
                }
            }
            for (resource, observed) in [
                (Resource::EvaluationRows, rows),
                (Resource::MetadataAllocatedBytes, decoded),
            ] {
                if observed > limits.limit(resource) {
                    return Err(ResourceExhausted {
                        resource,
                        limit: limits.limit(resource),
                        observed,
                    }
                    .into());
                }
            }
            let probe_bytes = limits.limit(Resource::TaskStateBytes) / 4;
            if decoded > probe_bytes {
                return Err(ResourceExhausted {
                    resource: Resource::TaskStateBytes,
                    limit: probe_bytes,
                    observed: decoded,
                }
                .into());
            }
            let mask = ProjectionMask::roots(
                metadata.metadata().file_metadata().schema_descr(),
                [Some(sidecar), add, remove].into_iter().flatten(),
            );
            let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(bytes, metadata)
                .with_projection(mask)
                .with_batch_size(1024)
                .build()
                .map_err(|_| OperationFailure::malformed_response())?;
            let mut seen = 0usize;
            let mut found = Vec::new();
            let mut inline_file_actions = false;
            for batch in reader {
                let batch = batch.map_err(|_| OperationFailure::malformed_response())?;
                seen = seen
                    .checked_add(batch.num_rows())
                    .ok_or_else(OperationFailure::malformed_response)?;
                if seen > rows
                    || batch.num_columns()
                        != 1 + usize::from(add.is_some()) + usize::from(remove.is_some())
                {
                    return Err(OperationFailure::malformed_response());
                }
                if batch.get_array_memory_size() > probe_bytes {
                    return Err(ResourceExhausted {
                        resource: Resource::TaskStateBytes,
                        limit: probe_bytes,
                        observed: batch.get_array_memory_size(),
                    }
                    .into());
                }
                for name in ["add", "remove"] {
                    if let Some(column) = batch.column_by_name(name) {
                        let action = column
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or_else(OperationFailure::malformed_response)?;
                        let paths = action
                            .column_by_name("path")
                            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                            .ok_or_else(OperationFailure::malformed_response)?;
                        for index in 0..batch.num_rows() {
                            if action.is_valid(index) {
                                if paths.is_null(index) {
                                    return Err(OperationFailure::malformed_response());
                                }
                                inline_file_actions = true;
                            }
                        }
                    }
                }
                let values = batch
                    .column_by_name("sidecar")
                    .and_then(|column| column.as_any().downcast_ref::<StructArray>())
                    .ok_or_else(OperationFailure::malformed_response)?;
                let paths = values
                    .column_by_name("path")
                    .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                    .ok_or_else(OperationFailure::malformed_response)?;
                let sizes = values
                    .column_by_name("sizeInBytes")
                    .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
                    .ok_or_else(OperationFailure::malformed_response)?;
                let modified = values
                    .column_by_name("modificationTime")
                    .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
                    .ok_or_else(OperationFailure::malformed_response)?;
                for index in 0..batch.num_rows() {
                    if !values.is_valid(index) {
                        continue;
                    }
                    if !paths.is_valid(index) || !sizes.is_valid(index) || !modified.is_valid(index)
                    {
                        return Err(OperationFailure::malformed_response());
                    }
                    self.append_sidecar(
                        &mut found,
                        path,
                        paths.value(index),
                        sizes.value(index),
                        modified.value(index),
                        limits,
                    )?;
                }
            }
            if seen != rows {
                return Err(OperationFailure::malformed_response());
            }
            if !found.is_empty() && inline_file_actions {
                return Err(OperationFailure::new(
                    delta_kernel::tasks::FailureKind::Engine,
                    delta_kernel::Error::unsupported(
                        "mixed inline and sidecar actions are outside this task",
                    ),
                ));
            }
            Ok(found)
        })
    }

    fn parquet_input<'a>(
        &'a self,
        file: &'a FileDescriptor,
        limits: TaskLimits,
    ) -> LogStorageFuture<'a, AdmittedParquetInput> {
        Box::pin(async move {
            let object = self.object(&file.path)?;
            if object.descriptor.identity != file.identity || object.descriptor.size != file.size {
                return Err(OperationFailure::malformed_response());
            }
            let bytes = object.read(limits.footer_limits().footer_bytes).await?;
            let metadata = self.metadata(&bytes, limits.footer_limits())?;
            let (rows, decoded_bytes) = metadata
                .metadata()
                .row_groups()
                .iter()
                .try_fold((0usize, 0usize), |(rows, bytes), group| {
                    Some((
                        rows.checked_add(usize::try_from(group.num_rows()).ok()?)?,
                        bytes.checked_add(usize::try_from(group.total_byte_size()).ok()?)?,
                    ))
                })
                .ok_or_else(OperationFailure::malformed_response)?;
            if let Some(checkpoints) = &self.live_checkpoints {
                let location = url::Url::parse(&file.path)
                    .ok()
                    .and_then(|url| Path::parse(url.path().trim_start_matches('/')).ok())
                    .ok_or_else(OperationFailure::malformed_response)?;
                if checkpoints.store.head(&location).await.is_err() {
                    checkpoints
                        .retained_bytes
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |retained| {
                            retained
                                .checked_add(bytes.len())
                                .filter(|next| *next <= MAX_LIVE_CHECKPOINT_BYTES)
                        })
                        .map_err(|retained| ResourceExhausted {
                            resource: Resource::TaskStateBytes,
                            limit: MAX_LIVE_CHECKPOINT_BYTES,
                            observed: retained.saturating_add(bytes.len()),
                        })?;
                    checkpoints
                        .store
                        .put(&location, bytes.into())
                        .await
                        .map_err(|_| OperationFailure::malformed_response())?;
                }
            }
            Ok(AdmittedParquetInput {
                identity: file.identity,
                rows,
                decoded_bytes,
            })
        })
    }
}

#[derive(Serialize)]
pub struct KernelReplayUsage {
    load: KernelTaskUsage,
    scan: KernelTaskUsage,
}

#[derive(Serialize)]
struct KernelTaskUsage {
    work_units: usize,
    task_state_peak: usize,
    task_state_live: usize,
}

impl KernelTaskUsage {
    fn capture(usage: TaskUsage<'_>) -> Self {
        let state = usage.usage(Resource::TaskStateBytes);
        Self {
            work_units: usage.usage(Resource::WorkUnits).consumed(),
            task_state_peak: state.peak_live(),
            task_state_live: state.live(),
        }
    }
}

/// The snapshot Kernel selected, with the table facts a catalog shows for that version.
pub struct ResolvedKernelSnapshot {
    pub descriptor: ResolvedSnapshotDescriptor,
    pub schema_json: String,
    pub partition_columns: Vec<String>,
    pub table_name: Option<String>,
    pub min_reader_version: i32,
    pub min_writer_version: i32,
    pub usage: KernelReplayUsage,
}

/// Resolves active files and their selected version through Kernel. The caller retains
/// the authority to attach data URLs and uses the existing bounded scan path.
pub async fn resolve_kernel_snapshot(
    table_uri: String,
    version: Option<u64>,
    objects: Vec<ManifestLogObject>,
) -> Result<ResolvedKernelSnapshot, QueryError> {
    let config = datafusion::prelude::SessionConfig::new().with_batch_size(256);
    let session = datafusion::prelude::SessionContext::new_with_config(config);
    let registration = StagedAuthority::install_manifest(&session, objects)
        .await
        .map_err(snapshot_error)?;
    let mut origin_url = registration.root.clone();
    origin_url.set_path("/");
    let origin = ObjectStoreUrl::try_from_url(origin_url).map_err(super::map_datafusion_error)?;
    let limits = TaskLimits::qualification()
        .with_limit(Resource::TurnInputBytes, 8 << 20)
        .with_limit(Resource::TaskStateBytes, 96 << 20)
        .with_limit(Resource::MetadataAllocatedBytes, 96 << 20)
        .with_limit(Resource::WorkUnits, 4_000_000);

    let host = datafusion_executor::JsonTaskHost::new(&session, &origin, limits)
        .map_err(|error| snapshot_execution_error(error.to_string()))?;
    let (id, mut driver) =
        AsyncOperationDriver::allocate(host, limits).map_err(task_protocol_error)?;
    let evaluation = driver.allocate_evaluation().map_err(task_protocol_error)?;
    let mut task = SnapshotLoadTask::try_new(id, evaluation, &registration.root, version, limits)
        .map_err(snapshot_error)?;
    let snapshot = drive_task(&mut task, &mut driver, limits).await?;
    let load = KernelTaskUsage::capture(task.accounting());
    drop(driver);
    let properties = snapshot.table_properties();
    let mut configuration: BTreeMap<_, _> =
        properties.unknown_properties.clone().into_iter().collect();
    for (key, value) in [
        (
            "delta.enableChangeDataFeed",
            properties.enable_change_data_feed,
        ),
        (
            "delta.enableDeletionVectors",
            properties.enable_deletion_vectors,
        ),
        ("delta.enableRowTracking", properties.enable_row_tracking),
        (
            "delta.rowTrackingSuspended",
            properties.row_tracking_suspended,
        ),
        (
            "delta.enableInCommitTimestamps",
            properties.enable_in_commit_timestamps,
        ),
        ("delta.enableTypeWidening", properties.enable_type_widening),
        (
            "delta.enableIcebergCompatV1",
            properties.enable_iceberg_compat_v1,
        ),
        (
            "delta.enableIcebergCompatV2",
            properties.enable_iceberg_compat_v2,
        ),
        (
            "delta.enableIcebergCompatV3",
            properties.enable_iceberg_compat_v3,
        ),
    ] {
        if let Some(value) = value {
            configuration.insert(key.to_owned(), value.to_string());
        }
    }
    if let Some(mode) = properties.column_mapping_mode {
        let value = serde_json::to_value(mode)
            .map_err(|error| snapshot_execution_error(error.to_string()))?;
        if let Some(mode) = value.as_str() {
            configuration.insert("delta.columnMapping.mode".to_owned(), mode.to_owned());
        }
    }
    let schema_json = serde_json::to_string(snapshot.schema().as_ref())
        .map_err(|error| snapshot_execution_error(error.to_string()))?;
    let (partition_column_types, mut capabilities) =
        crate::snapshot_admission::classify_snapshot_metadata(
            serde_json::to_value(snapshot.protocol())
                .map_err(|error| snapshot_execution_error(error.to_string()))?,
            schema_json.clone(),
            snapshot.partition_columns().to_vec(),
            configuration,
        )?;

    if let Some((capability, _)) = capabilities.capabilities.iter().find(|(_, state)| {
        matches!(
            state,
            query_contract::CapabilityState::NativeOnly
                | query_contract::CapabilityState::Unsupported
        )
    }) {
        let features = capabilities
            .capabilities
            .iter()
            .filter_map(|(capability, state)| {
                matches!(
                    state,
                    query_contract::CapabilityState::NativeOnly
                        | query_contract::CapabilityState::Unsupported
                )
                .then(|| {
                    serde_json::to_value(capability)
                        .ok()?
                        .as_str()
                        .map(str::to_owned)
                })
                .flatten()
            })
            .collect::<Vec<_>>();
        let label = features.join(", ");
        return Err(QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            format!("Selected Delta table requires unsupported features: {label}."),
            crate::runtime_target(),
        )
        .with_fallback_reason(query_contract::FallbackReason::CapabilityGate {
            capability: *capability,
            required_state: query_contract::CapabilityState::Supported,
        }));
    }

    let host = datafusion_executor::JsonTaskHost::new(&session, &origin, limits)
        .map_err(|error| snapshot_execution_error(error.to_string()))?;
    let (id, mut driver) =
        AsyncOperationDriver::allocate(host, limits).map_err(task_protocol_error)?;
    let evaluation = driver.allocate_evaluation().map_err(task_protocol_error)?;
    let mut task = ScanMetadataTask::try_new(id, evaluation, snapshot.clone(), limits)
        .map_err(snapshot_error)?;
    let batches = drive_task(&mut task, &mut driver, limits)
        .await
        .map_err(|error| {
            // ScanMetadataTask disables stats in its producer. Its combined refusal here
            // identifies a live deletion vector even when the table property is disabled.
            if error.code == QueryErrorCode::UnsupportedFeature
                && error.message == "stats and DVs are outside JSON operation tasks"
            {
                error.with_fallback_reason(query_contract::FallbackReason::CapabilityGate {
                    capability: query_contract::CapabilityKey::DeletionVectors,
                    required_state: query_contract::CapabilityState::Supported,
                })
            } else {
                error
            }
        })?;
    let scan = KernelTaskUsage::capture(task.accounting());
    let mut live = Vec::new();
    for batch in batches.iter() {
        live = batch
            .visit_scan_files(live, Vec::push)
            .map_err(kernel_error)?;
    }
    let snapshot_version = i64::try_from(snapshot.version())
        .map_err(|_| snapshot_execution_error("Kernel returned an out-of-range version"))?;
    let mut paths = BTreeSet::new();
    let mut active_files = Vec::with_capacity(live.len());
    for file in live {
        if !paths.insert(file.path.clone()) {
            return Err(snapshot_execution_error(
                "Kernel returned duplicate active data paths",
            ));
        }
        if file.dv_info.has_vector() {
            capabilities.insert(
                query_contract::CapabilityKey::DeletionVectors,
                query_contract::CapabilityState::NativeOnly,
            );
        }
        active_files.push(ResolvedFileDescriptor {
            path: file.path,
            size_bytes: u64::try_from(file.size).map_err(|_| {
                snapshot_execution_error("Kernel returned a negative data file size")
            })?,
            partition_values: snapshot
                .partition_columns()
                .iter()
                .map(|column| (column.clone(), file.partition_values.get(column).cloned()))
                .collect(),
            // Kernel exposes record count, but does not expose the original untrusted min/max.
            stats: file
                .stats
                .map(|stats| format!(r#"{{"numRecords":{}}}"#, stats.num_records)),
        });
    }
    active_files.sort_by(|left, right| left.path.cmp(&right.path));
    let table = snapshot.table_configuration();
    Ok(ResolvedKernelSnapshot {
        descriptor: ResolvedSnapshotDescriptor {
            table_uri,
            snapshot_version,
            partition_column_types,
            browser_compatibility: capabilities.clone(),
            required_capabilities: capabilities,
            active_files,
        },
        schema_json,
        partition_columns: snapshot.partition_columns().to_vec(),
        table_name: table.metadata().name().map(str::to_owned),
        min_reader_version: table.protocol().min_reader_version(),
        min_writer_version: table.protocol().min_writer_version(),
        usage: KernelReplayUsage { load, scan },
    })
}

async fn drive_task<T: OperationTask>(
    task: &mut T,
    driver: &mut AsyncOperationDriver<datafusion_executor::JsonTaskHost<'_>>,
    limits: TaskLimits,
) -> Result<T::Output, QueryError> {
    let cpu = CpuSlice::new(
        limits.limit(Resource::TurnRecords),
        limits.limit(Resource::TurnInputBytes),
        limits.limit(Resource::TurnPlanNodes),
    )
    .map_err(task_protocol_error)?;
    let mut step = task.start(cpu).map_err(task_protocol_error)?;
    loop {
        #[cfg(target_arch = "wasm32")]
        datafusion::common::runtime::yield_now().await;
        step = match step {
            TaskStep::Yield => task.progress(cpu).map_err(task_protocol_error)?,
            TaskStep::Execute(request) => {
                let key = driver.dispatch(request).map_err(task_protocol_error)?;
                driver
                    .complete_effect(task.pending_work().map_err(task_protocol_error)?)
                    .await
                    .map_err(task_protocol_error)?;
                task.resume(
                    key,
                    driver.take_response(key).map_err(task_protocol_error)?,
                    cpu,
                )
                .map_err(task_protocol_error)?
            }
            TaskStep::Complete(value) => return Ok(value),
            TaskStep::Failed(error) => return Err(snapshot_error(error)),
            TaskStep::Cancelled => {
                return Err(snapshot_execution_error("Kernel snapshot open cancelled"))
            }
        };
    }
}

fn task_protocol_error(error: delta_kernel::tasks::TaskProtocolError) -> QueryError {
    snapshot_execution_error(error.to_string())
}

fn snapshot_error(error: OperationFailure) -> QueryError {
    match error.kind() {
        FailureKind::ResourceExhausted(_) => QueryError::new(
            QueryErrorCode::ResourceExhausted,
            error.to_string(),
            crate::runtime_target(),
        )
        .with_resource_details(QueryResourceDetails {
            resource: QueryResource::SnapshotResolution,
            reason: QueryResourceReason::QuotaExceeded,
        }),
        _ => kernel_error(error.into_error()),
    }
}

fn kernel_error(error: delta_kernel::Error) -> QueryError {
    match error {
        delta_kernel::Error::Backtraced { source, .. } => kernel_error(*source),
        delta_kernel::Error::Unsupported(message) => QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            message,
            crate::runtime_target(),
        ),
        delta_kernel::Error::GenericError { source } => {
            // The executor wraps failures while it owns the caller's memory lease.
            // Follow the typed sources to recover Axon's transport classification.
            let root: &(dyn std::error::Error + 'static) = source.as_ref();
            std::iter::successors(Some(root), |cause| cause.source())
                .find_map(|cause| cause.downcast_ref::<SnapshotTransportError>())
                .map_or_else(
                    || snapshot_execution_error(source.to_string()),
                    |error| error.0.clone(),
                )
        }
        other => snapshot_execution_error(other.to_string()),
    }
}

fn snapshot_execution_error(message: impl Into<String>) -> QueryError {
    QueryError::new(
        QueryErrorCode::ExecutionFailed,
        message,
        crate::runtime_target(),
    )
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, Weak};

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionContext;
    use object_store::ObjectStore;
    use sha2::Digest;

    #[tokio::test]
    async fn manifest_listing_completes_at_kernel_page_boundaries() {
        use delta_kernel::tasks::{
            AsyncOperationDriver, CpuSlice, OperationTask, Resource, SnapshotLoadTask, TaskLimits,
            TaskRequestV1, TaskResponseV1, TaskStep,
        };

        let limits = TaskLimits::qualification()
            .with_limit(Resource::TurnInputBytes, 8 << 20)
            .with_limit(Resource::TaskStateBytes, 96 << 20)
            .with_limit(Resource::MetadataAllocatedBytes, 96 << 20)
            .with_limit(Resource::WorkUnits, 4_000_000);
        let entries = limits.limit(Resource::ListingEntries);
        let cpu = CpuSlice::new(
            limits.limit(Resource::TurnRecords),
            limits.limit(Resource::TurnInputBytes),
            limits.limit(Resource::TurnPlanNodes),
        )
        .unwrap();
        for (count, expected_pages) in [
            (entries - 1, vec![entries - 1]),
            (entries, vec![entries, 0]),
            (entries + 1, vec![entries, 1]),
            (2 * entries, vec![entries, entries, 0]),
        ] {
            let session = SessionContext::new();
            let objects = (0..count)
                .rev()
                .map(|version| {
                    let relative_path = format!("_delta_log/{version:020}.json");
                    super::ManifestLogObject {
                        url: format!("https://fixture.example/table/{relative_path}"),
                        relative_path,
                        size_bytes: Some(version as u64 + 1),
                        etag: None,
                    }
                })
                .collect();
            let registration = super::StagedAuthority::install_manifest(&session, objects)
                .await
                .unwrap();
            let origin =
                super::ObjectStoreUrl::try_from_url(registration.root.join("/").unwrap()).unwrap();
            let host = datafusion_executor::JsonTaskHost::new(&session, &origin, limits).unwrap();
            let (id, mut driver) = AsyncOperationDriver::allocate(host, limits).unwrap();
            let mut task = SnapshotLoadTask::try_new(
                id,
                driver.allocate_evaluation().unwrap(),
                &registration.root,
                None,
                limits,
            )
            .unwrap();

            let mut step = task.start(cpu).unwrap();
            let mut cursor = None;
            let mut version = 0;
            let mut pages = expected_pages.into_iter();
            loop {
                step = match step {
                    TaskStep::Yield => task.progress(cpu).unwrap(),
                    TaskStep::Execute(request) => match &request.operation {
                        TaskRequestV1::List { continuation, .. } => {
                            assert_eq!(continuation, &cursor);
                            let expected_len = pages.next().expect("unexpected listing request");
                            let key = driver.dispatch(request).unwrap();
                            driver
                                .complete_effect(task.pending_work().unwrap())
                                .await
                                .unwrap();
                            let response = driver.take_response(key).unwrap();
                            let Ok(TaskResponseV1::Listing {
                                files,
                                continuation,
                            }) = &response
                            else {
                                panic!("Kernel rejected listing of {count} objects at page size {expected_len}");
                            };
                            assert_eq!(files.len(), expected_len);
                            for file in files {
                                let path = format!("_delta_log/{version:020}.json");
                                assert_eq!(
                                    file.path,
                                    registration.root.join(&path).unwrap().as_str()
                                );
                                let size = version as u64 + 1;
                                assert_eq!(file.size, size);
                                let mut hash = super::Sha256::new();
                                hash.update(file.path.as_bytes());
                                hash.update(size.to_be_bytes());
                                hash.update(
                                    format!("https://fixture.example/table/{path}").as_bytes(),
                                );
                                assert_eq!(
                                    file.identity,
                                    super::ObjectIdentity::new(hash.finalize().into())
                                );
                                version += 1;
                            }
                            cursor = continuation.clone();
                            task.resume(key, response, cpu).unwrap()
                        }
                        TaskRequestV1::EvaluationStart { plan, .. } => {
                            assert_eq!(
                                plan.log_identity_manifest().unwrap().version(),
                                count as u64 - 1
                            );
                            break;
                        }
                        _ => panic!("unexpected discovery operation"),
                    },
                    TaskStep::Failed(error) => panic!("discovery for {count} objects: {error}"),
                    _ => panic!("snapshot did not finish discovery for {count} objects"),
                };
            }
            assert_eq!(pages.next(), None);
            assert_eq!(cursor, None);
            assert_eq!(version, count);
        }
    }

    #[test]
    fn unversioned_log_pins_content_even_when_the_byte_cache_is_full() {
        let object = super::UnversionedLogObject {
            fingerprint: Default::default(),
            bytes: Default::default(),
            retained_bytes: Arc::new(super::AtomicUsize::new(
                super::MAX_UNVERSIONED_LOG_CACHE_BYTES,
            )),
        };
        let original = super::Bytes::from_static(b"first");
        assert_eq!(object.pin(original.clone()).unwrap(), original);
        assert_eq!(object.pin(original.clone()).unwrap(), original);
        assert!(object.bytes.get().is_none());
        assert_eq!(
            object.retained_bytes.load(Ordering::Relaxed),
            super::MAX_UNVERSIONED_LOG_CACHE_BYTES
        );
        let error = object.pin(super::Bytes::from_static(b"other")).unwrap_err();
        assert_eq!(
            super::snapshot_error(error).code,
            super::QueryErrorCode::ObjectStoreProtocol
        );
    }

    #[derive(Debug, Default)]
    struct FailingSchema {
        inner: datafusion::catalog::memory::MemorySchemaProvider,
        registration: AtomicBool,
        after_removal: AtomicBool,
    }

    #[async_trait::async_trait]
    impl datafusion::catalog::SchemaProvider for FailingSchema {
        fn table_names(&self) -> Vec<String> {
            datafusion::catalog::SchemaProvider::table_names(&self.inner)
        }
        async fn table(
            &self,
            name: &str,
        ) -> datafusion::common::Result<Option<Arc<dyn datafusion::catalog::TableProvider>>>
        {
            datafusion::catalog::SchemaProvider::table(&self.inner, name).await
        }
        fn table_exist(&self, name: &str) -> bool {
            datafusion::catalog::SchemaProvider::table_exist(&self.inner, name)
        }
        fn register_table(
            &self,
            name: String,
            table: Arc<dyn datafusion::catalog::TableProvider>,
        ) -> datafusion::common::Result<Option<Arc<dyn datafusion::catalog::TableProvider>>>
        {
            if name == "fixture" && self.registration.swap(false, Ordering::Relaxed) {
                return Err(datafusion::error::DataFusionError::Execution(
                    "injected registration failure".to_owned(),
                ));
            }
            datafusion::catalog::SchemaProvider::register_table(&self.inner, name, table)
        }
        fn deregister_table(
            &self,
            name: &str,
        ) -> datafusion::common::Result<Option<Arc<dyn datafusion::catalog::TableProvider>>>
        {
            let removed = datafusion::catalog::SchemaProvider::deregister_table(&self.inner, name)?;
            if name == "fixture" && self.after_removal.swap(false, Ordering::Relaxed) {
                return Err(datafusion::error::DataFusionError::Execution(
                    "injected failure after removal".to_owned(),
                ));
            }
            Ok(removed)
        }
    }

    #[tokio::test]
    async fn failed_catalog_swap_restores_the_provider_and_registration() {
        let mut engine = crate::WasmDataFusionEngine::new();
        let schema = Arc::new(FailingSchema::default());
        engine
            .ctx
            .catalog("datafusion")
            .unwrap()
            .register_schema("public", schema.clone())
            .unwrap();
        let staged = serde_json::to_string(&fixture_objects("canonical-checkpoint-tail")).unwrap();
        let uri = "https://example.test/catalog-rollback/";
        engine
            .open_canonical_checkpoint_table("fixture".to_owned(), uri, Some(7), &staged)
            .await
            .unwrap();
        let origin = engine.checkpoint_tables.lock().unwrap()["fixture"]
            .0
            .root
            .clone();
        for failure in [&schema.registration, &schema.after_removal] {
            failure.store(true, Ordering::Relaxed);
            engine
                .open_canonical_checkpoint_table("fixture".to_owned(), uri, Some(5), &staged)
                .await
                .unwrap_err();
            assert!(engine
                .ctx
                .runtime_env()
                .object_store_registry
                .get_store(&origin)
                .is_ok());
            let (_, batches) = engine
                .sql_to_record_batches("SELECT id FROM fixture ORDER BY id")
                .await
                .unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                4
            );
        }
    }

    #[derive(Debug, Default)]
    struct TrackedStores {
        inner: DefaultObjectStoreRegistry,
        stores: Mutex<Vec<Weak<dyn ObjectStore>>>,
    }

    impl TrackedStores {
        fn live(&self) -> usize {
            self.stores
                .lock()
                .unwrap()
                .iter()
                .filter(|store| store.strong_count() > 0)
                .count()
        }
    }

    impl ObjectStoreRegistry for TrackedStores {
        fn register_store(
            &self,
            url: &url::Url,
            store: Arc<dyn ObjectStore>,
        ) -> Option<Arc<dyn ObjectStore>> {
            self.stores.lock().unwrap().push(Arc::downgrade(&store));
            self.inner.register_store(url, store)
        }

        fn deregister_store(
            &self,
            url: &url::Url,
        ) -> datafusion::common::Result<Arc<dyn ObjectStore>> {
            self.inner.deregister_store(url)
        }

        fn get_store(&self, url: &url::Url) -> datafusion::common::Result<Arc<dyn ObjectStore>> {
            self.inner.get_store(url)
        }
    }

    fn fixture_objects(name: &str) -> Vec<serde_json::Value> {
        let fixture = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../apps/axon-web/tests/fixtures")
            .join(name);
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(fixture.join("fixture-manifest.json")).unwrap())
                .unwrap();
        manifest["objects"].as_array().unwrap().iter().map(|object| {
            let path = object["relative_path"].as_str().unwrap();
            serde_json::json!({
                "relative_path": path, "sha256": object["sha256"], "size_bytes": object["size_bytes"],
                "last_modified_ms": 1_704_067_200_000i64,
                "bytes": std::fs::read(fixture.join("table").join(path)).unwrap(),
            })
        }).collect()
    }

    fn checkpoint_with_schema_depth(depth: usize) -> Vec<serde_json::Value> {
        // Debug Arrow writing recurses through null structs; only fixture generation needs this stack.
        std::thread::Builder::new()
            .stack_size(16 << 20)
            .spawn(move || {
                use datafusion::arrow::array::{new_null_array, RecordBatch};
                use datafusion::arrow::datatypes::{Field, Schema};
                use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
                use parquet::arrow::ArrowWriter;

                fn measured_depth(node: &parquet::schema::types::Type) -> usize {
                    if node.is_primitive() {
                        1
                    } else {
                        1 + node
                            .get_fields()
                            .iter()
                            .map(|field| measured_depth(field))
                            .max()
                            .unwrap_or(0)
                    }
                }

                let mut objects = fixture_objects("canonical-checkpoint-tail");
                let checkpoint = objects
                    .iter_mut()
                    .find(|object| {
                        object["relative_path"]
                            .as_str()
                            .unwrap()
                            .ends_with(".checkpoint.parquet")
                    })
                    .unwrap();
                let original: Vec<u8> =
                    serde_json::from_value(checkpoint["bytes"].clone()).unwrap();
                let builder =
                    ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(original)).unwrap();
                let mut nested = DataType::Int32;
                for _ in 0..depth - 2 {
                    nested = DataType::Struct(vec![Field::new("child", nested, true)].into());
                }
                let mut fields = builder.schema().fields().to_vec();
                fields.push(Arc::new(Field::new(
                    "unused_depth_probe",
                    nested.clone(),
                    true,
                )));
                let schema = Arc::new(Schema::new(fields));
                let mut rewritten = Vec::new();
                let mut writer = ArrowWriter::try_new_with_options(
                    &mut rewritten,
                    schema.clone(),
                    parquet::arrow::arrow_writer::ArrowWriterOptions::new()
                        .with_skip_arrow_metadata(true),
                )
                .unwrap();
                for batch in builder.build().unwrap() {
                    let batch = batch.unwrap();
                    let mut columns = batch.columns().to_vec();
                    columns.push(new_null_array(&nested, batch.num_rows()));
                    writer
                        .write(&RecordBatch::try_new(schema.clone(), columns).unwrap())
                        .unwrap();
                }
                writer.close().unwrap();
                let check = ParquetRecordBatchReaderBuilder::try_new_with_options(
                    bytes::Bytes::copy_from_slice(&rewritten),
                    parquet::arrow::arrow_reader::ArrowReaderOptions::new()
                        .with_skip_arrow_metadata(true),
                )
                .unwrap();
                assert_eq!(
                    measured_depth(
                        check
                            .metadata()
                            .file_metadata()
                            .schema_descr()
                            .root_schema()
                    ),
                    depth
                );
                checkpoint["sha256"] = super::hex_digest(&sha2::Sha256::digest(&rewritten)).into();
                checkpoint["size_bytes"] = rewritten.len().into();
                checkpoint["bytes"] = serde_json::to_value(rewritten).unwrap();
                objects
            })
            .unwrap()
            .join()
            .unwrap()
    }

    #[tokio::test]
    async fn canonical_facade_rejects_schema_depth_n_plus_one_before_replacement() {
        let limit = delta_kernel::tasks::TaskLimits::qualification()
            .limit(delta_kernel::tasks::Resource::SchemaDepth);
        let mut engine = crate::WasmDataFusionEngine::new();
        let uri = "https://example.test/depth-boundary/";
        let accepted = serde_json::to_string(&checkpoint_with_schema_depth(limit)).unwrap();
        engine
            .open_canonical_checkpoint_table("fixture".into(), uri, None, &accepted)
            .await
            .unwrap();
        let original = engine.checkpoint_tables.lock().unwrap()["fixture"]
            .0
            .root
            .clone();
        let rejected = serde_json::to_string(&checkpoint_with_schema_depth(limit + 1)).unwrap();
        let error = engine
            .open_canonical_checkpoint_table("fixture".into(), uri, None, &rejected)
            .await
            .unwrap_err();
        assert_eq!(error.code, query_contract::QueryErrorCode::ExecutionFailed);
        assert_eq!(
            engine.checkpoint_tables.lock().unwrap()["fixture"].0.root,
            original
        );
        let (_, batches) = engine
            .sql_to_record_batches("SELECT id FROM fixture ORDER BY id")
            .await
            .unwrap();
        let ids: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, [1, 2, 3, 5]);
    }

    #[tokio::test]
    async fn canonical_stores_release_after_disposal_and_failed_preparation() {
        let tracker = Arc::new(TrackedStores::default());
        let mut engine = crate::WasmDataFusionEngine::new();
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(engine.memory_pool.clone())
            .with_object_store_registry(tracker.clone())
            .build()
            .unwrap();
        engine.ctx = SessionContext::new_with_config_rt(
            engine.ctx.state().config().clone(),
            Arc::new(runtime),
        );
        let mut objects = fixture_objects("canonical-checkpoint-tail");
        let padding = vec![255u8; 6 << 20];
        objects.push(serde_json::json!({
            "relative_path": "unused-budget-padding.bin", "size_bytes": padding.len(),
            "sha256": super::hex_digest(&sha2::Sha256::digest(&padding)),
            "last_modified_ms": 1_704_067_200_000i64, "bytes": padding,
        }));
        let staged = serde_json::to_string(&objects).unwrap();
        let missing_tail = serde_json::to_string(
            &objects
                .iter()
                .filter(|object| object["relative_path"] != "_delta_log/00000000000000000006.json")
                .collect::<Vec<_>>(),
        )
        .unwrap();
        for attempt in 0..4 {
            engine
                .open_canonical_checkpoint_table(
                    "fixture".to_owned(),
                    &format!("https://example.test/success-{attempt}/"),
                    Some(7),
                    &staged,
                )
                .await
                .unwrap();
            assert_eq!(tracker.live(), 1);
            assert!(engine.deregister_table("fixture").unwrap());
            assert_eq!(tracker.live(), 0, "disposed table retains a staged store");
            engine
                .open_canonical_checkpoint_table(
                    "fixture".to_owned(),
                    &format!("https://example.test/failure-{attempt}/"),
                    Some(7),
                    &missing_tail,
                )
                .await
                .unwrap_err();
            assert_eq!(
                tracker.live(),
                0,
                "failed preparation retains a staged store"
            );
        }
        assert!(engine
            .ctx
            .state()
            .config()
            .get_extension::<datafusion_executor::log_storage::JsonLogStorageRegistry>()
            .is_none());
        assert!(engine
            .ctx
            .state()
            .config()
            .get_extension::<datafusion_datasource_parquet::ParquetFileReaderFactoryResolver>()
            .is_none());
    }

    #[tokio::test]
    async fn canonical_replacement_preserves_old_store_until_commit() {
        let tracker = Arc::new(TrackedStores::default());
        let mut engine = crate::WasmDataFusionEngine::new();
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(engine.memory_pool.clone())
            .with_object_store_registry(tracker.clone())
            .build()
            .unwrap();
        engine.ctx = SessionContext::new_with_config_rt(
            engine.ctx.state().config().clone(),
            Arc::new(runtime),
        );
        let objects = fixture_objects("canonical-checkpoint-tail");
        let staged = serde_json::to_string(&objects).unwrap();
        let uri = "https://example.test/table/";
        engine
            .open_canonical_checkpoint_table("fixture".to_owned(), uri, Some(7), &staged)
            .await
            .unwrap();
        let original = tracker.stores.lock().unwrap()[0].clone();
        let mut clone = engine.clone();
        engine
            .open_canonical_checkpoint_table_with_cancellation(
                "fixture".to_owned(),
                uri,
                Some(5),
                &staged,
                || true,
            )
            .await
            .unwrap_err();
        assert_eq!(tracker.live(), 1);
        assert!(original.upgrade().is_some());
        let (_, batches) = clone
            .sql_to_record_batches("SELECT id FROM fixture ORDER BY id")
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            4
        );
        let missing = serde_json::to_string(
            &objects
                .iter()
                .filter(|object| object["relative_path"] != "_delta_log/00000000000000000006.json")
                .collect::<Vec<_>>(),
        )
        .unwrap();
        engine
            .open_canonical_checkpoint_table(
                "fixture".to_owned(),
                "https://example.test/failed/",
                Some(7),
                &missing,
            )
            .await
            .unwrap_err();
        assert_eq!(tracker.live(), 1);
        engine
            .open_canonical_checkpoint_table("fixture".to_owned(), uri, Some(5), &staged)
            .await
            .unwrap();
        assert!(original.upgrade().is_none());
        assert_eq!(tracker.live(), 1);
        let (_, batches) = clone
            .sql_to_record_batches("SELECT id FROM fixture ORDER BY id")
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            5
        );
        engine
            .open_canonical_checkpoint_table(
                "other".to_owned(),
                "https://example.test/other/",
                Some(7),
                &staged,
            )
            .await
            .unwrap();
        assert_eq!(tracker.live(), 2);
        assert!(clone.deregister_table("fixture").unwrap());
        assert_eq!(tracker.live(), 1);
        let (_, batches) = engine
            .sql_to_record_batches("SELECT id FROM other ORDER BY id")
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            4
        );
        drop(engine);
        assert_eq!(tracker.live(), 1);
        drop(clone);
        assert_eq!(tracker.live(), 0);
    }

    #[test]
    fn registration_collision_preserves_the_previous_store() {
        let runtime = Arc::new(RuntimeEnvBuilder::new().build().unwrap());
        let root = url::Url::parse("memory://collision/table/").unwrap();
        let first: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let guard =
            super::CheckpointRegistration::register(runtime.clone(), root.clone(), first.clone())
                .unwrap();
        assert!(super::CheckpointRegistration::register(
            runtime.clone(),
            root.clone(),
            Arc::new(object_store::memory::InMemory::new())
        )
        .is_err());
        assert!(Arc::ptr_eq(
            &runtime.object_store_registry.get_store(&root).unwrap(),
            &first
        ));
        drop(guard);
        assert!(runtime.object_store_registry.get_store(&root).is_err());
    }

    #[tokio::test]
    async fn canonical_facade_queries_partitioned_checkpoint_tail() {
        let objects = fixture_objects("canonical-checkpoint-partitioned");
        let staged = serde_json::to_string(&objects).unwrap();
        let mut engine = crate::WasmDataFusionEngine::new();
        let version = engine
            .open_canonical_checkpoint_table(
                "partitioned".into(),
                "https://example.test/prod-like/",
                None,
                &staged,
            )
            .await
            .unwrap();
        assert_eq!(version, 3);
        let (schema, batches) = engine
            .sql_to_record_batches("SELECT id, category, value FROM partitioned ORDER BY id")
            .await
            .unwrap();
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).data_type(), &DataType::Int32);
        assert!(schema.fields().iter().all(|field| !field.is_nullable()));
        let rows = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(|row| {
                    (0..3)
                        .map(|column| {
                            datafusion::arrow::util::display::array_value_to_string(
                                batch.column(column),
                                row,
                            )
                            .unwrap()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            rows.iter().map(|row| row.join(",")).collect::<Vec<_>>(),
            ["7,B,70", "8,B,80", "9,D,90", "10,D,100"]
        );
    }

    #[tokio::test]
    async fn canonical_facade_queries_checkpoint_tail_and_exact_versions() {
        let fixture = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../apps/axon-web/tests/fixtures/canonical-checkpoint-tail");
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(fixture.join("fixture-manifest.json")).unwrap())
                .unwrap();
        let objects = manifest["objects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|object| {
                let path = object["relative_path"].as_str().unwrap();
                serde_json::json!({
                    "relative_path": path,
                    "sha256": object["sha256"],
                    "size_bytes": object["size_bytes"],
                    "last_modified_ms": 1_704_067_200_000i64,
                    "bytes": std::fs::read(fixture.join("table").join(path)).unwrap(),
                })
            })
            .collect::<Vec<_>>();
        let staged = serde_json::to_string(&objects).unwrap();
        let checkpoint_only = serde_json::to_string(
            &objects
                .iter()
                .filter(|object| object["relative_path"] != "_delta_log/00000000000000000005.json")
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let mut engine = crate::WasmDataFusionEngine::new();
        for (requested, expected) in [
            (None, vec![1, 2, 3, 5]),
            (Some(5), vec![1, 2, 3, 4, 5]),
            (Some(6), vec![1, 2, 3, 4]),
            (Some(7), vec![1, 2, 3, 5]),
        ] {
            let table =
                requested.map_or_else(|| "fixture_latest".to_owned(), |v| format!("fixture_{v}"));
            let selected = engine
                .open_canonical_checkpoint_table(
                    table.clone(),
                    "https://example.test/table/",
                    requested,
                    if requested == Some(5) {
                        &checkpoint_only
                    } else {
                        &staged
                    },
                )
                .await
                .unwrap_or_else(|error| panic!("checkpoint request {requested:?}: {error:?}"));
            assert_eq!(selected, requested.unwrap_or(7));
            let (schema, batches) = engine
                .sql_to_record_batches(&format!("SELECT id, value FROM {table} ORDER BY id"))
                .await
                .unwrap();
            assert_eq!(schema.field(0).data_type(), &DataType::Int64);
            assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
            assert!(schema.fields().iter().all(|field| field.is_nullable()));
            let rows = batches
                .iter()
                .flat_map(|batch| {
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let values = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    (0..batch.num_rows())
                        .map(|index| (ids.value(index), values.value(index).to_owned()))
                })
                .collect::<Vec<_>>();
            assert_eq!(
                rows,
                expected
                    .into_iter()
                    .map(|id| (id, format!("value_{id}")))
                    .collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    async fn canonical_facade_opens_checkpoint_only_fixtures_without_json_history() {
        for (fixture_name, expected_objects, version, with_value) in [
            ("canonical-checkpoint-multipart", 8, 5, true),
            ("canonical-checkpoint-v2-classic", 6, 5, true),
            ("canonical-checkpoint-v2-inline", 4, 2, false),
            ("canonical-checkpoint-v2-json-inline", 4, 2, false),
            ("canonical-checkpoint-v2-sidecar", 7, 5, true),
            ("canonical-checkpoint-v2-json-sidecar", 7, 5, true),
            ("canonical-checkpoint-v2-parquet-sidecar-tail", 9, 7, true),
            ("canonical-checkpoint-v2-json-sidecar-tail", 9, 7, true),
            (
                "canonical-checkpoint-v2-json-multi-sidecar-tail",
                10,
                7,
                true,
            ),
        ] {
            let fixture = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../apps/axon-web/tests/fixtures")
                .join(fixture_name);
            let manifest: serde_json::Value = serde_json::from_slice(
                &std::fs::read(fixture.join("fixture-manifest.json")).unwrap(),
            )
            .unwrap();
            let oracle: serde_json::Value = serde_json::from_slice(
                &std::fs::read(fixture.join("independent-oracle.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(
                manifest["oracle_sha256"].as_str().unwrap(),
                super::hex_digest(&sha2::Sha256::digest(
                    std::fs::read(fixture.join("independent-oracle.json")).unwrap()
                ))
            );
            let objects = manifest["objects"]
                .as_array()
                .unwrap()
                .iter()
                .map(|object| {
                    let path = object["relative_path"].as_str().unwrap();
                    serde_json::json!({
                        "relative_path": path,
                        "sha256": object["sha256"],
                        "size_bytes": object["size_bytes"],
                        "last_modified_ms": 1_704_067_200_000i64,
                        "bytes": std::fs::read(fixture.join("table").join(path)).unwrap(),
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(objects.len(), expected_objects);
            let staged = serde_json::to_string(&objects).unwrap();
            let mut engine = crate::WasmDataFusionEngine::new();
            let selections = if version == 7 {
                vec![(None, 7), (Some(5), 5), (Some(6), 6), (Some(7), 7)]
            } else {
                vec![(None, version), (Some(version), version)]
            };
            for (requested, expected_version) in selections {
                let name = requested
                    .map_or_else(|| "fixture_latest".to_owned(), |v| format!("fixture_{v}"));
                let selected = engine
                    .open_canonical_checkpoint_table(
                        name.clone(),
                        "https://example.test/checkpoint-only/",
                        requested,
                        &staged,
                    )
                    .await
                    .unwrap_or_else(|error| panic!("{fixture_name} at {requested:?}: {error:?}"));
                assert_eq!(selected, expected_version);
                let (schema, batches) = engine
                    .sql_to_record_batches(&format!(
                        "SELECT {} FROM {name} ORDER BY id",
                        if with_value { "id, value" } else { "id" }
                    ))
                    .await
                    .unwrap();
                assert_eq!(schema.field(0).data_type(), &DataType::Int64);
                assert_eq!(schema.fields().len(), if with_value { 2 } else { 1 });
                if with_value {
                    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
                }
                assert!(schema.fields().iter().all(|field| field.is_nullable()));
                let rows = batches
                    .iter()
                    .flat_map(|batch| {
                        let ids = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        let values = with_value.then(|| {
                            batch
                                .column(1)
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                        });
                        (0..batch.num_rows()).map(move |index| {
                            let mut row = vec![ids.value(index).to_string()];
                            if let Some(values) = values {
                                row.push(values.value(index).to_owned());
                            }
                            row
                        })
                    })
                    .collect::<Vec<_>>();
                let expected = oracle["cases"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|case| {
                        case["selection"]
                            == if requested.is_some() {
                                "Version"
                            } else {
                                "Latest"
                            }
                            && case["version"].as_u64() == Some(expected_version)
                    })
                    .unwrap()["expected_rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| {
                        row.as_array()
                            .unwrap()
                            .iter()
                            .map(|value| value.as_str().unwrap().to_owned())
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(rows, expected);
            }
            if version == 7 {
                let missing_tail = serde_json::to_string(
                    &objects
                        .iter()
                        .filter(|object| {
                            !object["relative_path"]
                                .as_str()
                                .unwrap()
                                .ends_with("00000000000000000006.json")
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap();
                let error = engine
                    .open_canonical_checkpoint_table(
                        "fixture_missing_tail".to_owned(),
                        "https://example.test/checkpoint-only/",
                        Some(7),
                        &missing_tail,
                    )
                    .await
                    .unwrap_err();
                assert_eq!(error.code, crate::QueryErrorCode::ExecutionFailed);
            }
        }
    }

    #[tokio::test]
    async fn checkpoint_probe_reads_sidecar_values_and_checks_identity() {
        use datafusion_executor::log_storage::AdmittedJsonLogStorage;
        use delta_kernel::tasks::{FileDescriptor, ObjectIdentity, TaskLimits};

        for (fixture, expected) in [
            ("canonical-checkpoint-v2-inline", 0),
            ("canonical-checkpoint-v2-json-inline", 0),
            ("canonical-checkpoint-v2-sidecar", 1),
            ("canonical-checkpoint-v2-json-sidecar", 1),
            ("canonical-checkpoint-v2-json-multi-sidecar-tail", 2),
        ] {
            let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../apps/axon-web/tests/fixtures")
                .join(fixture);
            let manifest: serde_json::Value =
                serde_json::from_slice(&std::fs::read(root.join("fixture-manifest.json")).unwrap())
                    .unwrap();
            let checkpoint = manifest["objects"]
                .as_array()
                .unwrap()
                .iter()
                .find(|object| {
                    object["relative_path"]
                        .as_str()
                        .unwrap()
                        .contains(".checkpoint.")
                })
                .unwrap();
            let bytes = std::fs::read(
                root.join("table")
                    .join(checkpoint["relative_path"].as_str().unwrap()),
            )
            .unwrap();
            let digest = sha2::Sha256::digest(&bytes);
            assert_eq!(
                checkpoint["sha256"].as_str().unwrap(),
                super::hex_digest(&digest)
            );
            let mut hash = [0; 32];
            hash.copy_from_slice(&digest);
            let identity = ObjectIdentity::new(hash);
            let path = format!(
                "memory://fixture/{fixture}/{}",
                checkpoint["relative_path"].as_str().unwrap()
            );
            let size = bytes.len() as u64;
            let mut storage = super::StagedAuthority {
                live_checkpoints: None,
                logs: vec![super::LogObject {
                    live: None,
                    descriptor: FileDescriptor {
                        path: path.clone(),
                        size,
                        modification_time: 1_704_067_200_000,
                        identity,
                    },
                    bytes,
                }],
                sidecars: manifest["objects"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|object| {
                        object["relative_path"]
                            .as_str()
                            .unwrap()
                            .starts_with("_delta_log/_sidecars/")
                    })
                    .map(|object| {
                        let bytes = std::fs::read(
                            root.join("table")
                                .join(object["relative_path"].as_str().unwrap()),
                        )
                        .unwrap();
                        let mut hash = [0; 32];
                        hash.copy_from_slice(&sha2::Sha256::digest(&bytes));
                        super::LogObject {
                            live: None,
                            descriptor: FileDescriptor {
                                path: format!(
                                    "memory://fixture/{fixture}/{}",
                                    object["relative_path"].as_str().unwrap()
                                ),
                                size: bytes.len() as u64,
                                modification_time: 1_704_067_200_000,
                                identity: ObjectIdentity::new(hash),
                            },
                            bytes,
                        }
                    })
                    .collect(),
            };
            let observed = storage
                .probe_sidecar(&path, identity, size, TaskLimits::qualification())
                .await
                .unwrap();
            assert_eq!(observed.len(), expected);
            for sidecar in observed {
                assert!(sidecar.path.contains("/_delta_log/_sidecars/"));
                assert!(storage
                    .parquet_input(&sidecar, TaskLimits::qualification())
                    .await
                    .is_ok());
                assert!(storage
                    .parquet_input(
                        &FileDescriptor {
                            path: sidecar.path.clone(),
                            size: sidecar.size,
                            modification_time: sidecar.modification_time,
                            identity: ObjectIdentity::new([0; 32]),
                        },
                        TaskLimits::qualification(),
                    )
                    .await
                    .is_err());
            }
            if expected == 2 {
                assert!(storage
                    .probe_sidecar(
                        &path,
                        identity,
                        size,
                        TaskLimits::qualification()
                            .with_limit(delta_kernel::tasks::Resource::ListingEntries, 1),
                    )
                    .await
                    .is_err());
            }
            if expected > 0 {
                storage.sidecars.pop();
                assert!(storage
                    .probe_sidecar(&path, identity, size, TaskLimits::qualification())
                    .await
                    .is_err());
            }
            assert!(storage
                .probe_sidecar(
                    &path,
                    ObjectIdentity::new([0; 32]),
                    size,
                    TaskLimits::qualification(),
                )
                .await
                .is_err());
        }
    }

    #[tokio::test]
    async fn canonical_facade_rejects_sidecars_with_a_present_null_path_inline_action() {
        let fixture = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../apps/axon-web/tests/fixtures/canonical-checkpoint-v2-malformed-inline");
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(fixture.join("fixture-manifest.json")).unwrap())
                .unwrap();
        let objects = manifest["objects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|object| {
                let path = object["relative_path"].as_str().unwrap();
                serde_json::json!({
                    "relative_path": path,
                    "sha256": object["sha256"],
                    "size_bytes": object["size_bytes"],
                    "last_modified_ms": 1_704_067_200_000i64,
                    "bytes": std::fs::read(fixture.join("table").join(path)).unwrap(),
                })
            })
            .collect::<Vec<_>>();
        let mut engine = crate::WasmDataFusionEngine::new();
        let error = engine
            .open_canonical_checkpoint_table(
                "malformed_inline".to_owned(),
                "https://example.test/malformed-inline/",
                None,
                &serde_json::to_string(&objects).unwrap(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, crate::QueryErrorCode::ExecutionFailed);
    }

    #[tokio::test]
    async fn json_checkpoint_probe_detects_a_sidecar_action() {
        use datafusion_executor::log_storage::AdmittedJsonLogStorage;
        use delta_kernel::tasks::{FileDescriptor, ObjectIdentity, TaskLimits};

        let path = "memory://fixture/_delta_log/00000000000000000002.checkpoint.11111111-1111-1111-1111-111111111111.json".to_owned();
        let bytes =
            b"{\"sidecar\":{\"path\":\"part.parquet\",\"sizeInBytes\":1,\"modificationTime\":0}}\n"
                .to_vec();
        let size = bytes.len() as u64;
        let identity = ObjectIdentity::new([1; 32]);
        let storage = super::StagedAuthority {
            live_checkpoints: None,
            logs: vec![super::LogObject {
                live: None,
                descriptor: FileDescriptor {
                    path: path.clone(),
                    size,
                    modification_time: 1_704_067_200_000,
                    identity,
                },
                bytes,
            }],
            sidecars: vec![super::LogObject {
                live: None,
                descriptor: FileDescriptor {
                    path: "memory://fixture/_delta_log/_sidecars/part.parquet".into(),
                    size: 1,
                    modification_time: 0,
                    identity: ObjectIdentity::new([2; 32]),
                },
                bytes: vec![42],
            }],
        };
        assert!(
            storage
                .probe_sidecar(&path, identity, size, TaskLimits::qualification())
                .await
                .unwrap()
                .len()
                == 1
        );
    }
}
