//! Bounded public fixture authority for the first checkpoint browser slice.
//! All source bytes are pinned before Kernel discovery; no broker grant is inferred.

use std::collections::BTreeSet;
use std::future;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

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
    AdmittedFooter, AdmittedHead, AdmittedListingPage, AdmittedRead, FileDescriptor, FooterLimits,
    ObjectIdentity, OperationFailure, Resource, ResourceExhausted, TaskLimits,
};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::{ParquetMetaDataLimits, ParquetMetaDataOptions};
use serde::Deserialize;
use sha2::{Digest, Sha256};

const MAX_OBJECTS: usize = 64;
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
                };
                if log {
                    logs.push(retained);
                } else {
                    sidecars.push(retained);
                }
            }
        }
        logs.sort_by(|a, b| a.descriptor.path.cmp(&b.descriptor.path));
        if logs.is_empty() {
            return Err(OperationFailure::malformed_response());
        }
        let ordinary: Arc<dyn ObjectStore> = store.clone();
        let registration =
            CheckpointRegistration::register(session.runtime_env(), root, ordinary.clone())?;
        let mut registry = JsonLogStorageRegistry::default();
        registry.register(origin, ordinary, Arc::new(Self { logs, sidecars }));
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
        object: &LogObject,
        limits: FooterLimits,
    ) -> Result<ArrowReaderMetadata, OperationFailure> {
        if object.bytes.len() > limits.footer_bytes {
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
        ArrowReaderMetadata::load(&Bytes::copy_from_slice(&object.bytes), options)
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
            let continuation = if end < self.logs.len() {
                files.last().map(|file| file.path.clone())
            } else {
                None
            };
            if continuation
                .as_ref()
                .is_some_and(|path| path.len() * 2 > continuation_bytes)
            {
                return Err(OperationFailure::malformed_response());
            }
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
        Box::pin(future::ready((|| {
            let object = self.object(&file.path)?;
            let bytes = &object.bytes;
            if object.descriptor.identity != file.identity
                || !file.path.ends_with(".json")
                || limits.exact_bytes != bytes.len()
                || bytes.len() > limits.remaining_requested_bytes
                || bytes.len() > limits.decoder_input_bytes
                || bytes.len() + std::mem::size_of::<AdmittedRead>() > limits.response_backing_bytes
                || bytes.len() + std::mem::size_of::<AdmittedRead>() > limits.retained_log_bytes
            {
                return Err(OperationFailure::malformed_response());
            }
            Ok(AdmittedRead {
                identity: file.identity,
                offset: 0,
                bytes: bytes.clone(),
                eof: true,
            })
        })()))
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
        Box::pin(future::ready((|| {
            let object = self.object(path)?;
            if object.descriptor.identity != expected_identity || object.descriptor.size != size {
                return Err(OperationFailure::malformed_response());
            }
            let metadata = self.metadata(object, limits)?;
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
        })()))
    }

    fn probe_sidecar<'a>(
        &'a self,
        path: &'a str,
        expected_identity: ObjectIdentity,
        size: u64,
        limits: TaskLimits,
    ) -> LogStorageFuture<'a, Vec<FileDescriptor>> {
        Box::pin(future::ready((|| {
            let object = self.object(path)?;
            if object.descriptor.identity != expected_identity || object.descriptor.size != size {
                return Err(OperationFailure::malformed_response());
            }
            if path.ends_with(".json") {
                let bytes = &object.bytes;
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
            let metadata = self.metadata(object, limits.footer_limits())?;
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
            let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
                Bytes::copy_from_slice(&object.bytes),
                metadata,
            )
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
        })()))
    }

    fn parquet_input<'a>(
        &'a self,
        file: &'a FileDescriptor,
        limits: TaskLimits,
    ) -> LogStorageFuture<'a, AdmittedParquetInput> {
        Box::pin(future::ready((|| {
            let object = self.object(&file.path)?;
            if object.descriptor.identity != file.identity || object.descriptor.size != file.size {
                return Err(OperationFailure::malformed_response());
            }
            let metadata = self.metadata(object, limits.footer_limits())?;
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
            Ok(AdmittedParquetInput {
                identity: file.identity,
                rows,
                decoded_bytes,
            })
        })()))
    }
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
                logs: vec![super::LogObject {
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
            logs: vec![super::LogObject {
                descriptor: FileDescriptor {
                    path: path.clone(),
                    size,
                    modification_time: 1_704_067_200_000,
                    identity,
                },
                bytes,
            }],
            sidecars: vec![super::LogObject {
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
