//! A [`CommitStore`] over `object_store` (feature `native`).
//!
//! `put_if_absent` is `PutMode::Create` and `put_if_match` is
//! `PutMode::Update(UpdateVersion { e_tag, .. })`. Support depends on the backend, and anything a
//! backend cannot do is [`StoreError::Unsupported`], never an unconditional write:
//!
//! | `object_store` backend | `put_if_absent` | `put_if_match` |
//! |---|---|---|
//! | `InMemory` | yes | yes |
//! | `LocalFileSystem` | yes (staged file + hard link) | **no**: `NotImplemented` → `Unsupported` |
//! | `AmazonS3` with `S3ConditionalPut::ETagMatch` (the default), AWS S3 | `If-None-Match: *` | `If-Match` |
//! | `AmazonS3` against the R2 S3 API (`AWS_ENDPOINT`) | `If-None-Match: *` | `If-Match` |
//! | `AmazonS3` with conditional put disabled | `Unsupported` | `Unsupported` |
//!
//! Hosted R2 and S3 parity (including ambiguous writes) is a qualification gate, not something
//! this crate assumes; run [`crate::probe::probe`] against a backend before relying on it.
use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{
    Error as OsError, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion,
};

use crate::store::{
    CommitStore, ETag, ListedObject, PutIfAbsent, PutIfMatch, StoreError, StoreFuture, StoredObject,
};

/// The final response was HTTP 429. `object_store` exposes its status and body but no headers, so
/// a `Retry-After` is not available here.
fn throttled(error: &OsError) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(e) = source {
        if let Some(retry) = e.downcast_ref::<object_store::RetryError>() {
            return retry.status().is_some_and(|status| status.as_u16() == 429);
        }
        source = e.source();
    }
    false
}

/// A [`CommitStore`] backed by any `object_store` implementation. Object keys map to
/// `Path::parse(key)`, the same mapping the scan leaf's `ObjectStoreRangeReader` uses.
pub struct ObjectStoreCommitStore {
    store: Arc<dyn ObjectStore>,
    name: String,
}

impl ObjectStoreCommitStore {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        let name = format!("object_store:{store}");
        Self { store, name }
    }

    fn path(op: &'static str, key: &str) -> Result<Path, StoreError> {
        Path::parse(key).map_err(|e| StoreError::Failed {
            op,
            key: key.into(),
            message: e.to_string(),
        })
    }

    fn error(&self, op: &'static str, key: &str, e: OsError) -> StoreError {
        match e {
            OsError::NotImplemented { .. } | OsError::NotSupported { .. } => {
                StoreError::Unsupported {
                    op,
                    backend: self.name.clone(),
                    message: e.to_string(),
                }
            }
            OsError::PermissionDenied { .. }
            | OsError::Unauthenticated { .. }
            | OsError::InvalidPath { .. } => StoreError::Failed {
                op,
                key: key.into(),
                message: e.to_string(),
            },
            other if throttled(&other) => StoreError::Throttled {
                op,
                key: key.into(),
                message: other.to_string(),
            },
            // Anything else may or may not have reached the backend.
            other => StoreError::Ambiguous {
                op,
                key: key.into(),
                message: other.to_string(),
            },
        }
    }

    fn etag(&self, op: &'static str, key: &str, etag: Option<String>) -> Result<ETag, StoreError> {
        etag.map(ETag).ok_or_else(|| StoreError::Unsupported {
            op,
            backend: self.name.clone(),
            message: format!("no ETag returned for {key}"),
        })
    }

    // The conditional write succeeded. Without its returned version, callers
    // must reconcile by reading back, as with a lost acknowledgement. Never
    // borrow a later GET's ETag for the bytes of this earlier write.
    fn updated(key: &str, etag: Option<String>) -> Result<PutIfMatch, StoreError> {
        etag.map(|tag| PutIfMatch::Updated(ETag(tag)))
            .ok_or_else(|| StoreError::Ambiguous {
                op: "put_if_match",
                key: key.into(),
                message: "update succeeded without an ETag; read the object back".into(),
            })
    }
}

impl CommitStore for ObjectStoreCommitStore {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            let op = "put_if_absent";
            let path = Self::path(op, key)?;
            let options = PutOptions::from(PutMode::Create);
            match self
                .store
                .put_opts(&path, PutPayload::from(bytes), options)
                .await
            {
                Ok(_) => Ok(PutIfAbsent::Created),
                Err(OsError::AlreadyExists { .. }) => match self.store.head(&path).await {
                    Ok(meta) => Ok(PutIfAbsent::AlreadyExists(self.etag(op, key, meta.e_tag)?)),
                    Err(OsError::NotFound { .. }) => Err(StoreError::Ambiguous {
                        op,
                        key: key.into(),
                        message: "reported existing, then not found".into(),
                    }),
                    Err(e) => Err(self.error(op, key, e)),
                },
                Err(e) => Err(self.error(op, key, e)),
            }
        })
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            let op = "get";
            let path = Self::path(op, key)?;
            let result = match self.store.get(&path).await {
                Ok(result) => result,
                Err(OsError::NotFound { .. }) => return Ok(None),
                Err(e) => return Err(self.error(op, key, e)),
            };
            // The object's size is known from the response metadata before its body is read;
            // an oversized object's body stream is dropped unread.
            let too_large = |size: u64| StoreError::TooLarge {
                op,
                key: key.into(),
                limit: max_bytes,
                size,
            };
            if result.meta.size > max_bytes {
                return Err(too_large(result.meta.size));
            }
            let etag = self.etag(op, key, result.meta.e_tag.clone())?;
            let bytes = result.bytes().await.map_err(|e| self.error(op, key, e))?;
            if bytes.len() as u64 > max_bytes {
                return Err(too_large(bytes.len() as u64));
            }
            Ok(Some(StoredObject { bytes, etag }))
        })
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            let op = "put_if_match";
            let path = Self::path(op, key)?;
            let options = PutOptions::from(PutMode::Update(UpdateVersion {
                e_tag: Some(etag.0.clone()),
                version: None,
            }));
            match self
                .store
                .put_opts(&path, PutPayload::from(bytes), options)
                .await
            {
                Ok(result) => Self::updated(key, result.e_tag),
                Err(OsError::Precondition { .. } | OsError::NotFound { .. }) => {
                    Ok(PutIfMatch::PreconditionFailed)
                }
                Err(e) => Err(self.error(op, key, e)),
            }
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let op = "delete";
            let path = Self::path(op, key)?;
            match self.store.delete(&path).await {
                Ok(()) | Err(OsError::NotFound { .. }) => Ok(()),
                Err(e) => Err(self.error(op, key, e)),
            }
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        Box::pin(async move {
            use futures::TryStreamExt;
            let op = "list";
            let dir = prefix.strip_suffix('/').unwrap_or(prefix);
            let path = if dir.is_empty() {
                None
            } else {
                Some(Self::path(op, dir)?)
            };
            let objects: Vec<_> = self
                .store
                .list(path.as_ref())
                .try_collect()
                .await
                .map_err(|e| self.error(op, prefix, e))?;
            Ok(objects
                .into_iter()
                .filter(|meta| meta.location.as_ref().starts_with(prefix))
                .map(|meta| ListedObject {
                    key: meta.location.to_string(),
                    size: meta.size,
                    last_modified_ms: u64::try_from(meta.last_modified.timestamp_millis())
                        .unwrap_or(0),
                })
                .collect())
        })
    }

    fn backend(&self) -> String {
        self.name.clone()
    }
}

/// A process-incarnation-unique coordinator instance id: 16 bytes from the operating system's
/// random number generator (`getrandom`), as 32 hex digits. Use it as
/// `CoordinatorOptions::new(random_instance_id())`. If the OS generator is unavailable it falls
/// back to the standard library's OS-seeded hasher keys mixed with the process id and the wall
/// clock (still per-process random, but not a direct OS draw).
pub fn random_instance_id() -> String {
    let mut bytes = [0u8; 16];
    if getrandom::fill(&mut bytes).is_err() {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        for (i, chunk) in bytes.chunks_mut(8).enumerate() {
            let mut hasher = RandomState::new().build_hasher();
            hasher.write_usize(i);
            hasher.write_u128(nanos);
            hasher.write_u32(std::process::id());
            chunk.copy_from_slice(&hasher.finish().to_le_bytes());
        }
    }
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_update_etag_requires_reconciliation_but_missing_read_etag_fails_closed() {
        let store = ObjectStoreCommitStore::new(Arc::new(object_store::memory::InMemory::new()));
        assert!(matches!(
            ObjectStoreCommitStore::updated("k", None),
            Err(StoreError::Ambiguous {
                op: "put_if_match",
                ..
            })
        ));
        assert!(matches!(
            store.etag("get", "k", None),
            Err(StoreError::Unsupported { .. })
        ));
        assert_eq!(
            ObjectStoreCommitStore::updated("k", Some("v2".into())).unwrap(),
            PutIfMatch::Updated(ETag::new("v2"))
        );
    }
}
