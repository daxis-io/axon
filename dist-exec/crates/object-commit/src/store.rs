//! The conditional-write object store the commit protocol runs on.
use std::sync::Arc;

use axon_scan_task::v3::ObjectRefV3;
pub use bytes::Bytes;

/// `Send + Sync` on native targets; no bound on wasm32, where Worker/R2 handles are `!Send`.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSendSync: Send + Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + Sync + ?Sized> MaybeSendSync for T {}

/// `Send + Sync` on native targets; no bound on wasm32, where Worker/R2 handles are `!Send`.
#[cfg(target_arch = "wasm32")]
pub trait MaybeSendSync {}
#[cfg(target_arch = "wasm32")]
impl<T: ?Sized> MaybeSendSync for T {}

/// A store operation's future: `Send` on native targets, `?Send` on wasm32.
#[cfg(not(target_arch = "wasm32"))]
pub type StoreFuture<'a, T> = futures::future::BoxFuture<'a, Result<T, StoreError>>;
/// A store operation's future: `Send` on native targets, `?Send` on wasm32.
#[cfg(target_arch = "wasm32")]
pub type StoreFuture<'a, T> = futures::future::LocalBoxFuture<'a, Result<T, StoreError>>;

/// An opaque object version, compared only for equality.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ETag(pub String);

impl ETag {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The outcome of [`CommitStore::put_if_absent`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutIfAbsent {
    /// The object did not exist and now holds the bytes.
    Created,
    /// An object already existed (its version); nothing was written.
    AlreadyExists(ETag),
}

/// The outcome of [`CommitStore::put_if_match`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutIfMatch {
    /// The object had the expected version and now holds the bytes, at this new version.
    Updated(ETag),
    /// The object is missing or has another version; nothing was written.
    PreconditionFailed,
}

/// An object's bytes and version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredObject {
    pub bytes: Bytes,
    pub etag: ETag,
}

/// One object of a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub size: u64,
    /// The store's modification time, in milliseconds since the Unix epoch.
    pub last_modified_ms: u64,
}

/// A store operation that failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// The request may or may not have taken effect: a timeout, a reset connection or a lost
    /// acknowledgement. Callers resolve it by retrying the conditional request or reading back.
    #[error("ambiguous {op} on {key}: {message}")]
    Ambiguous {
        op: &'static str,
        key: String,
        message: String,
    },
    /// The backend cannot perform this conditional operation. The protocol fails closed.
    #[error("{op} is unsupported by {backend}: {message}")]
    Unsupported {
        op: &'static str,
        backend: String,
        message: String,
    },
    /// The object is larger than the read's byte limit. Nothing beyond the limit was buffered.
    #[error("{op} on {key}: the object has {size} bytes, over the {limit}-byte limit")]
    TooLarge {
        op: &'static str,
        key: String,
        limit: u64,
        size: u64,
    },
    /// Any other failure (permissions, an invalid key); not retried.
    #[error("{op} on {key} failed: {message}")]
    Failed {
        op: &'static str,
        key: String,
        message: String,
    },
}

impl StoreError {
    pub fn is_ambiguous(&self) -> bool {
        matches!(self, StoreError::Ambiguous { .. })
    }
}

/// A key-value object store with the two conditional writes the commit protocol needs.
///
/// Keys are once-decoded object keys without a leading `/`
/// ([`axon_scan_task::location::ResolvedLocation::object_key`]). Implementations must make
/// `put_if_absent` and `put_if_match` atomic: of any number of concurrent conditional writes to
/// one key, at most one can succeed against one version. A backend that cannot guarantee this
/// returns [`StoreError::Unsupported`] instead of degrading to an unconditional write.
pub trait CommitStore: MaybeSendSync {
    /// Creates `key` holding `bytes` only if no object exists there.
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent>;

    /// The object's bytes and version, or `None` if it does not exist. An object larger than
    /// `max_bytes` is [`StoreError::TooLarge`], decided before its body is buffered (from the
    /// object's metadata, or by reading at most `max_bytes + 1` bytes).
    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>>;

    /// Optional hint for an immutable, content-addressed input document. Only a
    /// request-scoped consumer with a bounded, authorized cache should opt in.
    /// Never substitutes for a versioned GET or a read of a mutable control record.
    /// Generic wrappers deliberately do not propagate this capability.
    fn cached_document(&self, _object: &ObjectRefV3) -> Option<Bytes> {
        None
    }

    /// Offer a size-checked, digest-verified, decoded input document for reuse.
    /// The caller still checks execution identity and schema on every use.
    fn remember_document(&self, _object: &ObjectRefV3, _bytes: &Bytes) {}

    /// Replaces `key` with `bytes` only if its current version is `etag`. A missing object is
    /// [`PutIfMatch::PreconditionFailed`]; this never creates an object.
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch>;

    /// Deletes `key`; deleting a missing object succeeds.
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()>;

    /// Every object whose key starts with `prefix` (a directory prefix ending in `/`), in any
    /// order. Result visibility never depends on a listing. Operational STOP coverage requires
    /// an undeleted running marker to be listable after its create is confirmed.
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>>;

    /// A short backend name for errors and reports.
    fn backend(&self) -> String;
}

impl<T: CommitStore + ?Sized> CommitStore for &T {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        (**self).put_if_absent(key, bytes)
    }
    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        (**self).get(key, max_bytes)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        (**self).put_if_match(key, bytes, etag)
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        (**self).delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        (**self).list(prefix)
    }
    fn backend(&self) -> String {
        (**self).backend()
    }
}

impl<T: CommitStore + ?Sized> CommitStore for Arc<T> {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        (**self).put_if_absent(key, bytes)
    }
    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        (**self).get(key, max_bytes)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        (**self).put_if_match(key, bytes, etag)
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        (**self).delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        (**self).list(prefix)
    }
    fn backend(&self) -> String {
        (**self).backend()
    }
}

/// Reads `key` (at most `max_bytes`), retrying ambiguous failures up to `retries` times (reads
/// are idempotent).
pub(crate) async fn get_retrying<S: CommitStore + ?Sized>(
    store: &S,
    key: &str,
    max_bytes: u64,
    retries: u32,
) -> Result<Option<StoredObject>, StoreError> {
    let mut attempt = 0;
    loop {
        match store.get(key, max_bytes).await {
            Err(e) if e.is_ambiguous() && attempt < retries => attempt += 1,
            other => return other,
        }
    }
}

/// Why an immutable object could not be created.
#[derive(Debug)]
pub(crate) enum CreateError {
    /// Another object with different bytes already holds the key (`None`: larger than the
    /// read-back limit).
    Differs(Option<StoredObject>),
    /// The store reported the key taken, but the object was gone when read back.
    Vanished,
    Store(StoreError),
}

/// Creates an immutable object, or confirms that the key already holds exactly `bytes`.
///
/// This is how both a lost acknowledgement and a duplicate writer resolve: an ambiguous create is
/// retried as a create, and `AlreadyExists` is read back and compared byte for byte. An existing
/// object is never overwritten.
/// `read_limit` bounds the read-back (at least `bytes.len()`; a document type's ceiling lets the
/// caller decode a different existing document).
pub(crate) async fn create_immutable<S: CommitStore + ?Sized>(
    store: &S,
    key: &str,
    bytes: &Bytes,
    read_limit: u64,
    retries: u32,
) -> Result<(), CreateError> {
    let read_limit = read_limit.max(bytes.len() as u64);
    let mut attempt = 0;
    loop {
        match store.put_if_absent(key, bytes.clone()).await {
            Ok(PutIfAbsent::Created) => return Ok(()),
            Ok(PutIfAbsent::AlreadyExists(_)) => {
                return match get_retrying(store, key, read_limit, retries).await {
                    Ok(Some(existing)) if existing.bytes == *bytes => Ok(()),
                    Ok(Some(existing)) => Err(CreateError::Differs(Some(existing))),
                    Ok(None) => Err(CreateError::Vanished),
                    Err(StoreError::TooLarge { .. }) => Err(CreateError::Differs(None)),
                    Err(e) => Err(CreateError::Store(e)),
                }
            }
            Err(e) if e.is_ambiguous() && attempt < retries => attempt += 1,
            Err(e) => return Err(CreateError::Store(e)),
        }
    }
}
