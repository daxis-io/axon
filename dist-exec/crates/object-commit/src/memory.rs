//! An in-memory [`CommitStore`] for tests and simulations.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;

use crate::clock::Clock;
use crate::store::{
    CommitStore, ETag, ListedObject, PutIfAbsent, PutIfMatch, StoreError, StoreFuture, StoredObject,
};

#[derive(Debug, Clone)]
struct Entry {
    bytes: Bytes,
    etag: ETag,
    last_modified_ms: u64,
}

#[derive(Debug, Default)]
struct Inner {
    objects: BTreeMap<String, Entry>,
    versions: u64,
}

/// A linearizable in-memory store. Every write gets a fresh ETag (even with identical bytes)
/// and is stamped with the injected clock, which garbage-collection tests rely on.
pub struct MemoryCommitStore {
    inner: Mutex<Inner>,
    clock: Arc<dyn Clock>,
}

impl MemoryCommitStore {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            clock,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // A panic while holding the lock cannot leave a half-applied write: every write is one
        // map insertion.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn write(inner: &mut Inner, key: &str, bytes: Bytes, now: u64) -> ETag {
        inner.versions += 1;
        let etag = ETag(format!("\"m{}\"", inner.versions));
        inner.objects.insert(
            key.into(),
            Entry {
                bytes,
                etag: etag.clone(),
                last_modified_ms: now,
            },
        );
        etag
    }

    /// Every key, in order.
    pub fn keys(&self) -> Vec<String> {
        self.lock().objects.keys().cloned().collect()
    }

    /// The object at `key`, without going through the async interface.
    pub fn peek(&self, key: &str) -> Option<Bytes> {
        self.lock().objects.get(key).map(|e| e.bytes.clone())
    }

    /// Overwrites `key` unconditionally: a test hook for corrupting stored objects.
    pub fn overwrite(&self, key: &str, bytes: Bytes) {
        let now = self.clock.now_ms();
        Self::write(&mut self.lock(), key, bytes, now);
    }
}

impl CommitStore for MemoryCommitStore {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            let now = self.clock.now_ms();
            let mut inner = self.lock();
            if let Some(existing) = inner.objects.get(key) {
                return Ok(PutIfAbsent::AlreadyExists(existing.etag.clone()));
            }
            Self::write(&mut inner, key, bytes, now);
            Ok(PutIfAbsent::Created)
        })
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            match self.lock().objects.get(key) {
                None => Ok(None),
                Some(e) if e.bytes.len() as u64 > max_bytes => Err(StoreError::TooLarge {
                    op: "get",
                    key: key.into(),
                    limit: max_bytes,
                    size: e.bytes.len() as u64,
                }),
                Some(e) => Ok(Some(StoredObject {
                    bytes: e.bytes.clone(),
                    etag: e.etag.clone(),
                })),
            }
        })
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            let now = self.clock.now_ms();
            let mut inner = self.lock();
            match inner.objects.get(key) {
                Some(existing) if existing.etag == *etag => Ok(PutIfMatch::Updated(Self::write(
                    &mut inner, key, bytes, now,
                ))),
                _ => Ok(PutIfMatch::PreconditionFailed),
            }
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            self.lock().objects.remove(key);
            Ok(())
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        Box::pin(async move {
            Ok(self
                .lock()
                .objects
                .range(prefix.to_string()..)
                .take_while(|(k, _)| k.starts_with(prefix))
                .map(|(k, e)| ListedObject {
                    key: k.clone(),
                    size: e.bytes.len() as u64,
                    last_modified_ms: e.last_modified_ms,
                })
                .collect())
        })
    }

    fn backend(&self) -> String {
        "memory".into()
    }
}
