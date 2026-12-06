//! Operational records beside the commit protocol's: the **STOP record** (the kill switch every
//! coordinator and executor checks) and object-operation counters for qualification.
//!
//! The STOP record lives at `<authorized root>/_ops/stop.json`. Like `_control/`, `_ops/` is a
//! reserved (`_`-prefixed) segment, so no task's sink can ever write it: executors may only read
//! it. It is independent of every running service: an operator sets or clears it with any
//! client that can write the object (`axon-front-door stop` / `resume`), and nothing has to be
//! healthy for it to take effect. Its presence means **stopped**: a coordinator refuses new
//! executions and cancels running ones through the commit adapter, and executors refuse new
//! tasks (`503 stopped`) while their in-flight tasks drain. Readers fail closed: an object that
//! is present but unreadable, oversized or invalid counts as a stop.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::store::{
    CommitStore, ETag, ListedObject, PutIfAbsent, PutIfMatch, StoreError, StoreFuture, StoredObject,
};

/// The STOP record's path below the authorized root.
pub const STOP_RECORD: &str = "_ops/stop.json";
/// Readers bound the STOP record's read by this many bytes.
pub const MAX_STOP_RECORD_BYTES: u64 = 4096;
/// The longest `stopped_by` (a named owner) a record may carry.
pub const MAX_STOP_OWNER_BYTES: usize = 128;
/// The longest `reason` a record may carry.
pub const MAX_STOP_REASON_BYTES: usize = 1024;

/// The STOP record's object key under `root` (`<root's object prefix>_ops/stop.json`).
pub fn stop_record_key(root: &OutputRootV3) -> String {
    format!("{}{STOP_RECORD}", root.object_prefix())
}

/// The STOP record's document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StopRecordV1 {
    pub version: u32,
    /// The named owner who set it (an operator, a CI job): never empty.
    pub stopped_by: String,
    pub reason: String,
    /// Wall-clock milliseconds since the Unix epoch when it was set.
    pub at_ms: u64,
}

impl StopRecordV1 {
    pub fn new(stopped_by: impl Into<String>, reason: impl Into<String>, at_ms: u64) -> Self {
        Self {
            version: 1,
            stopped_by: stopped_by.into(),
            reason: reason.into(),
            at_ms,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.version != 1 {
            return Err(format!("unsupported stop record version {}", self.version));
        }
        if self.stopped_by.trim().is_empty() || self.stopped_by.len() > MAX_STOP_OWNER_BYTES {
            return Err(format!(
                "stopped_by must name an owner of 1..={MAX_STOP_OWNER_BYTES} bytes"
            ));
        }
        if self.reason.len() > MAX_STOP_REASON_BYTES {
            return Err(format!(
                "reason must be at most {MAX_STOP_REASON_BYTES} bytes"
            ));
        }
        if self.stopped_by.chars().any(char::is_control)
            || self.reason.chars().any(char::is_control)
        {
            return Err("stop record fields may not contain control characters".into());
        }
        Ok(())
    }

    /// One line for logs and refusals.
    pub fn describe(&self) -> String {
        format!(
            "stopped by {} at {} ms: {}",
            self.stopped_by, self.at_ms, self.reason
        )
    }
}

/// Reads the STOP record under `root`: `None` when absent. **Fails closed**: a present object
/// that is oversized, not UTF-8 JSON or not a valid record is reported as a stop (an
/// `"unreadable"` record), never as running. A failed store read is an error the caller must
/// also treat as "cannot admit".
pub async fn read_stop<S: CommitStore + ?Sized>(
    store: &S,
    root: &OutputRootV3,
) -> Result<Option<StopRecordV1>, StoreError> {
    let key = stop_record_key(root);
    let unreadable =
        |why: String| StopRecordV1::new("unknown", format!("unreadable stop record: {why}"), 0);
    match store.get(&key, MAX_STOP_RECORD_BYTES).await {
        Ok(None) => Ok(None),
        Ok(Some(stored)) => Ok(Some(
            std::str::from_utf8(&stored.bytes)
                .map_err(|e| e.to_string())
                .and_then(|text| {
                    serde_json::from_str::<StopRecordV1>(text).map_err(|e| e.to_string())
                })
                .and_then(|record| record.validate().map(|()| record))
                .unwrap_or_else(unreadable),
        )),
        Err(StoreError::TooLarge { size, .. }) => Ok(Some(unreadable(format!(
            "{size} bytes, over {MAX_STOP_RECORD_BYTES}"
        )))),
        Err(e) => Err(e),
    }
}

/// Sets (or replaces) the STOP record under `root`.
pub async fn set_stop<S: CommitStore + ?Sized>(
    store: &S,
    root: &OutputRootV3,
    record: &StopRecordV1,
) -> Result<(), StoreError> {
    let key = stop_record_key(root);
    record.validate().map_err(|message| StoreError::Failed {
        op: "set_stop",
        key: key.clone(),
        message,
    })?;
    let body = Bytes::from(serde_json::to_vec(record).map_err(|e| StoreError::Failed {
        op: "set_stop",
        key: key.clone(),
        message: e.to_string(),
    })?);
    for _ in 0..4 {
        match store.put_if_absent(&key, body.clone()).await? {
            PutIfAbsent::Created => return Ok(()),
            PutIfAbsent::AlreadyExists(etag) => {
                match store.put_if_match(&key, body.clone(), &etag).await? {
                    PutIfMatch::Updated(_) => return Ok(()),
                    // Replaced or cleared concurrently: try again.
                    PutIfMatch::PreconditionFailed => continue,
                }
            }
        }
    }
    Err(StoreError::Ambiguous {
        op: "set_stop",
        key,
        message: "the stop record kept changing concurrently".into(),
    })
}

/// Clears the STOP record under `root` (resume). Clearing an absent record succeeds.
pub async fn clear_stop<S: CommitStore + ?Sized>(
    store: &S,
    root: &OutputRootV3,
) -> Result<(), StoreError> {
    store.delete(&stop_record_key(root)).await
}

/// Object-operation counters (atomic, shared). `put` counts both conditional writes.
#[derive(Debug, Default)]
pub struct OpCounts {
    get: AtomicU64,
    put: AtomicU64,
    list: AtomicU64,
    delete: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

/// A point-in-time copy of [`OpCounts`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpSnapshot {
    pub get: u64,
    pub put: u64,
    pub list: u64,
    pub delete: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

impl OpSnapshot {
    /// Field-wise `self - earlier` (saturating).
    pub fn since(&self, earlier: &OpSnapshot) -> OpSnapshot {
        OpSnapshot {
            get: self.get.saturating_sub(earlier.get),
            put: self.put.saturating_sub(earlier.put),
            list: self.list.saturating_sub(earlier.list),
            delete: self.delete.saturating_sub(earlier.delete),
            bytes_read: self.bytes_read.saturating_sub(earlier.bytes_read),
            bytes_written: self.bytes_written.saturating_sub(earlier.bytes_written),
        }
    }

    /// Field-wise sum (saturating).
    pub fn plus(&self, other: &OpSnapshot) -> OpSnapshot {
        OpSnapshot {
            get: self.get.saturating_add(other.get),
            put: self.put.saturating_add(other.put),
            list: self.list.saturating_add(other.list),
            delete: self.delete.saturating_add(other.delete),
            bytes_read: self.bytes_read.saturating_add(other.bytes_read),
            bytes_written: self.bytes_written.saturating_add(other.bytes_written),
        }
    }
}

impl OpCounts {
    pub fn snapshot(&self) -> OpSnapshot {
        OpSnapshot {
            get: self.get.load(Ordering::Relaxed),
            put: self.put.load(Ordering::Relaxed),
            list: self.list.load(Ordering::Relaxed),
            delete: self.delete.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
        }
    }

    /// Records one read (a GET or ranged GET) of `bytes` bytes.
    pub fn note_get(&self, bytes: u64) {
        self.get.fetch_add(1, Ordering::Relaxed);
        self.bytes_read.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Records one write (a PUT, conditional or not) of `bytes` bytes.
    pub fn note_put(&self, bytes: u64) {
        self.put.fetch_add(1, Ordering::Relaxed);
        self.bytes_written.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn note_list(&self) {
        self.list.fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_delete(&self) {
        self.delete.fetch_add(1, Ordering::Relaxed);
    }
}

/// A [`CommitStore`] that counts every operation (attempted, whether or not it succeeds) into
/// shared [`OpCounts`].
pub struct CountingStore<S> {
    inner: S,
    counts: Arc<OpCounts>,
}

impl<S> CountingStore<S> {
    pub fn new(inner: S, counts: Arc<OpCounts>) -> Self {
        Self { inner, counts }
    }

    pub fn counts(&self) -> &Arc<OpCounts> {
        &self.counts
    }
}

impl<S: CommitStore> CommitStore for CountingStore<S> {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        self.counts.note_put(bytes.len() as u64);
        self.inner.put_if_absent(key, bytes)
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            let got = self.inner.get(key, max_bytes).await;
            let bytes = match &got {
                Ok(Some(stored)) => stored.bytes.len() as u64,
                _ => 0,
            };
            self.counts.note_get(bytes);
            got
        })
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        self.counts.note_put(bytes.len() as u64);
        self.inner.put_if_match(key, bytes, etag)
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.counts.note_delete();
        self.inner.delete(key)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.counts.note_list();
        self.inner.list(prefix)
    }

    fn backend(&self) -> String {
        self.inner.backend()
    }
}

/// True when `key` is a coordinator or operational record: one of its segments is exactly
/// `_control` (the commit protocol's execution, stage, seal and fence records) or `_ops` (the
/// STOP record). Executor data never has such a segment: identifiers may not start with `_`,
/// and a sink's root may not contain a reserved segment (`_receipt.json` and `_manifest/` are
/// data, inside an attempt).
pub fn is_control_key(key: &str) -> bool {
    key.split('/')
        .any(|segment| segment == "_control" || segment == "_ops")
}

/// A [`CommitStore`] that keeps control records apart from data: every key that
/// [`is_control_key`] goes to `control` (for example the `axon-dist-bench-control` bucket), every
/// other key to `data` (the exchange/output bucket), under the same key. Executors can then hold
/// write access to data and read-only access to control (seals, the STOP record).
pub struct SplitStore<D, C> {
    data: D,
    control: C,
}

impl<D, C> SplitStore<D, C> {
    pub fn new(data: D, control: C) -> Self {
        Self { data, control }
    }
}

impl<D: CommitStore, C: CommitStore> CommitStore for SplitStore<D, C> {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        if is_control_key(key) {
            self.control.put_if_absent(key, bytes)
        } else {
            self.data.put_if_absent(key, bytes)
        }
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        if is_control_key(key) {
            self.control.get(key, max_bytes)
        } else {
            self.data.get(key, max_bytes)
        }
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        if is_control_key(key) {
            self.control.put_if_match(key, bytes, etag)
        } else {
            self.data.put_if_match(key, bytes, etag)
        }
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        if is_control_key(key) {
            self.control.delete(key)
        } else {
            self.data.delete(key)
        }
    }

    /// A prefix with a control segment lists the control store; any other lists both (data
    /// first), so a listing never misses an object of either.
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        Box::pin(async move {
            if is_control_key(prefix) {
                return self.control.list(prefix).await;
            }
            let mut objects = self.data.list(prefix).await?;
            objects.extend(self.control.list(prefix).await?);
            Ok(objects)
        })
    }

    fn backend(&self) -> String {
        format!(
            "split(data: {}, control: {})",
            self.data.backend(),
            self.control.backend()
        )
    }
}
