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
//!
//! **Fencing publication.** A coordinator writes a **running marker**
//! (`<root>/_ops/running/<execution id>`, naming the execution's commit root) *before* it creates
//! the execution record, and reads STOP again immediately before its publication CAS.
//! [`fence_running`] (run by `axon-front-door stop` after the STOP record is written, before the
//! STOP is acknowledged) cancels every marked execution by CAS or creates a terminal record if
//! it has not started. That tombstone competes with start at the same key, keeping the execution
//! fenced even after resume. The sweep never removes markers. Later admissions check STOP once
//! the marker is listable, so a run that misses the sweep cannot be admitted while STOP is set.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axon_scan_task::v3::{ExecutionStateV3, OutputRootV3};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::store::{
    CommitStore, ETag, ListedObject, MaybeSendSync, PutIfAbsent, PutIfMatch, StoreError,
    StoreFuture, StoredObject,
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
    /// Per-install identity. Legacy STOP writers omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    generation: Option<String>,
}

impl StopRecordV1 {
    pub fn new(stopped_by: impl Into<String>, reason: impl Into<String>, at_ms: u64) -> Self {
        Self {
            version: 1,
            stopped_by: stopped_by.into(),
            reason: reason.into(),
            at_ms,
            generation: None,
        }
    }

    /// Construct a fresh record for a STOP command that will acknowledge its fence.
    #[cfg(feature = "native")]
    pub fn new_install(
        stopped_by: impl Into<String>,
        reason: impl Into<String>,
        at_ms: u64,
    ) -> Self {
        Self {
            generation: Some(crate::native::random_instance_id()),
            ..Self::new(stopped_by, reason, at_ms)
        }
    }

    /// Confirm that the installation this sweep fenced is still in effect.
    pub async fn is_current_install<S: CommitStore + ?Sized>(
        &self,
        store: &S,
        root: &OutputRootV3,
    ) -> Result<bool, StoreError> {
        Ok(self.generation.is_some() && read_stop(store, root).await?.as_ref() == Some(self))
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
        if self.generation.as_ref().is_some_and(|generation| {
            generation.len() != 32 || !generation.bytes().all(|b| b.is_ascii_hexdigit())
        }) {
            return Err("stop generation must be 32 hex digits".into());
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

/// Running markers' directory below the authorized root.
pub const RUNNING_DIR: &str = "_ops/running/";
/// Readers bound a running marker's read by this many bytes.
pub const MAX_RUNNING_MARKER_BYTES: u64 = 4096;

/// Legacy marker key and prefix for owner-specific keys under `root`.
pub fn running_marker_key(root: &OutputRootV3, execution_id: &str) -> String {
    format!("{}{RUNNING_DIR}{execution_id}", root.object_prefix())
}

/// A running marker: an execution a coordinator is about to create (or runs), and the commit
/// root its execution record lives under.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunningMarkerV1 {
    pub version: u32,
    pub execution_id: String,
    /// The execution's commit root (an `OutputRootV3` URL inside the authorized root).
    pub execution_root: String,
    /// The run that owns this marker (a random per-run token): only it may remove the marker.
    pub owner: String,
    pub at_ms: u64,
}

/// Why a marker could not be written.
#[derive(Debug, thiserror::Error)]
pub enum MarkerError {
    /// Another run's marker holds the execution id.
    #[error("execution {0} is marked running by another run")]
    Conflict(String),
    /// Failed before any owner-slot write was sent, so no claim can land later.
    #[error(transparent)]
    Unclaimed(StoreError),
    /// Failed after an owner-slot write was sent: the slot may be claimed, now or later.
    #[error(transparent)]
    Store(#[from] StoreError),
}

// One permanent CAS slot per execution, outside STOP's live-marker listing. A released slot
// retains its generation so a stale CAS cannot match a later release. Every active generation has a fresh, never reused owner token.
fn owner_slot(root: &OutputRootV3, execution_id: &str) -> String {
    format!("{}_ops/owners/{execution_id}", root.object_prefix())
}

fn checked_marker_key(root: &OutputRootV3, id: &str, owner: &str) -> Result<String, StoreError> {
    let key = running_marker_key(root, id);
    for segment in [id, owner] {
        if segment.is_empty()
            || !segment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        {
            return Err(StoreError::Failed {
                op: "running_marker",
                key,
                message: "invalid marker identity".into(),
            });
        }
    }
    Ok(format!("{key}~{owner}"))
}

/// Acquire the execution's slot before installing its owner-specific, listable marker.
/// The caller may create its execution only after both writes succeed.
pub async fn mark_running<S: CommitStore + ?Sized>(
    store: &S,
    root: &OutputRootV3,
    marker: &RunningMarkerV1,
) -> Result<(), MarkerError> {
    let id = &marker.execution_id;
    let key = checked_marker_key(root, id, &marker.owner).map_err(MarkerError::Unclaimed)?;
    // A pre-upgrade live marker still owns the execution.
    if store
        .get(&running_marker_key(root, id), MAX_RUNNING_MARKER_BYTES)
        .await
        .map_err(MarkerError::Unclaimed)?
        .is_some()
    {
        return Err(MarkerError::Conflict(id.clone()));
    }
    let slot = owner_slot(root, id);
    let token = Bytes::copy_from_slice(marker.owner.as_bytes());
    match store.put_if_absent(&slot, token.clone()).await {
        Ok(PutIfAbsent::Created) => {}
        Err(e) if !e.is_ambiguous() => return Err(e.into()),
        _ => {
            let current = store.get(&slot, MAX_RUNNING_MARKER_BYTES).await?;
            match current {
                Some(s) if s.bytes == token => {}
                Some(s)
                    if s.bytes
                        .strip_prefix(b"released:")
                        .is_some_and(|previous| previous != token.as_ref()) =>
                {
                    match store.put_if_match(&slot, token, &s.etag).await? {
                        PutIfMatch::Updated(_) => {}
                        PutIfMatch::PreconditionFailed => {
                            return Err(MarkerError::Conflict(id.clone()))
                        }
                    }
                }
                _ => return Err(MarkerError::Conflict(id.clone())),
            }
        }
    }
    let body = Bytes::from(serde_json::to_vec(marker).map_err(|e| StoreError::Failed {
        op: "mark_running",
        key: key.clone(),
        message: e.to_string(),
    })?);
    match store.put_if_absent(&key, body.clone()).await {
        Ok(PutIfAbsent::Created) => Ok(()),
        Err(e) if !e.is_ambiguous() => Err(e.into()),
        _ => {
            if store
                .get(&key, MAX_RUNNING_MARKER_BYTES)
                .await?
                .is_some_and(|m| m.bytes == body)
            {
                Ok(())
            } else {
                Err(StoreError::Ambiguous {
                    op: "mark_running",
                    key,
                    message: "owner marker unconfirmed".into(),
                }
                .into())
            }
        }
    }
}

/// Release only this generation. The caller must establish durable settlement or prove the
/// run did not start. Replaying either operation cannot affect a successor.
pub async fn unmark_running<S: CommitStore + ?Sized>(
    store: &S,
    root: &OutputRootV3,
    execution_id: &str,
    owner: &str,
) -> Result<bool, StoreError> {
    let key = checked_marker_key(root, execution_id, owner)?;
    let slot = owner_slot(root, execution_id);
    let Some(current) = store.get(&slot, MAX_RUNNING_MARKER_BYTES).await? else {
        return Ok(false);
    };
    if current.bytes.as_ref() != owner.as_bytes() {
        return Ok(false);
    }
    store.delete(&key).await?;
    Ok(matches!(
        store
            .put_if_match(
                &slot,
                Bytes::from(format!("released:{owner}")),
                &current.etag
            )
            .await?,
        PutIfMatch::Updated(_)
    ))
}

/// What [`fence_running`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct FenceReport {
    /// Executions whose record this fence closed (`Cancelled`).
    pub cancelled: Vec<String>,
    /// Executions already settled or whose interrupted expiry was completed. Their markers
    /// stay (only their owner removes them).
    pub terminal: Vec<String>,
    /// Executions fenced by creating a terminal record before they could start.
    pub tombstoned: Vec<String>,
    /// Markers that could not be fenced (unreadable, or the cancellation failed), with why.
    pub failed: Vec<(String, String)>,
}

impl FenceReport {
    pub fn is_complete(&self) -> bool {
        self.failed.is_empty()
    }
}

/// An inspector for fencing: cancellation never inspects parts.
struct NoInspection;

impl crate::verify::PartInspector for NoInspection {
    fn schema_fingerprint(
        &self,
        _codec: axon_scan_task::v3::PartCodecV3,
        _bytes: &[u8],
    ) -> Result<String, String> {
        Err("fencing never inspects parts".into())
    }
}

/// Fences publication for every execution with a running marker under `root`. Run after
/// the STOP record is written and before acknowledgement. Only the marker owner releases
/// a settled execution.
pub async fn fence_running<S: CommitStore + ?Sized>(
    store: &S,
    root: &OutputRootV3,
    clock: &dyn crate::Clock,
    reason: &str,
) -> Result<FenceReport, StoreError> {
    let prefix = format!("{}{RUNNING_DIR}", root.object_prefix());
    let mut report = FenceReport::default();
    for listed in store.list(&prefix).await? {
        let relative = &listed.key[prefix.len()..];
        let (id, owner) = relative
            .split_once('~')
            .map_or((relative, None), |(id, owner)| (id, Some(owner)));
        let id = id.to_string();
        let marker = match store.get(&listed.key, MAX_RUNNING_MARKER_BYTES).await {
            Ok(Some(stored)) => {
                serde_json::from_slice::<RunningMarkerV1>(&stored.bytes).map_err(|e| e.to_string())
            }
            Ok(None) => continue,
            Err(e) => Err(e.to_string()),
        };
        let execution_root = marker.and_then(|m| {
            if m.execution_id != id || owner.is_some_and(|owner| owner != m.owner) {
                return Err(format!("the marker names {}", m.execution_id));
            }
            let execution_root =
                OutputRootV3::parse(&m.execution_root).map_err(|e| e.to_string())?;
            if !root.contains(&execution_root) {
                return Err("the marker's root is outside the authorized root".into());
            }
            Ok(execution_root)
        });
        let execution_root = match execution_root {
            Ok(r) => r,
            Err(why) => {
                report.failed.push((id, why));
                continue;
            }
        };
        let coordinator = crate::Coordinator::new(
            store,
            execution_root,
            clock,
            &NoInspection,
            crate::CoordinatorOptions::new("stop-fence"),
        );
        let record = match coordinator.execution(&id).await {
            Err(crate::CoordError::Missing { .. }) => {
                match coordinator.tombstone_unstarted(&id, reason).await {
                    Ok(true) => {
                        report.tombstoned.push(id);
                        continue;
                    }
                    // A concurrent start or a lost acknowledgement: classify the durable record.
                    Ok(false) => coordinator.execution(&id).await,
                    Err(crate::CoordError::Store(e)) if e.is_ambiguous() => {
                        coordinator.execution(&id).await
                    }
                    Err(e) => Err(e),
                }
            }
            record => record,
        };
        match record {
            Ok(record) if record.execution_id != id => {
                report
                    .failed
                    .push((id, "execution record has a different identity".into()));
                continue;
            }
            Ok(record) if record.state.is_settled() => {
                report.terminal.push(id);
                continue;
            }
            Ok(_) => {}
            Err(e) => {
                report.failed.push((id, e.to_string()));
                continue;
            }
        }
        // Finish fencing, including a closure another coordinator started. A failed call can
        // still have completed, so reconcile it against the durable record.
        let settled = match coordinator.cancel_or_finish_expiry(&id, reason).await {
            Ok(record) => record,
            Err(e) => match coordinator.execution(&id).await {
                Ok(record) if record.execution_id == id && record.state.is_settled() => record,
                _ => {
                    report.failed.push((id, e.to_string()));
                    continue;
                }
            },
        };
        if settled.execution_id != id || !settled.state.is_settled() {
            report.failed.push((
                id,
                format!(
                    "execution {} reads {:?}",
                    settled.execution_id, settled.state
                ),
            ));
        } else if matches!(settled.state, ExecutionStateV3::Cancelled { .. }) {
            report.cancelled.push(id);
        } else {
            report.terminal.push(id);
        }
    }
    Ok(report)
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
    put_rejected: AtomicU64,
    put_ambiguous: AtomicU64,
    bytes_ambiguous: AtomicU64,
}

/// A point-in-time copy of [`OpCounts`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpSnapshot {
    pub get: u64,
    pub put: u64,
    pub list: u64,
    pub delete: u64,
    pub bytes_read: u64,
    /// Bytes actually stored (successful writes only).
    pub bytes_written: u64,
    /// Attempted writes that stored nothing (a refused conditional write or a failure; an
    /// ambiguous one counts here too). `put` counts every attempt.
    #[serde(default)]
    pub put_rejected: u64,
    /// Attempted writes whose outcome is unknown (an ambiguous error, or dropped in flight): they
    /// may have stored their bytes.
    #[serde(default)]
    pub put_ambiguous: u64,
    /// The bytes of those writes (possibly stored: cost estimates count them).
    #[serde(default)]
    pub bytes_ambiguous: u64,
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
            put_rejected: self.put_rejected.saturating_sub(earlier.put_rejected),
            put_ambiguous: self.put_ambiguous.saturating_sub(earlier.put_ambiguous),
            bytes_ambiguous: self.bytes_ambiguous.saturating_sub(earlier.bytes_ambiguous),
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
            put_rejected: self.put_rejected.saturating_add(other.put_rejected),
            put_ambiguous: self.put_ambiguous.saturating_add(other.put_ambiguous),
            bytes_ambiguous: self.bytes_ambiguous.saturating_add(other.bytes_ambiguous),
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
            put_rejected: self.put_rejected.load(Ordering::Relaxed),
            put_ambiguous: self.put_ambiguous.load(Ordering::Relaxed),
            bytes_ambiguous: self.bytes_ambiguous.load(Ordering::Relaxed),
        }
    }

    /// Count the attempt on first poll, even when the caller drops the pending read.
    pub async fn count_range_get<B: AsRef<[u8]>, E>(
        &self,
        read: impl std::future::Future<Output = Result<B, E>>,
    ) -> Result<B, E> {
        self.get.fetch_add(1, Ordering::Relaxed);
        let bytes = read.await?;
        self.bytes_read
            .fetch_add(bytes.as_ref().len() as u64, Ordering::Relaxed);
        Ok(bytes)
    }

    /// Records one read (a GET or ranged GET) of `bytes` bytes.
    pub fn note_get(&self, bytes: u64) {
        self.get.fetch_add(1, Ordering::Relaxed);
        self.note_read_bytes(bytes);
    }

    /// Count bytes delivered by an already-counted streaming GET, including partial reads.
    pub fn note_read_bytes(&self, bytes: u64) {
        self.bytes_read.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Records one write (a PUT, conditional or not) that stored `bytes` bytes.
    pub fn note_put(&self, bytes: u64) {
        self.put.fetch_add(1, Ordering::Relaxed);
        self.bytes_written.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Records one attempted write that stored nothing (refused or failed).
    pub fn note_put_rejected(&self) {
        self.put.fetch_add(1, Ordering::Relaxed);
        self.put_rejected.fetch_add(1, Ordering::Relaxed);
    }
}

/// One write in flight, counted as an attempt when it is dispatched; its settlement is recorded
/// when it completes, and a write dropped before completing counts as ambiguous (it may have
/// been stored).
struct PutInFlight<'a> {
    counts: &'a OpCounts,
    bytes: u64,
    settled: bool,
}

impl<'a> PutInFlight<'a> {
    fn dispatch(counts: &'a OpCounts, bytes: u64) -> Self {
        counts.put.fetch_add(1, Ordering::Relaxed);
        Self {
            counts,
            bytes,
            settled: false,
        }
    }

    fn stored(mut self) {
        self.counts
            .bytes_written
            .fetch_add(self.bytes, Ordering::Relaxed);
        self.settled = true;
    }

    fn rejected(mut self) {
        self.counts.put_rejected.fetch_add(1, Ordering::Relaxed);
        self.settled = true;
    }
}

impl Drop for PutInFlight<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.counts.put_ambiguous.fetch_add(1, Ordering::Relaxed);
            self.counts
                .bytes_ambiguous
                .fetch_add(self.bytes, Ordering::Relaxed);
        }
    }
}

impl OpCounts {
    pub fn note_list(&self) {
        self.list.fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_delete(&self) {
        self.delete.fetch_add(1, Ordering::Relaxed);
    }
}

/// A [`CommitStore`] that counts every operation **when it is dispatched** (whether or not it
/// completes) into shared [`OpCounts`]. Written bytes count only what a write actually stored; a
/// refused conditional write is an attempt in `put` and `put_rejected`; a write whose outcome is
/// unknown (an ambiguous error, or dropped in flight) is in `put_ambiguous` and
/// `bytes_ambiguous` (possibly stored).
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
        Box::pin(async move {
            let flight = PutInFlight::dispatch(&self.counts, bytes.len() as u64);
            let put = self.inner.put_if_absent(key, bytes).await;
            match &put {
                Ok(PutIfAbsent::Created) => flight.stored(),
                Err(e) if e.is_ambiguous() => drop(flight),
                _ => flight.rejected(),
            }
            put
        })
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            self.counts.get.fetch_add(1, Ordering::Relaxed);
            let got = self.inner.get(key, max_bytes).await;
            if let Ok(Some(stored)) = &got {
                self.counts
                    .bytes_read
                    .fetch_add(stored.bytes.len() as u64, Ordering::Relaxed);
            }
            got
        })
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            let flight = PutInFlight::dispatch(&self.counts, bytes.len() as u64);
            let put = self.inner.put_if_match(key, bytes, etag).await;
            match &put {
                Ok(PutIfMatch::Updated(_)) => flight.stored(),
                Err(e) if e.is_ambiguous() => drop(flight),
                _ => flight.rejected(),
            }
            put
        })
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

/// A task's output store that checks the configured STOP authority afresh before every write.
/// Reads and deletes (cleanup) pass. The check returns true if stopped, or an error if unknown.
pub struct StopFencedStore<'a, D: ?Sized, F> {
    pub data: &'a D,
    pub check_stop: F,
}

impl<'a, D, F> StopFencedStore<'a, D, F>
where
    D: CommitStore + ?Sized,
    F: Fn() -> StoreFuture<'a, bool> + MaybeSendSync,
{
    async fn admit(&self, op: &'static str, key: &str) -> Result<(), StoreError> {
        let refused = |message: String| StoreError::Failed {
            op,
            key: key.into(),
            message,
        };
        match (self.check_stop)().await {
            Ok(false) => Ok(()),
            Ok(true) => Err(refused("stopped: no new writes".into())),
            Err(e) => Err(refused(format!(
                "the STOP record cannot be read: no new writes ({e})"
            ))),
        }
    }
}

impl<'check, D, F> CommitStore for StopFencedStore<'check, D, F>
where
    D: CommitStore + ?Sized,
    F: Fn() -> StoreFuture<'check, bool> + MaybeSendSync,
{
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            self.admit("put_if_absent", key).await?;
            self.data.put_if_absent(key, bytes).await
        })
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        self.data.get(key, max_bytes)
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            self.admit("put_if_match", key).await?;
            self.data.put_if_match(key, bytes, etag).await
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.data.delete(key)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.data.list(prefix)
    }

    fn backend(&self) -> String {
        format!("stop-fenced({})", self.data.backend())
    }
}
