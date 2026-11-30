//! Range-read I/O abstraction.
//!
//! The leaf never issues HEAD requests and never lists: every object size comes from the task
//! (`FileTaskV1::size`) or the deletion-vector descriptor (`offset`, `sizeInBytes`). All reads go
//! through [`RangeReader::get_range`], one ranged GET per call.
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Mutex;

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

/// Future returned by [`RangeReader::get_range`]: `Send` on native targets, `?Send` on wasm32.
#[cfg(not(target_arch = "wasm32"))]
pub type RangeFuture<'a> = futures::future::BoxFuture<'a, Result<Bytes, IoError>>;
/// Future returned by [`RangeReader::get_range`]: `Send` on native targets, `?Send` on wasm32.
#[cfg(target_arch = "wasm32")]
pub type RangeFuture<'a> = futures::future::LocalBoxFuture<'a, Result<Bytes, IoError>>;

/// An I/O failure reported by a [`RangeReader`]. Surfaces as `LeafErrorKindV1::Io`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IoError {
    message: String,
}

impl IoError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Display for IoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IoError {}

/// Asynchronous byte-range reads against an object store.
///
/// `location` is an absolute URI: the task's `table.root_uri` joined with a file's relative
/// `path`, a `'u'` deletion vector's derived file name, or an absolute path from the task. Relative
/// paths keep the Delta log's percent-encoding; implementations decode them when mapping to keys.
///
/// Implementations must return exactly `range.end - range.start` bytes using a single ranged GET
/// and must never issue HEAD or list requests. The executor rejects short or long reads.
pub trait RangeReader: MaybeSendSync {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a>;
}

/// An in-memory [`RangeReader`] for tests and embedding. Records every request.
#[derive(Debug, Default)]
pub struct MemoryRangeReader {
    objects: HashMap<String, Bytes>,
    requests: Mutex<Vec<(String, Range<u64>)>>,
}

impl MemoryRangeReader {
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores `data` at `location` (an absolute URI, as passed to [`RangeReader::get_range`]).
    pub fn insert(&mut self, location: impl Into<String>, data: impl Into<Bytes>) {
        self.objects.insert(location.into(), data.into());
    }

    /// Size of the object at `location`, if present.
    pub fn object_size(&self, location: &str) -> Option<u64> {
        self.objects.get(location).map(|b| b.len() as u64)
    }

    /// Every `(location, range)` requested so far, in request order.
    pub fn requests(&self) -> Vec<(String, Range<u64>)> {
        self.requests.lock().map(|r| r.clone()).unwrap_or_default()
    }

    fn read(&self, location: &str, range: Range<u64>) -> Result<Bytes, IoError> {
        if let Ok(mut log) = self.requests.lock() {
            log.push((location.to_string(), range.clone()));
        }
        let data = self
            .objects
            .get(location)
            .ok_or_else(|| IoError::new(format!("object not found: {location}")))?;
        if range.start > range.end || range.end > data.len() as u64 {
            return Err(IoError::new(format!(
                "range {range:?} out of bounds for {location} ({} bytes)",
                data.len()
            )));
        }
        Ok(data.slice(range.start as usize..range.end as usize))
    }
}

impl RangeReader for MemoryRangeReader {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        let result = self.read(location, range);
        Box::pin(futures::future::ready(result))
    }
}

/// Merges sorted-or-unsorted byte ranges whose gap is at most `max_gap` bytes, never producing a
/// merged range longer than `max_len` (an individual range longer than `max_len` is kept whole).
pub(crate) fn coalesce(ranges: &[Range<u64>], max_gap: u64, max_len: u64) -> Vec<Range<u64>> {
    let mut sorted: Vec<Range<u64>> = ranges.iter().filter(|r| r.end > r.start).cloned().collect();
    sorted.sort_by_key(|r| (r.start, r.end));
    let mut out: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
    for r in sorted {
        if let Some(last) = out.last_mut() {
            let end = last.end.max(r.end);
            let overlaps = r.start <= last.end;
            let close = r.start.saturating_sub(last.end) <= max_gap;
            if overlaps || (close && end - last.start <= max_len) {
                last.end = end;
                continue;
            }
        }
        out.push(r);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesces_close_ranges_only() {
        let r = coalesce(&[10..20, 0..5, 24..30, 100..110], 4, 1_000);
        assert_eq!(r, vec![0..5, 10..30, 100..110]);
        // Gap exactly at the threshold merges, the length cap splits.
        assert_eq!(coalesce(&[0..10, 15..20], 5, 1_000), vec![0..20]);
        assert_eq!(coalesce(&[0..10, 15..20], 5, 15), vec![0..10, 15..20]);
        // Overlaps always merge; empty ranges are dropped.
        assert_eq!(coalesce(&[0..10, 5..8, 3..3], 0, 1), vec![0..10]);
    }

    #[test]
    fn memory_reader_bounds() {
        let mut m = MemoryRangeReader::new();
        m.insert("mem://x", vec![1u8, 2, 3]);
        let got = futures::executor::block_on(m.get_range("mem://x", 1..3)).unwrap();
        assert_eq!(&got[..], &[2, 3]);
        assert!(futures::executor::block_on(m.get_range("mem://x", 2..4)).is_err());
        assert!(futures::executor::block_on(m.get_range("mem://y", 0..1)).is_err());
        assert_eq!(m.requests().len(), 3);
    }
}
