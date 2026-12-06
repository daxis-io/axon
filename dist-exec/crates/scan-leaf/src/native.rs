//! Native-only helpers (feature `native`): an `object_store` range reader and a wall clock.
#[cfg(target_arch = "wasm32")]
compile_error!("feature `native` is not supported on wasm32: std::time panics there");

use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::clock::Clock;
use crate::io::{IoError, RangeFuture, RangeReader};

/// A [`RangeReader`] over any `object_store`. Locations must start with `url_prefix`; the rest is
/// the percent-encoded object path relative to the store root. Reads use `get_range` only.
#[derive(Debug, Clone)]
pub struct ObjectStoreRangeReader {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ObjectStoreRangeReader {
    /// `url_prefix` is e.g. `s3://bucket/` for a store rooted at that bucket.
    pub fn new(store: Arc<dyn ObjectStore>, url_prefix: impl Into<String>) -> Self {
        Self {
            store,
            prefix: url_prefix.into(),
        }
    }

    /// The local filesystem, addressed with `file:///absolute/path` locations.
    pub fn local() -> Self {
        Self::new(Arc::new(LocalFileSystem::new()), "file:///")
    }

    fn path(&self, location: &str) -> Result<Path, IoError> {
        let rest = location.strip_prefix(&self.prefix).ok_or_else(|| {
            IoError::new(format!(
                "{location} is outside store prefix {}",
                self.prefix
            ))
        })?;
        Path::from_url_path(rest).map_err(|e| IoError::new(format!("{location}: {e}")))
    }
}

impl RangeReader for ObjectStoreRangeReader {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        Box::pin(async move {
            let path = self.path(location)?;
            self.store
                .get_range(&path, range)
                .await
                .map_err(|e| IoError::new(format!("{location}: {e}")))
        })
    }
}

/// A monotonic wall clock backed by `std::time::Instant`. Native only.
#[derive(Debug, Clone, Copy)]
pub struct SystemClock {
    origin: Instant,
}

impl Default for SystemClock {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }
}

/// The system wall clock in milliseconds since the Unix epoch, for version 3 tasks whose
/// `deadline_at_ms` is absolute. Native only.
#[derive(Debug, Clone, Copy, Default)]
pub struct EpochClock;

impl Clock for EpochClock {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

/// The filesystem identity of a local root: its longest existing ancestor canonicalized
/// (symlinks resolved), with the missing segments appended.
fn local_identity(root: &axon_scan_task::location::TableRoot) -> Option<std::path::PathBuf> {
    if !root.url().starts_with("file:") {
        return None;
    }
    let path = std::path::PathBuf::from(format!("/{}", root.object_prefix()));
    let mut existing = path.as_path();
    let mut missing = Vec::new();
    while !existing.exists() {
        missing.push(existing.file_name()?.to_os_string());
        existing = existing.parent()?;
    }
    let mut identity = existing.canonicalize().ok()?;
    for segment in missing.iter().rev() {
        identity.push(segment);
    }
    Some(identity)
}

/// True when two local (`file:///`) roots can name the same files: their filesystem identities
/// nest, compared exactly and case-insensitively (default macOS and Windows volumes ignore case;
/// on a case-sensitive volume this only refuses more). Local stores are trusted dev/test targets.
pub fn local_roots_overlap(
    a: &axon_scan_task::location::TableRoot,
    b: &axon_scan_task::location::TableRoot,
) -> bool {
    let (Some(a), Some(b)) = (local_identity(a), local_identity(b)) else {
        return false;
    };
    let nested = |x: &std::path::Path, y: &std::path::Path| x.starts_with(y) || y.starts_with(x);
    let lower = |p: &std::path::Path| std::path::PathBuf::from(p.to_string_lossy().to_lowercase());
    nested(&a, &b) || nested(&lower(&a), &lower(&b))
}
