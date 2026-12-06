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
