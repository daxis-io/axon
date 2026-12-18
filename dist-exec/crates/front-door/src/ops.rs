//! Counting the coordinator's own object operations on the table store (planning: Delta log
//! and Parquet footers). Output-store operations are counted by
//! [`axon_object_commit::CountingStore`].
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// Operation counts of a [`CountingObjectStore`].
#[derive(Debug, Default)]
pub struct TableOps {
    pub get: AtomicU64,
    pub head: AtomicU64,
    pub put: AtomicU64,
    pub list: AtomicU64,
    pub delete: AtomicU64,
    pub bytes_read: AtomicU64,
    pub read_limit_exceeded: AtomicBool,
}

impl TableOps {
    /// As an [`axon_object_commit::OpSnapshot`] (a HEAD counts as a GET of zero bytes, as R2
    /// bills both as Class B).
    pub fn snapshot(&self) -> axon_object_commit::OpSnapshot {
        axon_object_commit::OpSnapshot {
            get: self.get.load(Ordering::Relaxed) + self.head.load(Ordering::Relaxed),
            put: self.put.load(Ordering::Relaxed),
            list: self.list.load(Ordering::Relaxed),
            delete: self.delete.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: 0,
            put_rejected: 0,
            put_ambiguous: 0,
            bytes_ambiguous: 0,
        }
    }
}

/// An [`ObjectStore`] that counts every request into shared [`TableOps`].
#[derive(Debug)]
pub struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    ops: Arc<TableOps>,
    read_limit: Option<u64>,
}

impl CountingObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>, ops: Arc<TableOps>) -> Self {
        Self {
            inner,
            ops,
            read_limit: None,
        }
    }

    /// Shares a hard meter on a frozen in-memory snapshot, before returning any bytes to a reader.
    pub fn bounded_memory(
        inner: Arc<object_store::memory::InMemory>,
        ops: Arc<TableOps>,
        read_limit: u64,
    ) -> Self {
        Self {
            inner,
            ops,
            read_limit: Some(read_limit),
        }
    }

    /// Charge source bodies copied into this snapshot against the same meter as later table reads.
    pub fn reserve_read(&self, bytes: u64) -> Result<()> {
        if let Some(limit) = self.read_limit {
            if self
                .ops
                .bytes_read
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    used.checked_add(bytes).filter(|total| *total <= limit)
                })
                .is_err()
            {
                self.ops.read_limit_exceeded.store(true, Ordering::Relaxed);
                return Err(object_store::Error::Generic {
                    store: "bounded snapshot",
                    source: "snapshot read budget exhausted".into(),
                });
            }
        } else {
            self.ops.bytes_read.fetch_add(bytes, Ordering::Relaxed);
        }
        Ok(())
    }
}

impl fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counting({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.ops.put.fetch_add(1, Ordering::Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.ops.put.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let head = options.head;
        let mut result = self.inner.get_opts(location, options).await;
        if head {
            self.ops.head.fetch_add(1, Ordering::Relaxed);
            if let (Some(_), Ok(response)) = (self.read_limit, &mut result) {
                // InMemory retains the body even when GetOptions requests metadata only.
                response.payload = GetResultPayload::Stream(Box::pin(futures::stream::empty()));
                response.range = 0..0;
            }
        } else {
            self.ops.get.fetch_add(1, Ordering::Relaxed);
            if let Ok(response) = &result {
                self.reserve_read(response.range.end - response.range.start)?;
            }
        }
        result
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.ops.delete.fetch_add(1, Ordering::Relaxed);
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.ops.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.ops.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.ops.put.fetch_add(1, Ordering::Relaxed);
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt as _;

    #[tokio::test]
    async fn bounded_memory_shares_one_meter_and_withholds_over_budget_ranges() {
        let ops = Arc::new(TableOps::default());
        let inner = Arc::new(InMemory::new());
        let path = Path::from("file.parquet");
        inner
            .put(&path, PutPayload::from_static(b"12345"))
            .await
            .unwrap();
        let store = CountingObjectStore::bounded_memory(inner, ops.clone(), 4);
        let head = store
            .get_opts(&path, GetOptions::new().with_head(true))
            .await
            .unwrap();
        assert_eq!(head.meta.size, 5);
        assert!(head.bytes().await.unwrap().is_empty());
        let (first, second) =
            tokio::join!(store.get_range(&path, 0..3), store.get_range(&path, 2..5));
        assert_ne!(first.is_ok(), second.is_ok());
        assert_eq!(ops.snapshot().bytes_read, 3);
        assert!(ops.read_limit_exceeded.load(Ordering::Relaxed));
        assert!(store.get_ranges(&path, &[1..2, 3..4]).await.is_err());
        store.reserve_read(1).unwrap();
        assert!(store.get_range(&path, 4..5).await.is_err());
        assert_eq!(ops.snapshot().bytes_read, 4);
    }

    #[tokio::test]
    async fn every_request_is_counted() {
        let ops = Arc::new(TableOps::default());
        let store = CountingObjectStore::new(Arc::new(InMemory::new()), ops.clone());
        let path = Path::from("t/_delta_log/0.json");
        store
            .put(&path, PutPayload::from_static(b"hello"))
            .await
            .unwrap();
        store.get(&path).await.unwrap();
        store.get_range(&path, 1..3).await.unwrap();
        store.head(&path).await.unwrap();
        let snapshot = ops.snapshot();
        assert_eq!((snapshot.get, snapshot.put), (3, 1));
        assert_eq!(snapshot.bytes_read, 7);
    }
}
