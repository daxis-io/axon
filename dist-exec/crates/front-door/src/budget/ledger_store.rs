// object_store can hide a committed PUT behind a later permission error. Let Ledger own
// conditional retries for this one key. Keep the normal read and publication policies.
use super::{CommitStore, ETag, PutIfAbsent, PutIfMatch, LEDGER_RECORD};
use axon_object_commit::{native::ObjectStoreCommitStore, ListedObject, StoreFuture, StoredObject};
use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;
use object_store::{aws::AmazonS3Builder, RetryConfig};
use std::sync::Arc;

pub(crate) fn with_ledger_writer(
    ordinary: Arc<dyn CommitStore>,
    root: &OutputRootV3,
    builder: AmazonS3Builder,
) -> Result<Arc<dyn CommitStore>, String> {
    let writer = builder
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .map_err(|_| "invalid ledger S3 configuration")?;
    Ok(Arc::new(LedgerWrites {
        ordinary,
        key: format!("{}{LEDGER_RECORD}", root.object_prefix()),
        writer: ObjectStoreCommitStore::new(Arc::new(writer)),
    }))
}

struct LedgerWrites {
    ordinary: Arc<dyn CommitStore>,
    key: String,
    writer: ObjectStoreCommitStore,
}

impl LedgerWrites {
    fn target(&self, key: &str) -> &dyn CommitStore {
        if key == self.key {
            &self.writer
        } else {
            self.ordinary.as_ref()
        }
    }
}

impl CommitStore for LedgerWrites {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        self.target(key).put_if_absent(key, bytes)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        self.target(key).put_if_match(key, bytes, etag)
    }
    fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
        self.ordinary.get(key, max)
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.ordinary.delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.ordinary.list(prefix)
    }
    fn backend(&self) -> String {
        self.ordinary.backend()
    }
}
