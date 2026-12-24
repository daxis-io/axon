//! Read-only Delta log store and sealed DataFusion object-store registry for one managed table.
//!
//! delta-rs reaches storage through two engines: `LogStore::engine` for snapshot loading, and
//! `DataFusionEngine`, which resolves stores through the session's object-store registry. The
//! log store returns one cached scoped engine, and the registry resolves only `s3://<bucket>` to
//! the metered root store, so neither path can fetch an arbitrary URL.

use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::Engine;
use deltalake::datafusion::common::{DataFusionError, Result as DataFusionResult};
use deltalake::datafusion::execution::object_store::ObjectStoreRegistry;
use deltalake::kernel::transaction::TransactionError;
use deltalake::kernel::Version;
use deltalake::logstore::{CommitOrBytes, LogStore, LogStoreConfig, ObjectStoreRef, StorageConfig};
use deltalake::DeltaResult;
use object_store::{prefix::PrefixStore, ObjectStore};
use query_contract::QueryError;
use url::Url;
use uuid::Uuid;

use super::guard::{ManagedStorageViolation, ViolationLatch};
use super::scoped_engine::{scoped_default_engine, ManagedScope};

pub(super) struct ScopedLogStore {
    prefixed_store: ObjectStoreRef,
    root_store: ObjectStoreRef,
    config: LogStoreConfig,
    engine: Arc<dyn Engine>,
    registry: Arc<ScopedObjectStoreRegistry>,
    latch: Arc<ViolationLatch>,
}

impl ScopedLogStore {
    pub(super) fn try_new(
        root: Arc<dyn ObjectStore>,
        table: &Url,
        scope: Arc<ManagedScope>,
    ) -> Result<Self, QueryError> {
        Ok(Self {
            prefixed_store: Arc::new(PrefixStore::new(
                Arc::clone(&root),
                scope.table_root.clone(),
            )),
            config: LogStoreConfig::new(table, StorageConfig::default()),
            // Built once, so `engine()` never needs a runtime handle or can panic.
            engine: scoped_default_engine(Arc::clone(&root), Arc::clone(&scope))?,
            registry: Arc::new(ScopedObjectStoreRegistry {
                bucket: scope.bucket.clone(),
                store: Arc::clone(&root),
            }),
            root_store: root,
            latch: Arc::clone(&scope.latch),
        })
    }

    pub(super) fn registry(&self) -> Arc<dyn ObjectStoreRegistry> {
        self.registry.clone()
    }

    fn read_only(&self) -> TransactionError {
        TransactionError::ObjectStore {
            source: object_store::Error::PermissionDenied {
                path: "managed Delta S3".into(),
                source: Box::new(self.latch.trip(ManagedStorageViolation::ReadOnly)),
            },
        }
    }
}

#[async_trait::async_trait]
impl LogStore for ScopedLogStore {
    fn name(&self) -> String {
        "ManagedScopedLogStore".into()
    }

    async fn read_commit_entry(&self, version: Version) -> DeltaResult<Option<Bytes>> {
        deltalake::logstore::read_commit_entry(self.prefixed_store.as_ref(), version).await
    }

    async fn write_commit_entry(
        &self,
        _: Version,
        _: CommitOrBytes,
        _: Uuid,
    ) -> Result<(), TransactionError> {
        Err(self.read_only())
    }

    async fn abort_commit_entry(
        &self,
        _: Version,
        _: CommitOrBytes,
        _: Uuid,
    ) -> Result<(), TransactionError> {
        Err(self.read_only())
    }

    async fn get_latest_version(&self, version: Version) -> DeltaResult<Version> {
        // Resolved through this store's scoped engine, never a default log store.
        deltalake::logstore::get_latest_version(self, version).await
    }

    fn object_store(&self, _: Option<Uuid>) -> ObjectStoreRef {
        self.prefixed_store.clone()
    }

    fn root_object_store(&self, _: Option<Uuid>) -> ObjectStoreRef {
        self.root_store.clone()
    }

    fn engine(&self, _: Option<Uuid>) -> Arc<dyn Engine> {
        self.engine.clone()
    }

    fn config(&self) -> &LogStoreConfig {
        &self.config
    }
}

/// DataFusion registry that resolves only the managed bucket and ignores registrations.
#[derive(Debug)]
pub(super) struct ScopedObjectStoreRegistry {
    pub(super) bucket: String,
    pub(super) store: Arc<dyn ObjectStore>,
}

impl ObjectStoreRegistry for ScopedObjectStoreRegistry {
    fn register_store(&self, _: &Url, _: Arc<dyn ObjectStore>) -> Option<Arc<dyn ObjectStore>> {
        None
    }

    fn get_store(&self, url: &Url) -> DataFusionResult<Arc<dyn ObjectStore>> {
        if url.scheme() == "s3"
            && url.host_str() == Some(self.bucket.as_str())
            && url.port().is_none()
            && url.username().is_empty()
            && url.password().is_none()
        {
            Ok(Arc::clone(&self.store))
        } else {
            // Probes may be speculative, so the latch is left alone; the sentinel travels in
            // the error chain instead.
            Err(DataFusionError::External(Box::new(
                ManagedStorageViolation::OutOfScope,
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use object_store::memory::InMemory;

    use super::super::guard::find_in_chain;
    use super::super::test_support::LoopbackListener;
    use super::*;

    fn registry() -> ScopedObjectStoreRegistry {
        ScopedObjectStoreRegistry {
            bucket: "managed".into(),
            store: Arc::new(InMemory::new()),
        }
    }

    #[test]
    fn registry_matrix() {
        let registry = registry();
        for admitted in ["s3://managed", "s3://managed/any/path"] {
            let store = registry.get_store(&Url::parse(admitted).unwrap()).unwrap();
            assert!(Arc::ptr_eq(&store, &registry.store), "{admitted}");
        }
        for rejected in [
            "s3://other",
            "https://managed",
            "http://127.0.0.1:9000",
            "file:///",
            "s3://u@managed",
            "s3://managed:9000",
        ] {
            let error = registry
                .get_store(&Url::parse(rejected).unwrap())
                .unwrap_err();
            assert_eq!(
                find_in_chain::<ManagedStorageViolation>(&error),
                Some(&ManagedStorageViolation::OutOfScope),
                "{rejected}"
            );
        }
        let evil = Url::parse("https://evil.example").unwrap();
        assert!(registry
            .register_store(&evil, Arc::new(InMemory::new()))
            .is_none());
        let error = registry.get_store(&evil).unwrap_err();
        assert!(!error.to_string().contains("evil"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn log_store_contract() {
        let listener = LoopbackListener::start();
        let presigned = Url::parse(&format!(
            "http://{}/s.parquet?X-Amz-Signature=1",
            listener.address()
        ))
        .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async move {
            let latch = Arc::new(ViolationLatch::default());
            let scope = Arc::new(ManagedScope {
                bucket: "managed".into(),
                table_root: "org/workspace/t".into(),
                latch: Arc::clone(&latch),
            });
            let store = ScopedLogStore::try_new(
                Arc::new(InMemory::new()),
                &Url::parse("s3://managed/org/workspace/t").unwrap(),
                scope,
            )
            .unwrap();
            for result in [
                store
                    .write_commit_entry(0, CommitOrBytes::LogBytes(Bytes::new()), Uuid::nil())
                    .await,
                store
                    .abort_commit_entry(0, CommitOrBytes::LogBytes(Bytes::new()), Uuid::nil())
                    .await,
            ] {
                let error = result.unwrap_err();
                assert_eq!(
                    find_in_chain::<ManagedStorageViolation>(&error),
                    Some(&ManagedStorageViolation::ReadOnly)
                );
            }
            assert_eq!(latch.any(), Some(ManagedStorageViolation::ReadOnly));
            assert!(Arc::ptr_eq(&store.engine(None), &store.engine(None)));

            let storage = store.engine(None).storage_handler();
            let violation = tokio::task::spawn_blocking(move || {
                storage
                    .read_files(vec![(presigned, None)])
                    .err()
                    .and_then(|error| find_in_chain::<ManagedStorageViolation>(&error).copied())
            })
            .await
            .unwrap();
            assert_eq!(violation, Some(ManagedStorageViolation::OutOfScope));
            assert!(latch.out_of_scope());
        })
        .await
        .expect("log store contract exceeded its watchdog");
        assert_eq!(listener.hits(), 0);
    }
}
