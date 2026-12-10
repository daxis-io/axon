//! Delta Kernel engine whose storage, JSON and Parquet handlers admit only table-scoped URLs.
//!
//! The stock default handlers fetch any `http(s)` URL that looks presigned with a fresh reqwest
//! client, bypassing the metered store. Every URL is therefore checked here before delegation, and
//! only `s3://<bucket>/<table root>/...` URLs without a query can reach the inner handlers.

use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::engine::default::executor::tokio::{
    TokioBackgroundExecutor, TokioMultiThreadExecutor,
};
use delta_kernel::engine::default::DefaultEngineBuilder;
use delta_kernel::schema::SchemaRef;
use delta_kernel::{
    DeltaResult, Engine, EngineData, EvaluationHandler, FileDataReadResultIterator, FileMeta,
    FileSlice, FilteredEngineData, JsonHandler, ParquetFooter, ParquetHandler, PredicateRef,
    StorageHandler,
};
use object_store::{path::Path, ObjectStore};
use query_contract::{QueryError, QueryErrorCode};
use tokio::runtime::{Handle, RuntimeFlavor};
use url::Url;

use super::guard::{ManagedStorageViolation, ViolationLatch};
use crate::runtime_target;

/// The one bucket and table directory a managed request may touch.
pub(super) struct ManagedScope {
    pub(super) bucket: String,
    pub(super) table_root: Path,
    pub(super) latch: Arc<ViolationLatch>,
}

impl ManagedScope {
    /// Whether `url` names an object inside the table root.
    ///
    /// Delta Kernel derives object keys in two ways (`Path::from` for whole-file reads and
    /// `Path::from_url_path` for listing, JSON, Parquet and footer reads), so both derivations
    /// must stay inside the table root.
    pub(super) fn admits(&self, url: &Url) -> bool {
        url.scheme() == "s3"
            && url.host_str() == Some(self.bucket.as_str())
            && url.port().is_none()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && Path::from_url_path(url.path())
                .is_ok_and(|path| path.prefix_matches(&self.table_root))
            && Path::from(url.path()).prefix_matches(&self.table_root)
    }

    pub(super) fn check(&self, url: &Url) -> DeltaResult<()> {
        if self.admits(url) {
            Ok(())
        } else {
            Err(delta_kernel::Error::generic_err(
                self.latch.trip(ManagedStorageViolation::OutOfScope),
            ))
        }
    }

    pub(super) fn read_only(&self) -> delta_kernel::Error {
        delta_kernel::Error::generic_err(self.latch.trip(ManagedStorageViolation::ReadOnly))
    }
}

// Delegated calls keep their errors untouched: delta-rs relies on `FileNotFound` passing through
// when `_last_checkpoint` is absent.

pub(super) struct ScopedStorageHandler {
    inner: Arc<dyn StorageHandler>,
    scope: Arc<ManagedScope>,
}

impl StorageHandler for ScopedStorageHandler {
    fn list_from(
        &self,
        path: &Url,
    ) -> DeltaResult<Box<dyn Iterator<Item = DeltaResult<FileMeta>>>> {
        self.scope.check(path)?;
        let scope = Arc::clone(&self.scope);
        let listed = self.inner.list_from(path)?;
        Ok(Box::new(listed.map(move |item| {
            item.and_then(|meta| scope.check(&meta.location).map(|()| meta))
        })))
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> DeltaResult<Box<dyn Iterator<Item = DeltaResult<Bytes>>>> {
        for (url, _) in &files {
            self.scope.check(url)?;
        }
        self.inner.read_files(files)
    }

    fn copy_atomic(&self, _: &Url, _: &Url) -> DeltaResult<()> {
        Err(self.scope.read_only())
    }

    fn put(&self, _: &Url, _: Bytes, _: bool) -> DeltaResult<()> {
        Err(self.scope.read_only())
    }

    fn head(&self, path: &Url) -> DeltaResult<FileMeta> {
        self.scope.check(path)?;
        self.inner.head(path)
    }
}

pub(super) struct ScopedJsonHandler {
    inner: Arc<dyn JsonHandler>,
    scope: Arc<ManagedScope>,
}

impl JsonHandler for ScopedJsonHandler {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> DeltaResult<Box<dyn EngineData>> {
        self.inner.parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> DeltaResult<FileDataReadResultIterator> {
        for file in files {
            self.scope.check(&file.location)?;
        }
        self.inner
            .read_json_files(files, physical_schema, predicate)
    }

    fn write_json_file(
        &self,
        _: &Url,
        _: Box<dyn Iterator<Item = DeltaResult<FilteredEngineData>> + Send + '_>,
        _: bool,
    ) -> DeltaResult<()> {
        Err(self.scope.read_only())
    }
}

pub(super) struct ScopedParquetHandler {
    inner: Arc<dyn ParquetHandler>,
    scope: Arc<ManagedScope>,
}

impl ParquetHandler for ScopedParquetHandler {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> DeltaResult<FileDataReadResultIterator> {
        // The default handler picks its fetch path from the first file alone, so every file
        // is checked.
        for file in files {
            self.scope.check(&file.location)?;
        }
        self.inner
            .read_parquet_files(files, physical_schema, predicate)
    }

    fn write_parquet_file(
        &self,
        _: Url,
        _: Box<dyn Iterator<Item = DeltaResult<Box<dyn EngineData>>> + Send>,
    ) -> DeltaResult<()> {
        Err(self.scope.read_only())
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> DeltaResult<ParquetFooter> {
        self.scope.check(&file.location)?;
        self.inner.read_parquet_footer(file)
    }
}

pub(super) struct ScopedEngine {
    inner: Arc<dyn Engine>,
    storage: Arc<ScopedStorageHandler>,
    json: Arc<ScopedJsonHandler>,
    parquet: Arc<ScopedParquetHandler>,
}

impl ScopedEngine {
    pub(super) fn new(inner: Arc<dyn Engine>, scope: Arc<ManagedScope>) -> Self {
        Self {
            storage: Arc::new(ScopedStorageHandler {
                inner: inner.storage_handler(),
                scope: Arc::clone(&scope),
            }),
            json: Arc::new(ScopedJsonHandler {
                inner: inner.json_handler(),
                scope: Arc::clone(&scope),
            }),
            parquet: Arc::new(ScopedParquetHandler {
                inner: inner.parquet_handler(),
                scope,
            }),
            inner,
        }
    }
}

impl Engine for ScopedEngine {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.inner.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        self.storage.clone()
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.json.clone()
    }

    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        self.parquet.clone()
    }
}

/// Builds the default kernel engine over the metered root store, wrapped in the scope checks.
pub(super) fn scoped_default_engine(
    root: Arc<dyn ObjectStore>,
    scope: Arc<ManagedScope>,
) -> Result<Arc<dyn Engine>, QueryError> {
    let handle = Handle::try_current()
        .map_err(|_| execution_failed("managed Delta executor requires a Tokio runtime"))?;
    let engine: Arc<dyn Engine> = match handle.runtime_flavor() {
        RuntimeFlavor::MultiThread => Arc::new(
            DefaultEngineBuilder::new(root)
                .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(handle)))
                .build(),
        ),
        RuntimeFlavor::CurrentThread => Arc::new(
            DefaultEngineBuilder::new(root)
                .with_task_executor(Arc::new(TokioBackgroundExecutor::new()))
                .build(),
        ),
        _ => return Err(execution_failed("unsupported Tokio runtime flavor")),
    };
    Ok(Arc::new(ScopedEngine::new(engine, scope)))
}

fn execution_failed(message: &str) -> QueryError {
    QueryError::new(QueryErrorCode::ExecutionFailed, message, runtime_target())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use delta_kernel::engine::arrow_expression::ArrowEvaluationHandler;
    use delta_kernel::schema::{DataType, StructField, StructType};

    use super::super::guard::find_in_chain;
    use super::*;

    const ROOT: &str = "s3://managed/org/workspace/t";

    fn scope() -> Arc<ManagedScope> {
        Arc::new(ManagedScope {
            bucket: "managed".into(),
            table_root: Path::from("org/workspace/t"),
            latch: Arc::new(ViolationLatch::default()),
        })
    }

    fn url(value: &str) -> Url {
        Url::parse(value).unwrap()
    }

    fn file(value: &str) -> FileMeta {
        FileMeta {
            location: url(value),
            last_modified: 0,
            size: 1,
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(StructType::try_new([StructField::nullable("x", DataType::LONG)]).unwrap())
    }

    #[test]
    fn scope_admits_matrix() {
        let scope = scope();
        for admitted in [
            ROOT.to_owned(),
            format!("{ROOT}/"),
            format!("{ROOT}/_delta_log/"),
            format!("{ROOT}/_delta_log/00000000000000000000"),
            format!("{ROOT}/_delta_log/00000000000000000000.json"),
            format!("{ROOT}/_delta_log/_last_checkpoint"),
            format!("{ROOT}/_delta_log/_sidecars/a.parquet"),
            format!("{ROOT}/_delta_log/stray%20file.tmp"),
            format!("{ROOT}/_delta_log/x%2Fy"),
        ] {
            assert!(scope.admits(&url(&admitted)), "{admitted} must be admitted");
        }
        for rejected in [
            "https://evil.example/s.parquet?X-Amz-Signature=x",
            "http://127.0.0.1:9/s?sp=1",
            "s3://other/org/workspace/t/x",
            "s3://managed/org/workspace/other/x",
            "s3://managed/org/workspace/t2/x",
            "s3://managed/org/workspace/t/x?versionId=1",
            "s3://managed/org/workspace/t/x?",
            "s3://managed/org/workspace/t/x#f",
            "s3://u:p@managed/org/workspace/t/x",
            "s3://managed:9000/org/workspace/t/x",
            "s3://MANAGED/org/workspace/t/x",
            "file:///etc/passwd",
            "s3://managed/org/workspace/t/a%2F..%2F..%2Fother",
            "s3://managed/org/workspace/t/%2e%2e/x",
            "s3://managed/org/workspace%2Ft/x",
            "s3://managed/org/workspace",
        ] {
            assert!(!scope.admits(&url(rejected)), "{rejected} must be rejected");
        }
        // The dual rule: one key derivation alone would admit this URL.
        let encoded = url("s3://managed/org/workspace%2Ft/x");
        assert!(Path::from_url_path(encoded.path())
            .unwrap()
            .prefix_matches(&scope.table_root));
        assert!(!Path::from(encoded.path()).prefix_matches(&scope.table_root));
        assert!(
            !scope.latch.out_of_scope(),
            "admits must not trip the latch"
        );
    }

    #[derive(Default)]
    struct Tripwire {
        calls: Mutex<Vec<String>>,
        listed: Vec<Url>,
    }

    impl Tripwire {
        fn record(&self, call: String) {
            self.calls.lock().unwrap().push(call);
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl StorageHandler for Tripwire {
        fn list_from(
            &self,
            path: &Url,
        ) -> DeltaResult<Box<dyn Iterator<Item = DeltaResult<FileMeta>>>> {
            self.record(format!("list_from {path}"));
            let listed = self.listed.clone();
            Ok(Box::new(listed.into_iter().map(|location| {
                Ok(FileMeta {
                    location,
                    last_modified: 0,
                    size: 0,
                })
            })))
        }

        fn read_files(
            &self,
            files: Vec<FileSlice>,
        ) -> DeltaResult<Box<dyn Iterator<Item = DeltaResult<Bytes>>>> {
            let urls: Vec<_> = files.iter().map(|(url, _)| url.as_str()).collect();
            self.record(format!("read_files {}", urls.join(",")));
            Ok(Box::new(std::iter::empty()))
        }

        fn copy_atomic(&self, src: &Url, _: &Url) -> DeltaResult<()> {
            self.record(format!("copy_atomic {src}"));
            Ok(())
        }

        fn put(&self, path: &Url, _: Bytes, _: bool) -> DeltaResult<()> {
            self.record(format!("put {path}"));
            Ok(())
        }

        fn head(&self, path: &Url) -> DeltaResult<FileMeta> {
            self.record(format!("head {path}"));
            Ok(FileMeta {
                location: path.clone(),
                last_modified: 0,
                size: 0,
            })
        }
    }

    impl JsonHandler for Tripwire {
        fn parse_json(
            &self,
            _: Box<dyn EngineData>,
            _: SchemaRef,
        ) -> DeltaResult<Box<dyn EngineData>> {
            Err(delta_kernel::Error::generic("unused"))
        }

        fn read_json_files(
            &self,
            files: &[FileMeta],
            _: SchemaRef,
            _: Option<PredicateRef>,
        ) -> DeltaResult<FileDataReadResultIterator> {
            let urls: Vec<_> = files.iter().map(|file| file.location.as_str()).collect();
            self.record(format!("read_json_files {}", urls.join(",")));
            Ok(Box::new(std::iter::empty()))
        }

        fn write_json_file(
            &self,
            path: &Url,
            _: Box<dyn Iterator<Item = DeltaResult<FilteredEngineData>> + Send + '_>,
            _: bool,
        ) -> DeltaResult<()> {
            self.record(format!("write_json_file {path}"));
            Ok(())
        }
    }

    impl ParquetHandler for Tripwire {
        fn read_parquet_files(
            &self,
            files: &[FileMeta],
            _: SchemaRef,
            _: Option<PredicateRef>,
        ) -> DeltaResult<FileDataReadResultIterator> {
            let urls: Vec<_> = files.iter().map(|file| file.location.as_str()).collect();
            self.record(format!("read_parquet_files {}", urls.join(",")));
            Ok(Box::new(std::iter::empty()))
        }

        fn write_parquet_file(
            &self,
            location: Url,
            _: Box<dyn Iterator<Item = DeltaResult<Box<dyn EngineData>>> + Send>,
        ) -> DeltaResult<()> {
            self.record(format!("write_parquet_file {location}"));
            Ok(())
        }

        fn read_parquet_footer(&self, file: &FileMeta) -> DeltaResult<ParquetFooter> {
            self.record(format!("read_parquet_footer {}", file.location));
            Ok(ParquetFooter { schema: schema() })
        }
    }

    struct TripwireEngine(Arc<Tripwire>);

    impl Engine for TripwireEngine {
        fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
            Arc::new(ArrowEvaluationHandler)
        }

        fn storage_handler(&self) -> Arc<dyn StorageHandler> {
            self.0.clone()
        }

        fn json_handler(&self) -> Arc<dyn JsonHandler> {
            self.0.clone()
        }

        fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
            self.0.clone()
        }
    }

    fn scoped(tripwire: Tripwire) -> (Arc<Tripwire>, ScopedEngine, Arc<ManagedScope>) {
        let tripwire = Arc::new(tripwire);
        let scope = scope();
        let engine = ScopedEngine::new(
            Arc::new(TripwireEngine(Arc::clone(&tripwire))),
            Arc::clone(&scope),
        );
        (tripwire, engine, scope)
    }

    fn violation<T>(result: DeltaResult<T>) -> Option<ManagedStorageViolation> {
        match result {
            Ok(_) => None,
            Err(error) => find_in_chain::<ManagedStorageViolation>(&error).copied(),
        }
    }

    type Call = fn(&ScopedEngine, &str) -> Option<ManagedStorageViolation>;

    fn reads() -> [(&'static str, Call); 6] {
        [
            ("list_from", |engine, target| {
                violation(engine.storage_handler().list_from(&url(target)))
            }),
            ("read_files", |engine, target| {
                violation(
                    engine
                        .storage_handler()
                        .read_files(vec![(url(target), None)]),
                )
            }),
            ("head", |engine, target| {
                violation(engine.storage_handler().head(&url(target)))
            }),
            ("read_json_files", |engine, target| {
                violation(
                    engine
                        .json_handler()
                        .read_json_files(&[file(target)], schema(), None),
                )
            }),
            ("read_parquet_files", |engine, target| {
                violation(engine.parquet_handler().read_parquet_files(
                    &[file(target)],
                    schema(),
                    None,
                ))
            }),
            ("read_parquet_footer", |engine, target| {
                violation(engine.parquet_handler().read_parquet_footer(&file(target)))
            }),
        ]
    }

    #[test]
    fn scoped_engine_checks_before_delegation() {
        for (name, call) in reads() {
            for target in [
                "http://127.0.0.1:9/s.parquet?sp=1",
                "https://evil.example/s.parquet?X-Amz-Signature=x",
                "s3://managed/org/workspace/other/x.parquet",
                "s3://other/org/workspace/t/x.parquet",
            ] {
                let (tripwire, engine, scope) = scoped(Tripwire::default());
                assert_eq!(
                    call(&engine, target),
                    Some(ManagedStorageViolation::OutOfScope),
                    "{name} {target}"
                );
                assert!(tripwire.calls().is_empty(), "{name} delegated {target}");
                assert!(scope.latch.out_of_scope(), "{name} did not latch");
            }

            let (tripwire, engine, scope) = scoped(Tripwire::default());
            let inside = format!("{ROOT}/_delta_log/00000000000000000000.json");
            assert_eq!(call(&engine, &inside), None, "{name} refused {inside}");
            assert_eq!(tripwire.calls(), vec![format!("{name} {inside}")]);
            assert_eq!(scope.latch.any(), None);
        }
    }

    #[test]
    fn scoped_engine_refuses_mixed_batches_whole() {
        let inside = file(&format!("{ROOT}/_delta_log/_sidecars/a.parquet"));
        let presigned = file("http://127.0.0.1:9/s.parquet?sp=1");
        let (tripwire, engine, _) = scoped(Tripwire::default());
        let batch = [inside.clone(), presigned.clone()];
        assert!(violation(
            engine
                .parquet_handler()
                .read_parquet_files(&batch, schema(), None)
        )
        .is_some());
        assert!(violation(
            engine
                .json_handler()
                .read_json_files(&batch, schema(), None)
        )
        .is_some());
        assert!(violation(
            engine
                .storage_handler()
                .read_files(vec![(inside.location, None), (presigned.location, None)])
        )
        .is_some());
        assert!(tripwire.calls().is_empty());
    }

    #[test]
    fn scoped_engine_refuses_writes() {
        let (tripwire, engine, scope) = scoped(Tripwire::default());
        let inside = url(&format!("{ROOT}/_delta_log/00000000000000000001.json"));
        let read_only = Some(ManagedStorageViolation::ReadOnly);
        assert_eq!(
            violation(engine.storage_handler().copy_atomic(&inside, &inside)),
            read_only
        );
        assert_eq!(
            violation(engine.storage_handler().put(&inside, Bytes::new(), false)),
            read_only
        );
        assert_eq!(
            violation(engine.json_handler().write_json_file(
                &inside,
                Box::new(std::iter::empty()),
                false
            )),
            read_only
        );
        assert_eq!(
            violation(
                engine
                    .parquet_handler()
                    .write_parquet_file(inside.clone(), Box::new(std::iter::empty()))
            ),
            read_only
        );
        assert!(tripwire.calls().is_empty());
        assert_eq!(scope.latch.any(), read_only);
        assert!(!scope.latch.out_of_scope());
    }

    #[test]
    fn scoped_listing_refuses_out_of_scope_items() {
        let inside = url(&format!("{ROOT}/_delta_log/00000000000000000000.json"));
        let (tripwire, engine, scope) = scoped(Tripwire {
            listed: vec![
                inside.clone(),
                url("s3://other/org/workspace/t/_delta_log/00000000000000000001.json"),
            ],
            ..Default::default()
        });
        let listing = url(&format!("{ROOT}/_delta_log/"));
        let items: Vec<_> = engine
            .storage_handler()
            .list_from(&listing)
            .unwrap()
            .collect();
        assert_eq!(tripwire.calls(), vec![format!("list_from {listing}")]);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_ref().unwrap().location, inside);
        assert_eq!(
            violation(items.into_iter().nth(1).unwrap()),
            Some(ManagedStorageViolation::OutOfScope)
        );
        assert!(scope.latch.out_of_scope());
    }
}
