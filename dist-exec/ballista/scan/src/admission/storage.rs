use std::fmt;
use std::future::Future;
use std::sync::Arc;

use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use tokio::sync::{OwnedRwLockReadGuard, RwLock, watch};
use tokio::time::{Instant, timeout_at};

#[derive(Clone, Debug)]
pub(crate) struct PlanningBudget {
    pub(crate) deadline: Instant,
    stopped: watch::Sender<bool>,
    active: Arc<RwLock<()>>,
}

impl PlanningBudget {
    pub(crate) fn new(deadline: Instant) -> Self {
        Self {
            deadline,
            stopped: watch::channel(false).0,
            active: Arc::new(RwLock::new(())),
        }
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.stopped.subscribe()
    }

    pub(crate) fn stop(&self) {
        self.stopped.send_replace(true);
    }

    pub(super) async fn enter(&self) -> Result<OwnedRwLockReadGuard<()>> {
        let guard = self.active.clone().read_owned().await;
        if *self.stopped.borrow() {
            return Err(storage_error("planning cancelled"));
        }
        Ok(guard)
    }

    pub(crate) async fn drain(&self) {
        let _finished = self.active.write().await;
    }

    async fn run<T>(&self, future: impl Future<Output = Result<T>>) -> Result<T> {
        let mut stopped = self.subscribe();
        tokio::select! {
            biased;
            _ = stopped.wait_for(|stopped| *stopped) => Err(storage_error("planning cancelled")),
            result = timeout_at(self.deadline, future) => {
                result.map_err(|_| storage_error("planning deadline expired"))?
            }
        }
    }

    fn stream<T: Send + 'static>(
        &self,
        input: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        stream::try_unfold((input, self.clone()), |(mut input, budget)| async move {
            let item = budget.run(input.try_next()).await?;
            Ok(item.map(|item| (item, (input, budget))))
        })
        .boxed()
    }
}

#[derive(Debug)]
pub(super) struct PlanningStore {
    pub(super) inner: Arc<dyn ObjectStore>,
    pub(super) budget: PlanningBudget,
}

impl fmt::Display for PlanningStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("query planning storage")
    }
}

fn storage_error(message: &'static str) -> Error {
    Error::Generic {
        store: "query planning storage",
        source: std::io::Error::other(message).into(),
    }
}

fn read_only() -> Error {
    storage_error("query planning storage is read-only")
}

#[async_trait::async_trait]
impl ObjectStore for PlanningStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let result = self
            .budget
            .run(self.inner.get_opts(location, options))
            .await?;
        let (meta, range, attributes, extensions) = (
            result.meta.clone(),
            result.range.clone(),
            result.attributes.clone(),
            result.extensions.clone(),
        );
        Ok(GetResult {
            payload: GetResultPayload::Stream(self.budget.stream(result.into_stream())),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.budget.stream(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.budget
            .stream(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.budget
            .run(self.inner.list_with_delimiter(prefix))
            .await
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(read_only())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(read_only())
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Err(read_only()) }).boxed()
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(read_only())
    }
}
