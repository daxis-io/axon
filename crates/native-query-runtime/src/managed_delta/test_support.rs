//! Hermetic fixtures for the managed executor tests.

use std::fmt;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};

/// A loopback HTTP endpoint that counts connections and answers each with an empty 404.
///
/// It must answer, because Delta Kernel's presigned-URL client has no timeout.
pub(super) struct LoopbackListener {
    address: SocketAddr,
    hits: Arc<AtomicUsize>,
}

impl LoopbackListener {
    pub(super) fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        let address = listener.local_addr().expect("loopback listener address");
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&hits);
        std::thread::spawn(move || {
            for connection in listener.incoming() {
                let Ok(mut connection) = connection else {
                    continue;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                let _ = connection.set_read_timeout(Some(Duration::from_secs(1)));
                let mut request = [0_u8; 4096];
                let _ = connection.read(&mut request);
                let _ = connection.write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        });
        Self { address, hits }
    }

    pub(super) fn address(&self) -> SocketAddr {
        self.address
    }

    pub(super) fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

/// Runs `body` on its own thread and fails the test if it takes longer than 20 seconds.
pub(super) fn with_watchdog<T: Send + 'static>(body: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(std::panic::catch_unwind(AssertUnwindSafe(body)));
    });
    match receiver.recv_timeout(Duration::from_secs(20)) {
        Ok(Ok(value)) => value,
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(_) => panic!("test exceeded its 20-second watchdog"),
    }
}

/// Whether an HTTP proxy could intercept loopback requests made by a stock reqwest client.
pub(super) fn proxy_configured() -> bool {
    [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some())
}

/// Seeds an in-memory store. Usable outside a Tokio runtime.
pub(super) fn memory_store(objects: Vec<(String, Vec<u8>)>) -> Arc<InMemory> {
    let store = Arc::new(InMemory::new());
    let seeded = Arc::clone(&store);
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("seeding runtime")
        .block_on(async move {
            for (path, data) in objects {
                seeded
                    .put(&Path::from(path), data.into())
                    .await
                    .expect("seed object");
            }
        });
    store
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Fault {
    None,
    WeakEtag,
    MissingEtag,
    RangeMismatch,
    SizeMismatch,
    LongBody,
    ShortBody,
    StallHead,
    StallBody,
    /// `list`, `list_with_offset` and `list_with_delimiter` never answer.
    StallList,
    /// After answering a HEAD, rewrites the object with different bytes of the same size.
    SwapAfterHead,
    /// A payload GET of a `.parquet` object fails with an untyped transport error.
    FailParquetGet,
    /// A payload GET of a `.parquet` object streams half its body, then a transport error.
    FailParquetBody,
    /// `list` and `list_with_offset` panic with a message that quotes a credential.
    PanicOnList,
}

pub(super) const PANIC_SECRET: &str = "secret-example-7";

/// Delegates to an in-memory store, counting every call and injecting one response fault.
#[derive(Debug)]
pub(super) struct FaultStore {
    inner: Arc<InMemory>,
    fault: Fault,
    calls: AtomicUsize,
    payload_gets: AtomicUsize,
    payload_if_match: Mutex<Vec<Option<String>>>,
}

impl FaultStore {
    pub(super) fn new(inner: Arc<InMemory>, fault: Fault) -> Self {
        Self {
            inner,
            fault,
            calls: AtomicUsize::new(0),
            payload_gets: AtomicUsize::new(0),
            payload_if_match: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub(super) fn payload_gets(&self) -> usize {
        self.payload_gets.load(Ordering::SeqCst)
    }

    /// The `if_match` precondition of every payload GET, in order.
    pub(super) fn payload_if_match(&self) -> Vec<Option<String>> {
        self.payload_if_match.lock().unwrap().clone()
    }

    fn called(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    fn list_fault(&self) -> Option<BoxStream<'static, Result<ObjectMeta>>> {
        match self.fault {
            Fault::StallList => Some(stream::pending().boxed()),
            Fault::PanicOnList => panic!("{PANIC_SECRET} appeared in a panic message"),
            _ => None,
        }
    }
}

fn transport_error() -> object_store::Error {
    object_store::Error::Generic {
        store: "fault-injecting test store",
        source: "connection reset by peer".into(),
    }
}

fn is_parquet(location: &Path) -> bool {
    location.as_ref().ends_with(".parquet")
}

impl fmt::Display for FaultStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("fault-injecting test store")
    }
}

fn single_chunk(data: Vec<u8>) -> GetResultPayload {
    GetResultPayload::Stream(stream::once(async move { Ok(Bytes::from(data)) }).boxed())
}

#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.called();
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.called();
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.called();
        let head = options.head;
        if !head {
            self.payload_gets.fetch_add(1, Ordering::SeqCst);
            self.payload_if_match
                .lock()
                .unwrap()
                .push(options.if_match.clone());
            if self.fault == Fault::FailParquetGet && is_parquet(location) {
                return Err(transport_error());
            }
        }
        if head && self.fault == Fault::StallHead {
            std::future::pending::<()>().await;
        }
        let mut result = self.inner.get_opts(location, options).await?;
        if head && self.fault == Fault::SwapAfterHead {
            let swapped = vec![b'!'; result.meta.size as usize];
            self.inner.put(location, swapped.into()).await?;
        }
        if !head && self.fault == Fault::FailParquetBody && is_parquet(location) {
            let GetResultPayload::Stream(body) = result.payload else {
                panic!("in-memory payloads are streams");
            };
            let mut data = body.try_collect::<Vec<Bytes>>().await?.concat();
            data.truncate(data.len() / 2);
            result.payload = GetResultPayload::Stream(
                stream::iter([Ok(Bytes::from(data)), Err(transport_error())]).boxed(),
            );
            return Ok(result);
        }
        match (self.fault, head) {
            (Fault::WeakEtag, true) => result.meta.e_tag = Some("W/\"weak\"".into()),
            (Fault::MissingEtag, true) => result.meta.e_tag = None,
            (Fault::RangeMismatch, false) => {
                result.range = result.range.start + 1..result.range.end + 1;
            }
            (Fault::SizeMismatch, false) => result.meta.size += 1,
            (Fault::LongBody | Fault::ShortBody, false) => {
                let payload = std::mem::replace(&mut result.payload, single_chunk(Vec::new()));
                let GetResultPayload::Stream(body) = payload else {
                    panic!("in-memory payloads are streams");
                };
                let mut data = body.try_collect::<Vec<Bytes>>().await?.concat();
                if self.fault == Fault::LongBody {
                    let extra = vec![b'x'; 4096];
                    result.payload = GetResultPayload::Stream(
                        stream::iter([Ok(Bytes::from(data)), Ok(Bytes::from(extra))]).boxed(),
                    );
                } else {
                    data.pop();
                    result.payload = single_chunk(data);
                }
            }
            (Fault::StallBody, false) => {
                result.payload = GetResultPayload::Stream(stream::pending().boxed());
            }
            _ => {}
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.called();
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.called();
        self.list_fault().unwrap_or_else(|| self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.called();
        self.list_fault()
            .unwrap_or_else(|| self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.called();
        if self.fault == Fault::StallList {
            return std::future::pending().await;
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.called();
        self.inner.copy_opts(from, to, options).await
    }
}
