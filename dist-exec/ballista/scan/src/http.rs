use std::error::Error;
use std::future::{Future, poll_fn};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamDecoder;
use arrow::ipc::{MessageHeader, MetadataVersion, root_as_message};
use axon_scan_leaf::BATCH_ROWS;
use axon_scan_task::ScanTask;
use axon_scan_task::stream::{
    BATCH, CONTENT_TYPE, FAILURE, Failure, FailureCode, Identity, MAX_FRAME_BYTES, MAX_ROW_GROUPS,
    Metrics, PATH, Request as ScanRequest, SCHEMA, SUCCESS, Success,
};
use bytes::{Buf, Bytes};
use futures::stream::{self, BoxStream};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper::header::{
    CONNECTION, CONTENT_ENCODING, CONTENT_TYPE as CONTENT_TYPE_HEADER, HOST, HeaderValue,
};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until, timeout_at};

use crate::guest::Gate;
use crate::{ScanAttempt, ScanError, ScanRunner};

const MAX_REQUEST: usize = 1 << 20;
const MAX_CONTROL: usize = 1024;
const MAX_HTTP_BUFFER: usize = 64 << 10;
const BUSY_DELAY: Duration = Duration::from_secs(1);
const TRANSIENT_DELAY: Duration = Duration::from_millis(200);
// Allow for connection setup, the gate debit, admission, and ordinary I/O latency.
// This is a judgment, not a slot-release guarantee: before sending a reply the
// Worker can still hold its 120-second admission lease.
const SEND_MARGIN: Duration = Duration::from_secs(30);
const IPC_END: [u8; 8] = [255, 255, 255, 255, 0, 0, 0, 0];

type ScanResult<T> = Result<T, ScanError>;
type RecordMetrics = dyn Fn(&Identity, Metrics) + Send + Sync;

/// A query-scoped runner for the private scan Worker. An explicit busy refusal
/// waits for admission within the current attempt. Ballista owns task retries.
pub struct HttpScanRunner {
    target: Target,
    deadline: Instant,
    record_metrics: Arc<RecordMetrics>,
}

enum Target {
    Loopback(SocketAddr, HeaderValue),
    Gate(Arc<Gate>),
}

impl HttpScanRunner {
    pub fn new(
        worker: SocketAddr,
        secret: &str,
        deadline: Instant,
        record_metrics: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
    ) -> ScanResult<Self> {
        if !worker.ip().is_loopback() || worker.port() == 0 || secret.is_empty() {
            return Err(ScanError::Terminal);
        }
        let mut secret = HeaderValue::from_str(secret).map_err(|_| ScanError::Terminal)?;
        secret.set_sensitive(true);
        Ok(Self {
            target: Target::Loopback(worker, secret),
            deadline,
            record_metrics: Arc::new(record_metrics),
        })
    }

    pub(crate) fn through_guest_gate(
        gate: Arc<Gate>,
        record_metrics: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
    ) -> Self {
        Self {
            deadline: gate.deadline,
            target: Target::Gate(gate),
            record_metrics: Arc::new(record_metrics),
        }
    }

    fn remaining_ms(&self) -> ScanResult<u64> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        let millis = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX);
        if millis == 0 {
            return Err(ScanError::Terminal);
        }
        Ok(millis)
    }
}

#[async_trait::async_trait]
impl ScanRunner for HttpScanRunner {
    fn deadline(&self) -> Option<Instant> {
        Some(self.deadline)
    }

    async fn scan(
        &self,
        attempt: ScanAttempt,
        task: ScanTask,
        schema: SchemaRef,
    ) -> ScanResult<BoxStream<'static, ScanResult<RecordBatch>>> {
        let open = timeout_at(self.deadline, self.open(attempt, task, schema));
        let result = match &self.target {
            Target::Gate(gate) => {
                let mut stopped = gate.stopped.subscribe();
                tokio::select! {
                    biased;
                    _ = stopped.wait_for(Option::is_some) => return Err(ScanError::Terminal),
                    result = open => result,
                }
            }
            Target::Loopback(..) => open.await,
        }
        .map_err(|_| ScanError::Terminal)?;
        delay_transient(self.deadline, result).await
    }
}

impl HttpScanRunner {
    async fn open(
        &self,
        attempt: ScanAttempt,
        task: ScanTask,
        schema: SchemaRef,
    ) -> ScanResult<BoxStream<'static, ScanResult<RecordBatch>>> {
        let identity = wire_identity(attempt)?;
        let (files, rows_only, output_bytes) = match &task {
            ScanTask::V1(task) => (
                &task.files,
                task.aggregate.is_none(),
                task.limits.max_output_bytes,
            ),
            ScanTask::V2(task) => (
                &task.files,
                task.aggregate.is_none() && task.output_partitioning.is_none(),
                task.limits.max_output_bytes,
            ),
        };
        let group_count: usize = files.iter().map(|file| file.row_groups.len()).sum();
        if task.attempt() != identity.task_attempt
            || !rows_only
            || group_count > MAX_ROW_GROUPS
            || task.validate().is_err()
        {
            return Err(ScanError::Terminal);
        }

        let mut request = ScanRequest {
            identity: identity.clone(),
            remaining_ms: self.remaining_ms()?,
            task,
        };
        // Check the body before dialing. Re-encode the remaining allowance
        // immediately before sending so connection setup consumes its time.
        let mut body = RequestBody(Vec::new());
        encode_request(&request, &mut body)?;

        let mut busy_waits = [1, 2, 4].into_iter();
        let (parts, body) = loop {
            let (parts, mut response) = self.request_once(&mut request, &mut body).await?;
            if parts.headers.contains_key(CONTENT_ENCODING) {
                return Err(ScanError::Terminal);
            }
            match parts.status {
                StatusCode::SERVICE_UNAVAILABLE => {
                    match response.control_code().await?.as_deref() {
                        Some("busy")
                            if matches!(self.target, Target::Loopback(..))
                                || parts
                                    .headers
                                    .get("x-axon-debited")
                                    .is_some_and(|value| value == "1") => {}
                        Some("stopped" | "stop_unknown") => {
                            if let Target::Gate(gate) = &self.target {
                                gate.reject("guest_scan_stopped");
                            }
                            return Err(ScanError::Terminal);
                        }
                        _ => return Err(ScanError::Terminal),
                    }
                    drop(response);
                    let delay = if let Target::Gate(gate) = &self.target {
                        let secs = busy_waits
                            .next()
                            .filter(|_| gate.scan_sends(&identity) < 4)
                            .ok_or_else(|| {
                                gate.reject("guest_scan_retries_exhausted");
                                ScanError::Terminal
                            })?;
                        Duration::from_secs(secs)
                    } else {
                        BUSY_DELAY
                    };
                    sleep(delay).await;
                }
                StatusCode::BAD_GATEWAY if matches!(self.target, Target::Gate(_)) => {
                    return Err(ScanError::Transient);
                }
                StatusCode::CONFLICT => {
                    if let Target::Gate(gate) = &self.target {
                        gate.reject("guest_gate_conflict");
                    }
                    return Err(ScanError::Terminal);
                }
                StatusCode::UNPROCESSABLE_ENTITY if matches!(self.target, Target::Gate(_)) => {
                    if response.control_code().await?.as_deref() == Some("limit_exceeded")
                        && let Target::Gate(gate) = &self.target
                    {
                        gate.reject("guest_scan_worker_limit");
                    }
                    return Err(ScanError::Terminal);
                }
                StatusCode::OK => break (parts, response),
                _ => return Err(ScanError::Terminal),
            }
        };
        let mut content_types = parts.headers.get_all(CONTENT_TYPE_HEADER).iter();
        if content_types
            .next()
            .is_none_or(|value| value != CONTENT_TYPE)
            || content_types.next().is_some()
        {
            return Err(ScanError::Terminal);
        }
        let mut scan = Frames {
            body,
            identity,
            schema,
            remaining: output_bytes,
            rows: 0,
            batches: 0,
            record_metrics: self.record_metrics.clone(),
            gate: match &self.target {
                Target::Gate(gate) => Some(gate.clone()),
                Target::Loopback(..) => None,
            },
        };
        let (kind, size) = scan.body.header().await?;
        if kind != SCHEMA {
            return Err(ScanError::Terminal);
        }
        scan.read_ipc(size, false).await?;
        Ok(Box::pin(stream::try_unfold(scan, |mut scan| async move {
            match scan.next_batch().await {
                Ok(batch) => Ok(batch.map(|batch| (batch, scan))),
                Err(error) => {
                    let deadline = scan.body.deadline;
                    drop(scan);
                    delay_transient(deadline, Err(error)).await
                }
            }
        })))
    }

    async fn request_once(
        &self,
        request: &mut ScanRequest,
        body: &mut RequestBody,
    ) -> ScanResult<(hyper::http::response::Parts, Body)> {
        request.remaining_ms = self.remaining_ms()?;
        if let Target::Gate(gate) = &self.target {
            gate.charge_scan(&request.identity)
                .map_err(|_| ScanError::Terminal)?;
        }
        let deadline = self.deadline;
        let budget = Duration::from_millis(request.task.deadline_ms()).saturating_add(SEND_MARGIN);
        let now = Instant::now();
        let cutoff = now + budget.min(deadline.saturating_duration_since(now));
        let tcp = wait_for_scan_io(deadline, cutoff, async {
            match &self.target {
                Target::Loopback(worker, _) => TcpStream::connect(worker).await,
                Target::Gate(gate) => gate.connect().await,
            }
        })
        .await?
        .map_err(|_| ScanError::Transient)?;
        let (mut sender, connection) = wait_for_scan_io(
            deadline,
            cutoff,
            http1::Builder::new()
                .max_buf_size(MAX_HTTP_BUFFER)
                .handshake(TokioIo::new(tcp)),
        )
        .await?
        .map_err(transport_error)?;
        let connection = Connection::new(connection, deadline);

        #[cfg(test)]
        wait_for_scan_io(deadline, cutoff, crate::real_worker::before_send()).await?;
        request.remaining_ms = self.remaining_ms()?;
        encode_request(request, body)?;
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(PATH)
            .header(CONNECTION, "close")
            .header(CONTENT_TYPE_HEADER, "application/json")
            .header("accept", CONTENT_TYPE);
        match &self.target {
            Target::Loopback(worker, secret) => {
                builder = builder
                    .header(HOST, worker.to_string())
                    .header("x-leaf-shared-secret", secret.clone());
            }
            Target::Gate(gate) => {
                gate.authenticate(builder.headers_mut().ok_or(ScanError::Terminal)?);
            }
        }
        let request = builder
            .body(Full::new(Bytes::from(std::mem::take(&mut body.0))))
            .map_err(|_| ScanError::Terminal)?;
        let response = wait_for_scan_io(
            deadline,
            cutoff,
            connection.drive(send(&mut sender, request, deadline)),
        )
        .await??;
        let (parts, body) = response.into_parts();
        Ok((
            parts,
            Body {
                incoming: body,
                pending: Bytes::new(),
                deadline,
                cutoff,
                connection,
            },
        ))
    }
}

fn wire_identity(attempt: ScanAttempt) -> ScanResult<Identity> {
    let identity = Identity {
        job: attempt.job,
        stage: attempt.stage.try_into().map_err(|_| ScanError::Terminal)?,
        stage_attempt: attempt
            .stage_attempt
            .try_into()
            .map_err(|_| ScanError::Terminal)?,
        task: attempt.task.try_into().map_err(|_| ScanError::Terminal)?,
        task_attempt: attempt.task_attempt,
        scan: attempt.scan,
        slice: attempt.slice.try_into().map_err(|_| ScanError::Terminal)?,
    };
    if !identity.valid() {
        return Err(ScanError::Terminal);
    }
    Ok(identity)
}

pub(crate) fn preflight_request(task: &ScanTask) -> ScanResult<()> {
    // Leave room for the real attempt identity and relative deadline, which do
    // not exist until dispatch. Their largest encodings use ASCII digits.
    let mut task = task.clone();
    task.set_attempt(u32::MAX);
    encode_request(
        &ScanRequest {
            identity: Identity {
                job: "x".repeat(128),
                stage: u32::MAX,
                stage_attempt: u32::MAX,
                task: u64::MAX,
                task_attempt: u32::MAX,
                scan: u64::MAX,
                slice: u32::MAX,
            },
            remaining_ms: u64::MAX,
            task,
        },
        &mut RequestBody(Vec::new()),
    )
}

struct RequestBody(Vec<u8>);

impl Write for RequestBody {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_REQUEST - self.0.len() {
            return Err(io::Error::other("scan request exceeds its byte limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode_request(request: &ScanRequest, body: &mut RequestBody) -> ScanResult<()> {
    body.0.clear();
    serde_json::to_writer(body, request).map_err(|_| ScanError::Terminal)
}

type HttpConnection = http1::Connection<TokioIo<TcpStream>, Full<Bytes>>;

struct Connection {
    io: Arc<Mutex<Option<Pin<Box<HttpConnection>>>>>,
    close_at_deadline: JoinHandle<()>,
}

impl Connection {
    fn new(connection: HttpConnection, deadline: Instant) -> Self {
        let io = Arc::new(Mutex::new(Some(Box::pin(connection))));
        let close = Arc::downgrade(&io);
        let close_at_deadline = tokio::spawn(async move {
            sleep_until(deadline).await;
            if let Some(io) = close.upgrade() {
                io.lock().unwrap().take();
            }
        });
        Self {
            io,
            close_at_deadline,
        }
    }

    async fn drive<F: Future>(&self, future: F) -> F::Output {
        let mut future = pin!(future);
        poll_fn(|cx| {
            if let Poll::Ready(output) = future.as_mut().poll(cx) {
                return Poll::Ready(output);
            }
            // Let Hyper drain ready socket data before treating a late body poll
            // as a wait. Its body channel can hold only one HTTP chunk.
            let mut io = self.io.lock().unwrap();
            if let Some(connection) = io.as_mut()
                && connection.as_mut().poll(cx).is_ready()
            {
                io.take();
            }
            future.as_mut().poll(cx)
        })
        .await
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.close_at_deadline.abort();
    }
}

async fn wait_for_scan_io<T>(
    deadline: Instant,
    cutoff: Instant,
    io: impl Future<Output = T>,
) -> ScanResult<T> {
    check_deadline(deadline)?;
    // Tokio polls the I/O first, even if the send cutoff has passed.
    let result = timeout_at(cutoff, io).await;
    check_deadline(deadline)?;
    result.map_err(|_| ScanError::Transient)
}

async fn send(
    sender: &mut http1::SendRequest<Full<Bytes>>,
    request: Request<Full<Bytes>>,
    deadline: Instant,
) -> ScanResult<Response<Incoming>> {
    check_deadline(deadline)?;
    let result = sender.send_request(request).await;
    check_deadline(deadline)?;
    result.map_err(transport_error)
}

fn check_deadline(deadline: Instant) -> ScanResult<()> {
    if Instant::now() >= deadline {
        return Err(ScanError::Terminal);
    }
    Ok(())
}

async fn delay_transient<T>(deadline: Instant, result: ScanResult<T>) -> ScanResult<T> {
    if matches!(result, Err(ScanError::Transient)) {
        timeout_at(deadline, sleep(TRANSIENT_DELAY))
            .await
            .map_err(|_| ScanError::Terminal)?;
        check_deadline(deadline)?;
    }
    result
}

fn transport_error(error: hyper::Error) -> ScanError {
    if error.is_canceled() || error.is_incomplete_message() {
        return ScanError::Transient;
    }
    let mut source = error.source();
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<io::Error>() {
            return match io.kind() {
                io::ErrorKind::ConnectionAborted
                | io::ErrorKind::ConnectionRefused
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::BrokenPipe
                | io::ErrorKind::UnexpectedEof => ScanError::Transient,
                _ => ScanError::Terminal,
            };
        }
        source = cause.source();
    }
    ScanError::Terminal
}

struct Body {
    incoming: Incoming,
    pending: Bytes,
    deadline: Instant,
    cutoff: Instant,
    connection: Connection,
}

impl Body {
    fn check_deadline(&self) -> ScanResult<()> {
        check_deadline(self.deadline)
    }

    async fn available(&mut self) -> ScanResult<bool> {
        self.check_deadline()?;
        while self.pending.is_empty() {
            let next = wait_for_scan_io(
                self.deadline,
                self.cutoff,
                self.connection.drive(self.incoming.frame()),
            )
            .await?;
            let Some(frame) = next.transpose().map_err(transport_error)? else {
                return Ok(false);
            };
            self.pending = frame.into_data().map_err(|_| ScanError::Terminal)?;
        }
        Ok(true)
    }

    async fn read_exact(&mut self, mut bytes: &mut [u8]) -> ScanResult<()> {
        while !bytes.is_empty() {
            if !self.available().await? {
                return Err(ScanError::Transient);
            }
            let count = bytes.len().min(self.pending.len());
            bytes[..count].copy_from_slice(&self.pending[..count]);
            self.pending.advance(count);
            bytes = &mut bytes[count..];
        }
        Ok(())
    }

    async fn header(&mut self) -> ScanResult<(u8, usize)> {
        let mut header = [0; 5];
        self.read_exact(&mut header).await?;
        let [kind, a, b, c, d] = header;
        let size = u32::from_le_bytes([a, b, c, d]) as usize;
        let limit = match kind {
            SCHEMA | BATCH => MAX_FRAME_BYTES,
            SUCCESS | FAILURE => MAX_CONTROL,
            _ => return Err(ScanError::Terminal),
        };
        if size == 0 || size > limit {
            return Err(ScanError::Terminal);
        }
        Ok((kind, size))
    }

    async fn payload(&mut self, size: usize) -> ScanResult<Vec<u8>> {
        let mut bytes = vec![0; size];
        self.read_exact(&mut bytes).await?;
        Ok(bytes)
    }

    async fn eof(&mut self) -> ScanResult<()> {
        if self.available().await? {
            return Err(ScanError::Terminal);
        }
        Ok(())
    }

    async fn control_code(&mut self) -> ScanResult<Option<String>> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Refusal<'a> {
            error: &'a str,
        }

        let mut bytes = Vec::new();
        while self.available().await? {
            if self.pending.len() > MAX_CONTROL - bytes.len() {
                return Ok(None);
            }
            bytes.extend_from_slice(&self.pending);
            self.pending = Bytes::new();
        }
        Ok(serde_json::from_slice::<Refusal>(&bytes)
            .ok()
            .map(|reply| reply.error.to_owned()))
    }
}

struct Frames {
    body: Body,
    identity: Identity,
    schema: SchemaRef,
    remaining: u64,
    rows: u64,
    batches: u64,
    record_metrics: Arc<RecordMetrics>,
    gate: Option<Arc<Gate>>,
}

impl Frames {
    async fn next_batch(&mut self) -> ScanResult<Option<RecordBatch>> {
        let (kind, size) = self.body.header().await?;
        match kind {
            BATCH => {
                #[cfg(test)]
                let wire_size = size;
                let batch = self
                    .read_ipc(size, true)
                    .await?
                    .ok_or(ScanError::Terminal)?;
                self.rows = self
                    .rows
                    .checked_add(batch.num_rows() as u64)
                    .ok_or(ScanError::Terminal)?;
                self.batches = self.batches.checked_add(1).ok_or(ScanError::Terminal)?;
                #[cfg(test)]
                crate::real_worker::received_batch(&self.identity, wire_size);
                Ok(Some(batch))
            }
            SUCCESS => {
                let frame: Success = serde_json::from_slice(&self.body.payload(size).await?)
                    .map_err(|_| ScanError::Terminal)?;
                if frame.identity != self.identity
                    || frame.rows != self.rows
                    || frame.batches != self.batches
                {
                    return Err(ScanError::Terminal);
                }
                self.body.eof().await?;
                (self.record_metrics)(&self.identity, frame.metrics);
                Ok(None)
            }
            FAILURE => {
                let frame: Failure = serde_json::from_slice(&self.body.payload(size).await?)
                    .map_err(|_| ScanError::Terminal)?;
                if frame.identity != self.identity {
                    return Err(ScanError::Terminal);
                }
                if !self.body.pending.is_empty() {
                    return Err(ScanError::Terminal);
                }
                #[cfg(test)]
                crate::real_worker::received_failure(&self.identity, frame.code);
                (self.record_metrics)(&self.identity, frame.metrics);
                Err(match frame.code {
                    FailureCode::StorageUnavailable => ScanError::Transient,
                    code => {
                        if let Some(gate) = &self.gate {
                            match code {
                                FailureCode::LimitExceeded => {
                                    gate.reject("guest_scan_worker_limit");
                                }
                                FailureCode::Stopped | FailureCode::StopUnknown => {
                                    gate.reject("guest_scan_stopped");
                                }
                                _ => {}
                            }
                        }
                        ScanError::Terminal
                    }
                })
            }
            _ => Err(ScanError::Terminal),
        }
    }

    async fn read_ipc(&mut self, size: usize, batch: bool) -> ScanResult<Option<RecordBatch>> {
        self.remaining = self
            .remaining
            .checked_sub(size as u64 + 5)
            .ok_or(ScanError::Terminal)?;
        let payload = self.body.payload(size).await?;
        check_ipc_layout(&payload, batch)?;
        let mut buffer = Buffer::from_vec(payload);
        let mut decoder = StreamDecoder::new();
        let batch = decoder
            .decode(&mut buffer)
            .map_err(|_| ScanError::Terminal)?;
        if decoder.schema().as_ref() != Some(&self.schema)
            || batch.as_ref().is_some_and(|batch| batch.num_rows() == 0)
            || decoder
                .decode(&mut buffer)
                .map_err(|_| ScanError::Terminal)?
                .is_some()
            || !buffer.is_empty()
        {
            return Err(ScanError::Terminal);
        }
        decoder.finish().map_err(|_| ScanError::Terminal)?;
        self.body.check_deadline()?;
        Ok(batch)
    }
}

/// Check the inner message lengths and prohibit compression before handing
/// the payload to Arrow. The outer frame cap alone cannot bound allocations
/// from declared IPC message sizes or compressed buffers.
fn check_ipc_layout(mut bytes: &[u8], expect_batch: bool) -> ScanResult<()> {
    let mut schema = false;
    let mut batch = false;
    while bytes != IPC_END {
        let (header, rest) = bytes.split_at_checked(8).ok_or(ScanError::Terminal)?;
        let [255, 255, 255, 255, a, b, c, d] = header else {
            return Err(ScanError::Terminal);
        };
        let len = u32::from_le_bytes([*a, *b, *c, *d]) as usize;
        let (metadata, rest) = rest.split_at_checked(len).ok_or(ScanError::Terminal)?;
        let message = root_as_message(metadata).map_err(|_| ScanError::Terminal)?;
        if message.version() != MetadataVersion::V5 {
            return Err(ScanError::Terminal);
        }
        let len = usize::try_from(message.bodyLength()).map_err(|_| ScanError::Terminal)?;
        let (_, rest) = rest.split_at_checked(len).ok_or(ScanError::Terminal)?;
        bytes = rest;
        match message.header_type() {
            MessageHeader::Schema if !schema && len == 0 => schema = true,
            MessageHeader::DictionaryBatch if schema && !batch && expect_batch => {
                if message
                    .header_as_dictionary_batch()
                    .and_then(|dict| dict.data())
                    .is_none_or(|data| data.compression().is_some())
                {
                    return Err(ScanError::Terminal);
                }
            }
            MessageHeader::RecordBatch if schema && !batch && expect_batch => {
                if message.header_as_record_batch().is_none_or(|data| {
                    data.compression().is_some()
                        || !(1..=BATCH_ROWS as i64).contains(&data.length())
                }) {
                    return Err(ScanError::Terminal);
                }
                batch = true;
            }
            _ => return Err(ScanError::Terminal),
        }
    }
    if !schema || batch != expect_batch {
        return Err(ScanError::Terminal);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn closed_connection_before_send_is_transient_unless_expired() {
        for (deadline, expected) in [
            (
                Instant::now() + Duration::from_secs(5),
                ScanError::Transient,
            ),
            (Instant::now() - Duration::from_secs(1), ScanError::Terminal),
        ] {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let stream = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            drop(listener.accept().await.unwrap());
            let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.unwrap();
            let _ = tokio::spawn(connection).await.unwrap();
            let request = || Request::post(PATH).body(Full::new(Bytes::new())).unwrap();
            assert!(
                sender
                    .send_request(request())
                    .await
                    .unwrap_err()
                    .is_canceled()
            );
            assert_eq!(
                send(&mut sender, request(), deadline).await.unwrap_err(),
                expected
            );
        }
    }
}
