use std::cell::Cell;
use std::future::{poll_fn, Future};
use std::io::Write;
use std::task::Poll;

use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema;
use axon_object_commit::synthetic;
use axon_scan_leaf::export::{output_schema, scan_rows, RowConsumer, WriteFuture};
use axon_scan_leaf::{Bytes, LeafError};
use axon_scan_task::location::TableRoot;
use axon_scan_task::stream::{
    Failure, FailureCode, Metrics, Request as StreamRequest, Success, BATCH, CONTENT_TYPE, FAILURE,
    MAX_FRAME_BYTES, MAX_ROW_GROUPS, SCHEMA, SUCCESS,
};
use axon_scan_task::{LeafErrorKindV1, LeafMetricsV1, ScanTask, TaskLimitsV2};
use futures::{lock::Mutex, stream};

use super::super::pure::{Permit, StreamStopChecks};
use super::{
    bump, error, Clock, Config, Counters, IoError, RangeFuture, RangeReader, StopAuthority,
    WallClock,
};
use std::ops::Range;
use std::rc::Rc;
use worker::{Bucket, Env, Response, Result};

const RELEASE_GRACE_MS: u64 = 250;

pub(super) struct Limits {
    pub(super) started: u64,
    pub(super) max_table_gets: u64,
}

pub(super) fn respond(
    json: &str,
    limits: Limits,
    env: &Env,
    config: Config,
    permit: Permit,
    counters: Rc<Counters>,
    stop: StopAuthority,
) -> Result<Response> {
    let Ok(StreamRequest {
        identity,
        remaining_ms,
        task,
    }) = serde_json::from_str(json)
    else {
        return error(400, "invalid_task_json");
    };
    if !identity.valid() || identity.task_attempt != task.attempt() {
        return error(400, "invalid_task_identity");
    }
    let mut task = match task {
        ScanTask::V1(task) => {
            let limits = TaskLimitsV2::from_v1(&task.limits, 1);
            task.into_v2(limits)
        }
        ScanTask::V2(task) => task,
    };
    let deadline = limits.started.saturating_add(
        remaining_ms
            .min(config.lease_ms)
            .min(task.limits.deadline_ms),
    );
    if WallClock.now_ms() >= deadline {
        return error(408, "deadline_exceeded");
    }
    if task.validate().is_err() || task.aggregate.is_some() || task.output_partitioning.is_some() {
        return error(400, "invalid_task");
    }
    if task.files.iter().map(|f| f.row_groups.len()).sum::<usize>() > MAX_ROW_GROUPS {
        return error(422, "limit_exceeded");
    }
    let root = TableRoot::parse(&task.table.root_uri).expect("validated task root");
    if !config.prefix.contains(&root) {
        return error(400, "invalid_task");
    }
    let Ok(bucket) = env.bucket("TABLES") else {
        return error(503, "invalid_config");
    };
    task.limits.max_buffered_bytes = task
        .limits
        .max_buffered_bytes
        .min(config.ceiling / config.concurrency as u64);
    let Ok(schema) = output_schema(&task) else {
        return error(422, "invalid_task");
    };
    let Ok(schema_frame) = ipc(SCHEMA, &schema, None) else {
        return error(422, "limit_exceeded");
    };
    let Some(remaining) = task
        .limits
        .max_output_bytes
        .checked_sub(schema_frame.len() as u64)
    else {
        return error(422, "limit_exceeded");
    };
    let now = WallClock.now_ms();
    if now >= deadline || !permit.set_expiry(now, deadline.saturating_add(RELEASE_GRACE_MS)) {
        return error(408, "deadline_exceeded");
    }

    let slot = Rc::new(Cell::new(None));
    let progress = Rc::new(Progress::default());
    let expiry_identity = identity.clone();
    let mut consumer = Consumer {
        slot: slot.clone(),
        remaining,
    };
    let reader = StreamReader {
        root,
        bucket,
        stop,
        counters,
        deadline,
        progress: progress.clone(),
        reads_left: Cell::new(limits.max_table_gets),
        stop_checks: Mutex::new(StreamStopChecks::after_admission()),
        failure: Cell::new(None),
    };
    let mut work = Some(Box::pin(async move {
        let mut metrics = LeafMetricsV1::default();
        match scan_rows(
            &task,
            &reader,
            &WallClock,
            deadline,
            &mut consumer,
            &mut metrics,
        )
        .await
        {
            Ok((_, rows, batches)) => match reader.check_before_success().await {
                Ok(()) => control(
                    SUCCESS,
                    &Success {
                        identity,
                        rows,
                        batches,
                        metrics: reader.progress.snapshot(),
                    },
                ),
                Err(code) => failure(identity, code, reader.progress.snapshot()),
            },
            Err(err) => {
                let code = reader.failure.get().unwrap_or_else(|| match err.kind {
                    LeafErrorKindV1::Corrupt => FailureCode::Corrupt,
                    LeafErrorKindV1::LimitExceeded if WallClock.now_ms() >= deadline => {
                        FailureCode::DeadlineExceeded
                    }
                    LeafErrorKindV1::LimitExceeded => FailureCode::LimitExceeded,
                    LeafErrorKindV1::InvalidTask | LeafErrorKindV1::UnsupportedFeature => {
                        FailureCode::InvalidTask
                    }
                    LeafErrorKindV1::Io => FailureCode::StorageError,
                    _ => FailureCode::Internal,
                });
                failure(identity, code, reader.progress.snapshot())
            }
        }
    }));
    let mut schema_frame = Some(schema_frame);
    let body = stream::poll_fn(move |cx| {
        // Dropping the body releases its slot before the finite lease would expire.
        let _permit = &permit;
        if let Some(frame) = schema_frame.take() {
            return Poll::Ready(Some(Ok(frame)));
        }
        let Some(scan) = work.as_mut() else {
            return Poll::Ready(None);
        };
        let now = WallClock.now_ms();
        if now >= deadline {
            work = None;
            return Poll::Ready(Some(failure(
                expiry_identity.clone(),
                FailureCode::DeadlineExceeded,
                progress.snapshot(),
            )));
        }
        if progress.started.get().is_none() {
            progress.started.set(Some(now));
        }
        if let Poll::Ready(last) = scan.as_mut().poll(cx) {
            work = None;
            return Poll::Ready(Some(last));
        }
        match slot.take() {
            Some(frame) => Poll::Ready(Some(Ok(frame))),
            None => Poll::Pending,
        }
    });
    let mut response = Response::from_stream(body)?;
    response.headers_mut().set("Content-Type", CONTENT_TYPE)?;
    response.headers_mut().set("Cache-Control", "no-store")?;
    Ok(response)
}

#[derive(Default)]
struct Progress {
    started: Cell<Option<u64>>,
    table_gets: Cell<u64>,
    bytes_fetched: Cell<u64>,
}

impl Progress {
    fn snapshot(&self) -> Metrics {
        Metrics {
            table_gets: self.table_gets.get(),
            bytes_fetched: self.bytes_fetched.get(),
            scan_ms: self
                .started
                .get()
                .map_or(0, |started| WallClock.now_ms().saturating_sub(started)),
        }
    }
}

struct StreamReader {
    root: TableRoot,
    bucket: Bucket,
    stop: StopAuthority,
    counters: Rc<Counters>,
    deadline: u64,
    progress: Rc<Progress>,
    reads_left: Cell<u64>,
    stop_checks: Mutex<StreamStopChecks>,
    failure: Cell<Option<FailureCode>>,
}

impl StreamReader {
    fn check_deadline(&self) -> std::result::Result<(), FailureCode> {
        if WallClock.now_ms() >= self.deadline {
            Err(FailureCode::DeadlineExceeded)
        } else {
            Ok(())
        }
    }

    async fn check_before_success(&self) -> std::result::Result<(), FailureCode> {
        if !self.stop_checks.lock().await.before_success() {
            return Err(FailureCode::StopUnknown);
        }
        self.check_stop().await
    }

    async fn check_before_read(&self) -> std::result::Result<(), FailureCode> {
        // Several range futures can be live. A sibling cannot use a refresh
        // until STOP answers, or proceed after that refresh fails.
        let mut checks = self.stop_checks.lock().await;
        if let Some(code) = self.failure.get() {
            return Err(code);
        }
        self.check_deadline()?;
        // Workers advance Date.now() at I/O boundaries.
        let due = checks
            .before_read(WallClock.now_ms())
            .ok_or(FailureCode::StopUnknown)?;
        if due {
            let result = self.check_stop().await;
            if let Err(code) = result {
                self.failure.set(Some(code));
            }
            result?;
        }
        Ok(())
    }

    async fn check_stop(&self) -> std::result::Result<(), FailureCode> {
        self.check_deadline()?;
        match self.stop.check().await {
            Ok(false) => self.check_deadline(),
            Ok(true) => Err(FailureCode::Stopped),
            Err(_) => Err(FailureCode::StopUnknown),
        }
    }

    async fn read(
        &self,
        location: &str,
        range: Range<u64>,
    ) -> std::result::Result<Bytes, FailureCode> {
        let key = self
            .root
            .resolve_file(location)
            .map_err(|_| FailureCode::InvalidTask)?
            .object_key;
        if key.starts_with(synthetic::NAMESPACE) {
            return Err(FailureCode::InvalidTask);
        }
        let length = range
            .end
            .checked_sub(range.start)
            .filter(|len| *len > 0)
            .ok_or(FailureCode::InvalidTask)?;
        // Reserve the read before either subrequest can start.
        let left = self
            .reads_left
            .get()
            .checked_sub(1)
            .ok_or(FailureCode::LimitExceeded)?;
        self.reads_left.set(left);
        self.check_before_read().await?;
        bump(&self.progress.table_gets);
        let bytes = self
            .counters
            .table
            .count_range_get(async {
                let object = self
                    .bucket
                    .get(&key)
                    .range(worker::Range::OffsetWithLength {
                        offset: range.start,
                        length,
                    })
                    .execute()
                    .await
                    .map_err(storage_failure)?
                    .ok_or(FailureCode::StorageError)?;
                self.check_deadline()?;
                object
                    .body()
                    .ok_or(FailureCode::StorageError)?
                    .bytes()
                    .await
                    .map_err(storage_failure)
            })
            .await?;
        self.progress.bytes_fetched.set(
            self.progress
                .bytes_fetched
                .get()
                .saturating_add(bytes.len() as u64),
        );
        self.check_deadline()?;
        if bytes.len() as u64 != length {
            return Err(FailureCode::StorageError);
        }
        Ok(bytes.into())
    }
}

fn storage_failure(error: worker::Error) -> FailureCode {
    let message = match &error {
        worker::Error::UnknownJsError { message, .. }
        | worker::Error::JsError(message)
        | worker::Error::RateLimitExceeded(message)
        | worker::Error::InternalError(message) => message,
        _ => return FailureCode::StorageError,
    };
    // R2's Workers binding appends its numeric code to the message, without a structured field.
    let code = message
        .strip_suffix(')')
        .and_then(|text| text.rsplit_once('('))
        .map(|(_, code)| code);
    match code {
        Some("10001" | "10043" | "10058") => FailureCode::StorageUnavailable,
        _ => FailureCode::StorageError,
    }
}

impl RangeReader for StreamReader {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        Box::pin(async move {
            self.read(location, range).await.map_err(|code| {
                self.failure.set(Some(code));
                IoError::new("scan stream read refused")
            })
        })
    }
}

struct Consumer {
    slot: Rc<Cell<Option<Vec<u8>>>>,
    remaining: u64,
}

impl RowConsumer for Consumer {
    fn push(&mut self, batch: RecordBatch) -> WriteFuture<'_, ()> {
        Box::pin(async move {
            let limit =
                || LeafError::new(LeafErrorKindV1::LimitExceeded, "scan stream output limit");
            let frame = ipc(BATCH, &batch.schema(), Some(&batch)).map_err(|_| limit())?;
            self.remaining = self
                .remaining
                .checked_sub(frame.len() as u64)
                .ok_or_else(limit)?;
            drop(batch);
            self.slot.set(Some(frame));
            // The body poll takes the single frame before the scan can resume.
            poll_fn(|_| {
                let frame = self.slot.take();
                let ready = frame.is_none();
                self.slot.set(frame);
                if ready {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
            .await
        })
    }

    fn held(&self) -> u64 {
        // The slot is empty whenever scan_rows resumes after push.
        0
    }
}

struct Frame(Vec<u8>);

impl Frame {
    fn new(kind: u8) -> Self {
        Self(vec![kind, 0, 0, 0, 0])
    }

    fn finish(mut self) -> Vec<u8> {
        let length = (self.0.len() - 5) as u32;
        self.0[1..5].copy_from_slice(&length.to_le_bytes());
        self.0
    }
}

impl Write for Frame {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let needed = self.0.len().saturating_add(bytes.len());
        if needed > MAX_FRAME_BYTES + 5 {
            return Err(std::io::Error::other("scan stream frame limit"));
        }
        if needed > self.0.capacity() {
            let capacity = needed.max(self.0.capacity() * 2).min(MAX_FRAME_BYTES + 5);
            self.0.reserve_exact(capacity - self.0.len());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn ipc(
    kind: u8,
    schema: &Schema,
    batch: Option<&RecordBatch>,
) -> std::result::Result<Vec<u8>, arrow_schema::ArrowError> {
    let mut writer = StreamWriter::try_new(Frame::new(kind), schema)?;
    if let Some(batch) = batch {
        writer.write(batch)?;
    }
    Ok(writer.into_inner()?.finish())
}

fn control(kind: u8, value: &impl serde::Serialize) -> Result<Vec<u8>> {
    let mut frame = Frame::new(kind);
    serde_json::to_writer(&mut frame, value)
        .map_err(|_| worker::Error::RustError("invalid scan stream control frame".into()))?;
    Ok(frame.finish())
}

fn failure(
    identity: axon_scan_task::stream::Identity,
    code: FailureCode,
    metrics: Metrics,
) -> Result<Vec<u8>> {
    control(
        FAILURE,
        &Failure {
            identity,
            code,
            metrics,
        },
    )
}
