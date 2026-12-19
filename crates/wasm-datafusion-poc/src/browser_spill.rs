use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock,
};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::spill_file::{SpillFile, SpillWriter, TempFileFactory};
use futures_util::{
    future::BoxFuture,
    stream::{self, BoxStream},
    TryStreamExt,
};
use wasm_bindgen::{prelude::*, JsCast};

use crate::spill_io::write_all_at;

const OPERATION_PENDING: u32 = 0;
const OPERATION_SUCCEEDED: u32 = 1;
const OPERATION_FAILED: u32 = 2;
const ERROR_UNAVAILABLE: u32 = 1;
const ERROR_QUOTA_EXCEEDED: u32 = 2;
const OPFS_BRIDGE_BUFFER_BYTES: usize = 256 * 1024;

thread_local! {
    static OPERATION_WAKERS: RefCell<HashMap<(u32, u32), Waker>> =
        RefCell::new(HashMap::new());
}

#[wasm_bindgen]
pub fn axon_spill_wake(execution_id: u32, operation_id: u32) {
    OPERATION_WAKERS.with(|wakers| {
        if let Some(waker) = wakers.borrow_mut().remove(&(execution_id, operation_id)) {
            waker.wake();
        }
    });
}

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillStartCreateScope)]
    fn start_create_scope(execution_id: u32) -> u32;
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillStartCreateWriter)]
    fn start_create_writer(execution_id: u32, scope_id: u32) -> u32;
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillStartOpenReader)]
    fn start_open_reader(execution_id: u32, file_id: u32) -> u32;
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillRetireFile)]
    fn retire_file(execution_id: u32, file_id: u32);
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillOperationStatus)]
    fn operation_status(execution_id: u32, operation_id: u32) -> u32;
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillOperationResultFirst)]
    fn operation_result_first(execution_id: u32, operation_id: u32) -> u32;
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillOperationResultSecond)]
    fn operation_result_second(execution_id: u32, operation_id: u32) -> u32;
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillOperationErrorKind)]
    fn operation_error_kind(execution_id: u32, operation_id: u32) -> u32;
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillReleaseOperation)]
    fn release_operation(execution_id: u32, operation_id: u32, claimed: bool);
    #[wasm_bindgen(catch, js_namespace = globalThis, js_name = axonSpillWrite)]
    fn host_write(
        execution_id: u32,
        handle_id: u32,
        bytes: &[u8],
        at: usize,
    ) -> std::result::Result<usize, JsValue>;
    #[wasm_bindgen(catch, js_namespace = globalThis, js_name = axonSpillRead)]
    fn host_read(
        execution_id: u32,
        handle_id: u32,
        bytes: &mut [u8],
        at: usize,
    ) -> std::result::Result<usize, JsValue>;
    #[wasm_bindgen(catch, js_namespace = globalThis, js_name = axonSpillFlush)]
    fn host_flush(execution_id: u32, handle_id: u32) -> std::result::Result<(), JsValue>;
    #[wasm_bindgen(catch, js_namespace = globalThis, js_name = axonSpillClose)]
    fn host_close(execution_id: u32, handle_id: u32) -> std::result::Result<(), JsValue>;
    #[wasm_bindgen(js_namespace = globalThis, js_name = axonSpillRecordMergePass)]
    fn record_merge_pass(execution_id: u32);
}

pub(crate) struct BrowserOpfsSpillFactory {
    execution_id: u32,
    memory_pool: Arc<dyn MemoryPool>,
}

impl BrowserOpfsSpillFactory {
    pub(crate) fn new(execution_id: u32, memory_pool: Arc<dyn MemoryPool>) -> Self {
        Self {
            execution_id,
            memory_pool,
        }
    }
}

impl TempFileFactory for BrowserOpfsSpillFactory {
    fn create_temp_file(&self, description: &str) -> Result<Arc<dyn SpillFile>> {
        if self.execution_id == 0 {
            return Err(storage_error(ERROR_UNAVAILABLE));
        }
        Ok(Arc::new(OpfsSpillFile {
            state: Arc::new(OpfsFileState {
                execution_id: self.execution_id,
                memory_pool: self.memory_pool.clone(),
                // shortcut: counts merge passes that re-spill, use the DF observer for final merges.
                merge_output: description == "MultiLevelMergeBuilder intermediate spill",
                writer_started: AtomicBool::new(false),
                file_id: OnceLock::new(),
                sealed_len: OnceLock::new(),
            }),
        }))
    }
}

struct OpfsFileState {
    execution_id: u32,
    memory_pool: Arc<dyn MemoryPool>,
    merge_output: bool,
    writer_started: AtomicBool,
    file_id: OnceLock<u32>,
    sealed_len: OnceLock<usize>,
}

impl Drop for OpfsFileState {
    fn drop(&mut self) {
        if let Some(&file_id) = self.file_id.get() {
            retire_file(self.execution_id, file_id);
        }
    }
}

struct OpfsSpillFile {
    state: Arc<OpfsFileState>,
}

impl SpillFile for OpfsSpillFile {
    fn size(&self) -> Option<u64> {
        self.state.sealed_len.get().map(|&length| length as u64)
    }

    fn read_stream(&self) -> Result<BoxStream<'static, Result<Bytes>>> {
        let Some((&file_id, &length)) = self.state.file_id.get().zip(self.state.sealed_len.get())
        else {
            return Err(DataFusionError::Internal(
                "OPFS spill file is not sealed".to_owned(),
            ));
        };
        let file = self.state.clone();
        let reader = stream::once(async move {
            let execution_id = file.execution_id;
            let (id, _) =
                HostOperation::new(execution_id, start_open_reader(execution_id, file_id)).await?;
            Ok::<_, DataFusionError>(OpfsReader {
                handle: OpfsHandle {
                    file,
                    id,
                    closed: false,
                },
                offset: 0,
                length,
            })
        });
        Ok(Box::pin(
            reader
                .map_ok(|reader| {
                    stream::try_unfold(reader, |mut reader| async move {
                        Ok::<_, DataFusionError>(reader.next_chunk()?.map(|chunk| (chunk, reader)))
                    })
                })
                .try_flatten(),
        ))
    }

    fn open_writer(&self) -> Result<Box<dyn SpillWriter>> {
        Err(DataFusionError::Internal(
            "OPFS spill writers require an asynchronous open".to_owned(),
        ))
    }

    fn open_writer_async(&self) -> BoxFuture<'_, Result<Box<dyn SpillWriter>>> {
        Box::pin(async move {
            let file = &self.state;
            if file.writer_started.swap(true, Ordering::Relaxed) {
                return Err(DataFusionError::Internal(
                    "OPFS spill file already has a writer".to_owned(),
                ));
            }
            let execution_id = file.execution_id;
            let (scope, _) =
                HostOperation::new(execution_id, start_create_scope(execution_id)).await?;
            let (file_id, id) =
                HostOperation::new(execution_id, start_create_writer(execution_id, scope)).await?;
            let handle = OpfsHandle {
                file: file.clone(),
                id,
                closed: false,
            };
            file.file_id.set(file_id).map_err(|_| {
                DataFusionError::Internal("OPFS spill file already has a host id".to_owned())
            })?;
            Ok(Box::new(OpfsWriter {
                handle,
                offset: 0,
                buffer: Vec::new(),
                bridge_reservation: MemoryConsumer::new("BrowserOpfsSpillWriter")
                    .register(&file.memory_pool),
            }) as Box<dyn SpillWriter>)
        })
    }
}

struct OpfsHandle {
    file: Arc<OpfsFileState>,
    id: u32,
    closed: bool,
}

impl OpfsHandle {
    fn close(&mut self) -> io::Result<()> {
        if std::mem::replace(&mut self.closed, true) {
            return Ok(());
        }
        host_close(self.file.execution_id, self.id).map_err(js_io_error)
    }
}

impl Drop for OpfsHandle {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

struct HostOperation {
    execution_id: u32,
    operation_id: u32,
    claimed: bool,
}

impl HostOperation {
    fn new(execution_id: u32, operation_id: u32) -> Self {
        Self {
            execution_id,
            operation_id,
            claimed: false,
        }
    }

    fn current_result(&self) -> Option<Result<(u32, u32)>> {
        match operation_status(self.execution_id, self.operation_id) {
            OPERATION_PENDING => None,
            OPERATION_SUCCEEDED => {
                let result = (
                    operation_result_first(self.execution_id, self.operation_id),
                    operation_result_second(self.execution_id, self.operation_id),
                );
                Some(Ok(result))
            }
            OPERATION_FAILED => {
                let kind = operation_error_kind(self.execution_id, self.operation_id);
                Some(Err(storage_error(kind)))
            }
            _ => Some(Err(DataFusionError::Execution(
                "spill host returned an invalid operation status".to_owned(),
            ))),
        }
    }
}

impl Future for HostOperation {
    type Output = Result<(u32, u32)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(result) = self.current_result() {
            self.claimed = result.is_ok();
            return Poll::Ready(result);
        }
        OPERATION_WAKERS.with(|wakers| {
            wakers
                .borrow_mut()
                .insert((self.execution_id, self.operation_id), cx.waker().clone());
        });
        if let Some(result) = self.current_result() {
            OPERATION_WAKERS.with(|wakers| {
                wakers
                    .borrow_mut()
                    .remove(&(self.execution_id, self.operation_id));
            });
            self.claimed = result.is_ok();
            Poll::Ready(result)
        } else {
            Poll::Pending
        }
    }
}

impl Drop for HostOperation {
    fn drop(&mut self) {
        OPERATION_WAKERS.with(|wakers| {
            wakers
                .borrow_mut()
                .remove(&(self.execution_id, self.operation_id));
        });
        release_operation(self.execution_id, self.operation_id, self.claimed);
    }
}

struct OpfsWriter {
    handle: OpfsHandle,
    offset: usize,
    buffer: Vec<u8>,
    bridge_reservation: MemoryReservation,
}

impl Write for OpfsWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.handle.closed {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "OPFS spill writer is closed",
            ));
        }
        if bytes.is_empty() {
            return Ok(0);
        }
        if bytes.len() >= OPFS_BRIDGE_BUFFER_BYTES {
            self.flush_buffer()?;
            return self.write_direct(bytes);
        }
        self.ensure_buffer()?;
        if self.buffer.len() + bytes.len() > OPFS_BRIDGE_BUFFER_BYTES {
            self.flush_buffer()?;
        }
        self.buffer.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_buffer()?;
        host_flush(self.handle.file.execution_id, self.handle.id).map_err(js_io_error)
    }
}

impl OpfsWriter {
    fn ensure_buffer(&mut self) -> io::Result<()> {
        if self.buffer.capacity() != 0 {
            return Ok(());
        }
        self.bridge_reservation
            .try_resize(OPFS_BRIDGE_BUFFER_BYTES)
            .map_err(|_| {
                io::Error::new(io::ErrorKind::OutOfMemory, "operator_memory/quota_exceeded")
            })?;
        if let Err(error) = self.buffer.try_reserve_exact(OPFS_BRIDGE_BUFFER_BYTES) {
            self.bridge_reservation.free();
            return Err(io::Error::other(error));
        }
        if let Err(error) = self.bridge_reservation.try_resize(self.buffer.capacity()) {
            self.buffer = Vec::new();
            self.bridge_reservation.free();
            return Err(io::Error::new(io::ErrorKind::OutOfMemory, error));
        }
        Ok(())
    }

    fn write_direct(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let retained = self.bridge_reservation.size();
        self.bridge_reservation
            .try_resize(retained.max(bytes.len()))
            .map_err(|_| {
                io::Error::new(io::ErrorKind::OutOfMemory, "operator_memory/quota_exceeded")
            })?;
        let result = host_write(
            self.handle.file.execution_id,
            self.handle.id,
            bytes,
            self.offset,
        )
        .map_err(js_io_error);
        self.bridge_reservation.resize(retained);
        let written = result?;
        self.offset = self
            .offset
            .checked_add(written)
            .ok_or_else(|| io::Error::other("spill write offset overflow"))?;
        Ok(written)
    }

    fn flush_buffer(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let written = write_all_at(&self.buffer, self.offset, |bytes, at| {
            host_write(self.handle.file.execution_id, self.handle.id, bytes, at)
                .map_err(js_io_error)
        })?;
        self.offset = self
            .offset
            .checked_add(written)
            .ok_or_else(|| io::Error::other("spill write offset overflow"))?;
        self.buffer.clear();
        Ok(())
    }
}

impl SpillWriter for OpfsWriter {
    fn finish(&mut self) -> Result<()> {
        self.flush().map_err(DataFusionError::IoError)?;
        self.handle.close().map_err(DataFusionError::IoError)?;
        self.handle
            .file
            .sealed_len
            .set(self.offset)
            .map_err(|_| DataFusionError::Internal("OPFS spill file already sealed".to_owned()))?;
        self.buffer = Vec::new();
        self.bridge_reservation.free();
        if self.handle.file.merge_output {
            record_merge_pass(self.handle.file.execution_id);
        }
        Ok(())
    }
}

struct OpfsReader {
    handle: OpfsHandle,
    offset: usize,
    length: usize,
}

impl OpfsReader {
    fn next_chunk(&mut self) -> Result<Option<Bytes>> {
        let length = (self.length - self.offset).min(OPFS_BRIDGE_BUFFER_BYTES);
        if length == 0 {
            self.handle.close().map_err(DataFusionError::IoError)?;
            return Ok(None);
        }

        let file = &self.handle.file;
        let reservation = MemoryConsumer::new("BrowserOpfsSpillReader").register(&file.memory_pool);
        reservation.try_resize(length)?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(length).map_err(|error| {
            DataFusionError::ResourcesExhausted(format!("OPFS spill reader buffer: {error}"))
        })?;
        reservation.try_resize(bytes.capacity())?;
        bytes.resize(length, 0);
        let read = host_read(file.execution_id, self.handle.id, &mut bytes, self.offset)
            .map_err(|error| DataFusionError::IoError(js_io_error(error)))?;
        if read == 0 || read > length {
            return Err(DataFusionError::Execution(
                "spill_storage/io_failure/read".to_owned(),
            ));
        }
        self.offset += read;
        bytes.truncate(read);
        Ok(Some(Bytes::from_owner(OpfsReadChunk {
            bytes,
            _reservation: reservation,
        })))
    }
}

struct OpfsReadChunk {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}

impl AsRef<[u8]> for OpfsReadChunk {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn storage_error(kind: u32) -> DataFusionError {
    match kind {
        ERROR_UNAVAILABLE => {
            DataFusionError::ResourcesExhausted("spill_storage/unavailable".to_owned())
        }
        ERROR_QUOTA_EXCEEDED => {
            DataFusionError::ResourcesExhausted("spill_storage/quota_exceeded".to_owned())
        }
        31 => DataFusionError::Execution("spill_storage/io_failure/create_scope".to_owned()),
        32 => DataFusionError::Execution("spill_storage/io_failure/create_writer".to_owned()),
        33 => DataFusionError::Execution("spill_storage/io_failure/open_reader".to_owned()),
        34 => DataFusionError::Execution("spill_storage/io_failure/delete_file".to_owned()),
        35 => DataFusionError::Execution("spill_storage/io_failure/delete_scope".to_owned()),
        _ => DataFusionError::Execution("spill_storage/io_failure".to_owned()),
    }
}

fn js_io_error(error: JsValue) -> io::Error {
    let message = error.as_string().or_else(|| {
        error
            .dyn_ref::<js_sys::Error>()
            .map(|error| String::from(error.message()))
    });
    let message = message.unwrap_or_default();
    if message.contains("quota exceeded") {
        io::Error::new(io::ErrorKind::StorageFull, "spill_storage/quota_exceeded")
    } else if message.contains("spill_storage/io_failure") {
        io::Error::other(message)
    } else {
        io::Error::other("spill_storage/io_failure")
    }
}
