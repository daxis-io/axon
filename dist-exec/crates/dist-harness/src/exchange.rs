//! The bounded in-memory partition exchange: the local stand-in for moving partition slices
//! between leaves and partition reducers through object storage.
//!
//! Partition reducers are spread over at most `reducer_concurrency` worker threads (partition
//! `p` belongs to worker `p % workers`), so different partitions merge in parallel and each
//! partition merges its slices one at a time, in arrival order. Every accepted slice is merged
//! into its partition reducer as soon as its worker takes it; there is no per-partition inbox.
//! Between acceptance and merge a slice is *queued*, and the queue is bounded by
//! `max_queued_slices` slices and `max_queued_bytes` bytes (in
//! [`axon_scan_reducer::group_state_bytes`] units): [`Exchange::send`] waits, without blocking
//! the executor, until the slice fits. A slice larger than the whole byte budget is admitted only
//! when the queue holds no other bytes. Queued state is therefore bounded however many tasks run,
//! and merged state is bounded by each partition's caps.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use axon_scan_reducer::{slice_bytes, PartitionMetrics, PartitionReducer, ReduceError};
use axon_scan_task::{PartialAggSpecV2, PartitionV2};
use futures::channel::oneshot;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::HarnessError;

/// What crossed the exchange.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ExchangeMetrics {
    /// Slices sent to partition reducers.
    pub slices: u64,
    /// Their size in [`axon_scan_reducer::group_state_bytes`] units.
    pub bytes: u64,
    /// Most slices queued (accepted, not yet merged) at once.
    pub peak_queued_slices: u64,
    /// Most bytes queued at once.
    pub peak_queued_bytes: u64,
}

#[derive(Default)]
struct Gauge {
    slices: AtomicU64,
    bytes: AtomicU64,
    peak_slices: AtomicU64,
    peak_bytes: AtomicU64,
    total_slices: AtomicU64,
    total_bytes: AtomicU64,
}

impl Gauge {
    fn enqueue(&self, bytes: u64) {
        let slices = self.slices.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_slices.fetch_max(slices, Ordering::SeqCst);
        let queued = self.bytes.fetch_add(bytes, Ordering::SeqCst) + bytes;
        self.peak_bytes.fetch_max(queued, Ordering::SeqCst);
        self.total_slices.fetch_add(1, Ordering::SeqCst);
        self.total_bytes.fetch_add(bytes, Ordering::SeqCst);
    }

    fn dequeue(&self, bytes: u64) {
        self.slices.fetch_sub(1, Ordering::SeqCst);
        self.bytes.fetch_sub(bytes, Ordering::SeqCst);
    }

    fn metrics(&self) -> ExchangeMetrics {
        ExchangeMetrics {
            slices: self.total_slices.load(Ordering::SeqCst),
            bytes: self.total_bytes.load(Ordering::SeqCst),
            peak_queued_slices: self.peak_slices.load(Ordering::SeqCst),
            peak_queued_bytes: self.peak_bytes.load(Ordering::SeqCst),
        }
    }
}

/// A queued slice; dropping it (after its merge) returns its queue capacity.
struct Queued {
    slice: PartitionV2,
    bytes: u64,
    _slot: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

type Finalized = Result<Vec<(RecordBatch, PartitionMetrics)>, ReduceError>;

pub(crate) struct Exchange {
    senders: Vec<mpsc::Sender<Queued>>,
    done: Vec<oneshot::Receiver<Finalized>>,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    byte_budget: u32,
    gauge: Arc<Gauge>,
    failed: Arc<AtomicBool>,
}

impl Exchange {
    /// Starts the partition workers. Each finalizes its partitions once every sender is gone.
    pub(crate) fn start(
        parts: Vec<PartitionReducer>,
        workers: usize,
        input: Arc<Schema>,
        spec: PartialAggSpecV2,
        max_queued_slices: usize,
        max_queued_bytes: u64,
    ) -> Result<Self, HarnessError> {
        if max_queued_slices == 0 || max_queued_bytes == 0 {
            return Err(HarnessError::Execution(
                "max_queued_slices and max_queued_bytes must be positive".into(),
            ));
        }
        let workers = workers.clamp(1, parts.len().max(1));
        let mut owned: Vec<Vec<PartitionReducer>> = (0..workers).map(|_| Vec::new()).collect();
        for part in parts {
            owned[part.partition() as usize % workers].push(part);
        }
        let gauge = Arc::new(Gauge::default());
        let failed = Arc::new(AtomicBool::new(false));
        let mut senders = Vec::with_capacity(workers);
        let mut done = Vec::with_capacity(workers);
        for (worker, parts) in owned.into_iter().enumerate() {
            let (tx, rx) = mpsc::channel::<Queued>();
            let (done_tx, done_rx) = oneshot::channel();
            let (input, spec, gauge, failed) =
                (input.clone(), spec.clone(), gauge.clone(), failed.clone());
            std::thread::Builder::new()
                .name(format!("partition-reducer-{worker}"))
                .spawn(move || {
                    let out = work(parts, rx, input, &spec, &gauge, &failed);
                    let _ = done_tx.send(out);
                })
                .map_err(|e| HarnessError::Execution(format!("partition worker: {e}")))?;
            senders.push(tx);
            done.push(done_rx);
        }
        let byte_budget = u32::try_from(max_queued_bytes).unwrap_or(u32::MAX);
        Ok(Self {
            senders,
            done,
            slots: Arc::new(Semaphore::new(max_queued_slices)),
            bytes: Arc::new(Semaphore::new(byte_budget as usize)),
            byte_budget,
            gauge,
            failed,
        })
    }

    /// Queues one accepted slice for its partition, waiting while the queue is full. Returns
    /// `false` once a partition reducer has failed: the caller stops and [`Self::finish`] reports
    /// the error.
    pub(crate) async fn send(&self, slice: PartitionV2) -> Result<bool, HarnessError> {
        if self.failed.load(Ordering::SeqCst) {
            return Ok(false);
        }
        let closed = |_| HarnessError::Execution("partition exchange closed".into());
        let bytes = slice_bytes(&slice.groups);
        let slot = self
            .slots
            .clone()
            .acquire_many_owned(1)
            .await
            .map_err(closed)?;
        let want = u32::try_from(bytes)
            .unwrap_or(u32::MAX)
            .min(self.byte_budget);
        let permit = self
            .bytes
            .clone()
            .acquire_many_owned(want)
            .await
            .map_err(closed)?;
        self.gauge.enqueue(bytes);
        let worker = slice.partition as usize % self.senders.len();
        let queued = Queued {
            slice,
            bytes,
            _slot: slot,
            _bytes: permit,
        };
        if self.senders[worker].send(queued).is_err() {
            return Err(HarnessError::Execution("partition worker stopped".into()));
        }
        Ok(true)
    }

    /// Closes the queue, waits for every worker to merge what is queued and finalize its
    /// partitions, and returns the partitions in order with the exchange metrics.
    pub(crate) async fn finish(
        self,
    ) -> Result<(Vec<(RecordBatch, PartitionMetrics)>, ExchangeMetrics), HarnessError> {
        drop(self.senders);
        let mut out = Vec::new();
        let mut error = None;
        for done in self.done {
            match done.await {
                Ok(Ok(parts)) => out.extend(parts),
                Ok(Err(e)) => {
                    error.get_or_insert(e);
                }
                Err(_) => return Err(HarnessError::Execution("partition worker panicked".into())),
            }
        }
        if let Some(e) = error {
            return Err(e.into());
        }
        out.sort_by_key(|(_, m)| m.partition);
        Ok((out, self.gauge.metrics()))
    }
}

/// One worker: merge each slice as it arrives, then finalize every owned partition.
fn work(
    parts: Vec<PartitionReducer>,
    queue: mpsc::Receiver<Queued>,
    input: Arc<Schema>,
    spec: &PartialAggSpecV2,
    gauge: &Gauge,
    failed: &AtomicBool,
) -> Finalized {
    let mut parts: BTreeMap<u32, PartitionReducer> =
        parts.into_iter().map(|p| (p.partition(), p)).collect();
    let mut error = None;
    // The permits live until the end of each iteration: a slice counts as queued until merged.
    for Queued {
        slice,
        bytes,
        _slot,
        _bytes,
    } in queue
    {
        // After a failure the queue is still drained so every sender's capacity is returned.
        if error.is_none() {
            let merged = match parts.get_mut(&slice.partition) {
                Some(part) => part.add_slice(slice.groups),
                None => Err(ReduceError::IncompatibleState),
            };
            if let Err(e) = merged {
                failed.store(true, Ordering::SeqCst);
                error = Some(e);
            }
        }
        gauge.dequeue(bytes);
    }
    if let Some(e) = error {
        return Err(e);
    }
    parts
        .into_values()
        .map(|part| part.finalize(input.clone(), spec))
        .collect()
}
