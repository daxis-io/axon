//! Reading a sort task's sealed input: the commit protocol's consumer, every document and part
//! reserved before it is read, every part verified, and batches handed to DataFusion with their
//! part's charge.
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use axon_object_commit::{CommitStore, ConsumeError, PartCursor, SealedInput, VerifiedPart};
use axon_scan_leaf::export::row_exchange::ExpectedPart;
use axon_scan_leaf::export::{
    decode_row_exchange_part, decode_run_part, RowExchangeHeaderInspector, RunOrder,
    SortedRunHeaderInspector,
};
use axon_scan_leaf::LeafError;
use axon_scan_task::v3::{ObjectRefV3, RowExchangeSpecV3, SortedRunSpecV3};
use axon_scan_task::LeafErrorKindV1;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::SendableRecordBatchStream;
use tokio::sync::mpsc;

use crate::{consume_error, error, limit, Sorter, DOCUMENT_DECODE_FACTOR, PART_VERIFY_FACTOR};

/// What a ledger holds per part beyond its key, and per contributing task beyond its id.
pub(crate) const LEDGER_ENTRY_BYTES: u64 = 64;
/// What a collected run part handle holds beyond twice its key (its binding's strings, the
/// entry's checksum and counters), conservatively.
pub(crate) const COLLECTED_ENTRY_BYTES: u64 = 1024;

pub(crate) type Sealed<'s> = SealedInput<'s, dyn CommitStore + 's>;

/// What the task accounts against `max_buffered_bytes`: everything outside DataFusion's pool.
#[derive(Default)]
pub(crate) struct Held {
    /// The input's seal, held for the whole task (declared size).
    pub seal: AtomicU64,
    /// The current receipt and manifest page of the one walk in progress (declared sizes).
    pub docs: AtomicU64,
    /// Every input part alive outside the pool: the part being verified
    /// ([`PART_VERIFY_FACTOR`] times its size), then each part until DataFusion is done with its
    /// batches ([`PartCharge`]).
    pub parts: Arc<AtomicU64>,
    /// Ledgers of part keys and tasks, collected run entries, and the order checkers' last rows.
    pub ledgers: AtomicU64,
    /// The batch being encoded, the encoder, the manifest reserve and the receipt.
    pub output: AtomicU64,
    pub peak: AtomicU64,
    /// The peak of everything held outside the output path (the input side: documents,
    /// ledgers, parts alive and batch copies).
    pub peak_input: AtomicU64,
}

impl Held {
    pub fn total(&self) -> u64 {
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        load(&self.seal)
            .saturating_add(load(&self.docs))
            .saturating_mul(DOCUMENT_DECODE_FACTOR)
            .saturating_add(load(&self.parts))
            .saturating_add(load(&self.ledgers))
            .saturating_add(load(&self.output))
    }

    /// Everything held outside the output path's own charge.
    pub fn outside_output(&self) -> u64 {
        self.total()
            .saturating_sub(self.output.load(Ordering::Relaxed))
    }

    pub fn check(&self, what: &str, max: u64) -> Result<(), LeafError> {
        let total = self.total();
        if total > max {
            return Err(limit(format!(
                "{what} would hold {total} accounted bytes (documents at \
                 {DOCUMENT_DECODE_FACTOR}x their size, the parts alive, the ledgers and the \
                 output), over max_buffered_bytes {max}"
            )));
        }
        self.peak.fetch_max(total, Ordering::Relaxed);
        self.peak_input
            .fetch_max(self.outside_output(), Ordering::Relaxed);
        Ok(())
    }

    /// Reserves a receipt or manifest page a cursor is about to read (the receipt and its
    /// current page), refusing it as `TooLarge` when it does not fit.
    pub fn reserve_document(
        &self,
        receipt: &mut u64,
        what: &'static str,
        object: &ObjectRefV3,
        max: u64,
    ) -> Result<(), ConsumeError> {
        let documents = if what == "receipt" {
            *receipt = object.bytes;
            object.bytes
        } else {
            receipt.saturating_add(object.bytes)
        };
        self.docs.store(documents, Ordering::Relaxed);
        self.check(&format!("reading a {what}"), max)
            .map_err(|_| ConsumeError::TooLarge {
                what,
                key: object.key.clone(),
                limit: max,
                size: self.total(),
            })
    }

    /// Adds `bytes` to the ledgers' charge and checks the budget.
    pub fn grow_ledgers(&self, bytes: u64, what: &str, max: u64) -> Result<(), LeafError> {
        self.ledgers.fetch_add(bytes, Ordering::Relaxed);
        self.check(what, max)
    }
}

/// A part's charge against `max_buffered_bytes` (in [`Held::parts`]), released when the last
/// holder drops: the reader while it verifies the part, then every one of its batches until
/// DataFusion is done with it (see [`ChannelPartition`]).
#[derive(Debug)]
pub(crate) struct PartCharge {
    counter: Arc<AtomicU64>,
    bytes: u64,
}

impl PartCharge {
    pub fn new(counter: &Arc<AtomicU64>, bytes: u64) -> Self {
        counter.fetch_add(bytes, Ordering::Relaxed);
        Self {
            counter: counter.clone(),
            bytes,
        }
    }

    /// Lowers the charge to `bytes` (a verified part's transients are gone).
    pub fn lower(&mut self, bytes: u64) {
        let less = self.bytes.saturating_sub(bytes);
        self.counter.fetch_sub(less, Ordering::Relaxed);
        self.bytes -= less;
    }
}

impl Drop for PartCharge {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

pub(crate) type BatchResult = datafusion::error::Result<RecordBatch>;
/// A batch on its way to DataFusion, with its part's charge and the charge of the batch's own
/// compact copy (both released when DataFusion asks for the next batch: by then the batch is in
/// its pool, or the merge has moved past it).
pub(crate) type Item = (BatchResult, Option<Arc<PartCharge>>, Option<PartCharge>);

/// One input stream of the plan as a DataFusion partition: the batches a reader sends through
/// a bounded channel. It can be executed once. A batch's part charge is released when
/// DataFusion asks for the next batch (or the stream ends or is dropped): by then the sort has
/// charged the batch to its pool (or the merge has advanced its cursor past it).
#[derive(Debug)]
pub(crate) struct ChannelPartition {
    pub schema: SchemaRef,
    pub receiver: Mutex<Option<mpsc::Receiver<Item>>>,
}

impl PartitionStream for ChannelPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let receiver = self.receiver.lock().ok().and_then(|mut r| r.take());
        let state = (
            receiver,
            true,
            None::<(Option<Arc<PartCharge>>, Option<PartCharge>)>,
        );
        let stream = futures::stream::unfold(state, |(receiver, first, previous)| async move {
            // DataFusion is done with the previous batch: its charges can go.
            drop(previous);
            match receiver {
                Some(mut rx) => rx
                    .recv()
                    .await
                    .map(|(item, part, copy)| (item, (Some(rx), false, Some((part, copy))))),
                None if first => Some((
                    Err(DataFusionError::Internal(
                        "a sort input was executed twice".into(),
                    )),
                    (None, false, None),
                )),
                None => None,
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

/// One verified input part.
pub(crate) struct ReadPart {
    pub batches: Vec<RecordBatch>,
    pub charge: PartCharge,
    pub rows: u64,
    pub bytes: u64,
}

/// What a reader did.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct ReadMetrics {
    pub tasks: u64,
    pub parts: u64,
    pub bytes: u64,
    pub rows: u64,
}

/// One pass over a row exchange's parts of the input partition, keeping only the parts of
/// `tasks` (every task when `None`).
pub(crate) struct ExchangeReader<'i, 's> {
    spec: &'i RowExchangeSpecV3,
    sealed: &'i Sealed<'s>,
    cursor: PartCursor<'i, 's, dyn CommitStore + 's>,
    tasks: Option<&'i HashSet<String>>,
    receipt: u64,
    ledger: HashSet<String>,
    seen_tasks: HashSet<String>,
    ledger_bytes: u64,
    held: &'i Held,
}

impl<'i, 's> ExchangeReader<'i, 's> {
    pub fn new(
        spec: &'i RowExchangeSpecV3,
        sealed: &'i Sealed<'s>,
        tasks: Option<&'i HashSet<String>>,
        held: &'i Held,
    ) -> Self {
        Self {
            spec,
            sealed,
            cursor: sealed.parts(),
            tasks,
            receipt: 0,
            ledger: HashSet::new(),
            seen_tasks: HashSet::new(),
            ledger_bytes: 0,
            held,
        }
    }

    pub fn tasks(&self) -> u64 {
        self.seen_tasks.len() as u64
    }

    /// The next part of the partition (of the reader's tasks): its ledger entries and
    /// [`PART_VERIFY_FACTOR`] times its size reserved before it is read, verified and decoded
    /// (every row's partition), its charge lowered to its size. `None` once the walk ends.
    pub async fn next(&mut self, sorter: &Sorter<'_>) -> Result<Option<ReadPart>, LeafError> {
        let max = sorter.limits.max_buffered_bytes;
        loop {
            sorter.check_deadline()?;
            let (held, receipt) = (self.held, &mut self.receipt);
            let next = self
                .cursor
                .next_budgeted(|what, object| held.reserve_document(receipt, what, object, max))
                .await
                .map_err(consume_error)?;
            let Some(part) = next else {
                self.held.docs.store(0, Ordering::Relaxed);
                return Ok(None);
            };
            if self.tasks.is_some_and(|t| !t.contains(part.task_id())) {
                continue;
            }
            let entry = part.entry().clone();
            let task = part.task_id().to_string();
            let new_task = !self.seen_tasks.contains(&task);
            let mut growth = entry.key.len() as u64 + LEDGER_ENTRY_BYTES;
            if new_task {
                growth += task.len() as u64 + LEDGER_ENTRY_BYTES;
            }
            self.ledger_bytes += growth;
            self.held
                .grow_ledgers(growth, "recording an input part", max)?;
            if !self.ledger.insert(entry.key.clone()) {
                return Err(error(
                    LeafErrorKindV1::Corrupt,
                    format!("input part {} would be read twice", entry.key),
                ));
            }
            if new_task {
                self.seen_tasks.insert(task);
            }
            if entry.bytes > sorter.limits.max_part_bytes {
                return Err(limit(format!(
                    "input part {} has {} bytes, over max_part_bytes {}",
                    entry.key, entry.bytes, sorter.limits.max_part_bytes
                )));
            }
            let mut charge = PartCharge::new(
                &self.held.parts,
                entry.bytes.saturating_mul(PART_VERIFY_FACTOR),
            );
            self.held.check("reading an input part", max)?;
            let bytes = self
                .sealed
                .read_part(&part, &RowExchangeHeaderInspector)
                .await
                .map_err(consume_error)?;
            let decoded = decode_row_exchange_part(
                &bytes,
                Some(ExpectedPart {
                    spec: self.spec,
                    partition: self.sealed.partition(),
                }),
            )
            .map_err(|e| {
                error(
                    e.kind.clone(),
                    format!("input part {}: {}", entry.key, e.message),
                )
            })?;
            if decoded.rows != entry.rows {
                return Err(error(
                    LeafErrorKindV1::Corrupt,
                    format!(
                        "input part {} holds {} rows, its manifest entry {}",
                        entry.key, decoded.rows, entry.rows
                    ),
                ));
            }
            charge.lower(entry.bytes);
            return Ok(Some(ReadPart {
                batches: decoded.batches,
                charge,
                rows: decoded.rows,
                bytes: bytes.len() as u64,
            }));
        }
    }
}

impl Drop for ExchangeReader<'_, '_> {
    fn drop(&mut self) {
        self.held
            .ledgers
            .fetch_sub(self.ledger_bytes, Ordering::Relaxed);
    }
}

/// The runs a merge reads: every run's verified part handles, in sequence order.
pub(crate) struct CollectedRuns {
    /// In the operator's run order.
    pub runs: Vec<Vec<VerifiedPart>>,
    pub charged: u64,
}

/// Walks the run stage's seal, receipts and pages once (each document reserved before it is
/// read) and collects the part handles of `runs` (each charged), then orders each run's parts
/// by sequence and checks they are dense from 0. Every listed run must be a seal winner.
/// Refuses, before any part is read, a run part that alone exceeds `per_part` bytes (the
/// per-cursor budget).
pub(crate) async fn collect_runs(
    sorter: &Sorter<'_>,
    sealed: &Sealed<'_>,
    runs: &[String],
    per_part: u64,
    held: &Held,
) -> Result<CollectedRuns, LeafError> {
    let max = sorter.limits.max_buffered_bytes;
    for run in runs {
        if !sealed.seal().winners.iter().any(|w| &w.task_id == run) {
            return Err(error(
                LeafErrorKindV1::Corrupt,
                format!("the input seal has no winner for run {run}"),
            ));
        }
    }
    let index: HashMap<&str, usize> = runs
        .iter()
        .enumerate()
        .map(|(i, r)| (r.as_str(), i))
        .collect();
    let mut collected: Vec<Vec<VerifiedPart>> = vec![Vec::new(); runs.len()];
    let mut cursor = sealed.parts();
    let mut receipt = 0u64;
    let mut charged = 0u64;
    let outcome = async {
        loop {
            sorter.check_deadline()?;
            let next = cursor
                .next_budgeted(|what, object| {
                    held.reserve_document(&mut receipt, what, object, max)
                })
                .await
                .map_err(consume_error)?;
            let Some(part) = next else { break };
            let Some(&i) = index.get(part.task_id()) else {
                continue;
            };
            let entry = part.entry();
            if entry.bytes > per_part {
                return Err(limit(format!(
                    "run part {} has {} bytes: a cursor holding {}x its run's largest part \
                     (one verified at {PART_VERIFY_FACTOR}x, the parts behind DataFusion's \
                     current batch and the channel slot, those two batch copies, and the last \
                     row's retained key) exceeds \
                     the merge's per-cursor budget (max_buffered_bytes / 2 / fan-in), {} bytes \
                     per part",
                    entry.key,
                    entry.bytes,
                    crate::MERGE_CURSOR_HOLD,
                    per_part
                )));
            }
            let growth = 2 * entry.key.len() as u64 + COLLECTED_ENTRY_BYTES;
            charged += growth;
            held.grow_ledgers(growth, "collecting a run part", max)?;
            collected[i].push(part);
        }
        Ok(())
    }
    .await;
    held.docs.store(0, Ordering::Relaxed);
    if let Err(e) = outcome {
        held.ledgers.fetch_sub(charged, Ordering::Relaxed);
        return Err(e);
    }
    for (run, parts) in runs.iter().zip(collected.iter_mut()) {
        parts.sort_by_key(|p| p.entry().sequence);
        if parts
            .iter()
            .enumerate()
            .any(|(i, p)| p.entry().sequence != i as u64)
        {
            held.ledgers.fetch_sub(charged, Ordering::Relaxed);
            return Err(error(
                LeafErrorKindV1::Corrupt,
                format!("run {run}'s parts are not a dense sequence from 0"),
            ));
        }
    }
    Ok(CollectedRuns {
        runs: collected,
        charged,
    })
}

/// One pass over one run's parts in sequence order: each part reserved, verified and decoded
/// (its rows in the declared order), and checked to start at or after the previous part's last
/// row (the run's order across its parts).
pub(crate) struct RunReader<'i, 's> {
    pub name: String,
    spec: &'i SortedRunSpecV3,
    sealed: &'i Sealed<'s>,
    parts: &'i [VerifiedPart],
    next: usize,
    order: RunOrder,
    held: &'i Held,
    order_bytes: u64,
}

impl<'i, 's> RunReader<'i, 's> {
    pub fn new(
        name: String,
        spec: &'i SortedRunSpecV3,
        sealed: &'i Sealed<'s>,
        parts: &'i [VerifiedPart],
        held: &'i Held,
    ) -> Result<Self, LeafError> {
        Ok(Self {
            name,
            spec,
            sealed,
            parts,
            next: 0,
            order: RunOrder::new(spec)?,
            held,
            order_bytes: 0,
        })
    }

    pub async fn next(&mut self, sorter: &Sorter<'_>) -> Result<Option<ReadPart>, LeafError> {
        let max = sorter.limits.max_buffered_bytes;
        sorter.check_deadline()?;
        let Some(part) = self.parts.get(self.next) else {
            return Ok(None);
        };
        self.next += 1;
        let entry = part.entry();
        if entry.bytes > sorter.limits.max_part_bytes {
            return Err(limit(format!(
                "run part {} has {} bytes, over max_part_bytes {}",
                entry.key, entry.bytes, sorter.limits.max_part_bytes
            )));
        }
        let mut charge = PartCharge::new(
            &self.held.parts,
            entry.bytes.saturating_mul(PART_VERIFY_FACTOR),
        );
        self.held.check("reading a run part", max)?;
        let bytes = self
            .sealed
            .read_part(part, &SortedRunHeaderInspector)
            .await
            .map_err(consume_error)?;
        let decoded = decode_run_part(&bytes, Some(self.spec)).map_err(|e| {
            error(
                e.kind.clone(),
                format!("run {} part {}: {}", self.name, entry.key, e.message),
            )
        })?;
        if decoded.rows != entry.rows {
            return Err(error(
                LeafErrorKindV1::Corrupt,
                format!(
                    "run {} part {} holds {} rows, its manifest entry {}",
                    self.name, entry.key, decoded.rows, entry.rows
                ),
            ));
        }
        self.order
            .follow(&decoded, &format!("run {} part {}", self.name, entry.key))?;
        let order_bytes = self.order.held_bytes();
        self.held.ledgers.fetch_add(
            order_bytes.saturating_sub(self.order_bytes),
            Ordering::Relaxed,
        );
        self.held.ledgers.fetch_sub(
            self.order_bytes.saturating_sub(order_bytes),
            Ordering::Relaxed,
        );
        self.order_bytes = order_bytes;
        self.held.check("checking a run's order", max)?;
        charge.lower(entry.bytes);
        Ok(Some(ReadPart {
            batches: decoded.batches,
            charge,
            rows: decoded.rows,
            bytes: bytes.len() as u64,
        }))
    }
}

impl Drop for RunReader<'_, '_> {
    fn drop(&mut self) {
        self.held
            .ledgers
            .fetch_sub(self.order_bytes, Ordering::Relaxed);
    }
}

/// Opens the task's one input bound to its partition, its seal reserved from its declared size
/// before it is read.
pub(crate) async fn open<'s>(
    sorter: &'s Sorter<'_>,
    input: &axon_scan_task::v3::SealedInputRefV3,
    held: &Held,
) -> Result<Sealed<'s>, LeafError> {
    let id = &sorter.task.identity;
    held.seal.store(input.seal.bytes, Ordering::Relaxed);
    held.check("opening the input's seal", sorter.limits.max_buffered_bytes)?;
    SealedInput::open_with(
        sorter.store,
        input,
        &id.execution_id,
        &id.plan_digest,
        sorter.authorized,
        axon_object_commit::ConsumerOptions {
            max_part_bytes: sorter.limits.max_part_bytes,
            retries: sorter.options.retries,
        },
    )
    .await
    .map_err(consume_error)
}
