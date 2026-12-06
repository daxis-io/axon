//! The native `FinalAggregate` reducer: one contract version 3 `RunPartition` task per hash
//! partition, reading only that partition of a sealed aggregate-state stage.
//!
//! [`execute_run_partition`] runs one invocation:
//!
//! 1. **Admission.** The task validates (`FinalAggregate` operator rules included), its sink root
//!    lies inside the authorized output root with no reserved segment below it, and the sink's
//!    schema fingerprint is that of the rows this aggregate finalizes to.
//! 2. **Inputs.** Each sealed input is opened with the commit protocol's consumer
//!    (`SealedInput::open_with`, bound to this partition, per-part read budget
//!    `limits.max_part_bytes`): seal → receipts → manifest pages (one page at a time) → parts,
//!    every object verified (size, SHA-256, identity, derived keys) before it is used. The input
//!    stage must be an `AggregateStateExchange` of the spec's fingerprint, partitioned exactly as
//!    the output.
//! 3. **Merge.** Each part is decoded group by group with the versioned codec
//!    (`axon-agg-state-v1`: canonical lines, shape, partition, strict key order, trailer count)
//!    and merged in chunks into one `axon_scan_reducer::PartitionReducer` with the existing
//!    semantics and caps (`max_groups`, `max_distinct_values`, checked before the state they
//!    guard is built; exact distinct unions; checked Decimal256 sums). Every part is merged
//!    exactly once: the seal names one winner per input task, the cursor yields each of its parts
//!    once, and a ledger refuses a part key seen twice. Any failure is final: nothing of a failed
//!    invocation becomes a receipt.
//! 4. **Output.** The partition is finalized (Arrow SQL types, independent of every other
//!    partition) and written as **standalone Parquet parts** through the export encoder,
//!    every row in this task's output partition, then the receipt. Parquet keeps the result
//!    readable by the same verified readback as a workload 4 export (and by any Parquet reader);
//!    rows are few (one per group) so transcoding is cheap. Arrow IPC is reserved for row
//!    exchange between stages.
//!
//! Memory: `limits.max_buffered_bytes` is a conservative accounting proxy, reserved before
//! every allocation that grows with the input. While merging it holds twice the merged state
//! (`group_state_bytes` units: a merge stages copies of the groups it touches, and finalization
//! later builds the batch next to the groups), the input part being read (reserved before the
//! read) and twice its decoded chunk (the chunk and the state it adds); then the finalized
//! batch, the receipt and the output encoder, whose every allocation is reserved too. The caps
//! (`max_groups`, `max_distinct_values`) bound the state independently. The measured heap stays
//! within `2 × max_buffered_bytes + 8 MiB` (`dist-harness/tests/reduce_memory.rs`). Time:
//! `deadline_at_ms` is absolute and checked between parts, every chunk and before every write.
//!
//! This crate is never linked into the Worker: reducers have native placement only, and a
//! Worker answers a `RunPartition` task with a typed `UnsupportedFeature` error.
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use axon_object_commit::{
    AttemptWriter, CommitStore, ConsumeError, ConsumerOptions, SealedInput, WriterOptions,
};
use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits, ReadyPart};
use axon_scan_leaf::export::{arrow_input_type, schema_fingerprint, AggStatePartInspector};
use axon_scan_leaf::{Clock, LeafError, TaskRejectedV3};
use axon_scan_reducer::{
    finalize_aggregates_v2, group_state_bytes, PartitionMetrics, PartitionReducer, ReduceError,
    ReducerLimits,
};
use axon_scan_task::key_hash::cmp_canonical_keys;
use axon_scan_task::v3::agg_state::AggStatePartDecoder;
use axon_scan_task::v3::{
    AggStateSpecV3, CompletionReceiptRefV3, FinalAggregateLimitsV3, OperatorSpecV3, OutputKindV3,
    OutputRootV3, PartitionSchemeV3, SealedInputRefV3, SinkSpecV3, TaskEnvelopeV3, TaskKindV3,
    TaskOutputV3, TaskResultV3, CONTRACT_VERSION_V3,
};
use axon_scan_task::{GroupStateV2, LeafErrorKindV1, LeafErrorV1};

/// Groups merged per `add_slice` call while a part is decoded.
pub const CHUNK_GROUPS: usize = 4096;
/// Reserved for the manifest pages the output writer buffers (a reducer writes a few parts).
const MANIFEST_PAGE_RESERVE: u64 = 1 << 20;

/// Test-only fault injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReduceFault {
    /// Stop as if the process were killed after writing this many output parts (or just before
    /// the receipt, if the partition writes fewer): parts are left behind, no receipt exists,
    /// and the invocation answers `Internal`, so the coordinator reruns the partition at a new
    /// fence from the same sealed inputs.
    KillAfterOutputParts(u64),
}

/// Executor-side options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReduceOptions {
    /// Retries of an ambiguous store read or write.
    pub retries: u32,
    /// Caps the task's `max_buffered_bytes` (an executor's share of its memory).
    pub max_buffered_bytes: Option<u64>,
    pub fault: Option<ReduceFault>,
}

impl Default for ReduceOptions {
    fn default() -> Self {
        Self {
            retries: 3,
            max_buffered_bytes: None,
            fault: None,
        }
    }
}

/// What one reducer invocation did. Not part of the contract: executors report it out of band.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReduceMetrics {
    pub partition: u32,
    /// Input tasks (sealed winners) that contributed at least one part to this partition.
    pub input_tasks: u64,
    pub input_parts: u64,
    pub input_bytes: u64,
    /// Partial groups decoded from those parts (before merging).
    pub input_groups: u64,
    pub max_input_part_bytes: u64,
    /// The merged state: peak groups, distinct values and state bytes (`group_state_bytes`).
    pub peak_groups: u64,
    pub peak_distinct_values: u64,
    pub peak_state_bytes: u64,
    pub output_parts: u64,
    pub output_rows: u64,
    pub output_bytes: u64,
    /// The accounted peak: twice the merged state plus the input part and twice its decoded
    /// chunk while merging, or the finalized batch, receipt and encoder while writing.
    pub peak_buffered_bytes: u64,
    pub max_output_part_bytes: u64,
}

impl ReduceMetrics {
    /// A flat JSON object of counters (the executors' out-of-band metrics header).
    pub fn header_json(&self) -> String {
        let fields = [
            ("partition", u64::from(self.partition)),
            ("input_tasks", self.input_tasks),
            ("input_parts", self.input_parts),
            ("input_bytes", self.input_bytes),
            ("input_groups", self.input_groups),
            ("max_input_part_bytes", self.max_input_part_bytes),
            ("peak_groups", self.peak_groups),
            ("peak_distinct_values", self.peak_distinct_values),
            ("peak_state_bytes", self.peak_state_bytes),
            ("parts", self.output_parts),
            ("rows", self.output_rows),
            ("bytes", self.output_bytes),
            ("peak_buffered_bytes", self.peak_buffered_bytes),
            ("max_part_bytes", self.max_output_part_bytes),
        ];
        let body: Vec<String> = fields.iter().map(|(k, v)| format!("\"{k}\":{v}")).collect();
        format!("{{{}}}", body.join(","))
    }

    /// Parses [`Self::header_json`] (missing counters are zero).
    pub fn from_header_json(json: &str) -> Option<Self> {
        let value: serde_json::Value = serde_json::from_str(json).ok()?;
        let get = |k: &str| {
            value
                .get(k)
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0)
        };
        Some(Self {
            partition: u32::try_from(get("partition")).ok()?,
            input_tasks: get("input_tasks"),
            input_parts: get("input_parts"),
            input_bytes: get("input_bytes"),
            input_groups: get("input_groups"),
            max_input_part_bytes: get("max_input_part_bytes"),
            peak_groups: get("peak_groups"),
            peak_distinct_values: get("peak_distinct_values"),
            peak_state_bytes: get("peak_state_bytes"),
            output_parts: get("parts"),
            output_rows: get("rows"),
            output_bytes: get("bytes"),
            peak_buffered_bytes: get("peak_buffered_bytes"),
            max_output_part_bytes: get("max_part_bytes"),
        })
    }
}

/// A reducer invocation's result and its out-of-band metrics.
#[derive(Debug, Clone, PartialEq)]
pub struct ReduceOutcome {
    pub result: TaskResultV3,
    pub metrics: ReduceMetrics,
}

/// The Arrow schema of a spec's input columns.
pub fn input_schema(spec: &AggStateSpecV3) -> SchemaRef {
    Arc::new(Schema::new(
        spec.input_fields
            .iter()
            .map(|f| Field::new(&f.name, arrow_input_type(&f.data_type), f.nullable))
            .collect::<Vec<_>>(),
    ))
}

/// The schema a `FinalAggregate` of `spec` finalizes to (DataFusion 56 result types), and its
/// export schema fingerprint (the stage's sink fingerprint).
pub fn output_schema(spec: &AggStateSpecV3) -> Result<(SchemaRef, String), LeafError> {
    let batch = finalize_aggregates_v2(input_schema(spec), &spec.aggregate, Vec::new())
        .map_err(|e| LeafError::new(LeafErrorKindV1::UnsupportedFeature, e.to_string()))?;
    let schema = batch.schema();
    let fingerprint = schema_fingerprint(schema.fields(), &[])?;
    Ok((schema, fingerprint))
}

fn error(kind: LeafErrorKindV1, message: impl Into<String>) -> LeafError {
    LeafError::new(kind, message)
}

fn invalid(message: impl Into<String>) -> LeafError {
    error(LeafErrorKindV1::InvalidTask, message)
}

fn reduce_error(e: ReduceError) -> LeafError {
    let kind = match &e {
        ReduceError::GroupLimit | ReduceError::DistinctLimit | ReduceError::OutputLimit => {
            LeafErrorKindV1::LimitExceeded
        }
        ReduceError::ArithmeticOverflow => LeafErrorKindV1::ArithmeticOverflow,
        ReduceError::Invalid(_)
        | ReduceError::IncompatibleState
        | ReduceError::WrongPartition { .. } => LeafErrorKindV1::Corrupt,
        _ => LeafErrorKindV1::Internal,
    };
    error(kind, format!("reducer: {e}"))
}

fn consume_error(e: ConsumeError) -> LeafError {
    if let ConsumeError::TooLarge { .. } = e {
        // A verified object over the reducer's read budget is a cap, not corruption.
        return error(LeafErrorKindV1::LimitExceeded, format!("sealed input: {e}"));
    }
    if e.is_structural() {
        error(LeafErrorKindV1::Corrupt, format!("sealed input: {e}"))
    } else {
        error(LeafErrorKindV1::Io, format!("sealed input: {e}"))
    }
}

/// Executes one `RunPartition` `FinalAggregate` task.
///
/// Returns `Err` only when the identity cannot be echoed (wrong version or an invalid
/// identity); every other failure is a typed `LeafErrorV1` in the result. Inputs are read from
/// and output written to `store`, all under `authorized`.
pub async fn execute_run_partition(
    task: &TaskEnvelopeV3,
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    options: ReduceOptions,
) -> Result<ReduceOutcome, TaskRejectedV3> {
    if task.contract_version != CONTRACT_VERSION_V3 {
        return Err(TaskRejectedV3::UnsupportedVersion(task.contract_version));
    }
    task.identity
        .validate()
        .map_err(TaskRejectedV3::InvalidIdentity)?;
    let mut metrics = ReduceMetrics::default();
    let outcome = Reducer {
        task,
        store,
        authorized,
        clock,
        options,
    }
    .run(&mut metrics)
    .await;
    let mut result = TaskResultV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: task.identity.clone(),
        outcome: outcome
            .map(|receipt| TaskOutputV3::ObjectsWritten { receipt })
            .map_err(LeafErrorV1::from),
    };
    if let Err(e) = result.validate_for(task) {
        if result.outcome.is_ok() {
            result.outcome = Err(LeafError::new(
                LeafErrorKindV1::Internal,
                format!("produced an invalid result: {e}"),
            )
            .into());
        }
    }
    Ok(ReduceOutcome { result, metrics })
}

/// Checks the sink root (inside `authorized`, no reserved `_` segment below it).
fn check_sink_root(sink: &SinkSpecV3, authorized: &OutputRootV3) -> Result<(), LeafError> {
    let root = sink
        .authorize(authorized)
        .map_err(|e| invalid(e.to_string()))?;
    let relative = authorized
        .table_root()
        .relative_segments(root.table_root())
        .ok_or_else(|| invalid("the output root is not inside the authorized root"))?;
    if let Some(segment) = relative.iter().find(|s| s.starts_with('_')) {
        return Err(invalid(format!(
            "output root {} has the reserved segment {segment:?} below the authorized root",
            root.url()
        )));
    }
    Ok(())
}

/// Every input part merged so far, by key (a part is merged exactly once), and the parts of
/// each input task by `(stage, task)`. It grows with the input, so its bytes are charged.
#[derive(Default)]
struct InputLedger {
    parts: HashSet<String>,
    tasks: BTreeMap<(String, String), u64>,
    /// The bytes charged for the keys held: each key plus [`LEDGER_ENTRY_BYTES`].
    bytes: u64,
}

/// Charged per ledger entry beyond its key text (hash-set slot, string header, tree node).
const LEDGER_ENTRY_BYTES: u64 = 64;
/// Decoding a state line allocates at most this many times its length (decoded scalars and
/// their vectors, with capacity growth); reserved before the line is decoded.
pub const LINE_DECODE_FACTOR: u64 = 3;
/// Reading a protocol document (the input's seal, a winner's receipt, a manifest page) holds at
/// most this many times its declared size: its bytes and the decoded document. Reserved before
/// the document is read.
pub const DOCUMENT_DECODE_FACTOR: u64 = 3;

/// What the reducer accounts as held, against `limits.max_buffered_bytes` (see [`Held::total`]).
#[derive(Debug, Default, Clone, Copy)]
struct Held {
    /// Merged state, in `group_state_bytes` units.
    state: u64,
    /// The input ledger's retained keys.
    ledger: u64,
    /// The open input's seal, the current winner's receipt and manifest page: declared sizes.
    seal: u64,
    receipt: u64,
    page: u64,
    /// The input part being read.
    part: u64,
    /// The decoded chunk, plus a line about to be decoded at [`LINE_DECODE_FACTOR`] times its
    /// length.
    chunk: u64,
}

impl Held {
    /// Twice the merged state (a merge stages copies of the groups it touches, and finalization
    /// builds the batch next to the groups), the ledger, [`DOCUMENT_DECODE_FACTOR`] times each
    /// document held, the input part, and twice the decoded chunk (the chunk and the state it
    /// adds when merged).
    fn total(&self) -> u64 {
        self.state
            .saturating_mul(2)
            .saturating_add(self.ledger)
            .saturating_add(
                self.seal
                    .saturating_add(self.receipt)
                    .saturating_add(self.page)
                    .saturating_mul(DOCUMENT_DECODE_FACTOR),
            )
            .saturating_add(self.part)
            .saturating_add(self.chunk.saturating_mul(2))
    }
}

/// Refuses, with a typed `LimitExceeded`, a step that would take [`Held::total`] past
/// `limits.max_buffered_bytes`, and records the peak when it fits.
fn charge(
    limits: &FinalAggregateLimitsV3,
    held: &Held,
    what: &str,
    metrics: &mut ReduceMetrics,
) -> Result<(), LeafError> {
    let total = held.total();
    if total > limits.max_buffered_bytes {
        return Err(error(
            LeafErrorKindV1::LimitExceeded,
            format!(
                "{what} needs {total} accounted bytes ({held:?}), over max_buffered_bytes {}",
                limits.max_buffered_bytes
            ),
        ));
    }
    metrics.peak_buffered_bytes = metrics.peak_buffered_bytes.max(total);
    Ok(())
}

/// The bytes a retained key tuple is charged: its vector and every scalar with its text.
fn key_bytes(keys: &[axon_scan_task::ScalarV1]) -> u64 {
    use axon_scan_task::ScalarV1;
    24 + keys
        .iter()
        .map(|k| {
            40 + match k {
                ScalarV1::Utf8(s) | ScalarV1::Binary(s) => s.len() as u64,
                ScalarV1::Decimal128 { value, .. } => value.len() as u64,
                ScalarV1::TimestampMicros { tz: Some(tz), .. } => tz.len() as u64,
                _ => 0,
            }
        })
        .sum::<u64>()
}

/// The key order of one input task's parts of this partition: the codec's strictly ascending
/// key order holds **across** a task's parts in sequence order, so no group can appear in two
/// parts of one task (two parts each counting the same group once would merge to twice its
/// count). The cursor yields a task's parts page by page, last page first, so each part's first
/// and last keys are kept by sequence and checked against its neighbours as it arrives.
#[derive(Default)]
struct TaskOrder {
    task: Option<(String, String)>,
    parts: BTreeMap<u64, (Vec<axon_scan_task::ScalarV1>, Vec<axon_scan_task::ScalarV1>)>,
    /// The ledger bytes charged for the keys kept here.
    bytes: u64,
}

struct Reducer<'a> {
    task: &'a TaskEnvelopeV3,
    store: &'a dyn CommitStore,
    authorized: &'a OutputRootV3,
    clock: &'a dyn Clock,
    options: ReduceOptions,
}

impl Reducer<'_> {
    fn check_deadline(&self) -> Result<(), LeafError> {
        let now = self.clock.now_ms();
        if now >= self.task.deadline_at_ms {
            return Err(error(
                LeafErrorKindV1::LimitExceeded,
                format!(
                    "deadline exceeded: now {now} ms, deadline_at_ms {}",
                    self.task.deadline_at_ms
                ),
            ));
        }
        Ok(())
    }

    async fn run(&self, metrics: &mut ReduceMetrics) -> Result<CompletionReceiptRefV3, LeafError> {
        self.check_deadline()?;
        self.task.validate().map_err(|e| invalid(e.to_string()))?;
        let TaskKindV3::RunPartition {
            operator,
            inputs,
            sink,
            ..
        } = &self.task.task
        else {
            return Err(error(
                LeafErrorKindV1::UnsupportedFeature,
                "a reducer runs RunPartition tasks only",
            ));
        };
        let OperatorSpecV3::FinalAggregate {
            spec,
            partition,
            limits,
        } = operator
        else {
            return Err(error(
                LeafErrorKindV1::UnsupportedFeature,
                "this executor runs the FinalAggregate operator only",
            ));
        };
        metrics.partition = *partition;
        check_sink_root(sink, self.authorized)?;
        let num_partitions = match &sink.partitioning.scheme {
            PartitionSchemeV3::Hash { num_partitions, .. } => *num_partitions,
            _ => 1,
        };
        let (out_schema, fingerprint) = output_schema(spec)?;
        if fingerprint != sink.schema_fingerprint {
            return Err(invalid(format!(
                "the finalized schema has fingerprint {fingerprint}, the sink expects {}",
                sink.schema_fingerprint
            )));
        }
        let mut limits = limits.clone();
        if let Some(cap) = self.options.max_buffered_bytes {
            limits.max_buffered_bytes = limits.max_buffered_bytes.min(cap);
        }
        let mut reducer = PartitionReducer::new(
            *partition,
            num_partitions,
            ReducerLimits {
                max_groups: limits.max_groups,
                max_distinct_values: limits.max_distinct_values,
            },
        )
        .map_err(reduce_error)?;
        let mut ledger = InputLedger::default();
        for input in inputs {
            self.merge_input(
                input,
                spec,
                num_partitions,
                &limits,
                &mut reducer,
                &mut ledger,
                metrics,
            )
            .await?;
        }
        metrics.input_tasks = ledger.tasks.len() as u64;
        let PartitionMetrics {
            peak_groups,
            peak_distinct_values,
            peak_state_bytes,
            ..
        } = reducer.metrics();
        metrics.peak_groups = peak_groups;
        metrics.peak_distinct_values = peak_distinct_values;
        metrics.peak_state_bytes = peak_state_bytes;
        self.check_deadline()?;
        // Finalizing builds the batch next to the groups (at most their state); the ledger is
        // released once every input is merged.
        drop(ledger);
        charge(
            &limits,
            &Held {
                state: peak_state_bytes,
                ..Held::default()
            },
            "finalizing",
            metrics,
        )?;
        let (batch, _) = reducer
            .finalize(input_schema(spec), &spec.aggregate)
            .map_err(reduce_error)?;
        if batch.schema().fields() != out_schema.fields() {
            return Err(error(
                LeafErrorKindV1::Internal,
                "the finalized batch does not have the planned schema",
            ));
        }
        self.check_deadline()?;
        self.write_output(batch, sink, &fingerprint, &limits, metrics)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn merge_input(
        &self,
        input: &SealedInputRefV3,
        spec: &AggStateSpecV3,
        num_partitions: u32,
        limits: &FinalAggregateLimitsV3,
        reducer: &mut PartitionReducer,
        ledger: &mut InputLedger,
        metrics: &mut ReduceMetrics,
    ) -> Result<(), LeafError> {
        let id = &self.task.identity;
        let mut held = Held {
            state: reducer.metrics().peak_state_bytes,
            ledger: ledger.bytes,
            // The seal (every winner, up to the document ceiling) is read and decoded when the
            // input opens: reserved from its declared size before it is fetched.
            seal: input.seal.bytes,
            ..Held::default()
        };
        charge(limits, &held, "opening the sealed input", metrics)?;
        let sealed = SealedInput::open_with(
            self.store,
            input,
            &id.execution_id,
            &id.plan_digest,
            self.authorized,
            ConsumerOptions {
                max_part_bytes: limits.max_part_bytes,
                retries: self.options.retries,
            },
        )
        .await
        .map_err(consume_error)?;
        let seal = sealed.seal();
        if seal.output != OutputKindV3::AggregateStateExchange {
            return Err(invalid(
                "a FinalAggregate input is an aggregate-state stage",
            ));
        }
        let input_partitions = match &seal.partitioning.scheme {
            PartitionSchemeV3::Hash {
                num_partitions,
                columns,
                ..
            } if *columns == spec.aggregate.group_by => *num_partitions,
            PartitionSchemeV3::Single => 1,
            _ => {
                return Err(invalid(
                    "the input stage is not hash-partitioned by the group keys",
                ))
            }
        };
        if input_partitions != num_partitions {
            return Err(invalid(format!(
                "the input stage has {input_partitions} partitions, the output {num_partitions}"
            )));
        }
        let inspector = AggStatePartInspector;
        let mut cursor = sealed.parts();
        let mut order = TaskOrder::default();
        loop {
            self.check_deadline()?;
            held.state = reducer.metrics().peak_state_bytes;
            held.ledger = ledger.bytes;
            held.part = 0;
            held.chunk = 0;
            // Every receipt and manifest page is reserved from its declared size before it is
            // read; a page's entries stay buffered until they are yielded.
            let next = cursor
                .next_budgeted(|what, object| {
                    match what {
                        "receipt" => {
                            held.receipt = object.bytes;
                            held.page = 0;
                        }
                        _ => held.page = object.bytes,
                    }
                    charge(limits, &held, &format!("reading a {what}"), metrics).map_err(|_| {
                        ConsumeError::TooLarge {
                            what,
                            key: object.key.clone(),
                            limit: limits.max_buffered_bytes,
                            size: held.total(),
                        }
                    })
                })
                .await
                .map_err(consume_error)?;
            let Some(part) = next else {
                break;
            };
            let entry = part.entry();
            let task_key = (input.stage_id.clone(), part.task_id().to_string());
            if order.task.as_ref() != Some(&task_key) {
                // A winner's parts come together: the previous task is complete.
                ledger.bytes = ledger.bytes.saturating_sub(order.bytes);
                order = TaskOrder {
                    task: Some(task_key.clone()),
                    ..TaskOrder::default()
                };
            }
            // The ledger's new keys are charged before they are held.
            let new_task = !ledger.tasks.contains_key(&task_key);
            let grow = (entry.key.len() as u64 + LEDGER_ENTRY_BYTES).saturating_add(if new_task {
                (task_key.0.len() + task_key.1.len()) as u64 + LEDGER_ENTRY_BYTES
            } else {
                0
            });
            ledger.bytes = ledger.bytes.saturating_add(grow);
            held.ledger = ledger.bytes;
            charge(limits, &held, "recording an input part", metrics)?;
            if !ledger.parts.insert(entry.key.clone()) {
                return Err(error(
                    LeafErrorKindV1::Corrupt,
                    format!("input part {} would be merged twice", entry.key),
                ));
            }
            *ledger.tasks.entry(task_key).or_default() += 1;
            // A verified part over the read budget is a cap, refused before it is read.
            if entry.bytes > limits.max_part_bytes {
                return Err(error(
                    LeafErrorKindV1::LimitExceeded,
                    format!(
                        "input part {} has {} bytes, over max_part_bytes {}",
                        entry.key, entry.bytes, limits.max_part_bytes
                    ),
                ));
            }
            // The part's bytes are read next to everything held; reserved before the read.
            held.part = entry.bytes;
            charge(limits, &held, "reading an input part", metrics)?;
            let bytes = sealed
                .read_part(&part, &inspector)
                .await
                .map_err(consume_error)?;
            metrics.input_parts += 1;
            metrics.input_bytes += bytes.len() as u64;
            metrics.max_input_part_bytes = metrics.max_input_part_bytes.max(bytes.len() as u64);
            held.part = bytes.len() as u64;
            let corrupt = |reason: String| {
                error(
                    LeafErrorKindV1::Corrupt,
                    format!("input part {}: {reason}", entry.key),
                )
            };
            let mut decoder =
                AggStatePartDecoder::new(&bytes, spec, reducer.partition(), num_partitions)
                    .map_err(|e| corrupt(e.to_string()))?;
            let sequence = entry.sequence;
            let mut first_key: Option<Vec<axon_scan_task::ScalarV1>> = None;
            let mut chunk: Vec<GroupStateV2> = Vec::new();
            let mut chunk_bytes = 0u64;
            loop {
                let Some(line) = decoder.next_line_len() else {
                    // Past the last line: the decoder checks the trailer's count.
                    if decoder
                        .next_group()
                        .map_err(|e| corrupt(e.to_string()))?
                        .is_some()
                    {
                        return Err(error(LeafErrorKindV1::Internal, "a line was not counted"));
                    }
                    break;
                };
                // What decoding the line allocates is reserved before it is decoded.
                let reserve = line.saturating_mul(LINE_DECODE_FACTOR);
                held.chunk = chunk_bytes.saturating_add(reserve);
                let fits = held.total() <= limits.max_buffered_bytes;
                if !chunk.is_empty() && (chunk.len() >= CHUNK_GROUPS || !fits) {
                    self.check_deadline()?;
                    reducer
                        .add_slice(std::mem::take(&mut chunk))
                        .map_err(reduce_error)?;
                    held.state = reducer.metrics().peak_state_bytes;
                    chunk_bytes = 0;
                    held.chunk = reserve;
                }
                charge(
                    limits,
                    &held,
                    &format!("decoding a {line}-byte state line"),
                    metrics,
                )?;
                let group = decoder
                    .next_group()
                    .map_err(|e| corrupt(e.to_string()))?
                    .ok_or_else(|| error(LeafErrorKindV1::Internal, "a counted line is missing"))?;
                if first_key.is_none() {
                    // The part's first key must follow the last key of the task's previous part
                    // (by sequence), before any of this part is merged.
                    let kept = key_bytes(&group.keys).saturating_add(LEDGER_ENTRY_BYTES);
                    ledger.bytes = ledger.bytes.saturating_add(kept);
                    order.bytes = order.bytes.saturating_add(kept);
                    held.ledger = ledger.bytes;
                    charge(limits, &held, "keeping a part's first key", metrics)?;
                    if let Some((_, (_, previous_last))) = order.parts.range(..sequence).next_back()
                    {
                        if cmp_canonical_keys(previous_last, &group.keys) != Ordering::Less {
                            return Err(corrupt(
                                "its first group does not follow the last group of the task's \
                                 previous part (keys must ascend across a task's parts)"
                                    .into(),
                            ));
                        }
                    }
                    first_key = Some(group.keys.clone());
                }
                metrics.input_groups += 1;
                chunk_bytes = chunk_bytes.saturating_add(group_state_bytes(&group));
                held.chunk = chunk_bytes;
                charge(limits, &held, "merging a group", metrics)?;
                chunk.push(group);
            }
            // The part's last key must precede the first key of the task's next part.
            let (Some(first), Some(last)) = (first_key, decoder.last_key()) else {
                return Err(error(LeafErrorKindV1::Internal, "a part without groups"));
            };
            let kept = key_bytes(last);
            ledger.bytes = ledger.bytes.saturating_add(kept);
            order.bytes = order.bytes.saturating_add(kept);
            held.ledger = ledger.bytes;
            charge(limits, &held, "keeping a part's last key", metrics)?;
            if let Some((_, (next_first, _))) = order.parts.range(sequence + 1..).next() {
                if cmp_canonical_keys(last, next_first) != Ordering::Less {
                    return Err(corrupt(
                        "its last group does not precede the first group of the task's next \
                         part (keys must ascend across a task's parts)"
                            .into(),
                    ));
                }
            }
            order.parts.insert(sequence, (first, last.to_vec()));
            if !chunk.is_empty() {
                reducer.add_slice(chunk).map_err(reduce_error)?;
            }
        }
        ledger.bytes = ledger.bytes.saturating_sub(order.bytes);
        Ok(())
    }

    /// Writes the finalized rows as Parquet parts of this task's output partition, then the
    /// receipt.
    async fn write_output(
        &self,
        batch: RecordBatch,
        sink: &SinkSpecV3,
        fingerprint: &str,
        limits: &FinalAggregateLimitsV3,
        metrics: &mut ReduceMetrics,
    ) -> Result<CompletionReceiptRefV3, LeafError> {
        let mut writer = AttemptWriter::new(
            self.store,
            self.task,
            self.authorized,
            WriterOptions {
                retries: self.options.retries,
                ..WriterOptions::default()
            },
        )
        .map_err(|e| error(e.kind(), e.to_string()))?;
        let schema = batch.schema();
        let budget = limits.max_buffered_bytes.max(2);
        let encoder_limits = EncoderLimits {
            task_limit: limits.max_buffered_bytes,
            budget,
            part_target: sink.part_target_bytes.min(budget),
            max_part_bytes: EncoderLimits::part_ceiling(
                sink.part_target_bytes,
                sink.limits.max_bytes,
            ),
            max_open_partitions: 1,
            max_parts: sink.limits.max_parts,
            max_bytes: sink.limits.max_bytes,
        };
        let mut encoder = Encoder::new(&schema, &sink.partitioning, fingerprint, encoder_limits)?;
        // The finalized batch is held until every slice of it is encoded, and the writer's
        // manifest page and receipt until it finishes (a reducer writes few parts: one page).
        let outside = (batch.get_array_memory_size() as u64)
            .saturating_add(axon_scan_task::v3::MAX_RECEIPT_BYTES_V3)
            .saturating_add(MANIFEST_PAGE_RESERVE);
        if outside > limits.max_buffered_bytes {
            return Err(error(
                LeafErrorKindV1::LimitExceeded,
                format!(
                    "the finalized partition and its receipt hold {outside} bytes, over \
                     max_buffered_bytes {}",
                    limits.max_buffered_bytes
                ),
            ));
        }
        let mut emitted = 0u64;
        // Slices are produced lazily (zero-copy views of the batch), never collected.
        for slice in encoder.slices(&batch) {
            // Routing is drained one partition group at a time; what it holds (the row index
            // groups) counts as held outside the encoder.
            let mut routed = encoder.route(&slice, outside)?;
            while let Some((partition, piece)) =
                routed.next(&mut encoder, outside.saturating_add(routed.held()))?
            {
                let held = outside.saturating_add(routed.held());
                // Split by the piece's own row widths, so skewed rows never overfill a part.
                for fitted in encoder.fit(piece) {
                    while let Some(part) = encoder.make_room(partition, &fitted, held)? {
                        self.emit(&mut writer, part, &mut emitted, metrics).await?;
                    }
                    if let Some(part) = encoder.write(partition, &fitted, held)? {
                        self.emit(&mut writer, part, &mut emitted, metrics).await?;
                    }
                }
            }
        }
        while let Some(part) = encoder.close_next(outside)? {
            self.emit(&mut writer, part, &mut emitted, metrics).await?;
        }
        let stats = encoder.stats();
        metrics.peak_buffered_bytes = metrics.peak_buffered_bytes.max(stats.peak_task_bytes);
        if let Some(ReduceFault::KillAfterOutputParts(_)) = self.options.fault {
            return Err(error(
                LeafErrorKindV1::Internal,
                "reducer killed before its receipt (fault injection)",
            ));
        }
        self.check_deadline()?;
        writer
            .finish()
            .await
            .map_err(|e| error(e.kind(), e.to_string()))
    }

    async fn emit(
        &self,
        writer: &mut AttemptWriter<'_, dyn CommitStore + '_>,
        part: ReadyPart,
        emitted: &mut u64,
        metrics: &mut ReduceMetrics,
    ) -> Result<(), LeafError> {
        self.check_deadline()?;
        let size = part.bytes.len() as u64;
        metrics.output_parts += 1;
        metrics.output_rows += part.rows;
        metrics.output_bytes += size;
        metrics.max_output_part_bytes = metrics.max_output_part_bytes.max(size);
        writer
            .write_part(part.partition, part.partition_values, part.rows, part.bytes)
            .await
            .map_err(|e| error(e.kind(), e.to_string()))?;
        *emitted += 1;
        if let Some(ReduceFault::KillAfterOutputParts(n)) = self.options.fault {
            if *emitted >= n {
                return Err(error(
                    LeafErrorKindV1::Internal,
                    format!("reducer killed after {emitted} output parts (fault injection)"),
                ));
            }
        }
        Ok(())
    }
}
