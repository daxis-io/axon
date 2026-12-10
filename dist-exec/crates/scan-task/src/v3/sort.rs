//! `axon-sorted-run-v1` and the sort operators: distributed `ORDER BY`, top-k and
//! `ROW_NUMBER()` windows over object storage.
//!
//! **Sorted runs.** A `SortRun` task sorts the rows of a disjoint set of a row exchange's tasks
//! and writes them as one **sorted run**; a `MergeRuns` task merges up to
//! [`MAX_MERGE_FAN_IN_V3`] runs into one run (an intermediate pass) or into the ordered result.
//! A run is the parts one task writes, in part sequence order, to partition 0 of a
//! [`super::OutputKindV3::SortedRunExchange`] stage. Each part is a row exchange part: one Arrow
//! IPC stream with the same framing, canonical physical form and header-first validation as
//! `axon-row-exchange-v1` (no compression, no dictionaries, no field metadata, 64-byte
//! alignment, at least one row, nothing after the end-of-stream marker), whose schema metadata
//! holds exactly one entry, [`SORTED_RUN_HEADER_KEY`]: the canonical JSON of
//! [`SortedRunHeaderV1`]. Instead of a routing the header **declares the order**
//! ([`SortedRunSpecV3::order`]): every row is ordered after the one before it, within a part and
//! across the run's parts in sequence (equal keys may repeat). A decoder refuses a part whose
//! rows violate the declared order as `Corrupt`, and a reader refuses a run whose part `n + 1`
//! starts before part `n` ends.
//!
//! **Order.** A [`SortKeyV3`] is a column, ASC or DESC, NULLS FIRST or LAST. Comparison is
//! Arrow's (DataFusion 56's): floats in IEEE 754 total order (`-NaN < -inf < … < -0.0 < 0.0 < …
//! < inf < NaN`), strings and binaries bytewise, decimals by value, dates and timestamps by
//! instant, booleans `false < true`.
//!
//! **Fingerprints.** [`SortedRunSpecV3::fingerprint`] is SHA-256 of
//! `{"codec":"axon-sorted-run-v1","spec":<spec>}` (every field, its type and nullability, and the
//! order): a merge accepts only runs of its own rows and order. The ordered result's stage
//! fingerprint, [`ordered_parquet_fingerprint`], binds the Parquet export fingerprint of its rows
//! to the order, so the manifest (every receipt, the seal and the stage plan) declares the order
//! the parts' sequence follows.
//!
//! The encoder and decoder live with the executors (`axon-scan-leaf`), which have Arrow.
use serde::{Deserialize, Serialize};

use super::row_exchange::{sha256_hex, RowExchangeSpecV3, RowFieldV3, MAX_ROW_FIELDS_V3};
use super::{
    validate_id, PartitionSchemeV3, PartitioningSpecV3, ValidationErrorV3,
    MAX_COLUMN_NAME_BYTES_V3, MAX_PARTITION_COLUMNS_V3,
};
use crate::v3::agg_state::AggInputTypeV3;

/// The codec name every sorted-run part's header carries.
pub const SORTED_RUN_CODEC_V1: &str = "axon-sorted-run-v1";
/// The Arrow IPC schema metadata key holding a part's [`SortedRunHeaderV1`].
pub const SORTED_RUN_HEADER_KEY: &str = "axon.sorted_run";
/// The codec name of the ordered result's fingerprint document.
pub const ORDERED_PARQUET_CODEC_V1: &str = "axon-ordered-parquet-v1";
/// The most sort keys of one order (ORDER BY keys and tie keys together).
pub const MAX_SORT_KEYS_V3: usize = MAX_PARTITION_COLUMNS_V3;
/// The most runs one merge reads.
pub const MAX_MERGE_FAN_IN_V3: usize = 64;
/// The most input tasks one sort task reads.
pub const MAX_SORT_INPUT_TASKS_V3: usize = 4096;
/// The largest `fetch` (offset + k rows) a sort or merge may keep: top-k memory is proportional
/// to it, so the planner caps it lower (`OrderBySpec::max_top_k_rows`).
pub const MAX_SORT_FETCH_ROWS_V3: u64 = 1 << 24;
/// The most rows of one sort, merge or window batch (the DataFusion batch size).
pub const MAX_SORT_BATCH_ROWS_V3: u64 = 1 << 16;

/// One sort key: a column, its direction and where its NULLs go.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SortKeyV3 {
    pub column: String,
    /// `DESC` when true.
    pub descending: bool,
    /// `NULLS FIRST` when true, `NULLS LAST` otherwise.
    pub nulls_first: bool,
}

fn bad(reason: &'static str) -> ValidationErrorV3 {
    ValidationErrorV3::InvalidSortOperator(reason)
}

/// Checks that `names` are 1..=256-byte unique names (`max` of them at most).
fn unique_names<'a>(
    names: impl Iterator<Item = &'a String>,
    max: usize,
    what: &'static str,
) -> Result<usize, ValidationErrorV3> {
    let mut seen = std::collections::HashSet::new();
    for name in names {
        if name.is_empty() || name.len() > MAX_COLUMN_NAME_BYTES_V3 {
            return Err(bad("a column name must be 1..=256 bytes"));
        }
        if !seen.insert(name) {
            return Err(bad(what));
        }
    }
    if seen.len() > max {
        return Err(bad("too many columns"));
    }
    Ok(seen.len())
}

/// Checks that every key of `order` names a sortable field of `fields`, each column once
/// (`what` is the duplicate's message).
fn check_order(
    fields: &[RowFieldV3],
    order: &[SortKeyV3],
    what: &'static str,
) -> Result<(), ValidationErrorV3> {
    unique_names(order.iter().map(|k| &k.column), MAX_SORT_KEYS_V3, what)?;
    for key in order {
        let field = fields
            .iter()
            .find(|f| f.name == key.column)
            .ok_or(bad("a sort key is not a field"))?;
        if matches!(field.data_type, AggInputTypeV3::CountOnly { .. }) {
            return Err(bad("a sort key must be a scalar column"));
        }
    }
    Ok(())
}

fn check_fields(fields: &[RowFieldV3]) -> Result<(), ValidationErrorV3> {
    let n = unique_names(
        fields.iter().map(|f| &f.name),
        MAX_ROW_FIELDS_V3,
        "duplicate column name",
    )?;
    if n == 0 {
        return Err(bad("rows carry 1..=256 fields"));
    }
    for field in fields {
        field.data_type.validate()?;
        if matches!(field.data_type, AggInputTypeV3::CountOnly { .. }) {
            return Err(bad("sorted rows carry scalar columns only"));
        }
    }
    Ok(())
}

/// What a sorted run carries: its rows' fields and the order they are in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SortedRunSpecV3 {
    /// The rows' columns (1..=256, unique names, scalar types).
    pub fields: Vec<RowFieldV3>,
    /// The order every run of this spec is in (1..=32 keys, each a field, each column once).
    pub order: Vec<SortKeyV3>,
}

#[derive(Serialize)]
struct RunFingerprintDoc<'a> {
    codec: &'a str,
    spec: &'a SortedRunSpecV3,
}

#[derive(Serialize)]
struct OrderedFingerprintDoc<'a> {
    codec: &'a str,
    schema_fingerprint: &'a str,
    order: &'a [SortKeyV3],
}

impl SortedRunSpecV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_fields(&self.fields)?;
        if self.order.is_empty() {
            return Err(bad("an order needs 1..=32 sort keys"));
        }
        check_order(&self.fields, &self.order, "a sort key repeats a column")
    }

    /// The field `name`.
    pub fn field(&self, name: &str) -> Option<&RowFieldV3> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// The index of field `name`.
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }

    /// The schema fingerprint of runs of this spec: SHA-256 (lowercase hex) of the canonical JSON
    /// `{"codec":"axon-sorted-run-v1","spec":<this spec>}`.
    pub fn fingerprint(&self) -> String {
        let doc = RunFingerprintDoc {
            codec: SORTED_RUN_CODEC_V1,
            spec: self,
        };
        sha256_hex(&serde_json::to_vec(&doc).unwrap_or_default())
    }
}

/// The ordered result's stage fingerprint: SHA-256 of the canonical JSON
/// `{"codec":"axon-ordered-parquet-v1","schema_fingerprint":<export fingerprint>,"order":[…]}`,
/// where the export fingerprint is the Parquet parts' own (their footer declares it). The
/// stage plan, every receipt and the seal carry it, so the manifest declares the order its part
/// sequence follows; a reader recomputes it from the order it expects.
pub fn ordered_parquet_fingerprint(schema_fingerprint: &str, order: &[SortKeyV3]) -> String {
    let doc = OrderedFingerprintDoc {
        codec: ORDERED_PARQUET_CODEC_V1,
        schema_fingerprint,
        order,
    };
    sha256_hex(&serde_json::to_vec(&doc).unwrap_or_default())
}

/// The header of one sorted-run part, held in its Arrow IPC schema metadata under
/// [`SORTED_RUN_HEADER_KEY`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SortedRunHeaderV1 {
    pub codec: String,
    pub schema_fingerprint: String,
    /// The part's partition: always 0 (a run stage is single-partitioned).
    pub partition: u32,
    pub spec: SortedRunSpecV3,
}

impl SortedRunHeaderV1 {
    pub fn new(spec: &SortedRunSpecV3, partition: u32) -> Self {
        Self {
            codec: SORTED_RUN_CODEC_V1.into(),
            schema_fingerprint: spec.fingerprint(),
            partition,
            spec: spec.clone(),
        }
    }

    /// The canonical JSON text (what a part's metadata holds).
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Decodes a header, accepting only its canonical text, and checks it: the codec name, a
    /// valid spec whose fingerprint is the declared one, and partition 0.
    pub fn from_json(text: &str) -> Result<Self, String> {
        let header: Self = serde_json::from_str(text).map_err(|e| format!("header: {e}"))?;
        if header.to_json() != text {
            return Err("the header is not in canonical encoding".into());
        }
        if header.codec != SORTED_RUN_CODEC_V1 {
            return Err(format!(
                "codec {:?}, expected {SORTED_RUN_CODEC_V1:?}",
                header.codec
            ));
        }
        header.spec.validate().map_err(|e| e.to_string())?;
        let fingerprint = header.spec.fingerprint();
        if header.schema_fingerprint != fingerprint {
            return Err(format!(
                "the header declares fingerprint {}, its spec's is {fingerprint}",
                header.schema_fingerprint
            ));
        }
        if header.partition != 0 {
            return Err(format!(
                "partition {} (a sorted run is partition 0)",
                header.partition
            ));
        }
        Ok(header)
    }
}

/// Sort one disjoint set of a row exchange's tasks into one run: read `input_tasks`' parts of
/// the input (port 0), sort them by `run.order` with DataFusion 56's `SortExec` (spilling to a
/// bounded scratch directory), keep the first `fetch` rows when set (top-k), and write them as a
/// sorted run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SortRunSpecV3 {
    /// The row exchange read (its fingerprint is the input's schema fingerprint).
    pub input: RowExchangeSpecV3,
    /// The input stage's tasks whose parts this run sorts (1..=4096 ids, each once). A plan's
    /// sort tasks list disjoint sets covering every input task.
    pub input_tasks: Vec<String>,
    /// The run written: the input's fields, in its order.
    pub run: SortedRunSpecV3,
    /// Top-k: only the first `fetch` rows (`offset + k`) are kept; `null` keeps every row.
    #[serde(deserialize_with = "Option::deserialize")]
    pub fetch: Option<u64>,
}

/// Merge up to [`MAX_MERGE_FAN_IN_V3`] sorted runs of one stage (each a task of the input stage,
/// read in part sequence order) with DataFusion 56's `SortPreservingMergeExec`, skip `offset`
/// rows and keep `fetch` (all when `null`), and write one run (a `SortedRunExchange` sink) or the
/// ordered result (a Parquet sink whose fingerprint is [`ordered_parquet_fingerprint`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MergeRunsSpecV3 {
    /// The runs read and the order kept.
    pub run: SortedRunSpecV3,
    /// The input stage's tasks whose runs are merged (1..=64 ids, each once).
    pub runs: Vec<String>,
    /// Rows skipped (an `OFFSET`): only the final merge (a Parquet sink) may skip.
    pub offset: u64,
    /// Rows kept after `offset`; `null` keeps every row.
    #[serde(deserialize_with = "Option::deserialize")]
    pub fetch: Option<u64>,
}

/// `ROW_NUMBER() OVER (PARTITION BY <input key columns> ORDER BY <order>, <ties>)` over one hash
/// partition of a row exchange routed by the `PARTITION BY` keys: DataFusion 56's `SortExec`
/// (spilling) then `BoundedWindowAggExec`. The output is every input field, then `output_name`
/// (non-null `UInt64`), as Parquet parts of the window's partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowNumberSpecV3 {
    /// The row exchange read: routed by the `PARTITION BY` columns (its key columns).
    pub input: RowExchangeSpecV3,
    /// The `ORDER BY` keys (0..=31).
    pub order: Vec<SortKeyV3>,
    /// The declared tie-breakers (1..=32 with `order`): the window's order is `order` then
    /// `ties`, so row numbers are deterministic exactly when the keys together are unique within
    /// a partition. A window without them is refused at planning.
    pub ties: Vec<SortKeyV3>,
    /// The row number column's name (not an input field).
    pub output_name: String,
}

impl RowNumberSpecV3 {
    /// The window's whole order: `order`, then `ties`.
    pub fn window_order(&self) -> Vec<SortKeyV3> {
        self.order.iter().chain(&self.ties).cloned().collect()
    }
}

/// Caps of one sort, merge or window task. The operator runs in DataFusion 56 under a bounded
/// memory pool and spills to a scratch directory of bounded size; everything outside the pool
/// is accounted against `max_buffered_bytes`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SortLimitsV3 {
    /// The largest input part read (the consumer's per-part read budget).
    pub max_part_bytes: u64,
    /// The DataFusion memory pool (sort buffers, merge cursors, window state). An overage that
    /// cannot spill is a typed `LimitExceeded`.
    pub max_pool_bytes: u64,
    /// The spill files the task may hold in its scratch directory at once. More is a typed
    /// `LimitExceeded`.
    pub max_scratch_bytes: u64,
    /// Rows per DataFusion batch (1..=65,536), lowered so a batch of the widest rows fits.
    pub batch_rows: u64,
    /// The accounting bound of everything outside the pool (a conservative proxy, reserved
    /// before every allocation that grows with the input): documents, ledgers, the parts alive,
    /// the batch being encoded, the encoder, the manifest and the receipt.
    pub max_buffered_bytes: u64,
}

impl SortLimitsV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        if self.max_part_bytes == 0
            || self.max_pool_bytes == 0
            || self.max_scratch_bytes == 0
            || self.max_buffered_bytes == 0
        {
            return Err(bad("every sort limit must be positive"));
        }
        if !(1..=MAX_SORT_BATCH_ROWS_V3).contains(&self.batch_rows) {
            return Err(bad("batch_rows must be 1..=65536"));
        }
        Ok(())
    }
}

fn check_fetch(fetch: Option<u64>) -> Result<(), ValidationErrorV3> {
    match fetch {
        Some(0) => Err(bad("fetch must keep at least one row")),
        Some(n) if n > MAX_SORT_FETCH_ROWS_V3 => Err(bad("fetch exceeds 2^24 rows")),
        _ => Ok(()),
    }
}

fn check_ids(ids: &[String], max: usize, what: &'static str) -> Result<(), ValidationErrorV3> {
    if ids.is_empty() || ids.len() > max {
        return Err(bad(what));
    }
    let mut seen = std::collections::HashSet::new();
    for id in ids {
        validate_id("task_id", id)?;
        if !seen.insert(id) {
            return Err(bad("a task is listed twice"));
        }
    }
    Ok(())
}

/// The input every sort operator reads: exactly one, on port 0.
fn single_input(
    inputs: &[super::SealedInputRefV3],
) -> Result<&super::SealedInputRefV3, ValidationErrorV3> {
    match inputs {
        [input] if input.port == 0 => Ok(input),
        _ => Err(bad("a sort operator reads exactly one input, on port 0")),
    }
}

fn single_partitioned(sink: &super::SinkSpecV3) -> bool {
    sink.partitioning.scheme == PartitionSchemeV3::Single
}

/// `SortRun` rules: one input of the exchange's fingerprint, the output partition 0, and a
/// single-partitioned sorted-run sink of the run's fingerprint.
pub(crate) fn validate_sort_run(
    spec: &SortRunSpecV3,
    limits: &SortLimitsV3,
    inputs: &[super::SealedInputRefV3],
    output_partition: Option<u32>,
    sink: &super::SinkSpecV3,
) -> Result<(), ValidationErrorV3> {
    spec.input.validate()?;
    spec.run.validate()?;
    limits.validate()?;
    check_fetch(spec.fetch)?;
    check_ids(
        &spec.input_tasks,
        MAX_SORT_INPUT_TASKS_V3,
        "a sort reads 1..=4096 input tasks",
    )?;
    if spec.run.fields != spec.input.fields {
        return Err(bad("a run carries exactly the input's fields"));
    }
    let input = single_input(inputs)?;
    if input.schema_fingerprint != spec.input.fingerprint() {
        return Err(bad(
            "the input's schema fingerprint is not its row-exchange fingerprint",
        ));
    }
    if input.partition >= spec.input.routing.num_partitions {
        return Err(bad("the input partition is outside the exchange's routing"));
    }
    if output_partition != Some(0) {
        return Err(bad("a run is output partition 0"));
    }
    if sink.output != super::OutputKindV3::SortedRunExchange || !single_partitioned(sink) {
        return Err(bad("a sort writes a single-partitioned sorted-run sink"));
    }
    if sink.schema_fingerprint != spec.run.fingerprint() {
        return Err(bad("the sink's fingerprint is not the run's"));
    }
    Ok(())
}

/// `MergeRuns` rules: one input of the run's fingerprint (partition 0), the output partition 0,
/// and either a sorted-run sink of the run's fingerprint (no offset) or a single-partitioned
/// Parquet sink (the final merge; its ordered fingerprint is checked by the executor, which
/// derives the export schema).
pub(crate) fn validate_merge_runs(
    spec: &MergeRunsSpecV3,
    limits: &SortLimitsV3,
    inputs: &[super::SealedInputRefV3],
    output_partition: Option<u32>,
    sink: &super::SinkSpecV3,
) -> Result<(), ValidationErrorV3> {
    spec.run.validate()?;
    limits.validate()?;
    check_fetch(spec.fetch)?;
    check_ids(&spec.runs, MAX_MERGE_FAN_IN_V3, "a merge reads 1..=64 runs")?;
    if spec.offset > MAX_SORT_FETCH_ROWS_V3 {
        return Err(bad("offset exceeds 2^24 rows"));
    }
    let input = single_input(inputs)?;
    if input.schema_fingerprint != spec.run.fingerprint() || input.partition != 0 {
        return Err(bad(
            "the input is partition 0 of a sorted-run stage of the run's fingerprint",
        ));
    }
    if output_partition != Some(0) || !single_partitioned(sink) {
        return Err(bad(
            "a merge writes output partition 0 of a single partition",
        ));
    }
    match sink.output {
        super::OutputKindV3::SortedRunExchange => {
            if spec.offset != 0 {
                return Err(bad("only the final merge skips an offset"));
            }
            if sink.schema_fingerprint != spec.run.fingerprint() {
                return Err(bad("the sink's fingerprint is not the run's"));
            }
            Ok(())
        }
        super::OutputKindV3::ParquetExport => Ok(()),
        _ => Err(bad(
            "a merge writes a sorted run or the ordered Parquet result",
        )),
    }
}

/// `RowNumber` rules: one input of the exchange's fingerprint and the window's partition, the
/// output partition is the window's, and a Parquet sink hash-partitioned exactly as the input
/// is routed (by the `PARTITION BY` columns).
pub(crate) fn validate_row_number(
    spec: &RowNumberSpecV3,
    partition: u32,
    limits: &SortLimitsV3,
    inputs: &[super::SealedInputRefV3],
    output_partition: Option<u32>,
    sink: &super::SinkSpecV3,
) -> Result<(), ValidationErrorV3> {
    spec.input.validate()?;
    limits.validate()?;
    check_fields(&spec.input.fields)?;
    if spec.ties.is_empty() {
        return Err(bad(
            "ROW_NUMBER needs declared tie-breaker columns (the result is otherwise \
             nondeterministic)",
        ));
    }
    let order = spec.window_order();
    check_order(
        &spec.input.fields,
        &order,
        "an ORDER BY or tie key repeats a column",
    )?;
    if spec.output_name.is_empty()
        || spec.output_name.len() > MAX_COLUMN_NAME_BYTES_V3
        || spec.input.field(&spec.output_name).is_some()
    {
        return Err(bad(
            "the row number column needs a 1..=256-byte name that is not an input field",
        ));
    }
    if partition >= spec.input.routing.num_partitions {
        return Err(bad(
            "the partition is outside the routing's partition count",
        ));
    }
    let input = single_input(inputs)?;
    if input.partition != partition || input.schema_fingerprint != spec.input.fingerprint() {
        return Err(bad(
            "the input is the window's partition of its row exchange (fingerprint and partition)",
        ));
    }
    if output_partition != Some(partition) {
        return Err(bad("the output partition is the window's partition"));
    }
    if sink.output != super::OutputKindV3::ParquetExport {
        return Err(bad("a window writes numbered rows as Parquet parts"));
    }
    let expected: PartitioningSpecV3 = spec.input.partitioning();
    if sink.partitioning != expected {
        return Err(bad(
            "the output is hash-partitioned exactly as the input is routed",
        ));
    }
    Ok(())
}
