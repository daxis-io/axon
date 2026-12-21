//! Contract version 3: the internal envelope for object-backed execution.
//!
//! Version 3 is **internal**: it is never served on `POST /scan`, whose readers
//! ([`crate::ScanTask::from_json`], [`crate::LeafResult::from_json`]) still accept exactly
//! versions 1 and 2. Version 3 has its own typed readers and validation, and versions 1 and 2
//! are unchanged.
//!
//! A version 3 task ([`TaskEnvelopeV3`]) carries an execution-wide identity
//! ([`TaskIdentityV3`]: execution, plan digest, stage, task, attempt fence and invocation) and
//! one task kind ([`TaskKindV3`]): `ScanToObjects` (a version 2 scan whose output goes to object
//! storage through a [`SinkSpecV3`]) or `RunPartition` (a named operator over sealed input
//! stages). Results ([`TaskResultV3`]) never carry rows: they reference one immutable
//! [`CompletionReceiptV3`] whose paged manifest ([`ManifestPageV3`]) lists every part written.
//! The coordinator's durable records ([`StagePlanV3`], [`TaskFenceRecordV3`],
//! [`StageSealV3`], [`ExecutionRecordV3`]) are also version 3 documents, and every object key
//! is derived by [`keys::OutputRootV3`] from validated identifiers under one authorized root.
//! `axon-object-commit` implements the commit protocol over these types.
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashSet;

use crate::location::{self, LocationError};
use crate::{
    decode_version, DecodeError, KeyHashV2, LeafErrorV1, ScalarV1, ScanTaskV2, ValidationError,
    MAX_OUTPUT_PARTITIONS,
};

pub mod agg_state;
pub mod broadcast;
pub mod keys;
pub mod row_exchange;
pub mod sort;
pub use agg_state::{
    AggInputFieldV3, AggInputTypeV3, AggStateError, AggStatePartHeaderV1, AggStateSpecV3,
    AggStateTrailerV1, AGG_STATE_CODEC_V1,
};
pub use broadcast::{BroadcastJoinLimitsV3, ProbeSplitV3, MAX_PROBE_SPLITS_V3};
pub use keys::{AttemptObjectV3, OutputRootV3, StageObjectV3};
pub use row_exchange::{
    HashJoinLimitsV3, HashJoinSpecV3, JoinKeyTypeV3, JoinSideV3, JoinTypeV3, RowExchangeHeaderV1,
    RowExchangeSpecV3, RowFieldV3, RowRoutingV3, RowTypeV3, ROW_EXCHANGE_CODEC_V1,
    ROW_EXCHANGE_HEADER_KEY, ROW_ROUTING_VERSION_V1,
};
pub use sort::{
    ordered_parquet_fingerprint, MergeRunsSpecV3, RowNumberSpecV3, SortKeyV3, SortLimitsV3,
    SortRunSpecV3, SortedRunHeaderV1, SortedRunSpecV3, MAX_MERGE_FAN_IN_V3, MAX_SORT_FETCH_ROWS_V3,
    ORDERED_PARQUET_CODEC_V1, SORTED_RUN_CODEC_V1, SORTED_RUN_HEADER_KEY,
};

pub const CONTRACT_VERSION_V3: u32 = 3;
/// The only partitioning spec version.
pub const PARTITIONING_VERSION_V3: u32 = 1;
/// The longest identifier (execution, stage, task, invocation), in UTF-8 bytes.
pub const MAX_ID_BYTES_V3: usize = 128;
/// The most part entries in one manifest page.
pub const MAX_PAGE_ENTRIES_V3: usize = 1024;
/// The most planned tasks in one stage.
pub const MAX_STAGE_TASKS_V3: usize = 16_384;
/// The most stages one execution registers.
pub const MAX_STAGES_V3: usize = 256;
/// The most partitioning columns.
pub const MAX_PARTITION_COLUMNS_V3: usize = 32;
/// The longest partitioning column name, in UTF-8 bytes.
pub const MAX_COLUMN_NAME_BYTES_V3: usize = 256;
/// The most JSON bytes one part entry's `partition_values` may encode to.
pub const MAX_PARTITION_VALUES_BYTES_V3: usize = 1024;
/// The longest fence grant id, in UTF-8 bytes.
pub const MAX_GRANT_ID_BYTES_V3: usize = 256;
/// Byte ceilings for stored documents. Writers refuse to create a larger document and readers
/// refuse to read one (the store read itself is bounded), so every read is bounded before it is
/// buffered or decoded.
pub const MAX_EXECUTION_RECORD_BYTES_V3: u64 = 128 << 10;
pub const MAX_TASK_FENCE_BYTES_V3: u64 = 16 << 10;
pub const MAX_STAGE_PLAN_BYTES_V3: u64 = 8 << 20;
/// A stage outcome: a seal (up to [`MAX_STAGE_TASKS_V3`] winners) or a closure tombstone.
pub const MAX_STAGE_OUTCOME_BYTES_V3: u64 = 64 << 20;
pub const MAX_RECEIPT_BYTES_V3: u64 = 64 << 10;
pub const MAX_PAGE_BYTES_V3: u64 = 8 << 20;
/// The most sealed inputs of one `RunPartition` task.
pub const MAX_INPUTS_V3: usize = 64;
/// The longest object key, in UTF-8 bytes (R2 and S3 allow 1,024).
pub const MAX_KEY_BYTES_V3: usize = 1024;
/// The longest cancellation reason, in UTF-8 bytes.
pub const MAX_REASON_BYTES_V3: usize = 1024;

fn version_v3<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    let v = u32::deserialize(d)?;
    if v != CONTRACT_VERSION_V3 {
        return Err(serde::de::Error::custom(format!(
            "unsupported contract version {v}"
        )));
    }
    Ok(v)
}

/// A version 3 document that fails validation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ValidationErrorV3 {
    #[error("unsupported contract version {0}")]
    UnsupportedVersion(u32),
    #[error("invalid {field}: {reason}")]
    InvalidId {
        field: &'static str,
        reason: &'static str,
    },
    #[error("{0} must be 64 lowercase hex digits (SHA-256)")]
    InvalidDigest(&'static str),
    #[error("the attempt fence must be at least 1")]
    InvalidFence,
    #[error("invalid checksum: {0}")]
    InvalidChecksum(&'static str),
    #[error("invalid object key {key}: {reason}")]
    InvalidKey { key: String, reason: String },
    #[error("invalid output root: {0}")]
    InvalidOutputRoot(LocationError),
    #[error("invalid input root: {0}")]
    InvalidInputRoot(LocationError),
    #[error("output root {output} is not inside the authorized root {authorized}")]
    OutputRootNotAuthorized { output: String, authorized: String },
    #[error("output root {output} overlaps the table root {table}")]
    OutputRootOverlapsTable { output: String, table: String },
    #[error("unsupported partitioning version {0}")]
    UnsupportedPartitioningVersion(u32),
    #[error("invalid partitioning: {0}")]
    InvalidPartitioning(&'static str),
    #[error("num_partitions {0} is outside 1..=4096")]
    InvalidPartitionCount(u32),
    #[error("partition {partition} does not fit the partitioning: {reason}")]
    InvalidPartition {
        partition: u32,
        reason: &'static str,
    },
    #[error(
        "all sink limits and the part target must be positive, and the target at most max_bytes"
    )]
    InvalidSinkLimits,
    #[error("invalid sink: {0}")]
    InvalidSink(&'static str),
    #[error("column {0} is not projected")]
    ColumnNotProjected(String),
    #[error("the deadline must be positive")]
    InvalidDeadline,
    #[error("the embedded scan does not match the task identity: {0}")]
    IdentityMismatch(&'static str),
    #[error("invalid embedded version 2 scan: {0}")]
    Scan(ValidationError),
    #[error("a RunPartition task needs 1..=64 inputs, got {0}")]
    InvalidInputCount(usize),
    #[error("duplicate input (port {port}, stage {stage_id}, partition {partition})")]
    DuplicateInput {
        port: u32,
        stage_id: String,
        partition: u32,
    },
    #[error("input stage {0} is the task's own stage")]
    SelfInput(String),
    #[error("{what} key {actual} is not the derived key {expected}")]
    KeyMismatch {
        what: &'static str,
        expected: String,
        actual: String,
    },
    #[error("invalid manifest totals: {0}")]
    InvalidTotals(&'static str),
    #[error("invalid manifest page: {0}")]
    InvalidPage(&'static str),
    #[error("invalid part entry {key}: {reason}")]
    InvalidPart { key: String, reason: &'static str },
    #[error("a stage needs 1..=16384 planned tasks, got {0}")]
    InvalidTaskCount(usize),
    #[error("duplicate task id {0}")]
    DuplicateTask(String),
    #[error("invalid fence record: {0}")]
    InvalidFenceRecord(&'static str),
    #[error("invalid stage seal: {0}")]
    InvalidSeal(&'static str),
    #[error("invalid execution record: {0}")]
    InvalidExecution(&'static str),
    #[error("invalid scalar: {0}")]
    InvalidScalar(ValidationError),
    #[error("invalid stage plan: {0}")]
    InvalidPlan(&'static str),
    #[error("invalid aggregate-state spec: {0}")]
    InvalidAggStateSpec(&'static str),
    #[error("invalid FinalAggregate operator: {0}")]
    InvalidOperator(&'static str),
    #[error("invalid row-exchange spec: {0}")]
    InvalidRowExchangeSpec(&'static str),
    #[error("invalid HashJoin operator: {0}")]
    InvalidJoinOperator(&'static str),
    #[error("invalid sort operator: {0}")]
    InvalidSortOperator(&'static str),
}

/// Identifiers are non-empty, at most [`MAX_ID_BYTES_V3`] bytes, never start with `_`
/// (reserved for protocol records) and obey [`location::validate_segment`].
pub fn validate_id(field: &'static str, value: &str) -> Result<(), ValidationErrorV3> {
    let reason = if value.is_empty() {
        "empty"
    } else if value.len() > MAX_ID_BYTES_V3 {
        "longer than 128 bytes"
    } else if value.starts_with('_') {
        "starts with the reserved '_'"
    } else if location::validate_segment(value).is_err() {
        "a dot segment, or contains '/', '\\', '?', '#' or a control character"
    } else {
        return Ok(());
    };
    Err(ValidationErrorV3::InvalidId { field, reason })
}

/// A SHA-256 digest in 64 lowercase hex digits.
pub fn validate_digest(field: &'static str, value: &str) -> Result<(), ValidationErrorV3> {
    if is_sha256_hex(value) {
        Ok(())
    } else {
        Err(ValidationErrorV3::InvalidDigest(field))
    }
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// One invocation of one attempt of one task.
///
/// `fence` is the attempt fence the coordinator granted (at least 1); the coordinator accepts
/// at most one invocation of one fence per task. `invocation_id` is unique per dispatched copy:
/// a transport resend of the same attempt uses a new invocation, so concurrent copies never write
/// the same keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskIdentityV3 {
    pub execution_id: String,
    /// SHA-256 of the canonical physical plan, 64 lowercase hex digits.
    pub plan_digest: String,
    pub stage_id: String,
    pub task_id: String,
    pub fence: u64,
    pub invocation_id: String,
}

impl TaskIdentityV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        validate_id("execution_id", &self.execution_id)?;
        validate_digest("plan_digest", &self.plan_digest)?;
        validate_id("stage_id", &self.stage_id)?;
        validate_id("task_id", &self.task_id)?;
        if self.fence == 0 {
            return Err(ValidationErrorV3::InvalidFence);
        }
        validate_id("invocation_id", &self.invocation_id)
    }
}

/// A content checksum. Only SHA-256 is defined; `value` is 64 lowercase hex digits.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChecksumV3 {
    pub algorithm: ChecksumAlgorithmV3,
    pub value: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChecksumAlgorithmV3 {
    #[serde(rename = "sha256")]
    Sha256,
}

impl ChecksumV3 {
    pub fn sha256(hex: impl Into<String>) -> Self {
        Self {
            algorithm: ChecksumAlgorithmV3::Sha256,
            value: hex.into(),
        }
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        match self.algorithm {
            ChecksumAlgorithmV3::Sha256 if is_sha256_hex(&self.value) => Ok(()),
            ChecksumAlgorithmV3::Sha256 => Err(ValidationErrorV3::InvalidChecksum(
                "sha256 value must be 64 lowercase hex digits",
            )),
        }
    }
}

/// An immutable object: its once-decoded object key (no leading `/`), exact size and checksum.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectRefV3 {
    pub key: String,
    pub bytes: u64,
    pub checksum: ChecksumV3,
}

impl ObjectRefV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        validate_object_key(&self.key)?;
        self.checksum.validate()
    }
}

/// A once-decoded object key: at most [`MAX_KEY_BYTES_V3`] bytes, `/`-separated segments that
/// each obey [`location::validate_segment`].
pub fn validate_object_key(key: &str) -> Result<(), ValidationErrorV3> {
    let bad = |reason: &str| ValidationErrorV3::InvalidKey {
        key: key.chars().take(MAX_KEY_BYTES_V3).collect(),
        reason: reason.into(),
    };
    if key.len() > MAX_KEY_BYTES_V3 {
        return Err(bad("longer than 1024 bytes"));
    }
    for segment in key.split('/') {
        location::validate_segment(segment).map_err(|e| bad(&e.to_string()))?;
    }
    Ok(())
}

/// What a sink writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OutputKindV3 {
    /// Standalone Parquet parts (a manifest-only export; no Delta transaction).
    ParquetExport,
    /// Bounded Arrow IPC stream parts for a later stage to read.
    ArrowIpcExchange,
    /// Partial aggregate states for a later `FinalAggregate` stage, one part per group run of
    /// one partition, in the versioned [`agg_state`] codec (`axon-agg-state-v1`): exact
    /// distinct sets and Decimal256 average sums, canonical bytes.
    AggregateStateExchange,
    /// A scan's rows hash-partitioned on join keys for a later `HashJoin` stage: bounded Arrow
    /// IPC stream parts in the versioned [`row_exchange`] codec (`axon-row-exchange-v1`), one
    /// header per part naming the codec, schema fingerprint, partition and routing.
    RowExchange,
    /// The build side of a broadcast join: rows in the same `axon-row-exchange-v1` codec with
    /// single routing (hash-partitioned by the key columns into exactly one partition), sealed
    /// once as one immutable build that every probe task reads whole (see [`broadcast`]).
    BroadcastExchange,
    /// Sorted runs for a later `MergeRuns` stage: one run per task, written by a `SortRun` or an
    /// intermediate `MergeRuns`, as Arrow IPC parts in the versioned [`sort`] codec
    /// (`axon-sorted-run-v1`) whose header declares the run's order. Single-partitioned.
    SortedRunExchange,
}

impl OutputKindV3 {
    pub fn codec(self) -> PartCodecV3 {
        match self {
            OutputKindV3::ParquetExport => PartCodecV3::Parquet,
            OutputKindV3::ArrowIpcExchange => PartCodecV3::ArrowIpcStream,
            OutputKindV3::AggregateStateExchange => PartCodecV3::AggStateV1,
            OutputKindV3::RowExchange | OutputKindV3::BroadcastExchange => {
                PartCodecV3::RowExchangeV1
            }
            OutputKindV3::SortedRunExchange => PartCodecV3::SortedRunV1,
        }
    }
}

/// The encoding of one part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PartCodecV3 {
    Parquet,
    ArrowIpcStream,
    /// [`agg_state`]: `axon-agg-state-v1` canonical JSON lines.
    AggStateV1,
    /// [`row_exchange`]: `axon-row-exchange-v1` Arrow IPC streams.
    RowExchangeV1,
    /// [`sort`]: `axon-sorted-run-v1` Arrow IPC streams.
    SortedRunV1,
}

impl PartCodecV3 {
    /// Every codec, for parsing part keys.
    pub const ALL: [PartCodecV3; 5] = [
        PartCodecV3::Parquet,
        PartCodecV3::ArrowIpcStream,
        PartCodecV3::AggStateV1,
        PartCodecV3::RowExchangeV1,
        PartCodecV3::SortedRunV1,
    ];

    /// The part key's file extension.
    pub fn extension(self) -> &'static str {
        match self {
            PartCodecV3::Parquet => "parquet",
            PartCodecV3::ArrowIpcStream => "arrows",
            PartCodecV3::AggStateV1 => "aggstate",
            PartCodecV3::RowExchangeV1 => "rows",
            PartCodecV3::SortedRunV1 => "run",
        }
    }
}

/// A versioned partitioning spec. `version` must be [`PARTITIONING_VERSION_V3`]; a different
/// routing (another hash or another key coercion) needs a new version or hash name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitioningSpecV3 {
    pub version: u32,
    pub scheme: PartitionSchemeV3,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum PartitionSchemeV3 {
    /// Every part is partition 0.
    Single,
    /// One output partition per distinct value tuple of `columns`. A part's `partition` is a
    /// task-local ordinal; its `partition_values` are authoritative.
    Columns { columns: Vec<String> },
    /// `partition_of(keys, num_partitions)` over `columns` with the named hash.
    Hash {
        hash: KeyHashV2,
        columns: Vec<String>,
        num_partitions: u32,
    },
}

impl PartitioningSpecV3 {
    pub fn single() -> Self {
        Self {
            version: PARTITIONING_VERSION_V3,
            scheme: PartitionSchemeV3::Single,
        }
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        if self.version != PARTITIONING_VERSION_V3 {
            return Err(ValidationErrorV3::UnsupportedPartitioningVersion(
                self.version,
            ));
        }
        match &self.scheme {
            PartitionSchemeV3::Single => Ok(()),
            PartitionSchemeV3::Columns { columns } => validate_columns(columns),
            PartitionSchemeV3::Hash {
                columns,
                num_partitions,
                ..
            } => {
                validate_columns(columns)?;
                if !(1..=MAX_OUTPUT_PARTITIONS).contains(num_partitions) {
                    return Err(ValidationErrorV3::InvalidPartitionCount(*num_partitions));
                }
                Ok(())
            }
        }
    }

    /// The partitioning columns (none for `Single`).
    pub fn columns(&self) -> &[String] {
        match &self.scheme {
            PartitionSchemeV3::Single => &[],
            PartitionSchemeV3::Columns { columns } | PartitionSchemeV3::Hash { columns, .. } => {
                columns
            }
        }
    }

    /// Checks one part's partition against the scheme: `Single` takes partition 0, `Hash` a
    /// partition below `num_partitions`, both without values; `Columns` needs one valid value
    /// per column.
    pub fn check_partition(
        &self,
        partition: u32,
        values: Option<&[ScalarV1]>,
    ) -> Result<(), ValidationErrorV3> {
        let bad = |reason| ValidationErrorV3::InvalidPartition { partition, reason };
        match (&self.scheme, values) {
            (PartitionSchemeV3::Single, None) if partition == 0 => Ok(()),
            (PartitionSchemeV3::Single, None) => Err(bad("a single partition is partition 0")),
            (PartitionSchemeV3::Hash { num_partitions, .. }, None) => {
                if partition < *num_partitions {
                    Ok(())
                } else {
                    Err(bad("at or above num_partitions"))
                }
            }
            (PartitionSchemeV3::Columns { columns }, Some(values)) => {
                if values.len() != columns.len() {
                    return Err(bad("needs exactly one value per partition column"));
                }
                for value in values {
                    value.validate().map_err(ValidationErrorV3::InvalidScalar)?;
                }
                Ok(())
            }
            (PartitionSchemeV3::Columns { .. }, None) => {
                Err(bad("column partitioning needs partition values"))
            }
            (_, Some(_)) => Err(bad("only column partitioning carries partition values")),
        }
    }
}

fn validate_columns(columns: &[String]) -> Result<(), ValidationErrorV3> {
    if columns.is_empty() {
        return Err(ValidationErrorV3::InvalidPartitioning(
            "partitioning needs at least one column",
        ));
    }
    if columns.len() > MAX_PARTITION_COLUMNS_V3 {
        return Err(ValidationErrorV3::InvalidPartitioning(
            "more than 32 partition columns",
        ));
    }
    let mut seen = HashSet::new();
    for column in columns {
        if column.is_empty() || column.len() > MAX_COLUMN_NAME_BYTES_V3 {
            return Err(ValidationErrorV3::InvalidPartitioning(
                "a column name must be 1..=256 bytes",
            ));
        }
        if !seen.insert(column) {
            return Err(ValidationErrorV3::InvalidPartitioning(
                "duplicate partition column",
            ));
        }
    }
    Ok(())
}

/// Bounds on what one task may write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkLimitsV3 {
    /// Parts one invocation may write.
    pub max_parts: u64,
    /// Partitions an encoder may hold open (buffering) at once.
    pub max_open_partitions: u32,
    /// Part bytes one invocation may write in total.
    pub max_bytes: u64,
}

/// Where and how a task writes its output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkSpecV3 {
    pub output: OutputKindV3,
    /// The output root: a root URL under the [`crate::location`] rules. Executors accept it
    /// only inside their configured authorized output root ([`SinkSpecV3::authorize`]); every
    /// key is derived below it, so a task cannot name another bucket or prefix.
    pub output_root: String,
    pub partitioning: PartitioningSpecV3,
    /// SHA-256 of the canonical output schema, 64 lowercase hex digits.
    pub schema_fingerprint: String,
    /// The size an encoder aims for before closing a part (a target, not a cap).
    pub part_target_bytes: u64,
    pub limits: SinkLimitsV3,
}

impl SinkSpecV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        self.root()?;
        self.partitioning.validate()?;
        validate_digest("schema_fingerprint", &self.schema_fingerprint)?;
        let l = &self.limits;
        if l.max_parts == 0
            || l.max_open_partitions == 0
            || l.max_bytes == 0
            || self.part_target_bytes == 0
            || self.part_target_bytes > l.max_bytes
        {
            return Err(ValidationErrorV3::InvalidSinkLimits);
        }
        Ok(())
    }

    /// The parsed output root.
    pub fn root(&self) -> Result<OutputRootV3, ValidationErrorV3> {
        OutputRootV3::parse(&self.output_root).map_err(ValidationErrorV3::InvalidOutputRoot)
    }

    /// The parsed output root, if it is `authorized` or lies below it.
    pub fn authorize(&self, authorized: &OutputRootV3) -> Result<OutputRootV3, ValidationErrorV3> {
        let root = self.root()?;
        if authorized.contains(&root) {
            Ok(root)
        } else {
            Err(ValidationErrorV3::OutputRootNotAuthorized {
                output: root.url(),
                authorized: authorized.url(),
            })
        }
    }
}

/// A sealed stage partition that a `RunPartition` task reads on one operator input port.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedInputRefV3 {
    /// The operator input port (for a `HashJoin`: 0 left, 1 right).
    pub port: u32,
    /// The producing stage's output root (where its seal lives).
    pub input_root: String,
    /// The producing stage, of the same execution.
    pub stage_id: String,
    /// The input partition read from that stage.
    pub partition: u32,
    /// The producing stage's schema fingerprint.
    pub schema_fingerprint: String,
    /// The stage's immutable seal; its key is the derived seal key.
    pub seal: ObjectRefV3,
}

impl SealedInputRefV3 {
    pub fn root(&self) -> Result<OutputRootV3, ValidationErrorV3> {
        OutputRootV3::parse(&self.input_root).map_err(ValidationErrorV3::InvalidInputRoot)
    }

    /// Validates the reference for an input of execution `execution_id`.
    pub fn validate(&self, execution_id: &str) -> Result<(), ValidationErrorV3> {
        let root = self.root()?;
        validate_id("stage_id", &self.stage_id)?;
        validate_digest("schema_fingerprint", &self.schema_fingerprint)?;
        self.seal.validate()?;
        let expected = root.stage_seal(execution_id, &self.stage_id)?;
        if expected.object_key != self.seal.key {
            return Err(ValidationErrorV3::KeyMismatch {
                what: "seal",
                expected: expected.object_key,
                actual: self.seal.key.clone(),
            });
        }
        Ok(())
    }
}

/// The operator a `RunPartition` task runs. `Noop` exercises the envelope (its goldens are
/// unchanged); `FinalAggregate` is the remote partitioned reducer; `HashJoin` is the
/// partitioned inner equijoin; `HashJoinProbeSplit` is one sub-task of a hot partition whose
/// probe side is split; `BroadcastJoin` joins a broadcast build with one fused probe scan (see
/// [`broadcast`]); `SortRun`, `MergeRuns` and `RowNumber` are the distributed `ORDER BY`, top-k
/// and `ROW_NUMBER()` operators ([`sort`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum OperatorSpecV3 {
    Noop,
    /// Final aggregation of one hash partition: merge every sealed `axon-agg-state-v1` part of
    /// `partition` (exactly once per input task, under `limits`) and write the finalized rows
    /// as Parquet parts of output partition `partition`. Native placement only: a Worker
    /// refuses it with a typed `UnsupportedFeature` error.
    FinalAggregate {
        /// The aggregate and its input types; its fingerprint
        /// ([`AggStateSpecV3::fingerprint`]) is the input stage's schema fingerprint.
        spec: AggStateSpecV3,
        partition: u32,
        limits: FinalAggregateLimitsV3,
    },
    /// Inner equijoin of one hash partition: read only `partition` of the left (port 0) and
    /// right (port 1) sealed `axon-row-exchange-v1` stages, join them with DataFusion 56's hash
    /// join under `limits`, and write the joined rows as Parquet parts of output partition
    /// `partition`. Native placement only: a Worker refuses it with a typed `UnsupportedFeature`
    /// error.
    HashJoin {
        spec: Box<HashJoinSpecV3>,
        partition: u32,
        limits: HashJoinLimitsV3,
    },
    /// A `HashJoin` of `partition` that reads the partition's whole build side but only the
    /// share `split` of its probe parts (skew control: a hot partition whose build side fits
    /// but whose probe side is large runs as `split.count` such sub-tasks). Native only.
    HashJoinProbeSplit {
        spec: Box<HashJoinSpecV3>,
        partition: u32,
        split: ProbeSplitV3,
        limits: HashJoinLimitsV3,
    },
    /// Inner equijoin of the whole broadcast build (the one sealed `BroadcastExchange` input,
    /// on the build side's port) with the rows of the embedded probe scan, which the join task
    /// runs itself (fused scan + join; the probe side is never exchanged), writing Parquet parts
    /// with `Single` partitioning. Native only: a Worker refuses it with `UnsupportedFeature`.
    BroadcastJoin {
        spec: Box<HashJoinSpecV3>,
        probe: Box<ScanTaskV2>,
        limits: BroadcastJoinLimitsV3,
    },
    /// Sort the parts of a disjoint set of a row exchange's tasks into one sorted run (top-k
    /// with `fetch`), with DataFusion 56's spilling `SortExec`. Native placement only.
    SortRun {
        spec: Box<SortRunSpecV3>,
        limits: SortLimitsV3,
    },
    /// Merge up to 64 sorted runs into one run or the ordered Parquet result, with DataFusion
    /// 56's `SortPreservingMergeExec` (and an offset and fetch). Native placement only.
    MergeRuns {
        spec: Box<MergeRunsSpecV3>,
        limits: SortLimitsV3,
    },
    /// `ROW_NUMBER()` over one hash partition of a row exchange routed by the `PARTITION BY`
    /// keys, with DataFusion 56's spilling `SortExec` and `BoundedWindowAggExec`. Native
    /// placement only.
    RowNumber {
        spec: Box<RowNumberSpecV3>,
        partition: u32,
        limits: SortLimitsV3,
    },
}

/// Caps of one `FinalAggregate` reducer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinalAggregateLimitsV3 {
    /// Merged groups the partition may hold.
    pub max_groups: u64,
    /// Distinct values held across the partition's groups and `CountDistinct` aggregates.
    pub max_distinct_values: u64,
    /// The largest input part read (the consumer's per-part read budget).
    pub max_part_bytes: u64,
    /// The reducer's accounting bound (a conservative proxy, reserved before every allocation
    /// that grows with the input): twice its merged state (`group_state_bytes` units), the input
    /// part being read and twice its decoded chunk; then the finalized batch, the receipt and
    /// the output encoder.
    pub max_buffered_bytes: u64,
}

impl FinalAggregateLimitsV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        if self.max_groups == 0
            || self.max_distinct_values == 0
            || self.max_part_bytes == 0
            || self.max_buffered_bytes == 0
        {
            return Err(ValidationErrorV3::InvalidOperator(
                "every reducer limit must be positive",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum TaskKindV3 {
    /// Run a version 2 scan and write its output through `sink`. The scan's `query_id`,
    /// `task_id` and `attempt` must equal the identity's execution, task and fence.
    ScanToObjects {
        scan: Box<ScanTaskV2>,
        sink: SinkSpecV3,
    },
    /// Run `operator` over sealed inputs and write through `sink`.
    RunPartition {
        operator: OperatorSpecV3,
        inputs: Vec<SealedInputRefV3>,
        /// When set, every part belongs to this output partition (a per-partition consumer
        /// such as a reducer); otherwise the sink's partitioning routes rows.
        #[serde(deserialize_with = "Option::deserialize")]
        output_partition: Option<u32>,
        sink: SinkSpecV3,
    },
}

/// A version 3 task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskEnvelopeV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub identity: TaskIdentityV3,
    /// The absolute deadline in milliseconds since the Unix epoch.
    pub deadline_at_ms: u64,
    pub task: TaskKindV3,
}

impl TaskEnvelopeV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn sink(&self) -> &SinkSpecV3 {
        match &self.task {
            TaskKindV3::ScanToObjects { sink, .. } | TaskKindV3::RunPartition { sink, .. } => sink,
        }
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        self.identity.validate()?;
        if self.deadline_at_ms == 0 {
            return Err(ValidationErrorV3::InvalidDeadline);
        }
        let sink = self.sink();
        sink.validate()?;
        match &self.task {
            TaskKindV3::ScanToObjects { scan, sink } => self.validate_scan(scan, sink),
            TaskKindV3::RunPartition {
                operator,
                inputs,
                output_partition,
                sink,
            } => {
                self.validate_run_partition(inputs, *output_partition, sink)?;
                validate_operator(operator, &self.identity, inputs, *output_partition, sink)
            }
        }
    }

    fn validate_scan(&self, scan: &ScanTaskV2, sink: &SinkSpecV3) -> Result<(), ValidationErrorV3> {
        scan.validate().map_err(ValidationErrorV3::Scan)?;
        let id = &self.identity;
        if scan.query_id != id.execution_id {
            return Err(ValidationErrorV3::IdentityMismatch(
                "scan query_id is not execution_id",
            ));
        }
        if scan.task_id != id.task_id {
            return Err(ValidationErrorV3::IdentityMismatch(
                "scan task_id is not task_id",
            ));
        }
        if u64::from(scan.attempt) != id.fence {
            return Err(ValidationErrorV3::IdentityMismatch(
                "scan attempt is not the fence",
            ));
        }
        let table = location::TableRoot::parse(&scan.table.root_uri)
            .map_err(|e| ValidationErrorV3::Scan(ValidationError::InvalidTableRoot(e)))?;
        let output = sink.root()?;
        if output.table_root().contains_root(&table) || table.contains_root(output.table_root()) {
            return Err(ValidationErrorV3::OutputRootOverlapsTable {
                output: output.url(),
                table: table.url(),
            });
        }
        let columns: &[String] = match &scan.aggregate {
            Some(agg) => &agg.group_by,
            None => &scan.projection,
        };
        for column in sink.partitioning.columns() {
            if !columns.contains(column) {
                return Err(ValidationErrorV3::ColumnNotProjected(column.clone()));
            }
        }
        if sink.output == OutputKindV3::ParquetExport && scan.aggregate.is_some() {
            return Err(ValidationErrorV3::InvalidSink(
                "a Parquet export writes rows, not partial aggregate states",
            ));
        }
        if sink.output == OutputKindV3::AggregateStateExchange {
            if scan.aggregate.is_none() {
                return Err(ValidationErrorV3::InvalidSink(
                    "an aggregate-state exchange needs an aggregate",
                ));
            }
            if scan.output_partitioning.is_none()
                && sink.partitioning.scheme != PartitionSchemeV3::Single
            {
                return Err(ValidationErrorV3::InvalidSink(
                    "an unpartitioned aggregate-state exchange writes a single partition",
                ));
            }
        }
        if sink.output == OutputKindV3::BroadcastExchange {
            broadcast::validate_broadcast_sink(scan, sink)?;
        }
        if sink.output == OutputKindV3::SortedRunExchange {
            return Err(ValidationErrorV3::InvalidSink(
                "sorted runs are written only by a RunPartition sort or merge",
            ));
        }
        if sink.output == OutputKindV3::RowExchange {
            if scan.aggregate.is_some() || scan.output_partitioning.is_some() {
                return Err(ValidationErrorV3::InvalidSink(
                    "a row exchange writes rows, not partial aggregates",
                ));
            }
            if !matches!(sink.partitioning.scheme, PartitionSchemeV3::Hash { .. }) {
                return Err(ValidationErrorV3::InvalidSink(
                    "a row exchange is hash-partitioned by its key columns",
                ));
            }
        }
        if let Some(p) = &scan.output_partitioning {
            let group_by = scan.aggregate.as_ref().map(|a| &a.group_by);
            match &sink.partitioning.scheme {
                PartitionSchemeV3::Hash {
                    hash,
                    columns,
                    num_partitions,
                } if *hash == p.hash
                    && *num_partitions == p.num_partitions
                    && Some(columns) == group_by => {}
                _ => {
                    return Err(ValidationErrorV3::InvalidSink(
                        "a partitioned aggregate needs the same hash partitioning in its sink",
                    ))
                }
            }
        }
        Ok(())
    }

    fn validate_run_partition(
        &self,
        inputs: &[SealedInputRefV3],
        output_partition: Option<u32>,
        sink: &SinkSpecV3,
    ) -> Result<(), ValidationErrorV3> {
        if inputs.is_empty() || inputs.len() > MAX_INPUTS_V3 {
            return Err(ValidationErrorV3::InvalidInputCount(inputs.len()));
        }
        let mut seen = HashSet::new();
        for input in inputs {
            input.validate(&self.identity.execution_id)?;
            if input.stage_id == self.identity.stage_id {
                return Err(ValidationErrorV3::SelfInput(input.stage_id.clone()));
            }
            if !seen.insert((input.port, &input.stage_id, input.partition)) {
                return Err(ValidationErrorV3::DuplicateInput {
                    port: input.port,
                    stage_id: input.stage_id.clone(),
                    partition: input.partition,
                });
            }
        }
        if sink.output == OutputKindV3::AggregateStateExchange {
            return Err(ValidationErrorV3::InvalidSink(
                "aggregate states are written only by an aggregate ScanToObjects",
            ));
        }
        if sink.output == OutputKindV3::BroadcastExchange {
            return Err(ValidationErrorV3::InvalidSink(
                "a broadcast build is written only by a row ScanToObjects",
            ));
        }
        if let Some(partition) = output_partition {
            if matches!(sink.partitioning.scheme, PartitionSchemeV3::Columns { .. }) {
                return Err(ValidationErrorV3::InvalidSink(
                    "a fixed output partition needs single or hash partitioning",
                ));
            }
            sink.partitioning.check_partition(partition, None)?;
        }
        Ok(())
    }
}

/// The operator's own rules on top of the generic `RunPartition` ones.
fn validate_operator(
    operator: &OperatorSpecV3,
    identity: &TaskIdentityV3,
    inputs: &[SealedInputRefV3],
    output_partition: Option<u32>,
    sink: &SinkSpecV3,
) -> Result<(), ValidationErrorV3> {
    let (spec, partition, limits) = match operator {
        OperatorSpecV3::Noop => return Ok(()),
        OperatorSpecV3::HashJoin {
            spec,
            partition,
            limits,
        } => return validate_hash_join(spec, *partition, limits, inputs, output_partition, sink),
        OperatorSpecV3::HashJoinProbeSplit {
            spec,
            partition,
            split,
            limits,
        } => {
            split.validate()?;
            return validate_hash_join(spec, *partition, limits, inputs, output_partition, sink);
        }
        OperatorSpecV3::BroadcastJoin {
            spec,
            probe,
            limits,
        } => {
            return broadcast::validate_broadcast_join(
                spec,
                probe,
                limits,
                identity,
                inputs,
                output_partition,
                sink,
            )
        }
        OperatorSpecV3::SortRun { spec, limits } => {
            return sort::validate_sort_run(spec, limits, inputs, output_partition, sink)
        }
        OperatorSpecV3::MergeRuns { spec, limits } => {
            return sort::validate_merge_runs(spec, limits, inputs, output_partition, sink)
        }
        OperatorSpecV3::RowNumber {
            spec,
            partition,
            limits,
        } => {
            return sort::validate_row_number(
                spec,
                *partition,
                limits,
                inputs,
                output_partition,
                sink,
            )
        }
        OperatorSpecV3::FinalAggregate {
            spec,
            partition,
            limits,
        } => (spec, partition, limits),
    };
    let bad = |reason| Err(ValidationErrorV3::InvalidOperator(reason));
    spec.validate()?;
    limits.validate()?;
    let fingerprint = spec.fingerprint();
    for input in inputs {
        if input.port != 0 || input.partition != *partition {
            return bad("every input is port 0 and the reducer's own partition");
        }
        if input.schema_fingerprint != fingerprint {
            return bad(
                "an input's schema fingerprint is not the spec's aggregate-state fingerprint",
            );
        }
    }
    if output_partition != Some(*partition) {
        return bad("the output partition is the reducer's partition");
    }
    if sink.output != OutputKindV3::ParquetExport {
        return bad("a FinalAggregate writes finalized rows as Parquet parts");
    }
    match &sink.partitioning.scheme {
        PartitionSchemeV3::Hash { columns, .. } if *columns == spec.aggregate.group_by => Ok(()),
        PartitionSchemeV3::Single if spec.aggregate.group_by.is_empty() => Ok(()),
        _ => {
            bad("the output is hash-partitioned by the group keys (single for a global aggregate)")
        }
    }
}

/// `HashJoin` rules: exactly a left (port 0) and a right (port 1) input, both of the join's
/// partition and each with its side's exchange fingerprint; the output partition is the join's;
/// the output is Parquet, hash-partitioned like the inputs over the left key columns' output
/// names.
fn validate_hash_join(
    spec: &HashJoinSpecV3,
    partition: u32,
    limits: &HashJoinLimitsV3,
    inputs: &[SealedInputRefV3],
    output_partition: Option<u32>,
    sink: &SinkSpecV3,
) -> Result<(), ValidationErrorV3> {
    let bad = |reason| Err(ValidationErrorV3::InvalidJoinOperator(reason));
    spec.validate()?;
    limits.validate()?;
    if partition >= spec.left.routing.num_partitions {
        return bad("the partition is outside the routing's partition count");
    }
    if inputs.len() != 2 {
        return bad("a hash join reads exactly two inputs: left (port 0) and right (port 1)");
    }
    for side in [JoinSideV3::Left, JoinSideV3::Right] {
        let port = HashJoinSpecV3::port(side);
        let mut on_port = inputs.iter().filter(|i| i.port == port);
        let (Some(input), None) = (on_port.next(), on_port.next()) else {
            return bad("a hash join reads exactly one input per port (0 left, 1 right)");
        };
        if input.partition != partition {
            return bad("every input is the join's own partition");
        }
        if input.schema_fingerprint != spec.side(side).fingerprint() {
            return bad("an input's schema fingerprint is not its side's row-exchange fingerprint");
        }
    }
    if output_partition != Some(partition) {
        return bad("the output partition is the join's partition");
    }
    if sink.output != OutputKindV3::ParquetExport {
        return bad("a HashJoin writes joined rows as Parquet parts");
    }
    match &sink.partitioning.scheme {
        PartitionSchemeV3::Hash {
            hash,
            columns,
            num_partitions,
        } if *hash == spec.left.routing.hash
            && *num_partitions == spec.left.routing.num_partitions
            && *columns == spec.output_key_columns() =>
        {
            Ok(())
        }
        _ => bad(
            "the output is hash-partitioned like the inputs, by the left key columns' output names",
        ),
    }
}

fn check_version(version: u32) -> Result<(), ValidationErrorV3> {
    if version == CONTRACT_VERSION_V3 {
        Ok(())
    } else {
        Err(ValidationErrorV3::UnsupportedVersion(version))
    }
}

/// Totals of one invocation's manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestTotalsV3 {
    pub parts: u64,
    pub rows: u64,
    pub bytes: u64,
    pub pages: u32,
}

impl ManifestTotalsV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        let pages = u64::from(self.pages);
        if (self.parts == 0) != (pages == 0) {
            return Err(ValidationErrorV3::InvalidTotals(
                "pages are zero exactly when parts are",
            ));
        }
        if self.parts == 0 && (self.rows != 0 || self.bytes != 0) {
            return Err(ValidationErrorV3::InvalidTotals(
                "an empty manifest has no rows or bytes",
            ));
        }
        if pages > self.parts || pages.saturating_mul(MAX_PAGE_ENTRIES_V3 as u64) < self.parts {
            return Err(ValidationErrorV3::InvalidTotals(
                "pages must hold 1..=1024 entries each",
            ));
        }
        if self.bytes < self.parts {
            return Err(ValidationErrorV3::InvalidTotals("every part has bytes"));
        }
        Ok(())
    }
}

/// A completion receipt and the totals it records.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletionReceiptRefV3 {
    pub receipt: ObjectRefV3,
    pub totals: ManifestTotalsV3,
}

impl CompletionReceiptRefV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        self.receipt.validate()?;
        self.totals.validate()
    }
}

/// What a successful version 3 task returns: never rows, only a bounded reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum TaskOutputV3 {
    ObjectsWritten { receipt: CompletionReceiptRefV3 },
}

/// A version 3 task result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskResultV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub identity: TaskIdentityV3,
    pub outcome: Result<TaskOutputV3, LeafErrorV1>,
}

impl TaskResultV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        self.identity.validate()?;
        match &self.outcome {
            Ok(TaskOutputV3::ObjectsWritten { receipt }) => receipt.validate(),
            Err(_) => Ok(()),
        }
    }

    /// Validates the result as the answer to `task`: the same identity, and a receipt at the
    /// key derived under the task's sink root.
    pub fn validate_for(&self, task: &TaskEnvelopeV3) -> Result<(), ValidationErrorV3> {
        self.validate()?;
        if self.identity != task.identity {
            return Err(ValidationErrorV3::IdentityMismatch(
                "result identity is not the task identity",
            ));
        }
        if let Ok(TaskOutputV3::ObjectsWritten { receipt }) = &self.outcome {
            let expected = task.sink().root()?.receipt(&self.identity)?;
            if expected.object_key != receipt.receipt.key {
                return Err(ValidationErrorV3::KeyMismatch {
                    what: "receipt",
                    expected: expected.object_key,
                    actual: receipt.receipt.key.clone(),
                });
            }
        }
        Ok(())
    }
}

/// One part written by one invocation.
///
/// `sequence` is the invocation-wide part number: 0-based, dense, in write order. The key is
/// derived from the identity, `partition`, `sequence` and `codec`
/// ([`OutputRootV3::part`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartEntryV3 {
    pub key: String,
    pub partition: u32,
    /// One value per column for column partitioning; `null` otherwise.
    #[serde(deserialize_with = "Option::deserialize")]
    pub partition_values: Option<Vec<ScalarV1>>,
    pub sequence: u64,
    pub codec: PartCodecV3,
    pub rows: u64,
    pub bytes: u64,
    pub checksum: ChecksumV3,
}

/// The length of the JSON that `values` encode to (as a part entry's `partition_values`),
/// counted without building it, or `None` once it passes `cap` bytes (counting stops there).
pub fn partition_values_json_len(values: &[crate::ScalarV1], cap: usize) -> Option<usize> {
    struct Count {
        n: usize,
        cap: usize,
    }
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.n = self.n.saturating_add(bytes.len());
            if self.n > self.cap {
                return Err(std::io::ErrorKind::WriteZero.into());
            }
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count { n: 0, cap };
    serde_json::to_writer(&mut count, values).ok()?;
    Some(count.n)
}

impl PartEntryV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        validate_object_key(&self.key)?;
        self.checksum.validate()?;
        if self.bytes == 0 {
            return Err(ValidationErrorV3::InvalidPart {
                key: self.key.clone(),
                reason: "a part has at least one byte",
            });
        }
        if let Some(values) = &self.partition_values {
            for value in values {
                value.validate().map_err(ValidationErrorV3::InvalidScalar)?;
            }
            if partition_values_json_len(values, MAX_PARTITION_VALUES_BYTES_V3).is_none() {
                return Err(ValidationErrorV3::InvalidPart {
                    key: self.key.clone(),
                    reason: "partition values encode to more than 1024 bytes",
                });
            }
        }
        Ok(())
    }
}

/// The immutable completion receipt of one invocation, created once, after every part.
///
/// Pages are written in order (page 0 first) and each page links to the one written before it,
/// so the receipt names the **last** page and readers walk pages from `pages - 1` down to 0.
/// Every link carries the page's size and checksum, so each page is verified before use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletionReceiptV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub identity: TaskIdentityV3,
    pub output: OutputKindV3,
    pub schema_fingerprint: String,
    pub partitioning: PartitioningSpecV3,
    /// The task's fixed output partition (a `RunPartition` task assigned one); every part is in
    /// it. `null` when the sink's partitioning routes rows.
    #[serde(deserialize_with = "Option::deserialize")]
    pub output_partition: Option<u32>,
    pub totals: ManifestTotalsV3,
    /// The first page to read (the last written); `null` exactly when there are no parts.
    #[serde(deserialize_with = "Option::deserialize")]
    pub first_page: Option<ObjectRefV3>,
}

impl CompletionReceiptV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        self.identity.validate()?;
        validate_digest("schema_fingerprint", &self.schema_fingerprint)?;
        self.partitioning.validate()?;
        check_output_partition(&self.partitioning, self.output_partition)?;
        self.totals.validate()?;
        match &self.first_page {
            Some(page) if self.totals.pages > 0 => page.validate(),
            None if self.totals.pages == 0 => Ok(()),
            _ => Err(ValidationErrorV3::InvalidTotals(
                "first_page is present exactly when there are pages",
            )),
        }
    }

    /// Validates the receipt's derived keys under `root`.
    pub fn validate_keys(&self, root: &OutputRootV3) -> Result<(), ValidationErrorV3> {
        if let Some(page) = &self.first_page {
            let last = self
                .totals
                .pages
                .checked_sub(1)
                .ok_or(ValidationErrorV3::InvalidTotals(
                    "first_page is present exactly when there are pages",
                ))?;
            let expected = root.manifest_page(&self.identity, last)?;
            if expected.object_key != page.key {
                return Err(ValidationErrorV3::KeyMismatch {
                    what: "manifest page",
                    expected: expected.object_key,
                    actual: page.key.clone(),
                });
            }
        }
        Ok(())
    }
}

/// One page of an invocation's manifest.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestPageV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub identity: TaskIdentityV3,
    /// The write index: 0 is the first page written.
    pub page: u32,
    /// 1..=[`MAX_PAGE_ENTRIES_V3`] entries with consecutive ascending sequences.
    pub entries: Vec<PartEntryV3>,
    /// The page to read next (page `page - 1`); `null` exactly on page 0.
    #[serde(deserialize_with = "Option::deserialize")]
    pub next: Option<ObjectRefV3>,
}

impl ManifestPageV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        self.identity.validate()?;
        if self.entries.is_empty() || self.entries.len() > MAX_PAGE_ENTRIES_V3 {
            return Err(ValidationErrorV3::InvalidPage(
                "a page holds 1..=1024 entries",
            ));
        }
        for entry in &self.entries {
            entry.validate()?;
        }
        for pair in self.entries.windows(2) {
            if pair[0].sequence.checked_add(1) != Some(pair[1].sequence) {
                return Err(ValidationErrorV3::InvalidPage(
                    "entry sequences must be consecutive and ascending",
                ));
            }
        }
        match &self.next {
            Some(next) if self.page > 0 => next.validate(),
            None if self.page == 0 => Ok(()),
            _ => Err(ValidationErrorV3::InvalidPage(
                "next is present exactly when page > 0",
            )),
        }
    }

    /// Validates the page against its receipt and `root`: the same identity, entries of the
    /// receipt's codec and partitioning at their derived keys, and the derived next-page key.
    pub fn validate_against(
        &self,
        receipt: &CompletionReceiptV3,
        root: &OutputRootV3,
    ) -> Result<(), ValidationErrorV3> {
        if self.identity != receipt.identity {
            return Err(ValidationErrorV3::IdentityMismatch(
                "page identity is not the receipt identity",
            ));
        }
        if self.page >= receipt.totals.pages {
            return Err(ValidationErrorV3::InvalidPage(
                "page index beyond the receipt's pages",
            ));
        }
        let codec = receipt.output.codec();
        for entry in &self.entries {
            if entry.codec != codec {
                return Err(ValidationErrorV3::InvalidPart {
                    key: entry.key.clone(),
                    reason: "codec does not match the sink output",
                });
            }
            receipt
                .partitioning
                .check_partition(entry.partition, entry.partition_values.as_deref())?;
            if receipt
                .output_partition
                .is_some_and(|p| p != entry.partition)
            {
                return Err(ValidationErrorV3::InvalidPartition {
                    partition: entry.partition,
                    reason: "outside the task's assigned output partition",
                });
            }
            let expected = root.part(&self.identity, entry.partition, entry.sequence, codec)?;
            if expected.object_key != entry.key {
                return Err(ValidationErrorV3::KeyMismatch {
                    what: "part",
                    expected: expected.object_key,
                    actual: entry.key.clone(),
                });
            }
        }
        if let Some(next) = &self.next {
            let previous = self
                .page
                .checked_sub(1)
                .ok_or(ValidationErrorV3::InvalidPage(
                    "next is present exactly when page > 0",
                ))?;
            let expected = root.manifest_page(&self.identity, previous)?;
            if expected.object_key != next.key {
                return Err(ValidationErrorV3::KeyMismatch {
                    what: "manifest page",
                    expected: expected.object_key,
                    actual: next.key.clone(),
                });
            }
        }
        Ok(())
    }
}

/// One planned task and its assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlannedTaskV3 {
    pub task_id: String,
    /// The fixed output partition of a per-partition task (single or hash partitioning only).
    #[serde(deserialize_with = "Option::deserialize")]
    pub output_partition: Option<u32>,
}

/// An immutable stage plan, created once before the stage is registered: the planned tasks
/// (including tasks that may produce nothing), their assignments, and what and how much every
/// task of the stage may write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StagePlanV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub execution_id: String,
    pub plan_digest: String,
    pub stage_id: String,
    pub output_root: String,
    pub output: OutputKindV3,
    pub schema_fingerprint: String,
    pub partitioning: PartitioningSpecV3,
    /// The caps every task's sink carries; acceptance enforces them on the receipt.
    pub limits: SinkLimitsV3,
    pub tasks: Vec<PlannedTaskV3>,
}

fn check_output_partition(
    partitioning: &PartitioningSpecV3,
    output_partition: Option<u32>,
) -> Result<(), ValidationErrorV3> {
    match output_partition {
        None => Ok(()),
        Some(_) if matches!(partitioning.scheme, PartitionSchemeV3::Columns { .. }) => {
            Err(ValidationErrorV3::InvalidSink(
                "a fixed output partition needs single or hash partitioning",
            ))
        }
        Some(partition) => partitioning.check_partition(partition, None),
    }
}

impl StagePlanV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        validate_id("execution_id", &self.execution_id)?;
        validate_digest("plan_digest", &self.plan_digest)?;
        validate_id("stage_id", &self.stage_id)?;
        OutputRootV3::parse(&self.output_root).map_err(ValidationErrorV3::InvalidOutputRoot)?;
        validate_digest("schema_fingerprint", &self.schema_fingerprint)?;
        self.partitioning.validate()?;
        let l = &self.limits;
        if l.max_parts == 0 || l.max_open_partitions == 0 || l.max_bytes == 0 {
            return Err(ValidationErrorV3::InvalidSinkLimits);
        }
        if self.tasks.is_empty() || self.tasks.len() > MAX_STAGE_TASKS_V3 {
            return Err(ValidationErrorV3::InvalidTaskCount(self.tasks.len()));
        }
        let mut seen = HashSet::new();
        for task in &self.tasks {
            validate_id("task_id", &task.task_id)?;
            if !seen.insert(&task.task_id) {
                return Err(ValidationErrorV3::DuplicateTask(task.task_id.clone()));
            }
            check_output_partition(&self.partitioning, task.output_partition)?;
        }
        Ok(())
    }

    /// The planned task `task_id`.
    pub fn task(&self, task_id: &str) -> Option<&PlannedTaskV3> {
        self.tasks.iter().find(|t| t.task_id == task_id)
    }
}

/// The accepted invocation of one task.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageWinnerV3 {
    pub task_id: String,
    pub fence: u64,
    pub invocation_id: String,
    pub receipt: CompletionReceiptRefV3,
}

impl StageWinnerV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        validate_id("task_id", &self.task_id)?;
        if self.fence == 0 {
            return Err(ValidationErrorV3::InvalidFence);
        }
        validate_id("invocation_id", &self.invocation_id)?;
        self.receipt.validate()
    }
}

/// Why an open task or an undecided stage was closed: the execution was cancelled, expired, or
/// published (another stage's result was published, so this one is decided as closed).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ClosureV3 {
    Cancelled,
    DeadlineExceeded,
    ExecutionPublished,
}

/// One task's fence and winner, advanced only by compare-and-swap on its ETag.
///
/// `fence` is the newest granted attempt fence (0 before the first) and `grant_id` the unique id
/// of the operation that granted it. Once `winner` is set it is frozen: it is the invocation
/// accepted at the current fence, and no later fence is granted. Once `closed` is set (by
/// cancellation or deadline expiry) the task can never be granted or accepted. A record never
/// has both.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskFenceRecordV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub execution_id: String,
    pub plan_digest: String,
    pub stage_id: String,
    pub task_id: String,
    /// The execution's deadline, copied at registration: grants and acceptance fail closed past it.
    pub deadline_at_ms: u64,
    pub fence: u64,
    #[serde(deserialize_with = "Option::deserialize")]
    pub grant_id: Option<String>,
    /// When the current fence's lease ends (milliseconds since the Unix epoch); 0 at fence 0.
    pub lease_expires_at_ms: u64,
    /// The latest lease expiry of any fence granted so far (garbage collection waits for it).
    pub max_lease_expires_at_ms: u64,
    #[serde(deserialize_with = "Option::deserialize")]
    pub winner: Option<StageWinnerV3>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub closed: Option<ClosureV3>,
}

impl TaskFenceRecordV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        validate_id("execution_id", &self.execution_id)?;
        validate_digest("plan_digest", &self.plan_digest)?;
        validate_id("stage_id", &self.stage_id)?;
        validate_id("task_id", &self.task_id)?;
        let bad = |reason| Err(ValidationErrorV3::InvalidFenceRecord(reason));
        if self.deadline_at_ms == 0 {
            return bad("the deadline must be positive");
        }
        if self.fence == 0 {
            if self.grant_id.is_some()
                || self.lease_expires_at_ms != 0
                || self.max_lease_expires_at_ms != 0
                || self.winner.is_some()
            {
                return bad("fence 0 has no grant, lease or winner");
            }
        } else {
            match &self.grant_id {
                Some(id) if !id.is_empty() && id.len() <= MAX_GRANT_ID_BYTES_V3 => {}
                _ => return bad("a granted fence has a 1..=256 byte grant id"),
            }
        }
        if self.max_lease_expires_at_ms < self.lease_expires_at_ms {
            return bad("the latest lease expiry is below the current one");
        }
        if self.winner.is_some() && self.closed.is_some() {
            return bad("a task is either won or closed");
        }
        if let Some(winner) = &self.winner {
            winner.validate()?;
            if winner.task_id != self.task_id || winner.fence != self.fence {
                return bad("the winner is this task's invocation at the current fence");
            }
        }
        Ok(())
    }

    /// True when `self` is the record of exactly this execution, plan, stage and task.
    pub fn is_for(
        &self,
        execution_id: &str,
        plan_digest: &str,
        stage_id: &str,
        task_id: &str,
    ) -> bool {
        self.execution_id == execution_id
            && self.plan_digest == plan_digest
            && self.stage_id == stage_id
            && self.task_id == task_id
    }
}

/// Totals of a sealed stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealTotalsV3 {
    pub tasks: u64,
    pub parts: u64,
    pub rows: u64,
    pub bytes: u64,
}

/// The immutable seal of a stage: one winner per planned task, in plan order. Consumers read a
/// stage only through its seal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageSealV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub execution_id: String,
    pub plan_digest: String,
    pub stage_id: String,
    pub output_root: String,
    pub output: OutputKindV3,
    pub schema_fingerprint: String,
    pub partitioning: PartitioningSpecV3,
    pub winners: Vec<StageWinnerV3>,
    pub totals: SealTotalsV3,
}

impl StageSealV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        validate_id("execution_id", &self.execution_id)?;
        validate_digest("plan_digest", &self.plan_digest)?;
        validate_id("stage_id", &self.stage_id)?;
        OutputRootV3::parse(&self.output_root).map_err(ValidationErrorV3::InvalidOutputRoot)?;
        validate_digest("schema_fingerprint", &self.schema_fingerprint)?;
        self.partitioning.validate()?;
        if self.winners.is_empty() || self.winners.len() > MAX_STAGE_TASKS_V3 {
            return Err(ValidationErrorV3::InvalidTaskCount(self.winners.len()));
        }
        let mut seen = HashSet::new();
        let mut totals = SealTotalsV3 {
            tasks: 0,
            parts: 0,
            rows: 0,
            bytes: 0,
        };
        let overflow = || ValidationErrorV3::InvalidSeal("totals overflow");
        for winner in &self.winners {
            winner.validate()?;
            if !seen.insert(&winner.task_id) {
                return Err(ValidationErrorV3::DuplicateTask(winner.task_id.clone()));
            }
            let t = &winner.receipt.totals;
            totals.tasks += 1;
            totals.parts = totals.parts.checked_add(t.parts).ok_or_else(overflow)?;
            totals.rows = totals.rows.checked_add(t.rows).ok_or_else(overflow)?;
            totals.bytes = totals.bytes.checked_add(t.bytes).ok_or_else(overflow)?;
        }
        if totals != self.totals {
            return Err(ValidationErrorV3::InvalidSeal(
                "totals are not the sum of the winners",
            ));
        }
        Ok(())
    }
}

/// The closure tombstone created at a stage's outcome key (where its seal would go) when the
/// execution is cancelled or expires before the stage seals. The outcome key is create-only, so a
/// stage is sealed or closed, never both.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageClosedV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub execution_id: String,
    pub plan_digest: String,
    pub stage_id: String,
    pub closure: ClosureV3,
}

impl StageClosedV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        validate_id("execution_id", &self.execution_id)?;
        validate_digest("plan_digest", &self.plan_digest)?;
        validate_id("stage_id", &self.stage_id)
    }
}

/// The record where final publication, cancellation and the deadline race. Only a
/// compare-and-swap from `Running` moves it to a terminal state, so exactly one wins; it also
/// lists the registered stages, so closing can reach every task and stage without listing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionRecordV3 {
    #[serde(deserialize_with = "version_v3")]
    pub contract_version: u32,
    pub execution_id: String,
    pub plan_digest: String,
    /// The absolute deadline in milliseconds since the Unix epoch.
    pub deadline_at_ms: u64,
    /// Registered stages, in registration order (at most [`MAX_STAGES_V3`]).
    pub stages: Vec<String>,
    pub state: ExecutionStateV3,
}

/// Closing is two-phase. The terminal decision is the CAS from `Running`. A `Cancelled` or
/// `DeadlineExceeded` record with `fenced: false` is **closing**: in-flight accepts and seals
/// may still land, but nothing can be published. `fenced: true` (**closed**) is set once every
/// registered stage's open tasks are closed and every undecided stage holds a closure tombstone;
/// `cancel` and `expire_deadline` return only then, and nothing commits afterwards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ExecutionStateV3 {
    Running,
    /// The result: a sealed stage of this execution.
    Published {
        stage_id: String,
        seal: ObjectRefV3,
        at_ms: u64,
    },
    Cancelled {
        reason: String,
        at_ms: u64,
        fenced: bool,
    },
    DeadlineExceeded {
        at_ms: u64,
        fenced: bool,
    },
}

impl ExecutionStateV3 {
    pub fn is_terminal(&self) -> bool {
        !matches!(self, ExecutionStateV3::Running)
    }

    /// A published result or a cancellation or expiry whose fencing is complete.
    pub fn is_settled(&self) -> bool {
        matches!(self, ExecutionStateV3::Published { .. }) || self.is_closed()
    }

    /// The closure this state imposes on open tasks and undecided stages (`None` while running).
    pub fn closure(&self) -> Option<ClosureV3> {
        match self {
            ExecutionStateV3::Running => None,
            ExecutionStateV3::Published { .. } => Some(ClosureV3::ExecutionPublished),
            ExecutionStateV3::Cancelled { .. } => Some(ClosureV3::Cancelled),
            ExecutionStateV3::DeadlineExceeded { .. } => Some(ClosureV3::DeadlineExceeded),
        }
    }

    /// Cancelled or expired, with fencing not yet complete: in-flight accepts and seals may
    /// still land, nothing can be published.
    pub fn is_closing(&self) -> bool {
        matches!(
            self,
            ExecutionStateV3::Cancelled { fenced: false, .. }
                | ExecutionStateV3::DeadlineExceeded { fenced: false, .. }
        )
    }

    /// Cancelled or expired with fencing complete: nothing commits any more.
    pub fn is_closed(&self) -> bool {
        matches!(
            self,
            ExecutionStateV3::Cancelled { fenced: true, .. }
                | ExecutionStateV3::DeadlineExceeded { fenced: true, .. }
        )
    }
}

impl ExecutionRecordV3 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V3)
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        check_version(self.contract_version)?;
        validate_id("execution_id", &self.execution_id)?;
        validate_digest("plan_digest", &self.plan_digest)?;
        if self.deadline_at_ms == 0 {
            return Err(ValidationErrorV3::InvalidDeadline);
        }
        if self.stages.len() > MAX_STAGES_V3 {
            return Err(ValidationErrorV3::InvalidExecution("more than 256 stages"));
        }
        let mut seen = HashSet::new();
        for stage in &self.stages {
            validate_id("stage_id", stage)?;
            if !seen.insert(stage) {
                return Err(ValidationErrorV3::InvalidExecution(
                    "a stage is registered twice",
                ));
            }
        }
        match &self.state {
            ExecutionStateV3::Running | ExecutionStateV3::DeadlineExceeded { .. } => Ok(()),
            ExecutionStateV3::Published { stage_id, seal, .. } => {
                validate_id("stage_id", stage_id)?;
                if !self.stages.contains(stage_id) {
                    return Err(ValidationErrorV3::InvalidExecution(
                        "the published stage is not registered",
                    ));
                }
                seal.validate()
            }
            ExecutionStateV3::Cancelled { reason, .. } => {
                if reason.len() > MAX_REASON_BYTES_V3 {
                    return Err(ValidationErrorV3::InvalidExecution(
                        "cancellation reason longer than 1024 bytes",
                    ));
                }
                Ok(())
            }
        }
    }
}
