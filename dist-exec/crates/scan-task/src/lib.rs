//! Versioned coordinator-to-leaf scan tasks and results.
//!
//! Schemas carry Delta schema JSON; transforms carry kernel `Expression` JSON;
//! predicates carry kernel `Predicate` JSON. These values are opaque to this crate.
pub mod delta;
pub mod kernel_json;
pub mod key_hash;
pub mod location;
pub mod stream;
mod v2;
pub mod v3;
pub use key_hash::{partition_of, KEY_HASH_V1};
pub use v2::*;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

pub const CONTRACT_VERSION: u32 = 1;

fn version<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    let v = u32::deserialize(d)?;
    if v != CONTRACT_VERSION {
        return Err(serde::de::Error::custom(format!(
            "unsupported contract version {v}"
        )));
    }
    Ok(v)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanTaskV1 {
    #[serde(deserialize_with = "version")]
    pub contract_version: u32,
    pub query_id: String,
    pub task_id: String,
    pub attempt: u32,
    pub table: TableRefV1,
    pub physical_schema: Value,
    pub logical_schema: Value,
    #[serde(deserialize_with = "Option::deserialize")]
    pub physical_predicate: Option<Value>,
    pub files: Vec<FileTaskV1>,
    pub projection: Vec<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub residual_filter: Option<Value>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub aggregate: Option<PartialAggSpecV1>,
    pub limits: TaskLimitsV1,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableRefV1 {
    pub root_uri: String,
    pub snapshot_version: u64,
    pub column_mapping_mode: ColumnMappingModeV1,
    pub reader_features: Vec<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColumnMappingModeV1 {
    None,
    Id,
    Name,
}
fn partition_values<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Option<String>>, D::Error> {
    struct PartitionVisitor;
    impl<'de> serde::de::Visitor<'de> for PartitionVisitor {
        type Value = BTreeMap<String, Option<String>>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a map of unique partition names to nullable values")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> Result<Self::Value, M::Error> {
            let mut values = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, Option<String>>()? {
                if values.insert(key.clone(), value).is_some() {
                    return Err(serde::de::Error::custom(format!(
                        "duplicate partition key {key}"
                    )));
                }
            }
            Ok(values)
        }
    }
    deserializer.deserialize_map(PartitionVisitor)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileTaskV1 {
    /// The data file's location. Coordinators emit its **canonical absolute URL**
    /// (`ResolvedLocation::url` from [`location::TableRoot::resolve_file`]: the table root's
    /// scheme and authority, then each once-decoded segment in canonical percent encoding).
    /// `validate()` resolves it with the same rules, which also accept a path relative to the
    /// table root.
    pub path: String,
    pub size: u64,
    pub modification_time: i64,
    #[serde(deserialize_with = "Option::deserialize")]
    pub num_records: Option<u64>,
    #[serde(deserialize_with = "partition_values")]
    pub partition_values: BTreeMap<String, Option<String>>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub deletion_vector: Option<DeletionVectorDescriptorV1>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub transform: Option<Value>,
    pub row_groups: Vec<RowGroupRefV1>,
    /// Partition columns (keys of `partition_values`, so physical names under column mapping)
    /// whose literal in `transform` was lost because it is NaN or ±infinity: kernel's serde JSON
    /// writes such a `Float`/`Double` literal as `null`. The coordinator lists exactly the float
    /// and double partition columns of the read schema whose raw value parses as non-finite; a
    /// leaf restores only these columns, each from its own raw partition value, and refuses a
    /// task whose surviving transform loses any other literal. Sorted, unique; each must have a
    /// non-null raw value. Omitted from the JSON when empty, so every other task is unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub non_finite_partitions: Vec<String>,
}
/// `first_row_index` is relative to the original file, including rows deleted by its DV.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowGroupRefV1 {
    pub index: u32,
    pub first_row_index: u64,
    pub num_rows: u64,
}
/// Uses the exact Delta log `add.deletionVector` field names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeletionVectorDescriptorV1 {
    pub storage_type: DvStorageTypeV1,
    pub path_or_inline_dv: String,
    #[serde(default)]
    pub offset: Option<i32>,
    pub size_in_bytes: i32,
    pub cardinality: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DvStorageTypeV1 {
    #[serde(rename = "u")]
    Uuid,
    #[serde(rename = "i")]
    Inline,
    #[serde(rename = "p")]
    AbsolutePath,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartialAggSpecV1 {
    pub group_by: Vec<String>,
    pub aggs: Vec<AggSpecV1>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggSpecV1 {
    pub func: AggFuncV1,
    #[serde(deserialize_with = "Option::deserialize")]
    pub column: Option<String>,
    pub alias: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AggFuncV1 {
    CountStar,
    Count,
    Sum,
    Min,
    Max,
    Avg,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskLimitsV1 {
    pub max_buffered_bytes: u64,
    pub max_groups: u64,
    pub max_output_bytes: u64,
    pub deadline_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafResultV1 {
    #[serde(deserialize_with = "version")]
    pub contract_version: u32,
    pub query_id: String,
    pub task_id: String,
    pub attempt: u32,
    pub outcome: Result<LeafPayloadV1, LeafErrorV1>,
    pub metrics: LeafMetricsV1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafErrorV1 {
    pub kind: LeafErrorKindV1,
    pub message: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeafErrorKindV1 {
    LimitExceeded,
    UnsupportedFeature,
    Io,
    Corrupt,
    InvalidTask,
    Internal,
    ArithmeticOverflow,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafMetricsV1 {
    pub rows_read: u64,
    pub rows_after_dv: u64,
    pub rows_after_filter: u64,
    pub bytes_fetched: u64,
    pub row_groups_read: u64,
    pub peak_buffered_bytes: u64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum LeafPayloadV1 {
    PartialAggregates { groups: Vec<GroupStateV1> },
    ArrowIpc { base64: String },
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupStateV1 {
    pub keys: Vec<ScalarV1>,
    pub states: Vec<AggStateV1>,
}
/// Float64 uses JSON numbers for finite values and strings `NaN`, `Infinity`, `-Infinity` otherwise.
/// Decimal128 `value` is the canonical unscaled i128 in base 10; Binary uses standard padded base64.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ScalarV1 {
    Null,
    Boolean(bool),
    Int64(i64),
    Float64(#[serde(with = "float")] f64),
    Decimal128 {
        value: String,
        precision: u8,
        scale: i8,
    },
    Utf8(String),
    Binary(String),
    Date32(i32),
    TimestampMicros {
        value: i64,
        #[serde(deserialize_with = "Option::deserialize")]
        tz: Option<String>,
    },
}
/// Empty Sum/Min/Max/Avg states use `None`, never `Some(ScalarV1::Null)`.
/// Min/Max ignore nulls and compare Float64 using `f64::total_cmp` after canonicalizing
/// NaN to positive NaN, which sorts greatest. Count and Int64 Sum use checked arithmetic;
/// overflow returns `ArithmeticOverflow`. Float sums are order-dependent due to rounding.
/// Average merges its sum and count independently; its sum is None exactly when count is zero.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum AggStateV1 {
    Count(u64),
    Sum(Option<ScalarV1>),
    Min(Option<ScalarV1>),
    Max(Option<ScalarV1>),
    Avg {
        #[serde(deserialize_with = "Option::deserialize")]
        sum: Option<ScalarV1>,
        count: u64,
    },
}
pub(crate) mod float {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
        if v.is_nan() {
            s.serialize_str("NaN")
        } else if *v == f64::INFINITY {
            s.serialize_str("Infinity")
        } else if *v == f64::NEG_INFINITY {
            s.serialize_str("-Infinity")
        } else {
            s.serialize_f64(*v)
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Number(f64),
            Text(String),
        }
        match Repr::deserialize(d)? {
            Repr::Number(n) => Ok(n),
            Repr::Text(s) => match s.as_str() {
                "NaN" => Ok(f64::NAN),
                "Infinity" => Ok(f64::INFINITY),
                "-Infinity" => Ok(f64::NEG_INFINITY),
                _ => Err(serde::de::Error::custom("invalid float")),
            },
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ValidationError {
    #[error("invalid table root: {0}")]
    InvalidTableRoot(location::LocationError),
    #[error("invalid file location {0}: {1}")]
    InvalidFileLocation(String, location::LocationError),
    #[error("invalid deletion vector location {dv} of file {file}: {error}")]
    InvalidDeletionVectorLocation {
        /// The data file's `FileTaskV1::path`.
        file: String,
        /// The descriptor's `path_or_inline_dv`.
        dv: String,
        error: location::LocationError,
    },
    #[error("task has no files")]
    EmptyFiles,
    #[error("file {0} has no row groups")]
    EmptyRowGroups(String),
    #[error(
        "file {file}: non_finite_partitions entry {column} is unsorted, repeated, or not a \
         partition column with a raw value"
    )]
    InvalidNonFinitePartition { file: String, column: String },
    #[error("unsupported contract version {0}")]
    UnsupportedVersion(u32),
    #[error("query and task ids must be non-empty")]
    EmptyId,
    #[error("file {0} has non-increasing row group indices")]
    RowGroupOrdering(String),
    #[error("file {0} has non-increasing row group starts")]
    RowGroupStart(String),
    #[error("file {0} has overlapping row groups")]
    RowGroupOverlap(String),
    #[error("file {0} has a row group position overflow")]
    RowGroupOverflow(String),
    #[error("invalid decimal128")]
    InvalidDecimal,
    #[error("invalid standard padded base64")]
    InvalidBase64,
    #[error("aggregate empty state must be None")]
    NullAggregateState,
    #[error("average sum and count are inconsistent")]
    InvalidAverageState,
    #[error("all limits must be positive")]
    InvalidLimits,
    #[error("column {0} is not projected")]
    ColumnNotProjected(String),
    #[error("invalid column for aggregate {0}")]
    InvalidAggregateColumn(String),
    #[error("duplicate aggregate alias {0}")]
    DuplicateAlias(String),
    #[error("output partitioning requires an aggregate")]
    PartitioningWithoutAggregate,
    #[error("num_partitions {0} is outside 1..=4096")]
    InvalidPartitionCount(u32),
    #[error("partition {0} is out of range or not strictly ascending")]
    InvalidPartition(u32),
    #[error("partition {0} is empty; empty partitions are omitted")]
    EmptyPartition(u32),
    #[error("a group in partition {partition} hashes to partition {expected}")]
    GroupInWrongPartition { partition: u32, expected: u32 },
    #[error("invalid distinct value set: {0}")]
    InvalidDistinctValues(&'static str),
}
impl ScanTaskV1 {
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_identity(
            CONTRACT_VERSION,
            self.contract_version,
            &self.query_id,
            &self.task_id,
        )?;
        validate_files(&self.table, &self.files)?;
        let l = &self.limits;
        if l.max_buffered_bytes == 0
            || l.max_groups == 0
            || l.max_output_bytes == 0
            || l.deadline_ms == 0
        {
            return Err(ValidationError::InvalidLimits);
        }
        if let Some(agg) = &self.aggregate {
            for col in &agg.group_by {
                if !self.projection.contains(col) {
                    return Err(ValidationError::ColumnNotProjected(col.clone()));
                }
            }
            let mut aliases = HashSet::new();
            for a in &agg.aggs {
                if (a.func == AggFuncV1::CountStar) != a.column.is_none() {
                    return Err(ValidationError::InvalidAggregateColumn(a.alias.clone()));
                }
                if let Some(col) = &a.column {
                    if !self.projection.contains(col) {
                        return Err(ValidationError::ColumnNotProjected(col.clone()));
                    }
                }
                if !aliases.insert(&a.alias) {
                    return Err(ValidationError::DuplicateAlias(a.alias.clone()));
                }
            }
        }
        Ok(())
    }
}

/// The file rules shared by every contract version: at least one file, a valid root, contained
/// file and deletion-vector locations, and ordered, non-overlapping row groups.
pub(crate) fn validate_files(
    table: &TableRefV1,
    files: &[FileTaskV1],
) -> Result<(), ValidationError> {
    if files.is_empty() {
        return Err(ValidationError::EmptyFiles);
    }
    let root =
        location::TableRoot::parse(&table.root_uri).map_err(ValidationError::InvalidTableRoot)?;
    for file in files {
        root.resolve_file(&file.path)
            .map_err(|error| ValidationError::InvalidFileLocation(file.path.clone(), error))?;
        if let Some(dv) = &file.deletion_vector {
            root.resolve_deletion_vector(dv).map_err(|error| {
                ValidationError::InvalidDeletionVectorLocation {
                    file: file.path.clone(),
                    dv: dv.path_or_inline_dv.clone(),
                    error,
                }
            })?;
        }
        if file.row_groups.is_empty() {
            return Err(ValidationError::EmptyRowGroups(file.path.clone()));
        }
        let mut previous: Option<&String> = None;
        for column in &file.non_finite_partitions {
            let has_raw = matches!(file.partition_values.get(column), Some(Some(_)));
            if !has_raw || previous.is_some_and(|p| p >= column) {
                return Err(ValidationError::InvalidNonFinitePartition {
                    file: file.path.clone(),
                    column: column.clone(),
                });
            }
            previous = Some(column);
        }
        for row in &file.row_groups {
            if row.first_row_index.checked_add(row.num_rows).is_none() {
                return Err(ValidationError::RowGroupOverflow(file.path.clone()));
            }
        }
        for pair in file.row_groups.windows(2) {
            let (a, b) = (&pair[0], &pair[1]);
            if a.index >= b.index {
                return Err(ValidationError::RowGroupOrdering(file.path.clone()));
            }
            if a.first_row_index >= b.first_row_index {
                return Err(ValidationError::RowGroupStart(file.path.clone()));
            }
            if a.first_row_index + a.num_rows > b.first_row_index {
                return Err(ValidationError::RowGroupOverlap(file.path.clone()));
            }
        }
    }
    Ok(())
}

/// A malformed JSON document, unknown field, or unsupported contract version.
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("unsupported contract version {0}")]
    UnsupportedVersion(u64),
    #[error("invalid contract JSON: {0}")]
    InvalidJson(#[from] serde_json::Error),
}
fn decode<T: serde::de::DeserializeOwned>(json: &str) -> Result<T, DecodeError> {
    decode_version(json, CONTRACT_VERSION)
}
/// Decodes a document of exactly contract version `expected`.
pub(crate) fn decode_version<T: serde::de::DeserializeOwned>(
    json: &str,
    expected: u32,
) -> Result<T, DecodeError> {
    #[derive(Deserialize)]
    struct VersionProbe {
        contract_version: u64,
    }
    let probe: VersionProbe = serde_json::from_str(json)?;
    if probe.contract_version != u64::from(expected) {
        return Err(DecodeError::UnsupportedVersion(probe.contract_version));
    }
    Ok(serde_json::from_str(json)?)
}
impl ScanTaskV1 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode(json)
    }
}
impl LeafResultV1 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode(json)
    }
}

pub(crate) fn validate_identity(
    expected: u32,
    version: u32,
    query_id: &str,
    task_id: &str,
) -> Result<(), ValidationError> {
    if version != expected {
        return Err(ValidationError::UnsupportedVersion(version));
    }
    if query_id.is_empty() || task_id.is_empty() {
        return Err(ValidationError::EmptyId);
    }
    Ok(())
}
/// Canonical standard padded base64 (exactly what decoding then re-encoding reproduces),
/// checked without allocating: a length that is a multiple of 4, only `A–Z a–z 0–9 + /` before
/// at most two trailing `=`, and zero unused bits in the last encoded character before padding.
pub(crate) fn validate_base64(value: &str) -> Result<(), ValidationError> {
    fn sextet(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes = value.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err(ValidationError::InvalidBase64);
    }
    let padding = bytes.iter().rev().take_while(|b| **b == b'=').count();
    if padding > 2 {
        return Err(ValidationError::InvalidBase64);
    }
    let data = &bytes[..bytes.len() - padding];
    let mut last = 0u8;
    for b in data {
        last = sextet(*b).ok_or(ValidationError::InvalidBase64)?;
    }
    // One `=` leaves 2 unused bits in the last character, two leave 4; they must be zero.
    let unused_mask = match padding {
        1 => 0b0000_0011,
        2 => 0b0000_1111,
        _ => 0,
    };
    if last & unused_mask != 0 {
        return Err(ValidationError::InvalidBase64);
    }
    Ok(())
}
impl ScalarV1 {
    /// Validate decimal bounds and standard padded base64 binary values.
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Decimal128 {
                value,
                precision,
                scale,
            } => validate_decimal128(value, *precision, *scale),
            Self::Binary(value) => validate_base64(value),
            _ => Ok(()),
        }
    }
}
/// A canonical Decimal128: an i128 in canonical base-10 text, precision 1–38, scale
/// 0–precision, at most `precision` digits.
pub(crate) fn validate_decimal128(
    value: &str,
    precision: u8,
    scale: i8,
) -> Result<(), ValidationError> {
    // Canonical text that parses as an i128 is exactly what `i128::to_string` reproduces,
    // checked without allocating.
    if value.parse::<i128>().is_err()
        || !(1..=38).contains(&precision)
        || scale < 0
        || scale as u8 > precision
        || !v2::canonical_integer_text(value, usize::from(precision))
    {
        return Err(ValidationError::InvalidDecimal);
    }
    Ok(())
}
impl LeafResultV1 {
    /// Validate identity and payload values before consuming a result.
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_identity(
            CONTRACT_VERSION,
            self.contract_version,
            &self.query_id,
            &self.task_id,
        )?;
        match &self.outcome {
            Ok(LeafPayloadV1::ArrowIpc { base64 }) => validate_base64(base64)?,
            Ok(LeafPayloadV1::PartialAggregates { groups }) => {
                for group in groups {
                    for key in &group.keys {
                        key.validate()?;
                    }
                    for state in &group.states {
                        if let AggStateV1::Avg { sum, count } = state {
                            if sum.is_none() != (*count == 0) {
                                return Err(ValidationError::InvalidAverageState);
                            }
                        }
                        let value = match state {
                            AggStateV1::Count(_) => continue,
                            AggStateV1::Sum(v)
                            | AggStateV1::Min(v)
                            | AggStateV1::Max(v)
                            | AggStateV1::Avg { sum: v, .. } => v,
                        };
                        if let Some(value) = value {
                            if matches!(value, ScalarV1::Null) {
                                return Err(ValidationError::NullAggregateState);
                            }
                            value.validate()?;
                        }
                    }
                }
            }
            Err(_) => (),
        }
        Ok(())
    }
}
