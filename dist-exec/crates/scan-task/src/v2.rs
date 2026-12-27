//! Contract version 2: hash-partitioned partial aggregation, exact `COUNT(DISTINCT)` and
//! DataFusion-compatible decimal `AVG` states.
//!
//! Version 2 reuses the version 1 component types whose meaning is unchanged (table, files,
//! deletion vectors, row groups, [`ScalarV1`], errors and metrics) and adds new types only where
//! the shape changes. Version 1 is frozen; see the crate README for the version policy.
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::HashSet;

use crate::key_hash::{canonical_f64_bits, cmp_canonical_values, partition_of, KEY_HASH_V1};
use crate::{
    decode_version, validate_base64, validate_decimal128, validate_files, validate_identity,
    AggFuncV1, AggSpecV1, AggStateV1, DecodeError, FileTaskV1, GroupStateV1, LeafErrorV1,
    LeafMetricsV1, LeafPayloadV1, LeafResultV1, PartialAggSpecV1, ScalarV1, ScanTaskV1, TableRefV1,
    TaskLimitsV1, ValidationError, CONTRACT_VERSION,
};

pub const CONTRACT_VERSION_V2: u32 = 2;
/// The largest `OutputPartitioningV2.num_partitions`.
pub const MAX_OUTPUT_PARTITIONS: u32 = 4096;
/// The largest Decimal256 precision.
pub const DECIMAL256_MAX_PRECISION: u8 = 76;

fn version_v2<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    let v = u32::deserialize(d)?;
    if v != CONTRACT_VERSION_V2 {
        return Err(serde::de::Error::custom(format!(
            "unsupported contract version {v}"
        )));
    }
    Ok(v)
}

/// A version 2 scan task. Fields shared with [`ScanTaskV1`] have the same meaning and rules.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanTaskV2 {
    #[serde(deserialize_with = "version_v2")]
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
    pub aggregate: Option<PartialAggSpecV2>,
    /// Hash-partition the aggregate groups by their `group_by` keys. Requires `aggregate`.
    #[serde(deserialize_with = "Option::deserialize")]
    pub output_partitioning: Option<OutputPartitioningV2>,
    pub limits: TaskLimitsV2,
}

impl ScanTaskV1 {
    /// Upgrade the task without changing its identity, snapshot or scan semantics.
    pub fn into_v2(self, limits: TaskLimitsV2) -> ScanTaskV2 {
        ScanTaskV2 {
            contract_version: CONTRACT_VERSION_V2,
            query_id: self.query_id,
            task_id: self.task_id,
            attempt: self.attempt,
            table: self.table,
            physical_schema: self.physical_schema,
            logical_schema: self.logical_schema,
            physical_predicate: self.physical_predicate,
            files: self.files,
            projection: self.projection,
            residual_filter: self.residual_filter,
            aggregate: self.aggregate.map(Into::into),
            output_partitioning: None,
            limits,
        }
    }
}

/// Each group goes to partition `hash(keys) % num_partitions` (see [`crate::key_hash`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputPartitioningV2 {
    /// 1 through [`MAX_OUTPUT_PARTITIONS`].
    pub num_partitions: u32,
    pub hash: KeyHashV2,
}

/// The partitioning hash. Unknown names fail to decode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyHashV2 {
    #[serde(rename = "axon-key-hash-v1")]
    AxonKeyHashV1,
}

impl KeyHashV2 {
    pub fn name(self) -> &'static str {
        match self {
            KeyHashV2::AxonKeyHashV1 => KEY_HASH_V1,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartialAggSpecV2 {
    pub group_by: Vec<String>,
    pub aggs: Vec<AggSpecV2>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggSpecV2 {
    pub func: AggFuncV2,
    /// `None` exactly for `CountStar`.
    #[serde(deserialize_with = "Option::deserialize")]
    pub column: Option<String>,
    pub alias: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AggFuncV2 {
    CountStar,
    Count,
    Sum,
    Min,
    Max,
    Avg,
    /// Exact count of distinct non-null values of `column`.
    CountDistinct,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskLimitsV2 {
    pub max_buffered_bytes: u64,
    pub max_groups: u64,
    pub max_output_bytes: u64,
    pub deadline_ms: u64,
    /// Distinct values held across every group and `CountDistinct` aggregate of one task (and,
    /// at the reducer, of one partition).
    pub max_distinct_values: u64,
}

/// A version 2 leaf result. `outcome` answers a [`ScanTaskV2`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafResultV2 {
    #[serde(deserialize_with = "version_v2")]
    pub contract_version: u32,
    pub query_id: String,
    pub task_id: String,
    pub attempt: u32,
    pub outcome: Result<LeafPayloadV2, LeafErrorV1>,
    pub metrics: LeafMetricsV1,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum LeafPayloadV2 {
    /// An aggregate task without `output_partitioning`.
    PartialAggregates {
        groups: Vec<GroupStateV2>,
    },
    /// An aggregate task with `output_partitioning`: non-empty partitions in strictly ascending
    /// order (empty partitions are omitted), each holding only groups whose keys hash to it.
    PartitionedAggregates {
        num_partitions: u32,
        partitions: Vec<PartitionV2>,
    },
    ArrowIpc {
        base64: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionV2 {
    pub partition: u32,
    pub groups: Vec<GroupStateV2>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupStateV2 {
    pub keys: Vec<ScalarV1>,
    pub states: Vec<AggStateV2>,
}

/// Version 1 states plus `CountDistinct`; Sum and Avg sums are [`SumValueV2`].
///
/// `CountDistinct.values` is the exact set of distinct non-null values: canonical (`-0.0` is
/// `0.0`, NaN is positive NaN, as for group keys), of one type, sorted strictly ascending by
/// their `axon-key-hash-v1` value encoding (a canonical byte order, not numeric order).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum AggStateV2 {
    Count(u64),
    Sum(Option<SumValueV2>),
    Min(Option<ScalarV1>),
    Max(Option<ScalarV1>),
    Avg {
        #[serde(deserialize_with = "Option::deserialize")]
        sum: Option<SumValueV2>,
        count: u64,
    },
    CountDistinct {
        values: Vec<ScalarV1>,
    },
}

/// A Sum or Avg state value. Decimal values are canonical unscaled base-10 integers with at most
/// `precision` digits; Decimal256 precision is 1 through 76.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum SumValueV2 {
    Int64(i64),
    Float64(#[serde(with = "crate::float")] f64),
    Decimal128 {
        value: String,
        precision: u8,
        scale: i8,
    },
    Decimal256 {
        value: String,
        precision: u8,
        scale: i8,
    },
}

/// A value or state that has no representation in the target contract version.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not representable in contract version {version}: {what}")]
pub struct ConversionError {
    pub version: u32,
    pub what: &'static str,
}

fn v1_only(what: &'static str) -> ConversionError {
    ConversionError {
        version: CONTRACT_VERSION,
        what,
    }
}

impl ScanTaskV2 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V2)
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_identity(
            CONTRACT_VERSION_V2,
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
            || l.max_distinct_values == 0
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
                if (a.func == AggFuncV2::CountStar) != a.column.is_none() {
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
        if let Some(p) = &self.output_partitioning {
            if self.aggregate.is_none() {
                return Err(ValidationError::PartitioningWithoutAggregate);
            }
            validate_partition_count(p.num_partitions)?;
        }
        Ok(())
    }
}

fn validate_partition_count(n: u32) -> Result<(), ValidationError> {
    if (1..=MAX_OUTPUT_PARTITIONS).contains(&n) {
        Ok(())
    } else {
        Err(ValidationError::InvalidPartitionCount(n))
    }
}

/// A canonical signed base-10 integer of at most `digits` digits (no `+`, no leading zeros, no
/// `-0`).
pub(crate) fn canonical_integer_text(value: &str, digits: usize) -> bool {
    let magnitude = value.strip_prefix('-').unwrap_or(value);
    !magnitude.is_empty()
        && magnitude.len() <= digits
        && magnitude.bytes().all(|b| b.is_ascii_digit())
        && (magnitude == "0" || !magnitude.starts_with('0'))
        && value != "-0"
}

impl SumValueV2 {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            SumValueV2::Int64(_) | SumValueV2::Float64(_) => Ok(()),
            SumValueV2::Decimal128 {
                value,
                precision,
                scale,
            } => validate_decimal128(value, *precision, *scale),
            SumValueV2::Decimal256 {
                value,
                precision,
                scale,
            } => {
                if !(1..=DECIMAL256_MAX_PRECISION).contains(precision)
                    || *scale < 0
                    || *scale as u8 > *precision
                    || !canonical_integer_text(value, usize::from(*precision))
                {
                    return Err(ValidationError::InvalidDecimal);
                }
                Ok(())
            }
        }
    }
}

impl TryFrom<ScalarV1> for SumValueV2 {
    type Error = ConversionError;
    fn try_from(value: ScalarV1) -> Result<Self, Self::Error> {
        Ok(match value {
            ScalarV1::Int64(v) => SumValueV2::Int64(v),
            ScalarV1::Float64(v) => SumValueV2::Float64(v),
            ScalarV1::Decimal128 {
                value,
                precision,
                scale,
            } => SumValueV2::Decimal128 {
                value,
                precision,
                scale,
            },
            _ => {
                return Err(ConversionError {
                    version: CONTRACT_VERSION_V2,
                    what: "sum of a non-numeric value",
                })
            }
        })
    }
}

impl TryFrom<SumValueV2> for ScalarV1 {
    type Error = ConversionError;
    fn try_from(value: SumValueV2) -> Result<Self, Self::Error> {
        Ok(match value {
            SumValueV2::Int64(v) => ScalarV1::Int64(v),
            SumValueV2::Float64(v) => ScalarV1::Float64(v),
            SumValueV2::Decimal128 {
                value,
                precision,
                scale,
            } => ScalarV1::Decimal128 {
                value,
                precision,
                scale,
            },
            SumValueV2::Decimal256 { .. } => return Err(v1_only("Decimal256 sum")),
        })
    }
}

impl TryFrom<AggStateV1> for AggStateV2 {
    type Error = ConversionError;
    fn try_from(state: AggStateV1) -> Result<Self, Self::Error> {
        Ok(match state {
            AggStateV1::Count(n) => AggStateV2::Count(n),
            AggStateV1::Sum(v) => AggStateV2::Sum(v.map(SumValueV2::try_from).transpose()?),
            AggStateV1::Min(v) => AggStateV2::Min(v),
            AggStateV1::Max(v) => AggStateV2::Max(v),
            AggStateV1::Avg { sum, count } => AggStateV2::Avg {
                sum: sum.map(SumValueV2::try_from).transpose()?,
                count,
            },
        })
    }
}

impl TryFrom<AggStateV2> for AggStateV1 {
    type Error = ConversionError;
    fn try_from(state: AggStateV2) -> Result<Self, Self::Error> {
        Ok(match state {
            AggStateV2::Count(n) => AggStateV1::Count(n),
            AggStateV2::Sum(v) => AggStateV1::Sum(v.map(ScalarV1::try_from).transpose()?),
            AggStateV2::Min(v) => AggStateV1::Min(v),
            AggStateV2::Max(v) => AggStateV1::Max(v),
            AggStateV2::Avg { sum, count } => AggStateV1::Avg {
                sum: sum.map(ScalarV1::try_from).transpose()?,
                count,
            },
            AggStateV2::CountDistinct { .. } => return Err(v1_only("CountDistinct state")),
        })
    }
}

impl TryFrom<GroupStateV1> for GroupStateV2 {
    type Error = ConversionError;
    fn try_from(group: GroupStateV1) -> Result<Self, Self::Error> {
        Ok(GroupStateV2 {
            keys: group.keys,
            states: group
                .states
                .into_iter()
                .map(AggStateV2::try_from)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl TryFrom<GroupStateV2> for GroupStateV1 {
    type Error = ConversionError;
    fn try_from(group: GroupStateV2) -> Result<Self, Self::Error> {
        Ok(GroupStateV1 {
            keys: group.keys,
            states: group
                .states
                .into_iter()
                .map(AggStateV1::try_from)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl From<AggFuncV1> for AggFuncV2 {
    fn from(func: AggFuncV1) -> Self {
        match func {
            AggFuncV1::CountStar => AggFuncV2::CountStar,
            AggFuncV1::Count => AggFuncV2::Count,
            AggFuncV1::Sum => AggFuncV2::Sum,
            AggFuncV1::Min => AggFuncV2::Min,
            AggFuncV1::Max => AggFuncV2::Max,
            AggFuncV1::Avg => AggFuncV2::Avg,
        }
    }
}

impl TryFrom<AggFuncV2> for AggFuncV1 {
    type Error = ConversionError;
    fn try_from(func: AggFuncV2) -> Result<Self, Self::Error> {
        Ok(match func {
            AggFuncV2::CountStar => AggFuncV1::CountStar,
            AggFuncV2::Count => AggFuncV1::Count,
            AggFuncV2::Sum => AggFuncV1::Sum,
            AggFuncV2::Min => AggFuncV1::Min,
            AggFuncV2::Max => AggFuncV1::Max,
            AggFuncV2::Avg => AggFuncV1::Avg,
            AggFuncV2::CountDistinct => return Err(v1_only("CountDistinct")),
        })
    }
}

impl From<PartialAggSpecV1> for PartialAggSpecV2 {
    fn from(spec: PartialAggSpecV1) -> Self {
        PartialAggSpecV2 {
            group_by: spec.group_by,
            aggs: spec
                .aggs
                .into_iter()
                .map(|a| AggSpecV2 {
                    func: a.func.into(),
                    column: a.column,
                    alias: a.alias,
                })
                .collect(),
        }
    }
}

impl TryFrom<PartialAggSpecV2> for PartialAggSpecV1 {
    type Error = ConversionError;
    fn try_from(spec: PartialAggSpecV2) -> Result<Self, Self::Error> {
        Ok(PartialAggSpecV1 {
            group_by: spec.group_by,
            aggs: spec
                .aggs
                .into_iter()
                .map(|a| {
                    Ok(AggSpecV1 {
                        func: a.func.try_into()?,
                        column: a.column,
                        alias: a.alias,
                    })
                })
                .collect::<Result<_, ConversionError>>()?,
        })
    }
}

impl PartialAggSpecV2 {
    /// Whether any aggregate needs contract version 2.
    pub fn requires_v2(&self) -> bool {
        self.aggs.iter().any(|a| a.func == AggFuncV2::CountDistinct)
    }
}

impl TaskLimitsV2 {
    /// Version 1 limits (version 1 has no distinct values).
    pub fn to_v1(&self) -> TaskLimitsV1 {
        TaskLimitsV1 {
            max_buffered_bytes: self.max_buffered_bytes,
            max_groups: self.max_groups,
            max_output_bytes: self.max_output_bytes,
            deadline_ms: self.deadline_ms,
        }
    }

    pub fn from_v1(limits: &TaskLimitsV1, max_distinct_values: u64) -> Self {
        TaskLimitsV2 {
            max_buffered_bytes: limits.max_buffered_bytes,
            max_groups: limits.max_groups,
            max_output_bytes: limits.max_output_bytes,
            deadline_ms: limits.deadline_ms,
            max_distinct_values,
        }
    }
}

/// Whether two values have the same contract type (variant, decimal precision and scale,
/// timestamp zone), as every value of one distinct set must.
pub fn same_scalar_type(a: &ScalarV1, b: &ScalarV1) -> bool {
    match (a, b) {
        (
            ScalarV1::Decimal128 {
                precision: ap,
                scale: a_s,
                ..
            },
            ScalarV1::Decimal128 {
                precision: bp,
                scale: b_s,
                ..
            },
        ) => ap == bp && a_s == b_s,
        (ScalarV1::TimestampMicros { tz: a, .. }, ScalarV1::TimestampMicros { tz: b, .. }) => {
            a == b
        }
        _ => std::mem::discriminant(a) == std::mem::discriminant(b),
    }
}

/// Validates a `CountDistinct` value set (see [`AggStateV2`]), without allocating.
pub fn validate_distinct_values(values: &[ScalarV1]) -> Result<(), ValidationError> {
    for (i, value) in values.iter().enumerate() {
        match value {
            ScalarV1::Null => return Err(ValidationError::InvalidDistinctValues("null value")),
            ScalarV1::Float64(v) if v.to_bits() != canonical_f64_bits(*v) => {
                return Err(ValidationError::InvalidDistinctValues(
                    "non-canonical float (-0.0 or NaN payload)",
                ))
            }
            _ => value.validate()?,
        }
        if !same_scalar_type(value, &values[0]) {
            return Err(ValidationError::InvalidDistinctValues("mixed value types"));
        }
        if i > 0 && cmp_canonical_values(&values[i - 1], value) != std::cmp::Ordering::Less {
            return Err(ValidationError::InvalidDistinctValues(
                "not strictly ascending by canonical encoding",
            ));
        }
    }
    Ok(())
}

impl GroupStateV2 {
    /// Validates keys and states (the group-level rules of [`LeafResultV2::validate`]).
    pub fn validate(&self) -> Result<(), ValidationError> {
        for key in &self.keys {
            key.validate()?;
        }
        for state in &self.states {
            match state {
                AggStateV2::Count(_) => {}
                AggStateV2::Sum(sum) => {
                    if let Some(sum) = sum {
                        sum.validate()?;
                    }
                }
                AggStateV2::Avg { sum, count } => {
                    if sum.is_none() != (*count == 0) {
                        return Err(ValidationError::InvalidAverageState);
                    }
                    if let Some(sum) = sum {
                        sum.validate()?;
                    }
                }
                AggStateV2::Min(v) | AggStateV2::Max(v) => {
                    if let Some(v) = v {
                        if matches!(v, ScalarV1::Null) {
                            return Err(ValidationError::NullAggregateState);
                        }
                        v.validate()?;
                    }
                }
                AggStateV2::CountDistinct { values } => validate_distinct_values(values)?,
            }
        }
        Ok(())
    }
}

impl LeafResultV2 {
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        decode_version(json, CONTRACT_VERSION_V2)
    }

    /// Validate identity and payload values before consuming a result.
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_identity(
            CONTRACT_VERSION_V2,
            self.contract_version,
            &self.query_id,
            &self.task_id,
        )?;
        match &self.outcome {
            Ok(payload) => payload.validate(),
            Err(_) => Ok(()),
        }
    }
}

impl LeafPayloadV2 {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            LeafPayloadV2::ArrowIpc { base64 } => validate_base64(base64),
            LeafPayloadV2::PartialAggregates { groups } => {
                groups.iter().try_for_each(GroupStateV2::validate)
            }
            LeafPayloadV2::PartitionedAggregates {
                num_partitions,
                partitions,
            } => {
                validate_partition_count(*num_partitions)?;
                let mut previous = None;
                for p in partitions {
                    if p.partition >= *num_partitions || previous >= Some(p.partition) {
                        return Err(ValidationError::InvalidPartition(p.partition));
                    }
                    previous = Some(p.partition);
                    if p.groups.is_empty() {
                        return Err(ValidationError::EmptyPartition(p.partition));
                    }
                    for group in &p.groups {
                        group.validate()?;
                        let expected = partition_of(&group.keys, *num_partitions);
                        if expected != p.partition {
                            return Err(ValidationError::GroupInWrongPartition {
                                partition: p.partition,
                                expected,
                            });
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

/// A scan task of any supported contract version. Serializes as the inner task's JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ScanTask {
    V1(ScanTaskV1),
    V2(ScanTaskV2),
}

/// A leaf result of any supported contract version. Serializes as the inner result's JSON.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum LeafResult {
    V1(LeafResultV1),
    V2(LeafResultV2),
}

/// Reads `contract_version` and returns it, or the JSON error.
fn probe_version(json: &str) -> Result<u64, DecodeError> {
    #[derive(Deserialize)]
    struct VersionProbe {
        contract_version: u64,
    }
    Ok(serde_json::from_str::<VersionProbe>(json)?.contract_version)
}

impl ScanTask {
    /// Decodes a task of any supported version: 1 as [`ScanTaskV1`], 2 as [`ScanTaskV2`]. Other
    /// versions are [`DecodeError::UnsupportedVersion`].
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        match probe_version(json)? {
            1 => ScanTaskV1::from_json(json).map(ScanTask::V1),
            2 => ScanTaskV2::from_json(json).map(ScanTask::V2),
            other => Err(DecodeError::UnsupportedVersion(other)),
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            ScanTask::V1(t) => t.validate(),
            ScanTask::V2(t) => t.validate(),
        }
    }
    pub fn contract_version(&self) -> u32 {
        match self {
            ScanTask::V1(t) => t.contract_version,
            ScanTask::V2(t) => t.contract_version,
        }
    }
    pub fn query_id(&self) -> &str {
        match self {
            ScanTask::V1(t) => &t.query_id,
            ScanTask::V2(t) => &t.query_id,
        }
    }
    pub fn task_id(&self) -> &str {
        match self {
            ScanTask::V1(t) => &t.task_id,
            ScanTask::V2(t) => &t.task_id,
        }
    }
    pub fn attempt(&self) -> u32 {
        match self {
            ScanTask::V1(t) => t.attempt,
            ScanTask::V2(t) => t.attempt,
        }
    }
    pub fn set_attempt(&mut self, attempt: u32) {
        match self {
            ScanTask::V1(t) => t.attempt = attempt,
            ScanTask::V2(t) => t.attempt = attempt,
        }
    }
    pub fn table(&self) -> &TableRefV1 {
        match self {
            ScanTask::V1(t) => &t.table,
            ScanTask::V2(t) => &t.table,
        }
    }
    pub fn files(&self) -> &[FileTaskV1] {
        match self {
            ScanTask::V1(t) => &t.files,
            ScanTask::V2(t) => &t.files,
        }
    }
    pub fn projection(&self) -> &[String] {
        match self {
            ScanTask::V1(t) => &t.projection,
            ScanTask::V2(t) => &t.projection,
        }
    }
    pub fn max_buffered_bytes(&self) -> u64 {
        match self {
            ScanTask::V1(t) => t.limits.max_buffered_bytes,
            ScanTask::V2(t) => t.limits.max_buffered_bytes,
        }
    }
    pub fn set_max_buffered_bytes(&mut self, bytes: u64) {
        match self {
            ScanTask::V1(t) => t.limits.max_buffered_bytes = bytes,
            ScanTask::V2(t) => t.limits.max_buffered_bytes = bytes,
        }
    }
    pub fn deadline_ms(&self) -> u64 {
        match self {
            ScanTask::V1(t) => t.limits.deadline_ms,
            ScanTask::V2(t) => t.limits.deadline_ms,
        }
    }
    pub fn set_deadline_ms(&mut self, ms: u64) {
        match self {
            ScanTask::V1(t) => t.limits.deadline_ms = ms,
            ScanTask::V2(t) => t.limits.deadline_ms = ms,
        }
    }
    pub fn as_v1(&self) -> Option<&ScanTaskV1> {
        match self {
            ScanTask::V1(t) => Some(t),
            ScanTask::V2(_) => None,
        }
    }
    pub fn as_v2(&self) -> Option<&ScanTaskV2> {
        match self {
            ScanTask::V1(_) => None,
            ScanTask::V2(t) => Some(t),
        }
    }
    /// The task's output partitioning (always `None` for version 1).
    pub fn output_partitioning(&self) -> Option<OutputPartitioningV2> {
        match self {
            ScanTask::V1(_) => None,
            ScanTask::V2(t) => t.output_partitioning,
        }
    }
}

impl LeafResult {
    /// Decodes a result of any supported version (see [`ScanTask::from_json`]).
    pub fn from_json(json: &str) -> Result<Self, DecodeError> {
        match probe_version(json)? {
            1 => LeafResultV1::from_json(json).map(LeafResult::V1),
            2 => LeafResultV2::from_json(json).map(LeafResult::V2),
            other => Err(DecodeError::UnsupportedVersion(other)),
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            LeafResult::V1(r) => r.validate(),
            LeafResult::V2(r) => r.validate(),
        }
    }
    pub fn contract_version(&self) -> u32 {
        match self {
            LeafResult::V1(r) => r.contract_version,
            LeafResult::V2(r) => r.contract_version,
        }
    }
    pub fn query_id(&self) -> &str {
        match self {
            LeafResult::V1(r) => &r.query_id,
            LeafResult::V2(r) => &r.query_id,
        }
    }
    pub fn task_id(&self) -> &str {
        match self {
            LeafResult::V1(r) => &r.task_id,
            LeafResult::V2(r) => &r.task_id,
        }
    }
    pub fn attempt(&self) -> u32 {
        match self {
            LeafResult::V1(r) => r.attempt,
            LeafResult::V2(r) => r.attempt,
        }
    }
    pub fn metrics(&self) -> &LeafMetricsV1 {
        match self {
            LeafResult::V1(r) => &r.metrics,
            LeafResult::V2(r) => &r.metrics,
        }
    }
    /// The error outcome, if the leaf failed.
    pub fn error(&self) -> Option<&LeafErrorV1> {
        match self {
            LeafResult::V1(r) => r.outcome.as_ref().err(),
            LeafResult::V2(r) => r.outcome.as_ref().err(),
        }
    }
}

impl TryFrom<LeafPayloadV2> for LeafPayloadV1 {
    type Error = ConversionError;
    fn try_from(payload: LeafPayloadV2) -> Result<Self, Self::Error> {
        Ok(match payload {
            LeafPayloadV2::ArrowIpc { base64 } => LeafPayloadV1::ArrowIpc { base64 },
            LeafPayloadV2::PartialAggregates { groups } => LeafPayloadV1::PartialAggregates {
                groups: groups
                    .into_iter()
                    .map(GroupStateV1::try_from)
                    .collect::<Result<_, _>>()?,
            },
            LeafPayloadV2::PartitionedAggregates { .. } => {
                return Err(v1_only("partitioned aggregates"))
            }
        })
    }
}
