//! `axon-agg-state-v1`: the versioned codec of aggregate-state exchange parts.
//!
//! A `ScanToObjects` task with an [`super::OutputKindV3::AggregateStateExchange`] sink writes
//! its partial aggregate states ([`GroupStateV2`]: exact `COUNT(DISTINCT)` sets, DataFusion 56's
//! Decimal256 `AVG` sums, every version 2 state) to object storage, routed by
//! `axon-key-hash-v1` exactly as contract version 2 routes them, and a `FinalAggregate` reducer
//! reads them back. A part is UTF-8 text of `\n`-terminated lines, each the canonical
//! `serde_json` encoding of one contract value (fields in declaration order, no whitespace,
//! floats as their shortest round-tripping decimal or `"NaN"`/`"Infinity"`/`"-Infinity"`,
//! decimals as canonical base-10 strings):
//!
//! ```text
//! {"codec":"axon-agg-state-v1","schema_fingerprint":"<64 hex>","partition":3,"num_partitions":8}
//! {"keys":[{"Int64":17}],"states":[{"Count":4},{"CountDistinct":{"values":[{"Int64":1}]}}]}
//! ...one GroupStateV2 per line...
//! {"groups":2}
//! ```
//!
//! Rules. [`AggStatePartDecoder`] checks every one, so a part has exactly one valid encoding:
//!
//! 1. The header line comes first: the codec name [`AGG_STATE_CODEC_V1`], the schema
//!    fingerprint ([`AggStateSpecV3::fingerprint`]), the part's partition and the partition
//!    count (`Single` partitioning is partition 0 of 1).
//! 2. One line per group, at least one: a valid [`GroupStateV2`] of the aggregate's shape (one
//!    key per group-by column, one state per aggregate of the matching kind) whose every value
//!    fits the fingerprinted input types ([`AggStateSpecV3::check_types`]: keys, `MIN`/`MAX`
//!    values and every `COUNT(DISTINCT)` member of the column's type and width, sums of the
//!    leaf's state type, float keys canonical so `-0.0` is spelled `0.0`), whose keys hash to
//!    the header's partition, strictly ascending by canonical key
//!    ([`crate::key_hash::cmp_canonical_keys`]), so no group appears twice in a part. A task's
//!    groups of one partition are split into consecutive parts of that order.
//! 3. A trailer line with the group count, then nothing.
//! 4. Every line is byte for byte the canonical encoding of the value it decodes to.
//!
//! The manifest entry records the part's group count as `rows`, and its SHA-256 covers the
//! whole part (per-part checksums come from the commit protocol). The fingerprint covers the
//! codec name, the aggregate and its input column types, so only a reducer of the same
//! aggregate over the same types accepts a part.
use std::cmp::Ordering;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{ValidationErrorV3, MAX_COLUMN_NAME_BYTES_V3};
use crate::key_hash::{canonical_f64_bits, cmp_canonical_keys, partition_of};
use crate::{
    AggFuncV2, AggStateV2, GroupStateV2, PartialAggSpecV2, ScalarV1, SumValueV2,
    MAX_OUTPUT_PARTITIONS,
};

/// The codec name every part's header carries.
pub const AGG_STATE_CODEC_V1: &str = "axon-agg-state-v1";
/// The most input fields one aggregate-state spec names.
pub const MAX_AGG_INPUT_FIELDS_V3: usize = 256;
/// The longest timestamp zone name, in UTF-8 bytes.
pub const MAX_TZ_BYTES_V3: usize = 64;

/// One column an aggregate reads, with the Arrow type the leaf reads it as.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggInputFieldV3 {
    pub name: String,
    pub nullable: bool,
    pub data_type: AggInputTypeV3,
}

/// The types an aggregate reads (the leaf's group-key and aggregate-input types).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum AggInputTypeV3 {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Date32,
    Utf8,
    Binary,
    Decimal128 {
        precision: u8,
        scale: i8,
    },
    TimestampMicros {
        #[serde(deserialize_with = "Option::deserialize")]
        tz: Option<String>,
    },
    /// A column only `COUNT(column)` reads, of any type (a list, map or struct of any width): its
    /// values never reach the exchange, only whether they are null. `canonical_type_sha256` is
    /// the SHA-256 (64 lowercase hex digits) of the export schema text of its Arrow type
    /// (`axon_scan_leaf::export::canonical_type`): fixed-size whatever the type, so the
    /// fingerprint covers the type without a cap on its width.
    CountOnly {
        canonical_type_sha256: String,
    },
}

impl AggInputTypeV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        match self {
            AggInputTypeV3::CountOnly {
                canonical_type_sha256,
            } => super::validate_digest("canonical_type_sha256", canonical_type_sha256),
            AggInputTypeV3::Decimal128 { precision, scale } => {
                if !(1..=38).contains(precision) || *scale < 0 || *scale as u8 > *precision {
                    return Err(ValidationErrorV3::InvalidAggStateSpec(
                        "a decimal input needs precision 1..=38 and scale 0..=precision",
                    ));
                }
                Ok(())
            }
            AggInputTypeV3::TimestampMicros { tz: Some(tz) }
                if tz.is_empty() || tz.len() > MAX_TZ_BYTES_V3 =>
            {
                Err(ValidationErrorV3::InvalidAggStateSpec(
                    "a timestamp zone must be 1..=64 bytes",
                ))
            }
            _ => Ok(()),
        }
    }
}

/// What an aggregate-state exchange carries: the partial aggregate and the types of the columns
/// it reads. Both stages derive the same [`Self::fingerprint`]: the leaf's sink and the reducer's
/// sealed input must name it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggStateSpecV3 {
    pub aggregate: PartialAggSpecV2,
    /// Exactly [`AggStateSpecV3::input_columns`] of the aggregate, in that order.
    pub input_fields: Vec<AggInputFieldV3>,
}

#[derive(Serialize)]
struct FingerprintDoc<'a> {
    codec: &'a str,
    spec: &'a AggStateSpecV3,
}

fn sha256_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest.iter() {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    out
}

impl AggStateSpecV3 {
    /// The columns `aggregate` reads, in canonical order: the group keys, then each aggregate's
    /// input column, each name once.
    pub fn input_columns(aggregate: &PartialAggSpecV2) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for name in aggregate
            .group_by
            .iter()
            .chain(aggregate.aggs.iter().filter_map(|a| a.column.as_ref()))
        {
            if !out.contains(name) {
                out.push(name.clone());
            }
        }
        out
    }

    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        let bad = |reason| Err(ValidationErrorV3::InvalidAggStateSpec(reason));
        let agg = &self.aggregate;
        if agg.group_by.is_empty() && agg.aggs.is_empty() {
            return bad("an aggregate needs a group key or an aggregate function");
        }
        for (i, name) in agg.group_by.iter().enumerate() {
            if agg.group_by[..i].contains(name) {
                return bad("duplicate group-by column");
            }
        }
        for (i, a) in agg.aggs.iter().enumerate() {
            if (a.func == AggFuncV2::CountStar) != a.column.is_none() {
                return bad("COUNT(*) has no column and every other aggregate has one");
            }
            if agg.aggs[..i].iter().any(|b| b.alias == a.alias) {
                return bad("duplicate aggregate alias");
            }
        }
        if self.input_fields.len() > MAX_AGG_INPUT_FIELDS_V3 {
            return bad("more than 256 input fields");
        }
        let expected = Self::input_columns(agg);
        if self.input_fields.len() != expected.len()
            || self
                .input_fields
                .iter()
                .zip(&expected)
                .any(|(f, name)| &f.name != name)
        {
            return bad("input fields are not the aggregate's input columns in canonical order");
        }
        for field in &self.input_fields {
            if field.name.is_empty() || field.name.len() > MAX_COLUMN_NAME_BYTES_V3 {
                return bad("an input column name must be 1..=256 bytes");
            }
            field.data_type.validate()?;
            if let AggInputTypeV3::CountOnly { .. } = field.data_type {
                let count_only = !agg.group_by.contains(&field.name)
                    && agg.aggs.iter().all(|a| {
                        a.column.as_ref() != Some(&field.name) || a.func == AggFuncV2::Count
                    });
                if !count_only {
                    return bad("a count-only column is read only by COUNT(column)");
                }
            }
        }
        Ok(())
    }

    /// The input type of column `name` (`None` for `COUNT(*)` or an unknown column).
    fn input_type(&self, name: Option<&String>) -> Option<&AggInputTypeV3> {
        name.and_then(|n| self.field(n)).map(|f| &f.data_type)
    }

    /// Checks that every value of `group` fits the type the spec fingerprints (after
    /// [`Self::check_shape`]): each key is null or a value of its column's type (integers in
    /// their width, `Float32` values exactly representable, decimals of the column's precision
    /// and scale, timestamps of its zone) with canonical float bits (`-0.0` is spelled `0.0`),
    /// each `MIN`/`MAX` value and every `COUNT(DISTINCT)` member a value of its column's type,
    /// and each `SUM`/`AVG` sum of the state type the leaf accumulates for that type.
    pub fn check_types(&self, group: &GroupStateV2) -> Result<(), String> {
        let agg = &self.aggregate;
        for (name, key) in agg.group_by.iter().zip(&group.keys) {
            let t = self
                .input_type(Some(name))
                .ok_or_else(|| format!("group key {name} has no input type"))?;
            if let ScalarV1::Float64(v) = key {
                if v.to_bits() != canonical_f64_bits(*v) {
                    return Err(format!("group key {name} is not a canonical float"));
                }
            }
            if matches!(key, ScalarV1::Null) {
                // A NULL key exists only for a nullable key column.
                if !self.field(name).is_some_and(|f| f.nullable) {
                    return Err(format!("group key {name} is NULL in a NOT NULL column"));
                }
            } else if !fits(t, key) {
                return Err(format!("group key {name} does not fit {t:?}"));
            }
        }
        for (a, state) in agg.aggs.iter().zip(&group.states) {
            let t = self.input_type(a.column.as_ref());
            let ok = match (state, t) {
                (AggStateV2::Count(_), _) => true,
                (AggStateV2::Min(v) | AggStateV2::Max(v), Some(t)) => {
                    v.as_ref().is_none_or(|v| fits(t, v))
                }
                (AggStateV2::CountDistinct { values }, Some(t)) => {
                    if let Some(bad) = values.iter().position(|v| !fits(t, v)) {
                        return Err(format!(
                            "COUNT(DISTINCT) member {bad} of {} does not fit {t:?}",
                            a.alias
                        ));
                    }
                    true
                }
                (AggStateV2::Sum(v), Some(t)) => v.as_ref().is_none_or(|v| sum_fits(t, v, false)),
                (AggStateV2::Avg { sum, .. }, Some(t)) => {
                    sum.as_ref().is_none_or(|v| sum_fits(t, v, true))
                }
                _ => false,
            };
            if !ok {
                return Err(format!(
                    "the state of {} does not fit its input type {t:?}",
                    a.alias
                ));
            }
        }
        Ok(())
    }

    /// The input field `name`.
    pub fn field(&self, name: &str) -> Option<&AggInputFieldV3> {
        self.input_fields.iter().find(|f| f.name == name)
    }

    /// The schema fingerprint of this spec's state parts: SHA-256 (lowercase hex) of the
    /// canonical JSON `{"codec":"axon-agg-state-v1","spec":<this spec>}`.
    pub fn fingerprint(&self) -> String {
        let doc = FingerprintDoc {
            codec: AGG_STATE_CODEC_V1,
            spec: self,
        };
        // Strings, integers and enums only: serialization cannot fail.
        sha256_hex(&serde_json::to_vec(&doc).unwrap_or_default())
    }

    /// Checks that `group` has this aggregate's shape: one key per group-by column, one state
    /// per aggregate, each of its function's kind.
    pub fn check_shape(&self, group: &GroupStateV2) -> Result<(), &'static str> {
        let agg = &self.aggregate;
        if group.keys.len() != agg.group_by.len() {
            return Err("one key per group-by column");
        }
        if group.states.len() != agg.aggs.len() {
            return Err("one state per aggregate");
        }
        for (a, state) in agg.aggs.iter().zip(&group.states) {
            let ok = matches!(
                (a.func, state),
                (
                    AggFuncV2::CountStar | AggFuncV2::Count,
                    AggStateV2::Count(_)
                ) | (AggFuncV2::Sum, AggStateV2::Sum(_))
                    | (AggFuncV2::Avg, AggStateV2::Avg { .. })
                    | (AggFuncV2::Min, AggStateV2::Min(_))
                    | (AggFuncV2::Max, AggStateV2::Max(_))
                    | (AggFuncV2::CountDistinct, AggStateV2::CountDistinct { .. })
            );
            if !ok {
                return Err("a state is not of its aggregate's kind");
            }
        }
        Ok(())
    }
}

/// Whether `v` is a value the leaf produces for a column of type `t` (integers widen to `Int64`
/// within their width, floats to `Float64`; `CountOnly` columns carry no values).
fn fits(t: &AggInputTypeV3, v: &ScalarV1) -> bool {
    match (t, v) {
        (AggInputTypeV3::Boolean, ScalarV1::Boolean(_)) => true,
        (AggInputTypeV3::Int8, ScalarV1::Int64(x)) => i8::try_from(*x).is_ok(),
        (AggInputTypeV3::Int16, ScalarV1::Int64(x)) => i16::try_from(*x).is_ok(),
        (AggInputTypeV3::Int32, ScalarV1::Int64(x)) => i32::try_from(*x).is_ok(),
        (AggInputTypeV3::Int64, ScalarV1::Int64(_)) => true,
        (AggInputTypeV3::Float32, ScalarV1::Float64(x)) => {
            x.is_nan() || f64::from(*x as f32).to_bits() == x.to_bits()
        }
        (AggInputTypeV3::Float64, ScalarV1::Float64(_)) => true,
        (AggInputTypeV3::Date32, ScalarV1::Date32(_)) => true,
        (AggInputTypeV3::Utf8, ScalarV1::Utf8(_)) => true,
        (AggInputTypeV3::Binary, ScalarV1::Binary(_)) => true,
        (
            AggInputTypeV3::Decimal128 { precision, scale },
            ScalarV1::Decimal128 {
                precision: p,
                scale: s,
                ..
            },
        ) => p == precision && s == scale,
        (AggInputTypeV3::TimestampMicros { tz }, ScalarV1::TimestampMicros { tz: z, .. }) => {
            tz == z
        }
        _ => false,
    }
}

/// Whether `v` is the `SUM` (or, with `avg`, the contract version 2 `AVG`) state the leaf
/// accumulates for a column of type `t`: `Int64` for integers, `Float64` for floats,
/// `Decimal128(min(38, p + 10), s)` for a decimal sum, and DataFusion 56's `AVG` state
/// (`Decimal128(38, s)` when `p + 13 <= 38`, else `Decimal256(76, s)`) for a decimal average.
fn sum_fits(t: &AggInputTypeV3, v: &SumValueV2, avg: bool) -> bool {
    use AggInputTypeV3 as T;
    match (t, v) {
        (T::Int8 | T::Int16 | T::Int32 | T::Int64, SumValueV2::Int64(_)) => true,
        (T::Float32 | T::Float64, SumValueV2::Float64(_)) => true,
        (
            T::Decimal128 { precision, scale },
            SumValueV2::Decimal128 {
                precision: p,
                scale: s,
                ..
            },
        ) if s == scale => {
            if avg {
                precision.saturating_add(13) <= 38 && *p == 38
            } else {
                *p == precision.saturating_add(10).min(38)
            }
        }
        (
            T::Decimal128 { precision, scale },
            SumValueV2::Decimal256 {
                precision: p,
                scale: s,
                ..
            },
        ) => avg && s == scale && precision.saturating_add(13) > 38 && *p == 76,
        _ => false,
    }
}

/// The first line of a part.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggStatePartHeaderV1 {
    pub codec: String,
    pub schema_fingerprint: String,
    pub partition: u32,
    pub num_partitions: u32,
}

impl AggStatePartHeaderV1 {
    pub fn new(schema_fingerprint: &str, partition: u32, num_partitions: u32) -> Self {
        Self {
            codec: AGG_STATE_CODEC_V1.into(),
            schema_fingerprint: schema_fingerprint.into(),
            partition,
            num_partitions,
        }
    }
}

/// The last line of a part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggStateTrailerV1 {
    pub groups: u64,
}

/// Why a part does not decode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AggStateError {
    #[error("malformed aggregate-state part: {0}")]
    Malformed(&'static str),
    #[error("aggregate-state line {line}: {message}")]
    Line { line: u64, message: String },
    #[error("aggregate-state line {line} is not in canonical encoding")]
    NotCanonical { line: u64 },
    #[error("the part's {what} is {declared}, expected {expected}")]
    Mismatch {
        what: &'static str,
        declared: String,
        expected: String,
    },
    #[error("the group on line {line} is not strictly after the previous group")]
    Order { line: u64 },
    #[error("the group on line {line} hashes to partition {expected}, not the part's {partition}")]
    WrongPartition {
        line: u64,
        partition: u32,
        expected: u32,
    },
    #[error("the group on line {line} does not fit the aggregate: {reason}")]
    Shape { line: u64, reason: String },
    #[error("the trailer declares {declared} groups, the part holds {actual}")]
    Count { declared: u64, actual: u64 },
    #[error("encoding an aggregate state: {0}")]
    Encode(String),
}

fn encode_line<T: Serialize>(value: &T, out: &mut Vec<u8>) -> Result<(), AggStateError> {
    serde_json::to_writer(&mut *out, value).map_err(|e| AggStateError::Encode(e.to_string()))?;
    out.push(b'\n');
    Ok(())
}

/// The header line of a part (with its `\n`).
pub fn header_line(header: &AggStatePartHeaderV1) -> Result<Vec<u8>, AggStateError> {
    let mut out = Vec::new();
    encode_line(header, &mut out)?;
    Ok(out)
}

/// The trailer line of a part of `groups` groups (with its `\n`).
pub fn trailer_line(groups: u64) -> Result<Vec<u8>, AggStateError> {
    let mut out = Vec::new();
    encode_line(&AggStateTrailerV1 { groups }, &mut out)?;
    Ok(out)
}

struct Counter(u64);

impl std::io::Write for Counter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len() as u64);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The bytes `group`'s line takes (its canonical encoding and `\n`), measured without
/// allocating, so an encoder can reserve them first.
pub fn group_line_len(group: &GroupStateV2) -> Result<u64, AggStateError> {
    let mut counter = Counter(0);
    serde_json::to_writer(&mut counter, group).map_err(|e| AggStateError::Encode(e.to_string()))?;
    Ok(counter.0.saturating_add(1))
}

/// Appends `group`'s line to `out`.
pub fn write_group_line(group: &GroupStateV2, out: &mut Vec<u8>) -> Result<(), AggStateError> {
    encode_line(group, out)
}

/// A part's header line, group lines (each with its `\n`) and trailer line.
type Lines<'a> = (&'a [u8], &'a [u8], &'a [u8]);

/// Splits a part into its header line, group lines and trailer line (each without its `\n`).
fn split(bytes: &[u8]) -> Result<Lines<'_>, AggStateError> {
    let body = bytes
        .strip_suffix(b"\n")
        .ok_or(AggStateError::Malformed("a part ends with a newline"))?;
    let first = body
        .iter()
        .position(|b| *b == b'\n')
        .ok_or(AggStateError::Malformed(
            "a part has a header, groups and a trailer",
        ))?;
    let last = body
        .iter()
        .rposition(|b| *b == b'\n')
        .ok_or(AggStateError::Malformed(
            "a part has a header, groups and a trailer",
        ))?;
    if last <= first {
        return Err(AggStateError::Malformed(
            "a part holds at least one group line",
        ));
    }
    // Groups: from after the header's newline through the last group's newline.
    Ok((&body[..first], &body[first + 1..=last], &body[last + 1..]))
}

/// A writer that compares what is written with `expected`, allocating nothing.
struct Compare<'a> {
    expected: &'a [u8],
    at: usize,
    equal: bool,
}

impl std::io::Write for Compare<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let end = self.at.saturating_add(buf.len());
        if self.equal && self.expected.get(self.at..end) != Some(buf) {
            self.equal = false;
        }
        self.at = end;
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn decode_canonical<'a, T: Deserialize<'a> + Serialize>(
    line: &'a [u8],
    number: u64,
) -> Result<T, AggStateError> {
    let value: T = serde_json::from_slice(line).map_err(|e| AggStateError::Line {
        line: number,
        message: e.to_string(),
    })?;
    // Re-encode into a comparing writer: canonical bytes are checked without a second copy.
    let mut compare = Compare {
        expected: line,
        at: 0,
        equal: true,
    };
    serde_json::to_writer(&mut compare, &value)
        .map_err(|e| AggStateError::Encode(e.to_string()))?;
    if !compare.equal || compare.at != line.len() {
        return Err(AggStateError::NotCanonical { line: number });
    }
    Ok(value)
}

/// The structural facts of a part, checked without decoding its groups: the header and the
/// trailer (both canonical), and the trailer's count against the group lines (none empty). The
/// coordinator's acceptance inspects every part this way; a reducer decodes it in full.
pub fn inspect_part(bytes: &[u8]) -> Result<(AggStatePartHeaderV1, u64), AggStateError> {
    let (header, groups, trailer) = split(bytes)?;
    let header: AggStatePartHeaderV1 = decode_canonical(header, 1)?;
    if header.codec != AGG_STATE_CODEC_V1 {
        return Err(AggStateError::Mismatch {
            what: "codec",
            declared: header.codec,
            expected: AGG_STATE_CODEC_V1.into(),
        });
    }
    if !(1..=MAX_OUTPUT_PARTITIONS).contains(&header.num_partitions)
        || header.partition >= header.num_partitions
    {
        return Err(AggStateError::Malformed(
            "the header's partition is outside its partition count",
        ));
    }
    let mut lines = 0u64;
    for line in groups.split(|b| *b == b'\n') {
        // `groups` ends with a newline, so the final split is empty.
        if line.is_empty() {
            continue;
        }
        lines += 1;
    }
    let newlines = groups.iter().filter(|b| **b == b'\n').count() as u64;
    if newlines != lines {
        return Err(AggStateError::Malformed("a group line is empty"));
    }
    let trailer: AggStateTrailerV1 = decode_canonical(trailer, lines.saturating_add(2))?;
    if trailer.groups != lines {
        return Err(AggStateError::Count {
            declared: trailer.groups,
            actual: lines,
        });
    }
    Ok((header, lines))
}

/// Decodes one part group by group, checking every rule of the codec (see the module docs)
/// against the reader's spec and partition. Any error is final.
pub struct AggStatePartDecoder<'a> {
    spec: &'a AggStateSpecV3,
    header: AggStatePartHeaderV1,
    groups: u64,
    rest: &'a [u8],
    line: u64,
    decoded: u64,
    previous: Option<Vec<ScalarV1>>,
    failed: bool,
}

impl<'a> AggStatePartDecoder<'a> {
    /// Opens `bytes` as a part of `spec`'s state in `partition` of `num_partitions`.
    pub fn new(
        bytes: &'a [u8],
        spec: &'a AggStateSpecV3,
        partition: u32,
        num_partitions: u32,
    ) -> Result<Self, AggStateError> {
        let (header, groups) = inspect_part(bytes)?;
        let fingerprint = spec.fingerprint();
        if header.schema_fingerprint != fingerprint {
            return Err(AggStateError::Mismatch {
                what: "schema fingerprint",
                declared: header.schema_fingerprint,
                expected: fingerprint,
            });
        }
        if header.partition != partition || header.num_partitions != num_partitions {
            return Err(AggStateError::Mismatch {
                what: "partition",
                declared: format!("{} of {}", header.partition, header.num_partitions),
                expected: format!("{partition} of {num_partitions}"),
            });
        }
        let (_, body, _) = split(bytes)?;
        Ok(Self {
            spec,
            header,
            groups,
            rest: body,
            line: 1,
            decoded: 0,
            previous: None,
            failed: false,
        })
    }

    pub fn header(&self) -> &AggStatePartHeaderV1 {
        &self.header
    }

    /// The part's group count (its trailer's, checked against its lines).
    pub fn groups(&self) -> u64 {
        self.groups
    }

    /// The keys of the last group decoded so far (the part's last key once every group is
    /// decoded): a reader carries it across a task's parts, whose keys ascend across parts too.
    pub fn last_key(&self) -> Option<&[ScalarV1]> {
        self.previous.as_deref()
    }

    /// The byte length of the next group's line (without its newline), or `None` after the
    /// last: a reader reserves what decoding it will allocate before calling
    /// [`Self::next_group`].
    pub fn next_line_len(&self) -> Option<u64> {
        self.rest
            .iter()
            .position(|b| *b == b'\n')
            .map(|end| end as u64)
    }

    /// The next group, or `None` after the last.
    pub fn next_group(&mut self) -> Result<Option<GroupStateV2>, AggStateError> {
        if self.failed {
            return Err(AggStateError::Malformed("the decoder failed earlier"));
        }
        let outcome = self.next_inner();
        self.failed = outcome.is_err();
        outcome
    }

    fn next_inner(&mut self) -> Result<Option<GroupStateV2>, AggStateError> {
        let Some(end) = self.rest.iter().position(|b| *b == b'\n') else {
            if self.decoded != self.groups {
                return Err(AggStateError::Count {
                    declared: self.groups,
                    actual: self.decoded,
                });
            }
            return Ok(None);
        };
        let line = &self.rest[..end];
        self.rest = &self.rest[end + 1..];
        self.line += 1;
        let number = self.line;
        let group: GroupStateV2 = decode_canonical(line, number)?;
        self.spec
            .check_shape(&group)
            .map_err(|reason| AggStateError::Shape {
                line: number,
                reason: reason.into(),
            })?;
        group.validate().map_err(|e| AggStateError::Shape {
            line: number,
            reason: e.to_string(),
        })?;
        self.spec
            .check_types(&group)
            .map_err(|reason| AggStateError::Shape {
                line: number,
                reason,
            })?;
        let expected = partition_of(&group.keys, self.header.num_partitions);
        if expected != self.header.partition {
            return Err(AggStateError::WrongPartition {
                line: number,
                partition: self.header.partition,
                expected,
            });
        }
        if let Some(previous) = &self.previous {
            if cmp_canonical_keys(previous, &group.keys) != Ordering::Less {
                return Err(AggStateError::Order { line: number });
            }
        }
        self.previous = Some(group.keys.clone());
        self.decoded += 1;
        Ok(Some(group))
    }
}

/// Encodes `groups` (already of one partition, sorted strictly ascending by canonical key) as one
/// part. For tests and small parts; a leaf encodes incrementally with the line functions.
pub fn encode_part(
    header: &AggStatePartHeaderV1,
    groups: &[GroupStateV2],
) -> Result<Vec<u8>, AggStateError> {
    let mut out = header_line(header)?;
    for group in groups {
        write_group_line(group, &mut out)?;
    }
    out.extend_from_slice(&trailer_line(groups.len() as u64)?);
    Ok(out)
}
