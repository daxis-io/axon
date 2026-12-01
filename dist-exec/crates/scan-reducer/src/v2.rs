//! Contract version 2 group merging: version 1 states plus exact distinct sets and Decimal256
//! average sums.
use std::cmp::Ordering;
use std::collections::BTreeMap;

use arrow_buffer::i256;
use axon_scan_task::key_hash::{canonical_f64_bits, encode_key, encode_value};
use axon_scan_task::{
    same_scalar_type, AggStateV2, GroupStateV2, PartialAggSpecV2, ScalarV1, SumValueV2,
};

use crate::{extremum, finalize, ReduceError, Semantics};

/// Incremental version 2 group-state merge with a group cap and a distinct-value cap (values held
/// across every group and `CountDistinct` aggregate). Callers must still enforce task identity
/// (see [`crate::Reducer`]) before merging. On any error the reducer is unchanged.
pub struct GroupReducerV2 {
    max_groups: usize,
    max_distinct_values: u64,
    distinct_values: u64,
    /// [`group_state_bytes`] of every held group.
    state_bytes: u64,
    groups: BTreeMap<Vec<u8>, GroupStateV2>,
}

/// Charged per group, and per key, state or distinct value inside it, by [`group_state_bytes`].
const STATE_GROUP_BYTES: u64 = 64;
const STATE_VALUE_BYTES: u64 = 32;

fn scalar_bytes(v: &ScalarV1) -> u64 {
    STATE_VALUE_BYTES
        + match v {
            ScalarV1::Utf8(s) | ScalarV1::Binary(s) => s.len() as u64,
            ScalarV1::Decimal128 { value, .. } => value.len() as u64,
            ScalarV1::TimestampMicros { tz: Some(tz), .. } => tz.len() as u64,
            _ => 0,
        }
}

fn sum_bytes(v: &Option<SumValueV2>) -> u64 {
    STATE_VALUE_BYTES
        + match v {
            Some(SumValueV2::Decimal128 { value, .. } | SumValueV2::Decimal256 { value, .. }) => {
                value.len() as u64
            }
            _ => 0,
        }
}

/// The bytes a group state is accounted as holding: a fixed proxy (64 per group, 32 per key,
/// state or distinct value, plus their text bytes), the same on every target. Reducers report
/// merged state and the exchange its queued slices in these units.
pub fn group_state_bytes(group: &GroupStateV2) -> u64 {
    let keys: u64 = group.keys.iter().map(scalar_bytes).sum();
    let states: u64 = group
        .states
        .iter()
        .map(|s| match s {
            AggStateV2::Count(_) => STATE_VALUE_BYTES,
            AggStateV2::Sum(v) | AggStateV2::Avg { sum: v, .. } => sum_bytes(v),
            AggStateV2::Min(v) | AggStateV2::Max(v) => {
                STATE_VALUE_BYTES + v.as_ref().map_or(0, scalar_bytes)
            }
            AggStateV2::CountDistinct { values } => {
                STATE_VALUE_BYTES + values.iter().map(scalar_bytes).sum::<u64>()
            }
        })
        .sum();
    STATE_GROUP_BYTES + keys + states
}

/// [`group_state_bytes`] of a slice of groups.
pub fn slice_bytes(groups: &[GroupStateV2]) -> u64 {
    groups.iter().map(group_state_bytes).sum()
}

impl GroupReducerV2 {
    pub fn new(max_groups: usize, max_distinct_values: u64) -> Self {
        Self {
            max_groups,
            max_distinct_values,
            distinct_values: 0,
            state_bytes: 0,
            groups: BTreeMap::new(),
        }
    }

    /// [`group_state_bytes`] of the held groups.
    pub fn state_bytes(&self) -> u64 {
        self.state_bytes
    }

    /// Groups held.
    pub fn len(&self) -> usize {
        self.groups.len()
    }

    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// Distinct values held across every group and `CountDistinct` aggregate.
    pub fn distinct_values(&self) -> u64 {
        self.distinct_values
    }

    pub fn add(&mut self, mut group: GroupStateV2) -> Result<(), ReduceError> {
        group.validate()?;
        for key in &mut group.keys {
            if let ScalarV1::Float64(v) = key {
                *v = f64::from_bits(canonical_f64_bits(*v));
            }
        }
        let mut key = Vec::new();
        encode_key(&group.keys, &mut key);
        if let Some(existing) = self.groups.get(&key) {
            if existing.states.len() != group.states.len() {
                return Err(ReduceError::IncompatibleState);
            }
            let mut added = 0u64;
            let merged = existing
                .states
                .iter()
                .zip(group.states)
                .map(|(left, right)| merge_state(left, right, &mut added))
                .collect::<Result<Vec<_>, _>>()?;
            let total = self.checked_distinct(added)?;
            if let Some(existing) = self.groups.get_mut(&key) {
                let before = group_state_bytes(existing);
                existing.states = merged;
                let after = group_state_bytes(existing);
                self.state_bytes = self.state_bytes - before + after;
            }
            self.distinct_values = total;
        } else {
            if self.groups.len() >= self.max_groups {
                return Err(ReduceError::GroupLimit);
            }
            let added = group
                .states
                .iter()
                .map(|s| match s {
                    AggStateV2::CountDistinct { values } => values.len() as u64,
                    _ => 0,
                })
                .sum();
            self.distinct_values = self.checked_distinct(added)?;
            self.state_bytes += group_state_bytes(&group);
            self.groups.insert(key, group);
        }
        Ok(())
    }

    fn checked_distinct(&self, added: u64) -> Result<u64, ReduceError> {
        self.distinct_values
            .checked_add(added)
            .filter(|total| *total <= self.max_distinct_values)
            .ok_or(ReduceError::DistinctLimit)
    }

    pub fn merge(&mut self, other: Self) -> Result<(), ReduceError> {
        for group in other.groups.into_values() {
            self.add(group)?;
        }
        Ok(())
    }

    /// Groups in canonical key-encoding order.
    pub fn into_groups(self) -> Vec<GroupStateV2> {
        self.groups.into_values().collect()
    }
}

/// Merges `b` into a copy of `a`; `added` grows by the distinct values `b` contributes.
fn merge_state(a: &AggStateV2, b: AggStateV2, added: &mut u64) -> Result<AggStateV2, ReduceError> {
    Ok(match (a, b) {
        (AggStateV2::Count(a), AggStateV2::Count(b)) => {
            AggStateV2::Count(a.checked_add(b).ok_or(ReduceError::ArithmeticOverflow)?)
        }
        (AggStateV2::Sum(a), AggStateV2::Sum(b)) => AggStateV2::Sum(sum(a, b)?),
        (AggStateV2::Avg { sum: a, count: ac }, AggStateV2::Avg { sum: b, count: bc }) => {
            if a.is_none() != (*ac == 0) || b.is_none() != (bc == 0) {
                return Err(ReduceError::IncompatibleState);
            }
            AggStateV2::Avg {
                count: ac.checked_add(bc).ok_or(ReduceError::ArithmeticOverflow)?,
                sum: sum(a, b)?,
            }
        }
        (AggStateV2::Min(a), AggStateV2::Min(b)) => {
            let mut a = a.clone();
            extremum(&mut a, b, false)?;
            AggStateV2::Min(a)
        }
        (AggStateV2::Max(a), AggStateV2::Max(b)) => {
            let mut a = a.clone();
            extremum(&mut a, b, true)?;
            AggStateV2::Max(a)
        }
        (AggStateV2::CountDistinct { values: a }, AggStateV2::CountDistinct { values: b }) => {
            let (values, new) = union_sorted(a, b)?;
            *added = added.checked_add(new).ok_or(ReduceError::DistinctLimit)?;
            AggStateV2::CountDistinct { values }
        }
        _ => return Err(ReduceError::IncompatibleState),
    })
}

/// Compares two values by their canonical encoding, reusing two buffers.
struct EncodedOrder {
    a: Vec<u8>,
    b: Vec<u8>,
}

impl EncodedOrder {
    fn cmp(&mut self, a: &ScalarV1, b: &ScalarV1) -> Ordering {
        self.a.clear();
        self.b.clear();
        encode_value(a, &mut self.a);
        encode_value(b, &mut self.b);
        self.a.cmp(&self.b)
    }
}

/// The exact union of two distinct sets, each sorted strictly ascending by canonical encoding
/// (contract validation), and how many values `b` added.
fn union_sorted(a: &[ScalarV1], b: Vec<ScalarV1>) -> Result<(Vec<ScalarV1>, u64), ReduceError> {
    if let (Some(x), Some(y)) = (a.first(), b.first()) {
        if !same_scalar_type(x, y) {
            return Err(ReduceError::IncompatibleState);
        }
    }
    let mut order = EncodedOrder {
        a: Vec::new(),
        b: Vec::new(),
    };
    let mut out = Vec::with_capacity(a.len() + b.len());
    let mut added = 0u64;
    let mut left = a.iter().peekable();
    for value in b {
        while let Some(x) = left.next_if(|x| order.cmp(x, &value) == Ordering::Less) {
            out.push(x.clone());
        }
        if left
            .next_if(|x| order.cmp(x, &value) == Ordering::Equal)
            .is_some()
        {
            out.push(value);
        } else {
            out.push(value);
            added += 1;
        }
    }
    out.extend(left.cloned());
    Ok((out, added))
}

/// `10^precision` for Decimal256 digit checks.
fn pow10(precision: u8) -> Result<i256, ReduceError> {
    i256::from_i128(10)
        .checked_pow(u32::from(precision))
        .ok_or(ReduceError::IncompatibleState)
}

fn sum(a: &Option<SumValueV2>, b: Option<SumValueV2>) -> Result<Option<SumValueV2>, ReduceError> {
    let Some(b) = b else { return Ok(a.clone()) };
    let Some(a) = a else { return Ok(Some(b)) };
    Ok(Some(match (a, b) {
        (SumValueV2::Int64(a), SumValueV2::Int64(b)) => {
            SumValueV2::Int64(a.checked_add(b).ok_or(ReduceError::ArithmeticOverflow)?)
        }
        (SumValueV2::Float64(a), SumValueV2::Float64(b)) => SumValueV2::Float64(a + b),
        (
            SumValueV2::Decimal128 {
                value: a,
                precision: ap,
                scale: a_s,
            },
            SumValueV2::Decimal128 {
                value: b,
                precision: bp,
                scale: b_s,
            },
        ) if *ap == bp && *a_s == b_s => {
            let value = a
                .parse::<i128>()
                .map_err(|_| ReduceError::IncompatibleState)?
                .checked_add(b.parse().map_err(|_| ReduceError::IncompatibleState)?)
                .ok_or(ReduceError::ArithmeticOverflow)?
                .to_string();
            if value.trim_start_matches('-').len() > usize::from(*ap) {
                return Err(ReduceError::ArithmeticOverflow);
            }
            SumValueV2::Decimal128 {
                value,
                precision: *ap,
                scale: *a_s,
            }
        }
        (
            SumValueV2::Decimal256 {
                value: a,
                precision: ap,
                scale: a_s,
            },
            SumValueV2::Decimal256 {
                value: b,
                precision: bp,
                scale: b_s,
            },
        ) if *ap == bp && *a_s == b_s => {
            let a = i256::from_string(a).ok_or(ReduceError::IncompatibleState)?;
            let b = i256::from_string(&b).ok_or(ReduceError::IncompatibleState)?;
            let bound = pow10(*ap)?;
            let value = a
                .checked_add(b)
                .filter(|v| *v < bound && *v > bound.wrapping_neg())
                .ok_or(ReduceError::ArithmeticOverflow)?;
            SumValueV2::Decimal256 {
                value: value.to_string(),
                precision: *ap,
                scale: *a_s,
            }
        }
        _ => return Err(ReduceError::IncompatibleState),
    }))
}

/// Finalize version 2 aggregate groups using the input Arrow schema for SQL output types.
/// `COUNT(DISTINCT)` is `Int64` (non-nullable); decimal `AVG` sums must be DataFusion 56's `avg`
/// state type (`Decimal128(38, s)` for `p <= 25`, `Decimal256(76, s)` above).
pub fn finalize_aggregates_v2(
    input: std::sync::Arc<arrow_schema::Schema>,
    spec: &PartialAggSpecV2,
    groups: Vec<GroupStateV2>,
) -> Result<arrow_array::RecordBatch, ReduceError> {
    finalize(input, spec, groups, Semantics::V2)
}
