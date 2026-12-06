//! Contract version 2 group merging: version 1 states plus exact distinct sets and Decimal256
//! average sums.
use std::cmp::Ordering;
use std::collections::HashMap;

use arrow_buffer::i256;
use axon_scan_task::key_hash::{canonical_f64_bits, cmp_canonical_keys, cmp_canonical_values};
use axon_scan_task::{
    same_scalar_type, AggStateV2, GroupStateV2, PartialAggSpecV2, ScalarV1, SumValueV2,
};

use crate::index::KeyIndex;
use crate::{extremum, finalize, ReduceError, Semantics};

/// Incremental version 2 group-state merge with a group cap and a distinct-value cap (values held
/// across every group and `CountDistinct` aggregate). Callers must still enforce task identity
/// (see [`crate::Reducer`]) before merging.
///
/// Every public merge is atomic for the whole call: on any error the reducer is unchanged. No
/// incoming key or state is copied before its group is admitted: keys are looked up by
/// reference, a new group's own key and states are moved in only once it fits, and distinct
/// unions allocate within the remaining budget.
pub struct GroupReducerV2 {
    max_groups: usize,
    max_distinct_values: u64,
    distinct_values: u64,
    /// [`group_state_bytes`] of every held group.
    state_bytes: u64,
    groups: KeyIndex<GroupStateV2>,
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
            groups: KeyIndex::new(),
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
        self.groups.len() == 0
    }

    /// Distinct values held across every group and `CountDistinct` aggregate.
    pub fn distinct_values(&self) -> u64 {
        self.distinct_values
    }

    /// Merges one group. Atomic: on any error the reducer is unchanged.
    pub fn add(&mut self, group: GroupStateV2) -> Result<(), ReduceError> {
        let staged = self.stage(std::iter::once(group))?;
        self.commit(staged);
        Ok(())
    }

    /// Computes the merge of `groups` against the current state without applying it. Every
    /// budget is checked before the state it guards is built: a group whose own distinct values
    /// exceed `max_distinct_values` is refused before it is validated or merged; a new group is
    /// refused at `max_groups` before it is admitted; and a distinct-set union is given only the
    /// remaining distinct budget, so it stops at the first value past the cap and never reserves
    /// more than the existing set plus that budget. Staged groups are merged copies of the groups
    /// they touch (bounded by the same caps) until [`Self::commit`].
    pub(crate) fn stage(
        &self,
        groups: impl IntoIterator<Item = GroupStateV2>,
    ) -> Result<StagedGroups, ReduceError> {
        let mut staged = StagedGroups {
            updates: Vec::new(),
            positions: HashMap::new(),
            groups: self.groups.len(),
            distinct_values: self.distinct_values,
            state_bytes: self.state_bytes,
        };
        for mut group in groups {
            let own = distinct_total(&group);
            if own > self.max_distinct_values {
                return Err(ReduceError::DistinctLimit);
            }
            group.validate()?;
            for key in &mut group.keys {
                if let ScalarV1::Float64(v) = key {
                    *v = f64::from_bits(canonical_f64_bits(*v));
                }
            }
            // Look the key up by reference: first among groups staged by this call, then among
            // the held groups. Nothing is allocated unless the group is admitted.
            let hash = self.groups.hash(&group.keys);
            let in_staged = staged.positions.get(&hash).and_then(|positions| {
                positions.iter().copied().find(|i| {
                    cmp_canonical_keys(&staged.updates[*i].group.keys, &group.keys).is_eq()
                })
            });
            let existing = match in_staged {
                Some(i) => Some((&staged.updates[i].group, Target::Staged(i))),
                None => self
                    .groups
                    .find(hash, &group.keys)
                    .map(|(pos, held)| (held, Target::Held(pos))),
            };
            let remaining = self.max_distinct_values - staged.distinct_values;
            match existing {
                Some((existing, target)) => {
                    // Every allocation-free admission check runs before any state is merged,
                    // so what a merge may allocate does not depend on the aggregate order.
                    admit_merge(existing, &group, remaining)?;
                    let before = group_state_bytes(existing);
                    let mut left = remaining;
                    let GroupStateV2 { keys, states } = group;
                    let states = existing
                        .states
                        .iter()
                        .zip(states)
                        .map(|(a, b)| merge_state(a, b, &mut left))
                        .collect::<Result<Vec<_>, _>>()?;
                    // The incoming key equals the held one canonically; it is moved, not copied.
                    let merged = GroupStateV2 { keys, states };
                    staged.distinct_values += remaining - left;
                    staged.state_bytes = staged.state_bytes - before + group_state_bytes(&merged);
                    match target {
                        Target::Staged(i) => staged.updates[i].group = merged,
                        Target::Held(pos) => staged.push(hash, Some(pos), merged),
                    }
                }
                None => {
                    if staged.groups >= self.max_groups {
                        return Err(ReduceError::GroupLimit);
                    }
                    if own > remaining {
                        return Err(ReduceError::DistinctLimit);
                    }
                    staged.groups += 1;
                    staged.distinct_values += own;
                    staged.state_bytes += group_state_bytes(&group);
                    staged.push(hash, None, group);
                }
            }
        }
        Ok(staged)
    }

    /// Applies a staged merge computed against the current state.
    pub(crate) fn commit(&mut self, staged: StagedGroups) {
        for update in staged.updates {
            match update.replaces {
                Some(pos) => self.groups.replace(update.hash, pos, update.group),
                None => self.groups.push(update.hash, update.group),
            }
        }
        self.distinct_values = staged.distinct_values;
        self.state_bytes = staged.state_bytes;
    }

    /// Merges every group of `other`. Atomic: the whole merge is staged first, so on any error
    /// the reducer is unchanged.
    ///
    /// Error precedence is fixed. First, without allocating: the merged reducer holds at least
    /// `other`'s groups and at least its distinct values, so `other.len() > max_groups` is
    /// `GroupLimit` and then `other.distinct_values() > max_distinct_values` is
    /// `DistinctLimit`, before `other` is collected or sorted. Then `other`'s groups are staged
    /// in canonical key order and the first error in that order is returned, so it never
    /// depends on hash order.
    pub fn merge(&mut self, other: Self) -> Result<(), ReduceError> {
        if other.len() > self.max_groups {
            return Err(ReduceError::GroupLimit);
        }
        if other.distinct_values > self.max_distinct_values {
            return Err(ReduceError::DistinctLimit);
        }
        let staged = self.stage(other.into_groups())?;
        self.commit(staged);
        Ok(())
    }

    /// Groups in canonical key-encoding order.
    pub fn into_groups(self) -> Vec<GroupStateV2> {
        let mut groups: Vec<GroupStateV2> = self.groups.into_values().collect();
        groups.sort_unstable_by(|a, b| cmp_canonical_keys(&a.keys, &b.keys));
        groups
    }
}

/// Where a staged merge lands.
#[derive(Clone, Copy)]
enum Target {
    /// An update already staged by this call.
    Staged(usize),
    /// A held group, at this position of its bucket.
    Held(usize),
}

/// One staged group: new (`replaces` is `None`) or replacing a held group.
struct StagedUpdate {
    hash: u64,
    replaces: Option<usize>,
    group: GroupStateV2,
}

/// A merge computed by [`GroupReducerV2::stage`], applied by [`GroupReducerV2::commit`].
pub(crate) struct StagedGroups {
    updates: Vec<StagedUpdate>,
    /// Bucket hash -> indices into `updates`, for keys repeated within one staged call.
    positions: HashMap<u64, Vec<usize>>,
    groups: usize,
    distinct_values: u64,
    state_bytes: u64,
}

impl StagedGroups {
    fn push(&mut self, hash: u64, replaces: Option<usize>, group: GroupStateV2) {
        self.positions
            .entry(hash)
            .or_default()
            .push(self.updates.len());
        self.updates.push(StagedUpdate {
            hash,
            replaces,
            group,
        });
    }

    /// Groups after the merge.
    pub(crate) fn groups(&self) -> usize {
        self.groups
    }
    pub(crate) fn distinct_values(&self) -> u64 {
        self.distinct_values
    }
    pub(crate) fn state_bytes(&self) -> u64 {
        self.state_bytes
    }
}

/// The distinct values a group carries across its `CountDistinct` states.
pub(crate) fn distinct_total(group: &GroupStateV2) -> u64 {
    group
        .states
        .iter()
        .map(|s| match s {
            AggStateV2::CountDistinct { values } => values.len() as u64,
            _ => 0,
        })
        .sum()
}

/// The allocation-free checks that admit merging `incoming` into the held group `existing`:
/// the same number and kinds of states, distinct sets of one value type, and at most
/// `remaining` new distinct values across every `CountDistinct` state (counted without
/// building the unions).
fn admit_merge(
    existing: &GroupStateV2,
    incoming: &GroupStateV2,
    remaining: u64,
) -> Result<(), ReduceError> {
    if existing.states.len() != incoming.states.len() {
        return Err(ReduceError::IncompatibleState);
    }
    let mut added = 0u64;
    for (a, b) in existing.states.iter().zip(&incoming.states) {
        if std::mem::discriminant(a) != std::mem::discriminant(b) {
            return Err(ReduceError::IncompatibleState);
        }
        if let (AggStateV2::CountDistinct { values: a }, AggStateV2::CountDistinct { values: b }) =
            (a, b)
        {
            if let (Some(x), Some(y)) = (a.first(), b.first()) {
                if !same_scalar_type(x, y) {
                    return Err(ReduceError::IncompatibleState);
                }
            }
            added = added.saturating_add(new_values(a, b));
        }
    }
    if added > remaining {
        return Err(ReduceError::DistinctLimit);
    }
    Ok(())
}

/// How many values of `b` are not in `a` (both sorted strictly ascending by canonical
/// encoding), without allocating.
fn new_values(a: &[ScalarV1], b: &[ScalarV1]) -> u64 {
    let mut left = a.iter().peekable();
    let mut new = 0u64;
    for value in b {
        while left
            .next_if(|x| cmp_canonical_values(x, value).is_lt())
            .is_some()
        {}
        if left
            .next_if(|x| cmp_canonical_values(x, value).is_eq())
            .is_none()
        {
            new += 1;
        }
    }
    new
}

/// Merges `b` into a copy of `a`. A distinct union may add at most `remaining` new values; it
/// consumes what it adds and fails with `DistinctLimit` at the first value past the budget.
fn merge_state(
    a: &AggStateV2,
    b: AggStateV2,
    remaining: &mut u64,
) -> Result<AggStateV2, ReduceError> {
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
            AggStateV2::CountDistinct {
                values: union_sorted(a, b, remaining)?,
            }
        }
        _ => return Err(ReduceError::IncompatibleState),
    })
}

/// The exact union of two distinct sets, each sorted strictly ascending by canonical encoding
/// (contract validation). At most `remaining` values of `b` may be new: each new value consumes
/// one, the first past the budget is `DistinctLimit`, and the output never reserves more than
/// `len(a) + min(len(b), remaining)` values.
fn union_sorted(
    a: &[ScalarV1],
    b: Vec<ScalarV1>,
    remaining: &mut u64,
) -> Result<Vec<ScalarV1>, ReduceError> {
    if let (Some(x), Some(y)) = (a.first(), b.first()) {
        if !same_scalar_type(x, y) {
            return Err(ReduceError::IncompatibleState);
        }
    }
    let budget = usize::try_from(*remaining).unwrap_or(usize::MAX);
    let mut out = Vec::with_capacity(a.len() + b.len().min(budget));
    let mut left = a.iter().peekable();
    for value in b {
        while let Some(x) = left.next_if(|x| cmp_canonical_values(x, &value) == Ordering::Less) {
            out.push(x.clone());
        }
        if left
            .next_if(|x| cmp_canonical_values(x, &value) == Ordering::Equal)
            .is_some()
        {
            out.push(value);
        } else {
            if *remaining == 0 {
                return Err(ReduceError::DistinctLimit);
            }
            *remaining -= 1;
            out.push(value);
        }
    }
    out.extend(left.cloned());
    Ok(out)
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
