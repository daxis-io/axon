//! Exactly-once collection of versioned scan results, group merging and SQL finalization.
//!
//! [`Reducer`] accounts for each planned task exactly once (contract version 1 or 2 results).
//! [`GroupReducer`] / [`finalize_aggregates`] reduce version 1 aggregates; [`GroupReducerV2`],
//! [`finalize_aggregates_v2`] and the hash-partitioned [`PartitionedReducer`] reduce version 2.
mod index;
mod partitioned;
mod v2;

pub use partitioned::{
    concatenate_partitions, PartitionLedger, PartitionMetrics, PartitionReducer,
    PartitionedReducer, ReducerLimits,
};
pub use v2::{finalize_aggregates_v2, group_state_bytes, slice_bytes, GroupReducerV2};

use axon_scan_task::{
    LeafErrorV1, LeafPayloadV1, LeafPayloadV2, LeafResultV1, LeafResultV2, ValidationError,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, thiserror::Error)]
pub enum ReduceError {
    #[error("invalid result: {0}")]
    Invalid(#[from] axon_scan_task::ValidationError),
    #[error("unexpected task: {0}")]
    UnexpectedTask(String),
    #[error("unexpected query: {0}")]
    UnexpectedQuery(String),
    #[error("leaf failed: {0:?}")]
    Leaf(axon_scan_task::LeafErrorV1),
    #[error("conflicting attempts: {0}")]
    ConflictingAttempt(String),
    #[error("aggregate arithmetic overflow")]
    ArithmeticOverflow,
    #[error("maximum groups exceeded")]
    GroupLimit,
    #[error("output byte limit exceeded")]
    OutputLimit,
    #[error("invalid Arrow IPC: {0}")]
    Arrow(String),
    #[error("incompatible aggregate state")]
    IncompatibleState,
    #[error("a previous result failed validation or reduction")]
    PreviousFailure,
    #[error("missing task: {0}")]
    MissingTask(String),
    #[error("maximum distinct values exceeded")]
    DistinctLimit,
    #[error("a group in partition {partition} hashes to partition {expected}")]
    WrongPartition { partition: u32, expected: u32 },
}

/// The shape of a successful payload, for [`Reducer::expect_shape`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadShape {
    /// `ArrowIpc` rows.
    Rows,
    /// Unpartitioned `PartialAggregates`.
    Aggregates,
    /// `PartitionedAggregates` (version 2).
    PartitionedAggregates,
}

/// A versioned leaf result whose payload a [`Reducer`] accounts for exactly once.
pub trait ReducibleResult {
    type Payload;
    /// The shape of a successful payload; `None` for a failed outcome.
    fn payload_shape(&self) -> Option<PayloadShape>;
    fn validate(&self) -> Result<(), ValidationError>;
    fn query_id(&self) -> &str;
    fn task_id(&self) -> &str;
    /// The task id and outcome.
    fn into_outcome(self) -> (String, Result<Self::Payload, LeafErrorV1>);
    /// A digest that identifies the payload exactly, retained after it is released.
    fn digest(payload: &Self::Payload) -> Result<blake3::Hash, ReduceError>;
    fn same(a: &Self::Payload, b: &Self::Payload) -> Result<bool, ReduceError>;
}

impl ReducibleResult for LeafResultV1 {
    type Payload = LeafPayloadV1;
    fn payload_shape(&self) -> Option<PayloadShape> {
        match &self.outcome {
            Ok(LeafPayloadV1::ArrowIpc { .. }) => Some(PayloadShape::Rows),
            Ok(LeafPayloadV1::PartialAggregates { .. }) => Some(PayloadShape::Aggregates),
            Err(_) => None,
        }
    }
    fn validate(&self) -> Result<(), ValidationError> {
        LeafResultV1::validate(self)
    }
    fn query_id(&self) -> &str {
        &self.query_id
    }
    fn task_id(&self) -> &str {
        &self.task_id
    }
    fn into_outcome(self) -> (String, Result<LeafPayloadV1, LeafErrorV1>) {
        (self.task_id, self.outcome)
    }
    fn digest(payload: &LeafPayloadV1) -> Result<blake3::Hash, ReduceError> {
        payload_digest(payload)
    }
    fn same(a: &LeafPayloadV1, b: &LeafPayloadV1) -> Result<bool, ReduceError> {
        payloads_equal(a, b)
    }
}

impl ReducibleResult for LeafResultV2 {
    type Payload = LeafPayloadV2;
    fn payload_shape(&self) -> Option<PayloadShape> {
        match &self.outcome {
            Ok(LeafPayloadV2::ArrowIpc { .. }) => Some(PayloadShape::Rows),
            Ok(LeafPayloadV2::PartialAggregates { .. }) => Some(PayloadShape::Aggregates),
            Ok(LeafPayloadV2::PartitionedAggregates { .. }) => {
                Some(PayloadShape::PartitionedAggregates)
            }
            Err(_) => None,
        }
    }
    fn validate(&self) -> Result<(), ValidationError> {
        LeafResultV2::validate(self)
    }
    fn query_id(&self) -> &str {
        &self.query_id
    }
    fn task_id(&self) -> &str {
        &self.task_id
    }
    fn into_outcome(self) -> (String, Result<LeafPayloadV2, LeafErrorV1>) {
        (self.task_id, self.outcome)
    }
    fn digest(payload: &LeafPayloadV2) -> Result<blake3::Hash, ReduceError> {
        let mut hash = blake3::Hasher::new();
        match payload {
            LeafPayloadV2::ArrowIpc { base64 } => {
                hash.update(b"v2:ipc:");
                hash.update(base64.as_bytes());
            }
            _ => {
                hash.update(b"v2:aggregates:");
                // Streamed into the hasher: no JSON buffer of the (untrusted) payload is built.
                serde_json::to_writer(&mut hash, payload)
                    .map_err(|_| ReduceError::IncompatibleState)?;
            }
        }
        Ok(hash.finalize())
    }
    fn same(a: &LeafPayloadV2, b: &LeafPayloadV2) -> Result<bool, ReduceError> {
        match (a, b) {
            (LeafPayloadV2::ArrowIpc { base64: a }, LeafPayloadV2::ArrowIpc { base64: b }) => {
                Ok(a == b)
            }
            // Equal JSON, compared through streamed digests rather than two JSON buffers.
            _ => Ok(Self::digest(a)? == Self::digest(b)?),
        }
    }
}

/// Exactly-once collection of one query's results: validates each result, rejects failures,
/// deduplicates matching deliveries, detects conflicting, unexpected and missing tasks, and keeps
/// a digest of every released payload so late duplicates are still checked.
pub struct Reducer<R: ReducibleResult = LeafResultV1> {
    query: String,
    planned: BTreeSet<String>,
    results: BTreeMap<String, R::Payload>,
    released: BTreeMap<String, blake3::Hash>,
    failed: bool,
    /// When set, a successful payload of another shape is rejected before validation.
    shape: Option<PayloadShape>,
}

impl<R: ReducibleResult> Reducer<R> {
    pub fn new<I, S>(query: &str, tasks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            query: query.into(),
            planned: tasks.into_iter().map(Into::into).collect(),
            results: BTreeMap::new(),
            released: BTreeMap::new(),
            failed: false,
            shape: None,
        }
    }

    pub fn add(&mut self, result: R) -> Result<(), ReduceError> {
        let outcome = self.add_inner(result);
        self.failed |= outcome.is_err();
        outcome
    }

    /// Accepts only successful payloads of `shape`: any other successful payload is
    /// `IncompatibleState`, rejected before validation or digesting so its size costs nothing.
    /// Failed outcomes are handled as before.
    pub fn expect_shape(mut self, shape: PayloadShape) -> Self {
        self.shape = Some(shape);
        self
    }

    fn add_inner(&mut self, result: R) -> Result<(), ReduceError> {
        let (task_id, payload) = self.admit(result)?;
        if let Some(previous) = self.released.get(&task_id) {
            return if *previous == R::digest(&payload)? {
                Ok(())
            } else {
                Err(ReduceError::ConflictingAttempt(task_id))
            };
        }
        if let Some(previous) = self.results.get(&task_id) {
            if !R::same(previous, &payload)? {
                return Err(ReduceError::ConflictingAttempt(task_id));
            }
        } else {
            self.results.insert(task_id, payload);
        }
        Ok(())
    }

    /// The checks every delivery passes before anything about it is kept: shape (with
    /// [`Self::expect_shape`]), validation, query and planned task. Rejected ids are reported
    /// truncated, so an untrusted id is never copied in full.
    fn admit(&self, result: R) -> Result<(String, R::Payload), ReduceError> {
        if let (Some(expected), Some(actual)) = (self.shape, result.payload_shape()) {
            if expected != actual {
                return Err(ReduceError::IncompatibleState);
            }
        }
        result.validate()?;
        if result.query_id() != self.query {
            return Err(ReduceError::UnexpectedQuery(truncated(result.query_id())));
        }
        if !self.planned.contains(result.task_id()) {
            return Err(ReduceError::UnexpectedTask(truncated(result.task_id())));
        }
        let (task_id, outcome) = result.into_outcome();
        let payload = outcome.map_err(ReduceError::Leaf)?;
        Ok((task_id, payload))
    }

    /// Like [`Self::add`], then releases the payload of a task's first verified delivery at
    /// once, as [`Self::take_payload`] would: returns it, or `None` for an identical duplicate.
    /// The task id is taken from the result itself, never copied. Any error poisons
    /// [`Self::finish`].
    pub fn add_and_release(&mut self, result: R) -> Result<Option<R::Payload>, ReduceError> {
        let outcome = self.add_and_release_inner(result);
        self.failed |= outcome.is_err();
        outcome
    }

    fn add_and_release_inner(&mut self, result: R) -> Result<Option<R::Payload>, ReduceError> {
        let (task_id, payload) = self.admit(result)?;
        if let Some(previous) = self.released.get(&task_id) {
            return if *previous == R::digest(&payload)? {
                Ok(None)
            } else {
                Err(ReduceError::ConflictingAttempt(task_id))
            };
        }
        let digest = R::digest(&payload)?;
        if let Some(pending) = self.results.remove(&task_id) {
            // Pending from `add`: the new delivery must match it; release the pending one.
            if R::digest(&pending)? != digest {
                self.results.insert(task_id.clone(), pending);
                return Err(ReduceError::ConflictingAttempt(task_id));
            }
            self.released.insert(task_id, digest);
            return Ok(Some(pending));
        }
        self.released.insert(task_id, digest);
        Ok(Some(payload))
    }

    /// Release a verified payload after it is merged, retaining its digest for later deliveries.
    pub fn take_payload(&mut self, task_id: &str) -> Option<R::Payload> {
        let digest = R::digest(self.results.get(task_id)?).ok()?;
        let result = self.results.remove(task_id)?;
        self.released.insert(task_id.to_string(), digest);
        Some(result)
    }

    pub fn merge(&mut self, other: Self) -> Result<(), ReduceError> {
        let outcome = self.merge_inner(other);
        self.failed |= outcome.is_err();
        outcome
    }

    fn merge_inner(&mut self, other: Self) -> Result<(), ReduceError> {
        if other.failed {
            return Err(ReduceError::PreviousFailure);
        }
        if self.query != other.query || self.planned != other.planned || self.shape != other.shape {
            return Err(ReduceError::IncompatibleState);
        }
        for (id, digest) in &other.released {
            if self.released.contains_key(id) {
                return Err(ReduceError::ConflictingAttempt(id.clone()));
            }
            if let Some(payload) = self.results.get(id) {
                if R::digest(payload)? != *digest {
                    return Err(ReduceError::ConflictingAttempt(id.clone()));
                }
            }
        }
        for (id, payload) in &other.results {
            if let Some(digest) = self.released.get(id) {
                if R::digest(payload)? != *digest {
                    return Err(ReduceError::ConflictingAttempt(id.clone()));
                }
            } else if let Some(previous) = self.results.get(id) {
                if !R::same(previous, payload)? {
                    return Err(ReduceError::ConflictingAttempt(id.clone()));
                }
            }
        }
        for id in other.released.keys() {
            self.results.remove(id);
        }
        self.released.extend(other.released);
        for (id, payload) in other.results {
            if !self.released.contains_key(&id) {
                self.results.entry(id).or_insert(payload);
            }
        }
        Ok(())
    }

    pub fn finish(self) -> Result<Vec<R::Payload>, ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        for id in &self.planned {
            if !self.results.contains_key(id) && !self.released.contains_key(id) {
                return Err(ReduceError::MissingTask(id.clone()));
            }
        }
        Ok(self.results.into_values().collect())
    }
}

/// At most 128 bytes of an untrusted id, for an error message.
fn truncated(id: &str) -> String {
    let mut end = id.len().min(128);
    while !id.is_char_boundary(end) {
        end -= 1;
    }
    id[..end].to_string()
}

fn payload_digest(payload: &LeafPayloadV1) -> Result<blake3::Hash, ReduceError> {
    let mut hash = blake3::Hasher::new();
    match payload {
        LeafPayloadV1::ArrowIpc { base64 } => {
            hash.update(b"ipc:");
            hash.update(base64.as_bytes());
        }
        LeafPayloadV1::PartialAggregates { .. } => {
            hash.update(b"groups:");
            // The same bytes as before, streamed into the hasher instead of buffered.
            serde_json::to_writer(&mut hash, payload)
                .map_err(|_| ReduceError::IncompatibleState)?;
        }
    }
    Ok(hash.finalize())
}

fn payloads_equal(a: &LeafPayloadV1, b: &LeafPayloadV1) -> Result<bool, ReduceError> {
    match (a, b) {
        (LeafPayloadV1::ArrowIpc { base64: a }, LeafPayloadV1::ArrowIpc { base64: b }) => {
            Ok(a == b)
        }
        // Equal JSON, compared through streamed digests rather than two JSON buffers.
        _ => Ok(payload_digest(a)? == payload_digest(b)?),
    }
}

use axon_scan_task::key_hash::cmp_canonical_keys;
use axon_scan_task::{AggStateV1, AggStateV2, GroupStateV1, GroupStateV2, ScalarV1};
use std::cmp::Ordering;

/// Incremental version 1 group-state merge. Callers must still enforce task identity before
/// merging.
///
/// `add` and `merge` are atomic for the whole call: on any error the reducer is unchanged. No
/// incoming key is copied before its group is admitted: keys are looked up by reference (see
/// `index`), and a new group is moved in only once it fits under the limit.
pub struct GroupReducer {
    limit: usize,
    groups: index::KeyIndex<GroupStateV1>,
}

impl GroupReducer {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            groups: index::KeyIndex::new(),
        }
    }

    /// Validates and canonicalizes one group (allocation-free).
    fn check(group: &mut GroupStateV1) -> Result<(), ReduceError> {
        for state in &group.states {
            let value = match state {
                AggStateV1::Count(_) => continue,
                AggStateV1::Avg { sum, count } => {
                    if sum.is_none() != (*count == 0) {
                        return Err(ReduceError::IncompatibleState);
                    }
                    sum
                }
                AggStateV1::Sum(v) | AggStateV1::Min(v) | AggStateV1::Max(v) => v,
            };
            if let Some(v) = value {
                if matches!(v, ScalarV1::Null) {
                    return Err(ReduceError::IncompatibleState);
                }
                v.validate()?;
            }
        }
        for key in &mut group.keys {
            key.validate()?;
            if let ScalarV1::Float64(v) = key {
                if *v == 0.0 {
                    *v = 0.0;
                } else if v.is_nan() {
                    *v = f64::NAN;
                }
            }
        }
        Ok(())
    }

    /// The merge of `group` into the held group with the same key, if there is one: its bucket
    /// hash, its position and the merged group (built from a copy of the held states).
    fn merged(
        &self,
        hash: u64,
        group: GroupStateV1,
    ) -> Result<Result<(usize, GroupStateV1), GroupStateV1>, ReduceError> {
        let Some((pos, existing)) = self.groups.find(hash, &group.keys) else {
            return Ok(Err(group));
        };
        if existing.states.len() != group.states.len() {
            return Err(ReduceError::IncompatibleState);
        }
        let mut states = existing.states.clone();
        for (left, right) in states.iter_mut().zip(group.states) {
            merge_state(left, right)?;
        }
        Ok(Ok((
            pos,
            GroupStateV1 {
                keys: group.keys,
                states,
            },
        )))
    }

    /// Merges one group. Atomic: on any error the reducer is unchanged.
    pub fn add(&mut self, mut group: GroupStateV1) -> Result<(), ReduceError> {
        Self::check(&mut group)?;
        let hash = self.groups.hash(&group.keys);
        match self.merged(hash, group)? {
            Ok((pos, merged)) => self.groups.replace(hash, pos, merged),
            Err(group) => {
                if self.groups.len() >= self.limit {
                    return Err(ReduceError::GroupLimit);
                }
                self.groups.push(hash, group);
            }
        }
        Ok(())
    }

    /// Merges every group of `other`. Atomic: every merge is computed first (`other`'s keys are
    /// distinct, so each lands on a different held group or is new), then all are applied.
    ///
    /// Error precedence is fixed. First, without allocating: the merged reducer holds at least
    /// `other`'s groups, so `other.len() > limit` is `GroupLimit` before `other` is collected or
    /// sorted. Then `other`'s groups are visited in canonical key order and the first error in
    /// that order is returned, so it never depends on hash order.
    pub fn merge(&mut self, other: Self) -> Result<(), ReduceError> {
        if other.len() > self.limit {
            return Err(ReduceError::GroupLimit);
        }
        let mut groups: Vec<GroupStateV1> = other.groups.into_values().collect();
        groups.sort_unstable_by(|a, b| cmp_canonical_keys(&a.keys, &b.keys));
        let mut updates = Vec::new();
        let mut new = 0usize;
        for group in groups {
            let hash = self.groups.hash(&group.keys);
            match self.merged(hash, group)? {
                Ok((pos, merged)) => updates.push((hash, Some(pos), merged)),
                Err(group) => {
                    new += 1;
                    if self.groups.len().saturating_add(new) > self.limit {
                        return Err(ReduceError::GroupLimit);
                    }
                    updates.push((hash, None, group));
                }
            }
        }
        for (hash, pos, group) in updates {
            match pos {
                Some(pos) => self.groups.replace(hash, pos, group),
                None => self.groups.push(hash, group),
            }
        }
        Ok(())
    }

    /// Groups held.
    pub fn len(&self) -> usize {
        self.groups.len()
    }
    pub fn is_empty(&self) -> bool {
        self.groups.len() == 0
    }

    /// Groups in the order of their keys' JSON encoding (the version 1 order).
    pub fn into_groups(self) -> Vec<GroupStateV1> {
        let mut groups: Vec<GroupStateV1> = self.groups.into_values().collect();
        groups.sort_by_cached_key(|g| serde_json::to_vec(&g.keys).unwrap_or_default());
        groups
    }
}

fn merge_state(a: &mut AggStateV1, b: AggStateV1) -> Result<(), ReduceError> {
    match (a, b) {
        (AggStateV1::Count(a), AggStateV1::Count(b)) => {
            *a = a.checked_add(b).ok_or(ReduceError::ArithmeticOverflow)?
        }
        (AggStateV1::Sum(a), AggStateV1::Sum(b)) => sum(a, b)?,
        (AggStateV1::Avg { sum: a, count: ac }, AggStateV1::Avg { sum: b, count: bc }) => {
            if a.is_none() != (*ac == 0) || b.is_none() != (bc == 0) {
                return Err(ReduceError::IncompatibleState);
            }
            *ac = ac.checked_add(bc).ok_or(ReduceError::ArithmeticOverflow)?;
            sum(a, b)?;
        }
        (AggStateV1::Min(a), AggStateV1::Min(b)) => extremum(a, b, false)?,
        (AggStateV1::Max(a), AggStateV1::Max(b)) => extremum(a, b, true)?,
        _ => return Err(ReduceError::IncompatibleState),
    }
    Ok(())
}

fn sum(a: &mut Option<ScalarV1>, b: Option<ScalarV1>) -> Result<(), ReduceError> {
    let Some(b) = b else { return Ok(()) };
    let Some(left) = a.as_mut() else {
        *a = Some(b);
        return Ok(());
    };
    match (left, b) {
        (ScalarV1::Int64(a), ScalarV1::Int64(b)) => {
            *a = a.checked_add(b).ok_or(ReduceError::ArithmeticOverflow)?
        }
        (ScalarV1::Float64(a), ScalarV1::Float64(b)) => *a += b,
        (
            ScalarV1::Decimal128 {
                value: a,
                precision: ap,
                scale: ascale,
            },
            ScalarV1::Decimal128 {
                value: b,
                precision: bp,
                scale: bs,
            },
        ) if *ap == bp && *ascale == bs => {
            let value = a
                .parse::<i128>()
                .map_err(|_| ReduceError::IncompatibleState)?
                .checked_add(b.parse().map_err(|_| ReduceError::IncompatibleState)?)
                .ok_or(ReduceError::ArithmeticOverflow)?
                .to_string();
            if value.trim_start_matches('-').len() > usize::from(*ap) {
                return Err(ReduceError::ArithmeticOverflow);
            }
            *a = value;
        }
        _ => return Err(ReduceError::IncompatibleState),
    }
    Ok(())
}

fn extremum(a: &mut Option<ScalarV1>, b: Option<ScalarV1>, max: bool) -> Result<(), ReduceError> {
    let Some(mut b) = b else { return Ok(()) };
    if let ScalarV1::Float64(v) = &mut b {
        if v.is_nan() {
            *v = f64::NAN;
        }
    }
    let Some(left) = a.as_ref() else {
        *a = Some(b);
        return Ok(());
    };
    let order = match (left, &b) {
        (ScalarV1::Boolean(a), ScalarV1::Boolean(b)) => a.cmp(b),
        (ScalarV1::Int64(a), ScalarV1::Int64(b)) => a.cmp(b),
        (ScalarV1::Float64(a), ScalarV1::Float64(b)) => {
            let a = if a.is_nan() { f64::NAN } else { *a };
            a.total_cmp(b)
        }
        (
            ScalarV1::Decimal128 {
                value: a,
                precision: ap,
                scale: ascale,
            },
            ScalarV1::Decimal128 {
                value: b,
                precision: bp,
                scale: bs,
            },
        ) if ap == bp && ascale == bs => a
            .parse::<i128>()
            .map_err(|_| ReduceError::IncompatibleState)?
            .cmp(&b.parse().map_err(|_| ReduceError::IncompatibleState)?),
        (ScalarV1::Utf8(a), ScalarV1::Utf8(b)) => a.cmp(b),
        (ScalarV1::Binary(a), ScalarV1::Binary(b)) => cmp_base64_decoded(a, b),
        (ScalarV1::Date32(a), ScalarV1::Date32(b)) => a.cmp(b),
        (
            ScalarV1::TimestampMicros { value: a, tz: at },
            ScalarV1::TimestampMicros { value: b, tz: bt },
        ) if at == bt => a.cmp(b),
        _ => return Err(ReduceError::IncompatibleState),
    };
    if (max && order == Ordering::Less) || (!max && order == Ordering::Greater) {
        *a = Some(b);
    }
    Ok(())
}

/// Compares two canonical standard padded base64 strings (validated before any merge) by their
/// decoded bytes, without decoding them: the 6-bit groups compare like the bits they encode,
/// canonical padding bits are zero, and a strict prefix sorts first, as with byte slices.
fn cmp_base64_decoded(a: &str, b: &str) -> Ordering {
    fn sextets(s: &str) -> impl Iterator<Item = u8> + '_ {
        s.bytes().filter(|c| *c != b'=').map(|c| match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            _ => 63,
        })
    }
    sextets(a).cmp(sextets(b))
}

fn strip_metadata(field: &arrow_schema::Field) -> arrow_schema::Field {
    use arrow_schema::DataType;
    use std::sync::Arc;
    let datatype = match field.data_type() {
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|f| Arc::new(strip_metadata(f))).collect())
        }
        DataType::List(f) => DataType::List(Arc::new(strip_metadata(f))),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(strip_metadata(f))),
        DataType::Map(f, sorted) => DataType::Map(Arc::new(strip_metadata(f)), *sorted),
        other => other.clone(),
    };
    arrow_schema::Field::new(field.name(), datatype, field.is_nullable())
}

/// Decode and concatenate row payloads, bounded by the total IPC byte size.
pub fn concatenate_rows(
    schema: std::sync::Arc<arrow_schema::Schema>,
    payloads: impl IntoIterator<Item = LeafPayloadV1>,
    max_bytes: usize,
) -> Result<arrow_array::RecordBatch, ReduceError> {
    use base64::Engine as _;
    let schema = std::sync::Arc::new(arrow_schema::Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| strip_metadata(f))
            .collect::<Vec<_>>(),
    ));
    let mut size = 0usize;
    let mut batches = Vec::new();
    for payload in payloads {
        let LeafPayloadV1::ArrowIpc { base64 } = payload else {
            return Err(ReduceError::IncompatibleState);
        };
        let estimated = base64
            .len()
            .checked_add(3)
            .ok_or(ReduceError::OutputLimit)?
            / 4
            * 3;
        if estimated.saturating_sub(2) > max_bytes.saturating_sub(size) {
            return Err(ReduceError::OutputLimit);
        }
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(base64)
            .map_err(|e| ReduceError::Arrow(e.to_string()))?;
        size = size
            .checked_add(bytes.len())
            .ok_or(ReduceError::OutputLimit)?;
        if size > max_bytes {
            return Err(ReduceError::OutputLimit);
        }
        let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
            .map_err(|e| ReduceError::Arrow(e.to_string()))?;
        let actual = reader.schema();
        let clean = arrow_schema::Schema::new(
            actual
                .fields()
                .iter()
                .map(|f| strip_metadata(f))
                .collect::<Vec<_>>(),
        );
        if &clean != schema.as_ref() {
            return Err(ReduceError::Arrow("schema mismatch".into()));
        }
        for batch in reader {
            let batch = batch.map_err(|e| ReduceError::Arrow(e.to_string()))?;
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(array, field)| {
                    arrow_cast::cast(array, field.data_type())
                        .map_err(|e| ReduceError::Arrow(e.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            batches.push(
                arrow_array::RecordBatch::try_new(schema.clone(), columns)
                    .map_err(|e| ReduceError::Arrow(e.to_string()))?,
            );
        }
    }
    arrow_select::concat::concat_batches(&schema, &batches)
        .map_err(|e| ReduceError::Arrow(e.to_string()))
}

/// Which contract version's state types a finalization expects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Semantics {
    V1,
    V2,
}

/// Finalize version 1 aggregate groups using the input Arrow schema for SQL output types.
pub fn finalize_aggregates(
    input: std::sync::Arc<arrow_schema::Schema>,
    spec: &axon_scan_task::PartialAggSpecV1,
    groups: Vec<GroupStateV1>,
) -> Result<arrow_array::RecordBatch, ReduceError> {
    let groups = groups
        .into_iter()
        .map(|g| GroupStateV2::try_from(g).map_err(|_| ReduceError::IncompatibleState))
        .collect::<Result<Vec<_>, _>>()?;
    finalize(
        input,
        &axon_scan_task::PartialAggSpecV2::from(spec.clone()),
        groups,
        Semantics::V1,
    )
}

/// The decimal Avg sum state a contract version uses for a `decimal(p, s)` input: version 1
/// uses the Sum type `Decimal128(min(38, p + 10), s)`; version 2 uses DataFusion 56's `avg`
/// state, `Decimal128(38, s)` when `p + 13 <= 38` and `Decimal256(76, s)` otherwise.
fn avg_decimal_state(semantics: Semantics, p: u8, s: i8) -> (bool, u8, i8) {
    match semantics {
        Semantics::V1 => (false, p.saturating_add(10).min(38), s),
        Semantics::V2 if p.saturating_add(13) <= 38 => (false, 38, s),
        Semantics::V2 => (true, 76, s),
    }
}

pub(crate) fn finalize(
    input: std::sync::Arc<arrow_schema::Schema>,
    spec: &axon_scan_task::PartialAggSpecV2,
    mut groups: Vec<GroupStateV2>,
    semantics: Semantics,
) -> Result<arrow_array::RecordBatch, ReduceError> {
    use arrow_schema::{DataType, Field, Schema};
    use axon_scan_task::{AggFuncV2, SumValueV2};
    use datafusion_common::ScalarValue;
    use std::sync::Arc;
    let mut fields = Vec::new();
    for name in &spec.group_by {
        fields.push(
            input
                .field_with_name(name)
                .map_err(|e| ReduceError::Arrow(e.to_string()))?
                .clone(),
        );
    }
    for agg in &spec.aggs {
        let input_type = match &agg.column {
            Some(name) => Some(
                input
                    .field_with_name(name)
                    .map_err(|e| ReduceError::Arrow(e.to_string()))?
                    .data_type(),
            ),
            None => None,
        };
        let output = match (agg.func, input_type) {
            (AggFuncV2::Count | AggFuncV2::CountStar, _) | (AggFuncV2::CountDistinct, Some(_)) => {
                DataType::Int64
            }
            (AggFuncV2::Sum, Some(DataType::Decimal128(p, s))) => {
                DataType::Decimal128(p.saturating_add(10).min(38), *s)
            }
            (AggFuncV2::Sum, Some(DataType::Float32 | DataType::Float64)) => DataType::Float64,
            (
                AggFuncV2::Sum,
                Some(DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64),
            ) => DataType::Int64,
            (AggFuncV2::Avg, Some(DataType::Decimal128(p, s))) => {
                let p = p.saturating_add(4);
                let s = s.saturating_add(4);
                if p <= 38 {
                    DataType::Decimal128(p, s)
                } else {
                    DataType::Decimal256(p, s)
                }
            }
            (
                AggFuncV2::Avg,
                Some(
                    DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64,
                ),
            ) => DataType::Float64,
            (AggFuncV2::Min | AggFuncV2::Max, Some(t)) => t.clone(),
            _ => return Err(ReduceError::IncompatibleState),
        };
        fields.push(Field::new(
            &agg.alias,
            output,
            !matches!(
                agg.func,
                AggFuncV2::Count | AggFuncV2::CountStar | AggFuncV2::CountDistinct
            ),
        ));
    }
    if groups.is_empty() && spec.group_by.is_empty() {
        let states = spec
            .aggs
            .iter()
            .map(|agg| match agg.func {
                AggFuncV2::Count | AggFuncV2::CountStar => AggStateV2::Count(0),
                AggFuncV2::Sum => AggStateV2::Sum(None),
                AggFuncV2::Min => AggStateV2::Min(None),
                AggFuncV2::Max => AggStateV2::Max(None),
                AggFuncV2::Avg => AggStateV2::Avg {
                    sum: None,
                    count: 0,
                },
                AggFuncV2::CountDistinct => AggStateV2::CountDistinct { values: vec![] },
            })
            .collect();
        groups.push(GroupStateV2 {
            keys: vec![],
            states,
        });
    }
    let schema = Arc::new(Schema::new(fields));
    let mut columns: Vec<Vec<ScalarValue>> =
        vec![Vec::with_capacity(groups.len()); schema.fields().len()];
    for group in groups {
        if group.keys.len() != spec.group_by.len() || group.states.len() != spec.aggs.len() {
            return Err(ReduceError::IncompatibleState);
        }
        for (index, key) in group.keys.into_iter().enumerate() {
            columns[index].push(scalar_value(Some(key), schema.field(index).data_type())?);
        }
        for (index, (state, agg)) in group.states.into_iter().zip(&spec.aggs).enumerate() {
            let col = spec.group_by.len() + index;
            let ty = schema.field(col).data_type();
            let input_type = || -> Result<&DataType, ReduceError> {
                let column = agg
                    .column
                    .as_deref()
                    .ok_or(ReduceError::IncompatibleState)?;
                Ok(input
                    .field_with_name(column)
                    .map_err(|_| ReduceError::IncompatibleState)?
                    .data_type())
            };
            let value = match (agg.func, state) {
                (AggFuncV2::Count | AggFuncV2::CountStar, AggStateV2::Count(n)) => {
                    ScalarValue::Int64(Some(
                        i64::try_from(n).map_err(|_| ReduceError::ArithmeticOverflow)?,
                    ))
                }
                (AggFuncV2::CountDistinct, AggStateV2::CountDistinct { values }) => {
                    // Every value has one type (contract validation); it must be the column's.
                    if let Some(first) = values.first() {
                        scalar_value(Some(first.clone()), input_type()?)?;
                    }
                    ScalarValue::Int64(Some(
                        i64::try_from(values.len()).map_err(|_| ReduceError::ArithmeticOverflow)?,
                    ))
                }
                (AggFuncV2::Sum, AggStateV2::Sum(v)) => scalar_value(
                    v.map(ScalarV1::try_from)
                        .transpose()
                        .map_err(|_| ReduceError::IncompatibleState)?,
                    ty,
                )?,
                (AggFuncV2::Min, AggStateV2::Min(v)) | (AggFuncV2::Max, AggStateV2::Max(v)) => {
                    scalar_value(v, ty)?
                }
                (AggFuncV2::Avg, AggStateV2::Avg { sum, count }) => {
                    let input_type = input_type()?;
                    if let Some(value) = &sum {
                        let valid = match (input_type, value) {
                            (
                                DataType::Int8
                                | DataType::Int16
                                | DataType::Int32
                                | DataType::Int64,
                                SumValueV2::Int64(_),
                            ) => true,
                            (DataType::Float32 | DataType::Float64, SumValueV2::Float64(_)) => true,
                            (
                                DataType::Decimal128(p, s),
                                SumValueV2::Decimal128 {
                                    precision, scale, ..
                                },
                            ) => {
                                avg_decimal_state(semantics, *p, *s) == (false, *precision, *scale)
                            }
                            (
                                DataType::Decimal128(p, s),
                                SumValueV2::Decimal256 {
                                    precision, scale, ..
                                },
                            ) => avg_decimal_state(semantics, *p, *s) == (true, *precision, *scale),
                            _ => false,
                        };
                        if !valid {
                            return Err(ReduceError::IncompatibleState);
                        }
                    }
                    average_value(sum, count, ty)?
                }
                _ => return Err(ReduceError::IncompatibleState),
            };
            columns[col].push(value);
        }
    }
    let arrays = columns
        .into_iter()
        .zip(schema.fields())
        .map(|(values, field)| {
            if values.is_empty() {
                Ok(arrow_array::new_empty_array(field.data_type()))
            } else {
                ScalarValue::iter_to_array(values).map_err(|e| ReduceError::Arrow(e.to_string()))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    arrow_array::RecordBatch::try_new(schema, arrays).map_err(|e| ReduceError::Arrow(e.to_string()))
}

fn scalar_value(
    value: Option<ScalarV1>,
    target: &arrow_schema::DataType,
) -> Result<datafusion_common::ScalarValue, ReduceError> {
    use base64::Engine as _;
    use datafusion_common::ScalarValue as S;
    let v = match value {
        None | Some(ScalarV1::Null) => {
            return S::try_from(target).map_err(|e| ReduceError::Arrow(e.to_string()))
        }
        Some(ScalarV1::Boolean(v)) => S::Boolean(Some(v)),
        Some(ScalarV1::Int64(v)) => S::Int64(Some(v)),
        Some(ScalarV1::Float64(v)) => S::Float64(Some(v)),
        Some(ScalarV1::Utf8(v)) => S::Utf8(Some(v)),
        Some(ScalarV1::Binary(v)) => S::Binary(Some(
            base64::engine::general_purpose::STANDARD
                .decode(v)
                .map_err(|e| ReduceError::Arrow(e.to_string()))?,
        )),
        Some(ScalarV1::Decimal128 {
            value,
            precision,
            scale,
        }) => S::Decimal128(
            Some(value.parse().map_err(|_| ReduceError::IncompatibleState)?),
            precision,
            scale,
        ),
        Some(ScalarV1::Date32(v)) => S::Date32(Some(v)),
        Some(ScalarV1::TimestampMicros { value, tz }) => {
            S::TimestampMicrosecond(Some(value), tz.map(Into::into))
        }
    };
    use arrow_schema::DataType;
    let compatible = match (&v, target) {
        (S::Boolean(_), DataType::Boolean)
        | (S::Utf8(_), DataType::Utf8)
        | (S::Binary(_), DataType::Binary)
        | (S::Date32(_), DataType::Date32) => true,
        (S::Int64(_), DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64) => true,
        (S::Float64(_), DataType::Float32 | DataType::Float64) => true,
        (S::Decimal128(_, p, s), DataType::Decimal128(tp, ts)) => p == tp && s == ts,
        (
            S::TimestampMicrosecond(_, tz),
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, target_tz),
        ) => tz == target_tz,
        _ => false,
    };
    if !compatible {
        return Err(ReduceError::IncompatibleState);
    }
    if let (S::Float64(Some(n)), DataType::Float32) = (&v, target) {
        if !n.is_nan() && f64::from(*n as f32) != *n {
            return Err(ReduceError::IncompatibleState);
        }
    }
    let result = v
        .cast_to(target)
        .map_err(|e| ReduceError::Arrow(e.to_string()))?;
    if result.is_null() {
        return Err(ReduceError::ArithmeticOverflow);
    }
    Ok(result)
}

fn average_value(
    sum: Option<axon_scan_task::SumValueV2>,
    count: u64,
    target: &arrow_schema::DataType,
) -> Result<datafusion_common::ScalarValue, ReduceError> {
    use arrow_array::types::Decimal256Type;
    use arrow_buffer::i256;
    use arrow_schema::DataType;
    use axon_scan_task::SumValueV2;
    use datafusion_common::ScalarValue as S;
    if sum.is_none() != (count == 0) {
        return Err(ReduceError::IncompatibleState);
    }
    let Some(sum) = sum else {
        return scalar_value(None, target);
    };
    let (unscaled, scale) = match (sum, target) {
        (SumValueV2::Int64(n), DataType::Float64) => {
            return Ok(S::Float64(Some(n as f64 / count as f64)))
        }
        (SumValueV2::Float64(n), DataType::Float64) => {
            return Ok(S::Float64(Some(n / count as f64)))
        }
        (SumValueV2::Decimal128 { value, scale, .. }, _) => (
            i256::from_i128(value.parse().map_err(|_| ReduceError::IncompatibleState)?),
            scale,
        ),
        (SumValueV2::Decimal256 { value, scale, .. }, _) => (
            i256::from_string(&value).ok_or(ReduceError::IncompatibleState)?,
            scale,
        ),
        _ => return Err(ReduceError::IncompatibleState),
    };
    let (DataType::Decimal128(p, s) | DataType::Decimal256(p, s)) = target else {
        return Err(ReduceError::IncompatibleState);
    };
    let avg =
        datafusion_functions_aggregate_common::utils::DecimalAverager::<Decimal256Type>::try_new(
            scale, *p, *s,
        )
        .and_then(|averager| averager.avg(unscaled, i256::from_i128(i128::from(count))))
        .map_err(|_| ReduceError::ArithmeticOverflow)?;
    S::Decimal256(Some(avg), *p, *s)
        .cast_to(target)
        .map_err(|e| ReduceError::Arrow(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::cmp_base64_decoded;
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    #[test]
    fn base64_order_is_decoded_byte_order() {
        // Every pair over a set of byte strings with shared prefixes, all lengths mod 3, and
        // every high/low bit pattern at the boundaries.
        let mut values: Vec<Vec<u8>> = vec![vec![]];
        for len in 1..=7usize {
            for fill in [0x00u8, 0x01, 0x7f, 0x80, 0xfe, 0xff] {
                values.push(vec![fill; len]);
                let mut v = vec![0u8; len];
                v[len - 1] = fill;
                values.push(v);
            }
        }
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        for _ in 0..400 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let len = (state % 9) as usize;
            values.push((0..len).map(|i| (state >> (i * 7)) as u8).collect());
        }
        for a in &values {
            for b in &values {
                assert_eq!(
                    cmp_base64_decoded(&STANDARD.encode(a), &STANDARD.encode(b)),
                    a.cmp(b),
                    "{a:?} {b:?}"
                );
            }
        }
    }
}
