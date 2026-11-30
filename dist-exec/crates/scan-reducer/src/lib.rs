//! Exactly-once collection of versioned scan results.
use axon_scan_task::{LeafPayloadV1, LeafResultV1};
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
}

pub struct Reducer {
    query: String,
    planned: BTreeSet<String>,
    results: BTreeMap<String, LeafPayloadV1>,
    released: BTreeSet<String>,
    failed: bool,
}

impl Reducer {
    pub fn new<I, S>(query: &str, tasks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            query: query.into(),
            planned: tasks.into_iter().map(Into::into).collect(),
            results: BTreeMap::new(),
            released: BTreeSet::new(),
            failed: false,
        }
    }

    pub fn add(&mut self, result: LeafResultV1) -> Result<(), ReduceError> {
        let outcome = self.add_inner(result);
        self.failed |= outcome.is_err();
        outcome
    }

    fn add_inner(&mut self, result: LeafResultV1) -> Result<(), ReduceError> {
        result.validate()?;
        if result.query_id != self.query {
            return Err(ReduceError::UnexpectedQuery(result.query_id));
        }
        if !self.planned.contains(&result.task_id) {
            return Err(ReduceError::UnexpectedTask(result.task_id));
        }
        let payload = result.outcome.map_err(ReduceError::Leaf)?;
        if self.released.contains(&result.task_id) {
            return Err(ReduceError::ConflictingAttempt(result.task_id));
        }
        if let Some(previous) = self.results.get(&result.task_id) {
            if serde_json::to_vec(previous).map_err(|_| ReduceError::IncompatibleState)?
                != serde_json::to_vec(&payload).map_err(|_| ReduceError::IncompatibleState)?
            {
                return Err(ReduceError::ConflictingAttempt(result.task_id));
            }
        } else {
            self.results.insert(result.task_id, payload);
        }
        Ok(())
    }

    /// Release a verified payload after it is merged. Later attempts for this task fail closed.
    pub fn take_payload(&mut self, task_id: &str) -> Option<LeafPayloadV1> {
        let result = self.results.remove(task_id)?;
        self.released.insert(task_id.to_string());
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
        if self.query != other.query || self.planned != other.planned {
            return Err(ReduceError::IncompatibleState);
        }
        if !self.released.is_empty() || !other.released.is_empty() {
            return Err(ReduceError::IncompatibleState);
        }
        for (id, payload) in other.results {
            if let Some(previous) = self.results.get(&id) {
                if serde_json::to_vec(previous).map_err(|_| ReduceError::IncompatibleState)?
                    != serde_json::to_vec(&payload).map_err(|_| ReduceError::IncompatibleState)?
                {
                    return Err(ReduceError::ConflictingAttempt(id));
                }
            } else {
                self.results.insert(id, payload);
            }
        }
        Ok(())
    }

    pub fn finish(self) -> Result<Vec<LeafPayloadV1>, ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        for id in &self.planned {
            if !self.results.contains_key(id) && !self.released.contains(id) {
                return Err(ReduceError::MissingTask(id.clone()));
            }
        }
        Ok(self.results.into_values().collect())
    }
}

use axon_scan_task::{AggStateV1, GroupStateV1, ScalarV1};
use std::cmp::Ordering;

/// Incremental group-state merge. Callers must still enforce task identity before merging.
pub struct GroupReducer {
    limit: usize,
    groups: BTreeMap<Vec<u8>, GroupStateV1>,
}

impl GroupReducer {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            groups: BTreeMap::new(),
        }
    }

    pub fn add(&mut self, mut group: GroupStateV1) -> Result<(), ReduceError> {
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
        let key = serde_json::to_vec(&group.keys).map_err(|_| ReduceError::IncompatibleState)?;
        if let Some(existing) = self.groups.get(&key) {
            if existing.states.len() != group.states.len() {
                return Err(ReduceError::IncompatibleState);
            }
            let mut merged = existing.clone();
            for (left, right) in merged.states.iter_mut().zip(group.states) {
                merge_state(left, right)?;
            }
            self.groups.insert(key, merged);
        } else {
            if self.groups.len() >= self.limit {
                return Err(ReduceError::GroupLimit);
            }
            self.groups.insert(key, group);
        }
        Ok(())
    }

    pub fn merge(&mut self, other: Self) -> Result<(), ReduceError> {
        for group in other.groups.into_values() {
            self.add(group)?;
        }
        Ok(())
    }
    pub fn into_groups(self) -> Vec<GroupStateV1> {
        self.groups.into_values().collect()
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
        (ScalarV1::Binary(a), ScalarV1::Binary(b)) => {
            use base64::Engine as _;
            let engine = base64::engine::general_purpose::STANDARD;
            engine
                .decode(a)
                .map_err(|_| ReduceError::IncompatibleState)?
                .cmp(
                    &engine
                        .decode(b)
                        .map_err(|_| ReduceError::IncompatibleState)?,
                )
        }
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

/// Decode and concatenate row payloads, bounded by the total IPC byte size.
pub fn concatenate_rows(
    schema: std::sync::Arc<arrow_schema::Schema>,
    payloads: impl IntoIterator<Item = LeafPayloadV1>,
    max_bytes: usize,
) -> Result<arrow_array::RecordBatch, ReduceError> {
    use base64::Engine as _;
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
        if reader.schema().as_ref() != schema.as_ref() {
            return Err(ReduceError::Arrow("schema mismatch".into()));
        }
        for batch in reader {
            batches.push(batch.map_err(|e| ReduceError::Arrow(e.to_string()))?);
        }
    }
    arrow_select::concat::concat_batches(&schema, &batches)
        .map_err(|e| ReduceError::Arrow(e.to_string()))
}

/// Finalize aggregate groups using the input Arrow schema for SQL output types.
pub fn finalize_aggregates(
    input: std::sync::Arc<arrow_schema::Schema>,
    spec: &axon_scan_task::PartialAggSpecV1,
    mut groups: Vec<GroupStateV1>,
) -> Result<arrow_array::RecordBatch, ReduceError> {
    use arrow_schema::{DataType, Field, Schema};
    use axon_scan_task::AggFuncV1;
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
            (AggFuncV1::Count | AggFuncV1::CountStar, _) => DataType::Int64,
            (AggFuncV1::Sum, Some(DataType::Decimal128(p, s))) => {
                DataType::Decimal128(p.saturating_add(10).min(38), *s)
            }
            (AggFuncV1::Sum, Some(DataType::Float32 | DataType::Float64)) => DataType::Float64,
            (
                AggFuncV1::Sum,
                Some(DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64),
            ) => DataType::Int64,
            (AggFuncV1::Avg, Some(DataType::Decimal128(p, s))) => {
                let p = p.saturating_add(4);
                let s = s.saturating_add(4);
                if p <= 38 {
                    DataType::Decimal128(p, s)
                } else {
                    DataType::Decimal256(p, s)
                }
            }
            (
                AggFuncV1::Avg,
                Some(
                    DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64,
                ),
            ) => DataType::Float64,
            (AggFuncV1::Min | AggFuncV1::Max, Some(t)) => t.clone(),
            _ => return Err(ReduceError::IncompatibleState),
        };
        fields.push(Field::new(&agg.alias, output, true));
    }
    if groups.is_empty() && spec.group_by.is_empty() {
        let states = spec
            .aggs
            .iter()
            .map(|agg| match agg.func {
                AggFuncV1::Count | AggFuncV1::CountStar => AggStateV1::Count(0),
                AggFuncV1::Sum => AggStateV1::Sum(None),
                AggFuncV1::Min => AggStateV1::Min(None),
                AggFuncV1::Max => AggStateV1::Max(None),
                AggFuncV1::Avg => AggStateV1::Avg {
                    sum: None,
                    count: 0,
                },
            })
            .collect();
        groups.push(GroupStateV1 {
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
            let value = match (agg.func, state) {
                (AggFuncV1::Count | AggFuncV1::CountStar, AggStateV1::Count(n)) => {
                    ScalarValue::Int64(Some(
                        i64::try_from(n).map_err(|_| ReduceError::ArithmeticOverflow)?,
                    ))
                }
                (AggFuncV1::Sum, AggStateV1::Sum(v))
                | (AggFuncV1::Min, AggStateV1::Min(v))
                | (AggFuncV1::Max, AggStateV1::Max(v)) => scalar_value(v, ty)?,
                (AggFuncV1::Avg, AggStateV1::Avg { sum, count }) => average_value(sum, count, ty)?,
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
    v.cast_to(target)
        .map_err(|e| ReduceError::Arrow(e.to_string()))
}

fn average_value(
    sum: Option<ScalarV1>,
    count: u64,
    target: &arrow_schema::DataType,
) -> Result<datafusion_common::ScalarValue, ReduceError> {
    use arrow_array::types::Decimal256Type;
    use arrow_buffer::i256;
    use arrow_schema::DataType;
    use datafusion_common::ScalarValue as S;
    if sum.is_none() != (count == 0) {
        return Err(ReduceError::IncompatibleState);
    }
    let Some(sum) = sum else {
        return scalar_value(None, target);
    };
    match (sum, target) {
        (ScalarV1::Int64(n), DataType::Float64) => Ok(S::Float64(Some(n as f64 / count as f64))),
        (ScalarV1::Float64(n), DataType::Float64) => Ok(S::Float64(Some(n / count as f64))),
        (
            ScalarV1::Decimal128 { value, scale, .. },
            DataType::Decimal128(p, s) | DataType::Decimal256(p, s),
        ) => {
            let n: i128 = value.parse().map_err(|_| ReduceError::IncompatibleState)?;
            let avg = datafusion_functions_aggregate_common::utils::DecimalAverager::<Decimal256Type>::try_new(scale, *p, *s)
                .and_then(|averager| averager.avg(i256::from_i128(n), i256::from_i128(i128::from(count))))
                .map_err(|_| ReduceError::ArithmeticOverflow)?;
            S::Decimal256(Some(avg), *p, *s)
                .cast_to(target)
                .map_err(|e| ReduceError::Arrow(e.to_string()))
        }
        _ => Err(ReduceError::IncompatibleState),
    }
}
