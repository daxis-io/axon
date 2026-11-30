//! Partial aggregation into `LeafPayloadV1::PartialAggregates`.
//!
//! State types: integer inputs sum into checked Int64, floats into Float64, `decimal(p, s)` into
//! checked `Decimal128(min(38, p + 10), s)`. Avg carries the same sum plus a count. Min/Max keep
//! the input type, widened (ints to Int64, floats to Float64), ignore nulls, and order floats by
//! `f64::total_cmp` with NaN canonicalised positive (NaN is greatest). Empty Sum/Min/Max/Avg
//! states are `None`. Group keys are `ScalarV1`; a null key is its own group.
use std::collections::HashMap;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    Int8Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType as ArrowType, TimeUnit};
use axon_scan_task::{AggFuncV1, AggStateV1, GroupStateV1, PartialAggSpecV1, ScalarV1};
use base64::Engine as _;

use crate::error::{LeafError, Result};

/// The Arrow-level kind of an aggregated or grouped column.
#[derive(Debug, Clone, PartialEq)]
enum Kind {
    Bool,
    Int,
    Float,
    Decimal { precision: u8, scale: i8 },
    Utf8,
    Binary,
    Date,
    Timestamp { tz: Option<String> },
}

fn kind(t: &ArrowType) -> Option<Kind> {
    Some(match t {
        ArrowType::Boolean => Kind::Bool,
        ArrowType::Int8 | ArrowType::Int16 | ArrowType::Int32 | ArrowType::Int64 => Kind::Int,
        ArrowType::Float32 | ArrowType::Float64 => Kind::Float,
        ArrowType::Decimal128(p, s) => Kind::Decimal {
            precision: *p,
            scale: *s,
        },
        ArrowType::Utf8 => Kind::Utf8,
        ArrowType::Binary => Kind::Binary,
        ArrowType::Date32 => Kind::Date,
        ArrowType::Timestamp(TimeUnit::Microsecond, tz) => Kind::Timestamp {
            tz: tz.as_ref().map(|t| t.to_string()),
        },
        _ => return None,
    })
}

/// A non-null value borrowed from an Arrow column.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ValRef<'a> {
    Bool(bool),
    Int(i64),
    Float(f64),
    Decimal(i128),
    Str(&'a str),
    Bin(&'a [u8]),
    Date(i32),
    Ts(i64),
}

/// An owned value used as a group key or min/max state. Floats are stored canonically so equal
/// keys hash equally (all NaNs are one group; -0.0 groups with 0.0).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Val {
    Null,
    Bool(bool),
    Int(i64),
    Float(u64),
    Decimal(i128),
    Str(String),
    Bin(Vec<u8>),
    Date(i32),
    Ts(i64),
}

/// Min/Max ordering: only NaN is canonicalised (to positive NaN, which `total_cmp` sorts
/// greatest). Signed zeros stay distinct, so `-0.0 < +0.0`.
fn canonical_nan(v: f64) -> f64 {
    if v.is_nan() {
        f64::NAN.copysign(1.0)
    } else {
        v
    }
}

/// Group-key equality: all NaNs are one group and `-0.0` groups with `+0.0`.
fn canonical_key(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else {
        canonical_nan(v)
    }
}

impl Val {
    /// A group-key value (zero and NaN canonicalised).
    fn key(v: ValRef<'_>) -> Self {
        match v {
            ValRef::Float(f) => Val::Float(canonical_key(f).to_bits()),
            other => Self::from_ref(other),
        }
    }

    /// A Min/Max state value (only NaN canonicalised).
    fn from_ref(v: ValRef<'_>) -> Self {
        match v {
            ValRef::Bool(b) => Val::Bool(b),
            ValRef::Int(i) => Val::Int(i),
            ValRef::Float(f) => Val::Float(canonical_nan(f).to_bits()),
            ValRef::Decimal(d) => Val::Decimal(d),
            ValRef::Str(s) => Val::Str(s.to_string()),
            ValRef::Bin(b) => Val::Bin(b.to_vec()),
            ValRef::Date(d) => Val::Date(d),
            ValRef::Ts(t) => Val::Ts(t),
        }
    }

    /// Total order within one kind; floats by `total_cmp` with only NaN canonicalised.
    fn cmp_ref(&self, other: ValRef<'_>) -> std::cmp::Ordering {
        match (self, other) {
            (Val::Bool(a), ValRef::Bool(b)) => a.cmp(&b),
            (Val::Int(a), ValRef::Int(b)) => a.cmp(&b),
            (Val::Float(a), ValRef::Float(b)) => f64::from_bits(*a).total_cmp(&canonical_nan(b)),
            (Val::Decimal(a), ValRef::Decimal(b)) => a.cmp(&b),
            (Val::Str(a), ValRef::Str(b)) => a.as_str().cmp(b),
            (Val::Bin(a), ValRef::Bin(b)) => a.as_slice().cmp(b),
            (Val::Date(a), ValRef::Date(b)) => a.cmp(&b),
            (Val::Ts(a), ValRef::Ts(b)) => a.cmp(&b),
            _ => std::cmp::Ordering::Equal,
        }
    }

    fn to_scalar(&self, kind: &Kind) -> ScalarV1 {
        match self {
            Val::Null => ScalarV1::Null,
            Val::Bool(b) => ScalarV1::Boolean(*b),
            Val::Int(i) => ScalarV1::Int64(*i),
            Val::Float(bits) => ScalarV1::Float64(f64::from_bits(*bits)),
            Val::Decimal(d) => decimal_scalar(*d, kind),
            Val::Str(s) => ScalarV1::Utf8(s.clone()),
            Val::Bin(b) => ScalarV1::Binary(base64::engine::general_purpose::STANDARD.encode(b)),
            Val::Date(d) => ScalarV1::Date32(*d),
            Val::Ts(t) => ScalarV1::TimestampMicros {
                value: *t,
                tz: match kind {
                    Kind::Timestamp { tz } => tz.clone(),
                    _ => None,
                },
            },
        }
    }
}

fn decimal_scalar(unscaled: i128, kind: &Kind) -> ScalarV1 {
    let (precision, scale) = match kind {
        Kind::Decimal { precision, scale } => (*precision, *scale),
        _ => (38, 0),
    };
    ScalarV1::Decimal128 {
        value: unscaled.to_string(),
        precision,
        scale,
    }
}

/// A typed, pre-downcast view of one column of a batch.
enum Col<'a> {
    Bool(&'a arrow_array::BooleanArray),
    I8(&'a arrow_array::PrimitiveArray<Int8Type>),
    I16(&'a arrow_array::PrimitiveArray<Int16Type>),
    I32(&'a arrow_array::PrimitiveArray<Int32Type>),
    I64(&'a arrow_array::PrimitiveArray<Int64Type>),
    F32(&'a arrow_array::PrimitiveArray<Float32Type>),
    F64(&'a arrow_array::PrimitiveArray<Float64Type>),
    Dec(&'a arrow_array::PrimitiveArray<Decimal128Type>),
    Str(&'a arrow_array::StringArray),
    Bin(&'a arrow_array::BinaryArray),
    Date(&'a arrow_array::PrimitiveArray<Date32Type>),
    Ts(&'a arrow_array::PrimitiveArray<TimestampMicrosecondType>),
}

impl<'a> Col<'a> {
    fn new(a: &'a ArrayRef) -> Result<Self> {
        Ok(match a.data_type() {
            ArrowType::Boolean => Col::Bool(a.as_boolean()),
            ArrowType::Int8 => Col::I8(a.as_primitive()),
            ArrowType::Int16 => Col::I16(a.as_primitive()),
            ArrowType::Int32 => Col::I32(a.as_primitive()),
            ArrowType::Int64 => Col::I64(a.as_primitive()),
            ArrowType::Float32 => Col::F32(a.as_primitive()),
            ArrowType::Float64 => Col::F64(a.as_primitive()),
            ArrowType::Decimal128(..) => Col::Dec(a.as_primitive()),
            ArrowType::Utf8 => Col::Str(a.as_string()),
            ArrowType::Binary => Col::Bin(a.as_binary()),
            ArrowType::Date32 => Col::Date(a.as_primitive()),
            ArrowType::Timestamp(TimeUnit::Microsecond, _) => Col::Ts(a.as_primitive()),
            other => {
                return Err(LeafError::unsupported(format!(
                    "aggregating or grouping a {other} column"
                )))
            }
        })
    }

    fn get(&self, i: usize) -> Option<ValRef<'a>> {
        macro_rules! v {
            ($a:expr, $f:expr) => {
                if $a.is_null(i) {
                    None
                } else {
                    Some($f($a.value(i)))
                }
            };
        }
        match self {
            Col::Bool(a) => v!(a, ValRef::Bool),
            Col::I8(a) => v!(a, |x: i8| ValRef::Int(x.into())),
            Col::I16(a) => v!(a, |x: i16| ValRef::Int(x.into())),
            Col::I32(a) => v!(a, |x: i32| ValRef::Int(x.into())),
            Col::I64(a) => v!(a, ValRef::Int),
            Col::F32(a) => v!(a, |x: f32| ValRef::Float(x.into())),
            Col::F64(a) => v!(a, ValRef::Float),
            Col::Dec(a) => v!(a, ValRef::Decimal),
            Col::Str(a) => v!(a, ValRef::Str),
            Col::Bin(a) => v!(a, ValRef::Bin),
            Col::Date(a) => v!(a, ValRef::Date),
            Col::Ts(a) => v!(a, ValRef::Ts),
        }
    }
}

#[derive(Debug, Clone)]
enum Sum {
    Int(Option<i64>),
    Float(Option<f64>),
    Decimal(Option<i128>),
}

#[derive(Debug, Clone)]
enum Acc {
    Count(u64),
    Sum(Sum),
    Min(Option<Val>),
    Max(Option<Val>),
    Avg(Sum, u64),
}

/// One aggregate: function, working-column index, input kind and output kind.
#[derive(Debug, Clone)]
struct AggCol {
    func: AggFuncV1,
    col: Option<usize>,
    /// Kind of the state value (sum type for Sum/Avg, input kind for Min/Max).
    out: Option<Kind>,
}

/// Compiled aggregate spec over the working batch.
#[derive(Debug, Clone)]
pub(crate) struct AggPlan {
    keys: Vec<(usize, Kind)>,
    aggs: Vec<AggCol>,
}

fn sum_kind(k: &Kind) -> Option<Kind> {
    match k {
        Kind::Int => Some(Kind::Int),
        Kind::Float => Some(Kind::Float),
        Kind::Decimal { precision, scale } => Some(Kind::Decimal {
            precision: (*precision + 10).min(38),
            scale: *scale,
        }),
        _ => None,
    }
}

impl AggPlan {
    /// `column(name)` returns the working-batch index and Arrow type of a logical column.
    pub(crate) fn compile(
        spec: &PartialAggSpecV1,
        column: impl Fn(&str) -> Result<(usize, ArrowType)>,
    ) -> Result<Self> {
        let mut keys = Vec::new();
        for name in &spec.group_by {
            let (idx, t) = column(name)?;
            let k = kind(&t).ok_or_else(|| {
                LeafError::unsupported(format!("GROUP BY on column {name} of type {t}"))
            })?;
            keys.push((idx, k));
        }
        let mut aggs = Vec::new();
        for a in &spec.aggs {
            let (col, input) = match &a.column {
                Some(name) => {
                    let (idx, t) = column(name)?;
                    (Some(idx), Some(t))
                }
                None => (None, None),
            };
            let input_kind = input.as_ref().map(kind);
            let unsupported = || {
                LeafError::unsupported(format!(
                    "{:?} over column {:?} of type {}",
                    a.func,
                    a.column,
                    input.as_ref().map(|t| t.to_string()).unwrap_or_default()
                ))
            };
            let out = match a.func {
                AggFuncV1::CountStar | AggFuncV1::Count => None,
                AggFuncV1::Sum | AggFuncV1::Avg => Some(
                    input_kind
                        .flatten()
                        .as_ref()
                        .and_then(sum_kind)
                        .ok_or_else(unsupported)?,
                ),
                AggFuncV1::Min | AggFuncV1::Max => {
                    Some(input_kind.flatten().ok_or_else(unsupported)?)
                }
            };
            aggs.push(AggCol {
                func: a.func,
                col,
                out,
            });
        }
        Ok(Self { keys, aggs })
    }

    fn new_accs(&self) -> Vec<Acc> {
        self.aggs
            .iter()
            .map(|a| {
                let sum = || match a.out {
                    Some(Kind::Float) => Sum::Float(None),
                    Some(Kind::Decimal { .. }) => Sum::Decimal(None),
                    _ => Sum::Int(None),
                };
                match a.func {
                    AggFuncV1::CountStar | AggFuncV1::Count => Acc::Count(0),
                    AggFuncV1::Sum => Acc::Sum(sum()),
                    AggFuncV1::Avg => Acc::Avg(sum(), 0),
                    AggFuncV1::Min => Acc::Min(None),
                    AggFuncV1::Max => Acc::Max(None),
                }
            })
            .collect()
    }
}

/// The grouped hash table.
pub(crate) struct Aggregator {
    plan: AggPlan,
    index: HashMap<Vec<Val>, usize>,
    groups: Vec<(Vec<Val>, Vec<Acc>)>,
    max_groups: u64,
}

fn overflow(what: &str) -> LeafError {
    LeafError::overflow(format!("arithmetic overflow in {what}"))
}

fn add_sum(sum: &mut Sum, v: ValRef<'_>, out: &Option<Kind>) -> Result<()> {
    match (sum, v) {
        (Sum::Int(s), ValRef::Int(x)) => {
            *s = Some(
                s.unwrap_or(0)
                    .checked_add(x)
                    .ok_or_else(|| overflow("Int64 sum"))?,
            )
        }
        (Sum::Float(s), ValRef::Float(x)) => *s = Some(s.unwrap_or(0.0) + x),
        (Sum::Decimal(s), ValRef::Decimal(x)) => {
            let r = s
                .unwrap_or(0)
                .checked_add(x)
                .filter(|r| fits_precision(*r, out))
                .ok_or_else(|| overflow("Decimal128 sum"))?;
            *s = Some(r)
        }
        _ => return Err(LeafError::internal("sum state/input kind mismatch")),
    }
    Ok(())
}

/// Whether an unscaled decimal has at most the state's precision in digits.
fn fits_precision(v: i128, kind: &Option<Kind>) -> bool {
    let precision = match kind {
        Some(Kind::Decimal { precision, .. }) => u32::from(*precision),
        _ => 38,
    };
    v.unsigned_abs() < 10u128.pow(precision)
}

fn sum_scalar(sum: &Sum, kind: &Option<Kind>) -> Option<ScalarV1> {
    match sum {
        Sum::Int(v) => v.map(ScalarV1::Int64),
        Sum::Float(v) => v.map(ScalarV1::Float64),
        Sum::Decimal(v) => v.map(|d| decimal_scalar(d, kind.as_ref().unwrap_or(&Kind::Int))),
    }
}

impl Aggregator {
    pub(crate) fn new(plan: AggPlan, max_groups: u64) -> Result<Self> {
        let mut agg = Self {
            plan,
            index: HashMap::new(),
            groups: Vec::new(),
            max_groups,
        };
        if agg.plan.keys.is_empty() {
            // A global aggregate always produces exactly one group, even over no rows.
            agg.group_for(Vec::new())?;
        }
        Ok(agg)
    }

    fn group_for(&mut self, key: Vec<Val>) -> Result<usize> {
        if let Some(i) = self.index.get(&key) {
            return Ok(*i);
        }
        if self.groups.len() as u64 >= self.max_groups {
            return Err(LeafError::limit(format!(
                "more than max_groups {} groups",
                self.max_groups
            )));
        }
        let i = self.groups.len();
        self.groups.push((key.clone(), self.plan.new_accs()));
        self.index.insert(key, i);
        Ok(i)
    }

    /// Folds a filtered working batch into the table.
    pub(crate) fn update(&mut self, columns: &[ArrayRef], rows: usize) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        let keys = self
            .plan
            .keys
            .iter()
            .map(|(i, _)| Col::new(&columns[*i]))
            .collect::<Result<Vec<_>>>()?;
        let group_ids: Vec<usize> = if keys.is_empty() {
            vec![0; rows]
        } else {
            let mut ids = Vec::with_capacity(rows);
            for r in 0..rows {
                let key = keys
                    .iter()
                    .map(|c| c.get(r).map(Val::key).unwrap_or(Val::Null))
                    .collect();
                ids.push(self.group_for(key)?);
            }
            ids
        };
        for (a_idx, agg) in self.plan.aggs.clone().iter().enumerate() {
            if matches!(agg.func, AggFuncV1::CountStar | AggFuncV1::Count) {
                // COUNT(*) counts rows; COUNT(col) counts non-null values of any type.
                let col = agg.col.map(|i| &columns[i]);
                for (r, g) in group_ids.iter().enumerate() {
                    if col.is_some_and(|c| c.is_null(r)) {
                        continue;
                    }
                    if let Acc::Count(c) = &mut self.groups[*g].1[a_idx] {
                        *c = c.checked_add(1).ok_or_else(|| overflow("count"))?;
                    }
                }
                continue;
            }
            let input = agg.col.map(|i| Col::new(&columns[i])).transpose()?;
            for (r, g) in group_ids.iter().enumerate() {
                let acc = &mut self.groups[*g].1[a_idx];
                let Some(v) = input.as_ref().and_then(|c| c.get(r)) else {
                    continue; // Aggregates other than COUNT(*) ignore nulls.
                };
                match acc {
                    Acc::Count(c) => *c = c.checked_add(1).ok_or_else(|| overflow("count"))?,
                    Acc::Sum(s) => add_sum(s, v, &agg.out)?,
                    Acc::Avg(s, c) => {
                        add_sum(s, v, &agg.out)?;
                        *c = c.checked_add(1).ok_or_else(|| overflow("count"))?;
                    }
                    Acc::Min(m) => {
                        if m.as_ref().is_none_or(|cur| cur.cmp_ref(v).is_gt()) {
                            *m = Some(Val::from_ref(v));
                        }
                    }
                    Acc::Max(m) => {
                        if m.as_ref().is_none_or(|cur| cur.cmp_ref(v).is_lt()) {
                            *m = Some(Val::from_ref(v));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Vec<GroupStateV1> {
        let plan = self.plan;
        self.groups
            .into_iter()
            .map(|(key, accs)| GroupStateV1 {
                keys: key
                    .iter()
                    .zip(&plan.keys)
                    .map(|(v, (_, k))| v.to_scalar(k))
                    .collect(),
                states: accs
                    .iter()
                    .zip(&plan.aggs)
                    .map(|(acc, a)| {
                        let kind = a.out.clone().unwrap_or(Kind::Int);
                        match acc {
                            Acc::Count(c) => AggStateV1::Count(*c),
                            Acc::Sum(s) => AggStateV1::Sum(sum_scalar(s, &a.out)),
                            Acc::Avg(s, c) => AggStateV1::Avg {
                                sum: sum_scalar(s, &a.out),
                                count: *c,
                            },
                            Acc::Min(m) => AggStateV1::Min(m.as_ref().map(|v| v.to_scalar(&kind))),
                            Acc::Max(m) => AggStateV1::Max(m.as_ref().map(|v| v.to_scalar(&kind))),
                        }
                    })
                    .collect(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, Int64Array, StringArray};
    use axon_scan_task::AggSpecV1;
    use std::sync::Arc;

    fn spec(group_by: &[&str], aggs: &[(AggFuncV1, Option<&str>)]) -> PartialAggSpecV1 {
        PartialAggSpecV1 {
            group_by: group_by.iter().map(|s| s.to_string()).collect(),
            aggs: aggs
                .iter()
                .enumerate()
                .map(|(i, (f, c))| AggSpecV1 {
                    func: *f,
                    column: c.map(str::to_string),
                    alias: format!("a{i}"),
                })
                .collect(),
        }
    }

    fn lookup(name: &str) -> Result<(usize, ArrowType)> {
        Ok(match name {
            "g" => (0, ArrowType::Utf8),
            "i" => (1, ArrowType::Int64),
            "f" => (2, ArrowType::Float64),
            _ => return Err(LeafError::invalid("unknown")),
        })
    }

    fn columns(g: Vec<Option<&str>>, i: Vec<Option<i64>>, f: Vec<Option<f64>>) -> Vec<ArrayRef> {
        vec![
            Arc::new(StringArray::from(g)),
            Arc::new(Int64Array::from(i)),
            Arc::new(Float64Array::from(f)),
        ]
    }

    #[test]
    fn grouped_states_and_null_group() {
        use AggFuncV1::*;
        let plan = AggPlan::compile(
            &spec(
                &["g"],
                &[
                    (CountStar, None),
                    (Count, Some("i")),
                    (Sum, Some("i")),
                    (Min, Some("f")),
                    (Max, Some("f")),
                    (Avg, Some("i")),
                ],
            ),
            lookup,
        )
        .unwrap();
        let mut agg = Aggregator::new(plan, 10).unwrap();
        let cols = columns(
            vec![Some("a"), None, Some("a"), None],
            vec![Some(1), Some(5), None, Some(7)],
            vec![Some(2.0), Some(f64::NAN), Some(-1.0), None],
        );
        agg.update(&cols, 4).unwrap();
        let groups = agg.finish();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].keys, vec![ScalarV1::Utf8("a".into())]);
        assert_eq!(
            groups[0].states,
            vec![
                AggStateV1::Count(2),
                AggStateV1::Count(1),
                AggStateV1::Sum(Some(ScalarV1::Int64(1))),
                AggStateV1::Min(Some(ScalarV1::Float64(-1.0))),
                AggStateV1::Max(Some(ScalarV1::Float64(2.0))),
                AggStateV1::Avg {
                    sum: Some(ScalarV1::Int64(1)),
                    count: 1
                },
            ]
        );
        assert_eq!(groups[1].keys, vec![ScalarV1::Null]);
        // NaN is the greatest float; the only non-null float in the group is NaN.
        let AggStateV1::Max(Some(ScalarV1::Float64(m))) = &groups[1].states[4] else {
            panic!()
        };
        assert!(m.is_nan());
        assert_eq!(
            groups[1].states[2],
            AggStateV1::Sum(Some(ScalarV1::Int64(12)))
        );
    }

    #[test]
    fn signed_zero_orders_for_min_max_but_groups_together() {
        use AggFuncV1::*;
        let bits = |s: &AggStateV1| match s {
            AggStateV1::Min(Some(ScalarV1::Float64(v)))
            | AggStateV1::Max(Some(ScalarV1::Float64(v))) => v.to_bits(),
            other => panic!("{other:?}"),
        };
        for order in [[-0.0, 0.0], [0.0, -0.0]] {
            let plan = AggPlan::compile(&spec(&[], &[(Min, Some("f")), (Max, Some("f"))]), lookup)
                .unwrap();
            let mut agg = Aggregator::new(plan, 1).unwrap();
            let cols = columns(
                vec![None, None],
                vec![None, None],
                order.iter().map(|v| Some(*v)).collect(),
            );
            agg.update(&cols, 2).unwrap();
            let g = agg.finish();
            assert_eq!(
                bits(&g[0].states[0]),
                (-0.0f64).to_bits(),
                "min of {order:?}"
            );
            assert_eq!(bits(&g[0].states[1]), 0.0f64.to_bits(), "max of {order:?}");

            // As group keys, -0.0 and +0.0 are one group (keyed +0.0).
            let plan = AggPlan::compile(&spec(&["f"], &[(CountStar, None)]), lookup).unwrap();
            let mut agg = Aggregator::new(plan, 10).unwrap();
            agg.update(&cols, 2).unwrap();
            let g = agg.finish();
            assert_eq!(g.len(), 1);
            assert_eq!(g[0].keys, vec![ScalarV1::Float64(0.0)]);
            assert_eq!(g[0].states, vec![AggStateV1::Count(2)]);
        }
        // NaN (either sign) is the greatest value and one group.
        let plan = AggPlan::compile(&spec(&["f"], &[(Max, Some("f"))]), lookup).unwrap();
        let mut agg = Aggregator::new(plan, 10).unwrap();
        let neg_nan = f64::NAN.copysign(-1.0);
        let cols = columns(
            vec![None, None],
            vec![None, None],
            vec![Some(neg_nan), Some(f64::NAN)],
        );
        agg.update(&cols, 2).unwrap();
        let g = agg.finish();
        assert_eq!(g.len(), 1);
        let AggStateV1::Max(Some(ScalarV1::Float64(m))) = g[0].states[0] else {
            panic!()
        };
        assert!(m.is_nan() && m.is_sign_positive());
    }

    #[test]
    fn empty_states_are_none_and_global_group_exists() {
        use AggFuncV1::*;
        let plan = AggPlan::compile(
            &spec(
                &[],
                &[
                    (Sum, Some("i")),
                    (Min, Some("f")),
                    (Avg, Some("f")),
                    (CountStar, None),
                ],
            ),
            lookup,
        )
        .unwrap();
        let agg = Aggregator::new(plan, 1).unwrap();
        let groups = agg.finish();
        assert_eq!(groups.len(), 1);
        assert_eq!(
            groups[0].states,
            vec![
                AggStateV1::Sum(None),
                AggStateV1::Min(None),
                AggStateV1::Avg {
                    sum: None,
                    count: 0
                },
                AggStateV1::Count(0)
            ]
        );
    }

    #[test]
    fn int_overflow_and_group_limit() {
        use AggFuncV1::*;
        let plan = AggPlan::compile(&spec(&[], &[(Sum, Some("i"))]), lookup).unwrap();
        let mut agg = Aggregator::new(plan, 1).unwrap();
        let cols = columns(
            vec![None, None],
            vec![Some(i64::MAX), Some(1)],
            vec![None, None],
        );
        let err = agg.update(&cols, 2).unwrap_err();
        assert_eq!(
            err.kind,
            axon_scan_task::LeafErrorKindV1::ArithmeticOverflow
        );

        let plan = AggPlan::compile(&spec(&["g"], &[(CountStar, None)]), lookup).unwrap();
        let mut agg = Aggregator::new(plan, 1).unwrap();
        let cols = columns(
            vec![Some("a"), Some("b")],
            vec![None, None],
            vec![None, None],
        );
        let err = agg.update(&cols, 2).unwrap_err();
        assert_eq!(err.kind, axon_scan_task::LeafErrorKindV1::LimitExceeded);
    }

    #[test]
    fn unsupported_types_fail_closed() {
        let err = AggPlan::compile(&spec(&[], &[(AggFuncV1::Sum, Some("g"))]), lookup).unwrap_err();
        assert_eq!(
            err.kind,
            axon_scan_task::LeafErrorKindV1::UnsupportedFeature
        );
    }
}
