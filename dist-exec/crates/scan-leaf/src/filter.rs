//! Residual filter: a documented subset of kernel `Predicate` JSON evaluated with Arrow compute
//! kernels under SQL three-valued logic. Anything outside the subset is `UnsupportedFeature`.
//!
//! Supported (column references are LOGICAL names, nested via struct paths):
//! - `Binary{Equal | LessThan | GreaterThan}` between columns and/or literals; `!=`, `<=`, `>=`
//!   are `Not` of these, as the kernel writes them. NULL operands give NULL.
//! - `Binary{Distinct}` (IS DISTINCT FROM; never NULL).
//! - `Binary{In}` with a literal array on the right: SQL `x IN (v1, ..)`. NULL when `x` is NULL,
//!   or when nothing matches and the list contains NULL. (The kernel's own `In` is
//!   null-tolerant; a residual filter follows SQL so `NOT IN` drops NULL rows.)
//! - `Unary{IsNull}`, and `Not(IsNull)` for IS NOT NULL.
//! - `Junction{And | Or}` (Kleene), `Not` (NULL stays NULL).
//! - `BooleanExpression` of a boolean column, boolean literal or nested predicate.
//!
//! Comparison operands must share a type, except integers (compared as Int64), integer/float
//! mixes (Float64) and decimals (common scale). Rows are kept only where the predicate is TRUE.
use std::collections::BTreeSet;

use arrow_arith::boolean::{and_kleene, is_null, not, or_kleene};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StructArray};
use arrow_cast::cast::{cast_with_options, CastOptions};
use arrow_ord::cmp;
use arrow_schema::DataType as ArrowType;
use delta_kernel::expressions::{
    BinaryPredicate, BinaryPredicateOp, Expression, JunctionPredicate, JunctionPredicateOp, Scalar,
    UnaryPredicate, UnaryPredicateOp,
};
use delta_kernel::Predicate;

use crate::error::{LeafError, Result};
use crate::schema::scalar_array;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Operand {
    Column(Vec<String>),
    Literal(Scalar),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CmpOp {
    Eq,
    Lt,
    Gt,
    Distinct,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Pred {
    Const(Option<bool>),
    BoolColumn(Vec<String>),
    Not(Box<Pred>),
    IsNull(Operand),
    Cmp(CmpOp, Operand, Operand),
    In(Operand, Vec<Scalar>),
    And(Vec<Pred>),
    Or(Vec<Pred>),
}

/// Parses kernel `Predicate` JSON. Malformed JSON is an invalid task; well-formed predicates
/// outside the subset are unsupported.
pub(crate) fn parse(json: &serde_json::Value) -> Result<Pred> {
    let pred: Predicate = axon_scan_task::kernel_json::from_value(json).map_err(|e| {
        LeafError::invalid(format!("residual_filter is not a kernel predicate: {e}"))
    })?;
    compile(&pred)
}

fn compile(p: &Predicate) -> Result<Pred> {
    Ok(match p {
        Predicate::BooleanExpression(e) => compile_bool_expr(e)?,
        Predicate::Not(inner) => Pred::Not(Box::new(compile(inner)?)),
        Predicate::Unary(UnaryPredicate {
            op: UnaryPredicateOp::IsNull,
            expr,
        }) => Pred::IsNull(operand(expr)?),
        Predicate::Binary(BinaryPredicate { op, left, right }) => match op {
            BinaryPredicateOp::Equal => Pred::Cmp(CmpOp::Eq, operand(left)?, operand(right)?),
            BinaryPredicateOp::LessThan => Pred::Cmp(CmpOp::Lt, operand(left)?, operand(right)?),
            BinaryPredicateOp::GreaterThan => Pred::Cmp(CmpOp::Gt, operand(left)?, operand(right)?),
            BinaryPredicateOp::Distinct => {
                Pred::Cmp(CmpOp::Distinct, operand(left)?, operand(right)?)
            }
            BinaryPredicateOp::MapHasKey => {
                return Err(LeafError::unsupported(format!("residual predicate {p}")))
            }
            BinaryPredicateOp::In => match right.as_ref() {
                Expression::Literal(Scalar::Array(list)) => {
                    let elems = list.array_elements().to_vec();
                    if elems
                        .iter()
                        .any(|e| matches!(e, Scalar::Struct(_) | Scalar::Array(_) | Scalar::Map(_)))
                    {
                        return Err(LeafError::unsupported("IN list with nested literals"));
                    }
                    for e in &elems {
                        if !matches!(e, Scalar::Null(_)) {
                            scalar_array(e, 1)?; // validates the literal before any I/O
                        }
                    }
                    Pred::In(operand(left)?, elems)
                }
                _ => {
                    return Err(LeafError::unsupported(
                        "IN is supported only against a literal list",
                    ))
                }
            },
        },
        Predicate::Junction(JunctionPredicate { op, preds }) => {
            let preds = preds.iter().map(compile).collect::<Result<Vec<_>>>()?;
            match op {
                JunctionPredicateOp::And => Pred::And(preds),
                JunctionPredicateOp::Or => Pred::Or(preds),
            }
        }
        Predicate::Opaque(_)
        | Predicate::Unknown(_)
        | Predicate::MumblingBitmapContains(_)
        | Predicate::Unary(UnaryPredicate {
            op: UnaryPredicateOp::HasUriScheme,
            ..
        }) => {
            return Err(LeafError::unsupported(format!("residual predicate {p}")))
        }
    })
}

fn column_path(c: &delta_kernel::expressions::ColumnName) -> Result<Vec<String>> {
    if c.path().is_empty() {
        return Err(LeafError::invalid(
            "residual filter references an empty column path",
        ));
    }
    Ok(c.path().to_vec())
}

fn compile_bool_expr(e: &Expression) -> Result<Pred> {
    match e {
        Expression::Column(c) => Ok(Pred::BoolColumn(column_path(c)?)),
        Expression::Literal(Scalar::Boolean(b)) => Ok(Pred::Const(Some(*b))),
        Expression::Literal(Scalar::Null(_)) => Ok(Pred::Const(None)),
        Expression::Predicate(p) => compile(p),
        other => Err(LeafError::unsupported(format!(
            "boolean expression {other} in residual filter"
        ))),
    }
}

fn operand(e: &Expression) -> Result<Operand> {
    match e {
        Expression::Column(c) => Ok(Operand::Column(column_path(c)?)),
        Expression::Literal(s) => match s {
            Scalar::Struct(_) | Scalar::Array(_) | Scalar::Map(_) => Err(LeafError::unsupported(
                "nested literals in residual filter comparisons",
            )),
            s => {
                scalar_array(s, 1)?; // validates the literal before any I/O
                Ok(Operand::Literal(s.clone()))
            }
        },
        other => Err(LeafError::unsupported(format!(
            "operand {other} in residual filter (only columns and literals)"
        ))),
    }
}

impl Pred {
    /// Top-level logical column names referenced by the predicate.
    pub(crate) fn columns(&self, out: &mut BTreeSet<String>) {
        let operand = |o: &Operand, out: &mut BTreeSet<String>| {
            if let Operand::Column(path) = o {
                out.extend(path.first().cloned());
            }
        };
        match self {
            Pred::Const(_) => {}
            Pred::BoolColumn(path) => out.extend(path.first().cloned()),
            Pred::Not(p) => p.columns(out),
            Pred::IsNull(o) | Pred::In(o, _) => operand(o, out),
            Pred::Cmp(_, l, r) => {
                operand(l, out);
                operand(r, out);
            }
            Pred::And(ps) | Pred::Or(ps) => ps.iter().for_each(|p| p.columns(out)),
        }
    }

    /// Evaluates to a three-valued mask (null = unknown).
    pub(crate) fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let n = batch.num_rows();
        Ok(match self {
            Pred::Const(v) => BooleanArray::from(vec![*v; n]),
            Pred::BoolColumn(path) => {
                let col = column(batch, path)?;
                col.as_any()
                    .downcast_ref::<BooleanArray>()
                    .cloned()
                    .ok_or_else(|| {
                        LeafError::invalid(format!(
                            "column {} used as a predicate is {}, not boolean",
                            path.join("."),
                            col.data_type()
                        ))
                    })?
            }
            Pred::Not(p) => not(&p.evaluate(batch)?)?,
            Pred::IsNull(o) => is_null(eval_operand(o, batch)?.as_ref())?,
            Pred::Cmp(op, l, r) => {
                let (l, r) = coerce(eval_operand(l, batch)?, eval_operand(r, batch)?)?;
                match op {
                    CmpOp::Eq => cmp::eq(&l, &r)?,
                    CmpOp::Lt => cmp::lt(&l, &r)?,
                    CmpOp::Gt => cmp::gt(&l, &r)?,
                    CmpOp::Distinct => cmp::distinct(&l, &r)?,
                }
            }
            Pred::In(o, list) => {
                let value = eval_operand(o, batch)?;
                let mut acc = BooleanArray::from(vec![false; n]);
                for elem in list {
                    let elem = match elem {
                        Scalar::Null(_) => arrow_array::new_null_array(value.data_type(), n),
                        e => scalar_array(e, n)?,
                    };
                    let (l, r) = coerce(value.clone(), elem)?;
                    acc = or_kleene(&acc, &cmp::eq(&l, &r)?)?;
                }
                // A NULL probe is unknown even against an empty list.
                let null_probe = is_null(value.as_ref())?;
                let unknown = BooleanArray::new_null(n);
                {
                    let zipped = arrow_select::zip::zip(&null_probe, &unknown, &acc)?;
                    zipped
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .cloned()
                        .ok_or_else(|| LeafError::internal("IN produced a non-boolean array"))?
                }
            }
            Pred::And(ps) => ps
                .iter()
                .try_fold(BooleanArray::from(vec![true; n]), |acc, p| {
                    Ok::<_, LeafError>(and_kleene(&acc, &p.evaluate(batch)?)?)
                })?,
            Pred::Or(ps) => ps
                .iter()
                .try_fold(BooleanArray::from(vec![false; n]), |acc, p| {
                    Ok::<_, LeafError>(or_kleene(&acc, &p.evaluate(batch)?)?)
                })?,
        })
    }
}

fn eval_operand(o: &Operand, batch: &RecordBatch) -> Result<ArrayRef> {
    match o {
        Operand::Column(path) => column(batch, path),
        Operand::Literal(s) => scalar_array(s, batch.num_rows()),
    }
}

/// Resolves a (possibly nested) logical column path.
pub(crate) fn column(batch: &RecordBatch, path: &[String]) -> Result<ArrayRef> {
    let missing = || LeafError::invalid(format!("unknown column {}", path.join(".")));
    let (first, rest) = path.split_first().ok_or_else(missing)?;
    let mut col = batch.column_by_name(first).cloned().ok_or_else(missing)?;
    for name in rest {
        let s = col
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(missing)?;
        let child = s.column_by_name(name).ok_or_else(missing)?.clone();
        // A null parent makes the child null.
        col = match s.nulls() {
            Some(nulls) if nulls.null_count() > 0 => {
                let combined = arrow_buffer::NullBuffer::union(Some(nulls), child.nulls());
                arrow_array::make_array(
                    child
                        .to_data()
                        .into_builder()
                        .nulls(combined)
                        .build()
                        .map_err(LeafError::from)?,
                )
            }
            _ => child,
        };
    }
    Ok(col)
}

/// Brings two comparison operands to a common type.
fn coerce(l: ArrayRef, r: ArrayRef) -> Result<(ArrayRef, ArrayRef)> {
    use ArrowType::*;
    let (lt, rt) = (l.data_type().clone(), r.data_type().clone());
    if lt == rt || lt == Null || rt == Null {
        if lt == Null && rt != Null {
            return Ok((arrow_array::new_null_array(&rt, l.len()), r));
        }
        if rt == Null && lt != Null {
            let n = r.len();
            return Ok((l, arrow_array::new_null_array(&lt, n)));
        }
        return Ok((l, r));
    }
    let target = match (&lt, &rt) {
        (a, b) if a.is_integer() && b.is_integer() => Int64,
        (a, b) if (a.is_integer() || a.is_floating()) && (b.is_integer() || b.is_floating()) => {
            Float64
        }
        (Decimal128(_, s1), Decimal128(_, s2)) => Decimal128(38, (*s1).max(*s2)),
        (Decimal128(_, s), b) | (b, Decimal128(_, s)) if b.is_integer() => Decimal128(38, *s),
        (Decimal128(..), b) | (b, Decimal128(..)) if b.is_floating() => Float64,
        (Utf8, LargeUtf8 | Utf8View) | (LargeUtf8 | Utf8View, Utf8) => Utf8,
        _ => {
            return Err(LeafError::unsupported(format!(
                "comparison between {lt} and {rt}"
            )))
        }
    };
    let opts = CastOptions {
        safe: false,
        ..Default::default()
    };
    let cast = |a: ArrayRef| -> Result<ArrayRef> {
        if a.data_type() == &target {
            Ok(a)
        } else {
            cast_with_options(&a, &target, &opts)
                .map_err(|e| LeafError::unsupported(format!("comparison coercion: {e}")))
        }
    };
    Ok((cast(l)?, cast(r)?))
}

/// Converts a three-valued mask into a keep-mask (NULL drops the row).
pub(crate) fn keep_mask(mask: &BooleanArray) -> BooleanArray {
    if mask.null_count() == 0 {
        mask.clone()
    } else {
        arrow_select::filter::prep_null_mask_filter(mask)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::{Field, Schema};
    use serde_json::json;
    use std::sync::Arc;

    fn batch() -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("x", ArrowType::Int32, true),
            Field::new("s", ArrowType::Utf8, true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), Some(2), None, Some(4)])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some("c"),
                    Some("d"),
                ])),
            ],
        )
        .unwrap()
    }

    fn eval(p: serde_json::Value) -> Vec<Option<bool>> {
        parse(&p)
            .unwrap()
            .evaluate(&batch())
            .unwrap()
            .iter()
            .collect()
    }

    fn col(name: &str) -> serde_json::Value {
        json!({"Column": {"path": [name]}})
    }

    fn bin(op: &str, l: serde_json::Value, r: serde_json::Value) -> serde_json::Value {
        json!({"Binary": {"op": op, "left": l, "right": r}})
    }

    #[test]
    fn comparisons_use_three_valued_logic() {
        let lit = |v: i64| json!({"Literal": {"Long": v}});
        assert_eq!(
            eval(bin("GreaterThan", col("x"), lit(1))),
            vec![Some(false), Some(true), None, Some(true)]
        );
        // NOT (x = 2)  ==  x != 2
        assert_eq!(
            eval(json!({"Not": bin("Equal", col("x"), lit(2))})),
            vec![Some(true), Some(false), None, Some(true)]
        );
        // x IS NOT NULL
        assert_eq!(
            eval(json!({"Not": {"Unary": {"op": "IsNull", "expr": col("x")}}})),
            vec![Some(true), Some(true), Some(false), Some(true)]
        );
        // NULL OR TRUE = TRUE ; NULL AND FALSE = FALSE
        let or = json!({"Junction": {"op": "Or", "preds": [
            bin("Equal", col("x"), lit(1)),
            bin("Equal", col("s"), json!({"Literal": {"String": "c"}}))
        ]}});
        assert_eq!(eval(or), vec![Some(true), None, Some(true), Some(false)]);
        assert_eq!(
            eval(bin(
                "Distinct",
                col("x"),
                json!({"Literal": {"Null": "integer"}})
            )),
            vec![Some(true), Some(true), Some(false), Some(true)]
        );
    }

    #[test]
    fn in_list_follows_sql() {
        let list = |elems: serde_json::Value| json!({"Literal": {"Array": {"tpe": {"type": "array", "elementType": "integer", "containsNull": true}, "elements": elems}}});
        let in_pred = |elems| bin("In", col("x"), list(elems));
        assert_eq!(
            eval(in_pred(json!([{"Integer": 1}, {"Integer": 4}]))),
            vec![Some(true), Some(false), None, Some(true)]
        );
        // With a NULL element, non-matches are unknown, so NOT IN drops them.
        assert_eq!(
            eval(in_pred(json!([{"Integer": 1}, {"Null": "integer"}]))),
            vec![Some(true), None, None, None]
        );
        assert_eq!(
            eval(json!({"Not": in_pred(json!([{"Integer": 1}]))})),
            vec![Some(false), Some(true), None, Some(true)]
        );
    }

    #[test]
    fn empty_column_paths_are_invalid_not_panics() {
        let empty = json!({"Column": {"path": []}});
        for p in [
            json!({"BooleanExpression": empty}),
            json!({"Unary": {"op": "IsNull", "expr": empty}}),
            bin("Equal", empty.clone(), json!({"Literal": {"Long": 1}})),
            json!({"Not": {"BooleanExpression": empty}}),
        ] {
            let err = parse(&p).unwrap_err();
            assert_eq!(
                err.kind,
                axon_scan_task::LeafErrorKindV1::InvalidTask,
                "{p}"
            );
        }
    }

    #[test]
    fn unsupported_shapes_fail_closed() {
        let add = json!({"Binary": {"op": "Plus", "left": col("x"), "right": col("x")}});
        let err = parse(&bin("Equal", add, col("x"))).unwrap_err();
        assert_eq!(
            err.kind,
            axon_scan_task::LeafErrorKindV1::UnsupportedFeature
        );
        let err = parse(&json!({"Unknown": "udf()"})).unwrap_err();
        assert_eq!(
            err.kind,
            axon_scan_task::LeafErrorKindV1::UnsupportedFeature
        );
        let err = parse(&json!({"Bogus": 1})).unwrap_err();
        assert_eq!(err.kind, axon_scan_task::LeafErrorKindV1::InvalidTask);
        let err = parse(&bin("Equal", col("s"), json!({"Literal": {"Integer": 1}})))
            .unwrap()
            .evaluate(&batch())
            .unwrap_err();
        assert_eq!(
            err.kind,
            axon_scan_task::LeafErrorKindV1::UnsupportedFeature
        );
    }
}
