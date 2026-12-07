//! Residual filter: kernel `Predicate` JSON over the logical working columns, under SQL
//! three-valued logic. Rows are kept only where the predicate is TRUE.
//!
//! Admitted shapes (anything else is `UnsupportedFeature` before any read; column references are
//! LOGICAL names, nested via struct paths):
//! - `Binary{Equal | LessThan | GreaterThan}` between columns and/or literals; `!=`, `<=`, `>=`
//!   are `Not` of these, as the kernel writes them. `Binary{Distinct}` (IS DISTINCT FROM).
//! - `Binary{In}` with a literal array on the right: SQL `x IN (v1, ..)`.
//! - `Unary{IsNull}`, `Junction{And | Or}`, `Not`.
//! - `BooleanExpression` of a boolean column, a boolean or null literal, or a nested predicate.
//!
//! **Kernel evaluates** every subtree whose comparisons have operands of one type, with
//! `ArrowEvaluationHandler::new_predicate_evaluator` (one evaluator per subtree, built when the
//! task is compiled).
//!
//! **Axon evaluates** only what kernel's evaluator refuses, and the `Not`/`And`/`Or` (Kleene)
//! above them:
//! - `column IN (literal list)`: kernel evaluates `literal IN column` and `literal IN literal
//!   list`, not this. SQL semantics: NULL when `x` is NULL, or when nothing matches and the list
//!   contains NULL, so `NOT IN` drops NULL rows;
//! - comparisons of numeric operands of different types: kernel compares only equal Arrow types.
//!   Integers compare as Int64, integer/float mixes as Float64, decimals at a common scale. The
//!   coordinator never ships these (kernel refuses them while it builds the scan); they reach a
//!   leaf only in hand-built tasks.
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_arith::boolean::{and_kleene, is_null, not, or_kleene};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StructArray};
use arrow_cast::cast::{cast_with_options, CastOptions};
use arrow_ord::cmp;
use arrow_schema::DataType as ArrowType;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_expression::ArrowEvaluationHandler;
use delta_kernel::expressions::{
    BinaryPredicate, BinaryPredicateOp, ColumnName, Expression, JunctionPredicate,
    JunctionPredicateOp, Scalar, UnaryPredicate, UnaryPredicateOp,
};
use delta_kernel::schema::{DataType, StructType};
use delta_kernel::{EvaluationHandler, Predicate, PredicateEvaluator};

use crate::error::{LeafError, Result};
use crate::schema::arrow_type;

/// A residual filter parsed and shape-checked, not yet bound to the working columns.
#[derive(Debug, Clone)]
pub(crate) struct Parsed {
    predicate: Predicate,
}

/// Parses kernel `Predicate` JSON. Malformed JSON is an invalid task; well-formed predicates
/// outside the admitted shapes are unsupported.
pub(crate) fn parse(json: &serde_json::Value) -> Result<Parsed> {
    let predicate: Predicate = axon_scan_task::kernel_json::from_value(json).map_err(|e| {
        LeafError::invalid(format!("residual_filter is not a kernel predicate: {e}"))
    })?;
    check_shape(&predicate)?;
    Ok(Parsed { predicate })
}

impl Parsed {
    /// Top-level logical column names referenced by the predicate.
    pub(crate) fn columns(&self, out: &mut BTreeSet<String>) {
        for c in self.predicate.references() {
            out.extend(c.path().first().cloned());
        }
    }

    /// Binds the predicate to the working columns (`work`, in the order of the batches it will
    /// evaluate): resolves every operand's type, routes each subtree to kernel or to Axon, and
    /// builds kernel's evaluators.
    pub(crate) fn bind(&self, work: &StructType) -> Result<Pred> {
        let schema = Arc::new(work.clone());
        let node = route(&self.predicate, work)?;
        node.bind(&schema)
    }
}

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

/// A predicate split between kernel and Axon (see the module documentation).
enum Node {
    Kernel(Predicate),
    Not(Box<Node>),
    And(Vec<Node>),
    Or(Vec<Node>),
    In(Operand, Vec<Scalar>),
    Coerced(CmpOp, Operand, Operand),
}

/// A bound residual filter.
pub(crate) enum Pred {
    /// A subtree kernel evaluates.
    Kernel(Arc<dyn PredicateEvaluator>),
    Not(Box<Pred>),
    And(Vec<Pred>),
    Or(Vec<Pred>),
    In(Operand, Vec<Scalar>),
    Coerced(CmpOp, Operand, Operand),
}

impl Node {
    fn bind(self, schema: &delta_kernel::schema::SchemaRef) -> Result<Pred> {
        let all = |nodes: Vec<Node>| -> Result<Vec<Pred>> {
            nodes.into_iter().map(|n| n.bind(schema)).collect()
        };
        Ok(match self {
            Node::Kernel(p) => Pred::Kernel(
                ArrowEvaluationHandler
                    .new_predicate_evaluator(schema.clone(), Arc::new(p))
                    .map_err(|e| LeafError::internal(format!("residual filter: {e}")))?,
            ),
            Node::Not(n) => Pred::Not(Box::new(n.bind(schema)?)),
            Node::And(ns) => Pred::And(all(ns)?),
            Node::Or(ns) => Pred::Or(all(ns)?),
            Node::In(o, list) => Pred::In(o, list),
            Node::Coerced(op, l, r) => Pred::Coerced(op, l, r),
        })
    }
}

/// Fails closed on every shape outside the admitted subset, before any type is known.
fn check_shape(p: &Predicate) -> Result<()> {
    match p {
        Predicate::BooleanExpression(e) => match e {
            Expression::Column(c) => column_path(c).map(|_| ()),
            Expression::Literal(Scalar::Boolean(_) | Scalar::Null(_)) => Ok(()),
            Expression::Predicate(p) => check_shape(p),
            other => Err(LeafError::unsupported(format!(
                "boolean expression {other} in residual filter"
            ))),
        },
        Predicate::Not(inner) => check_shape(inner),
        Predicate::Unary(UnaryPredicate {
            op: UnaryPredicateOp::IsNull,
            expr,
        }) => operand(expr).map(|_| ()),
        Predicate::Binary(BinaryPredicate { op, left, right }) => match op {
            BinaryPredicateOp::Equal
            | BinaryPredicateOp::LessThan
            | BinaryPredicateOp::GreaterThan
            | BinaryPredicateOp::Distinct => {
                operand(left)?;
                operand(right).map(|_| ())
            }
            BinaryPredicateOp::In => {
                operand(left)?;
                in_list(right).map(|_| ())
            }
            other => Err(LeafError::unsupported(format!(
                "residual predicate operator {other:?}"
            ))),
        },
        Predicate::Junction(JunctionPredicate { preds, .. }) => {
            preds.iter().try_for_each(check_shape)
        }
        other => Err(LeafError::unsupported(format!(
            "residual predicate {other}"
        ))),
    }
}

fn column_path(c: &ColumnName) -> Result<Vec<String>> {
    if c.path().is_empty() {
        return Err(LeafError::invalid(
            "residual filter references an empty column path",
        ));
    }
    Ok(c.path().to_vec())
}

/// A literal must be materializable, checked before any read.
fn check_literal(s: &Scalar) -> Result<()> {
    match s {
        Scalar::Struct(_) | Scalar::Array(_) | Scalar::Map(_) => Err(LeafError::unsupported(
            "nested literals in residual filter comparisons",
        )),
        s => {
            crate::schema::check_literal(s)?;
            s.to_array(1)
                .map(|_| ())
                .map_err(|e| LeafError::invalid(format!("residual filter literal {s}: {e}")))
        }
    }
}

fn operand(e: &Expression) -> Result<Operand> {
    match e {
        Expression::Column(c) => Ok(Operand::Column(column_path(c)?)),
        Expression::Literal(s) => {
            check_literal(s)?;
            Ok(Operand::Literal(s.clone()))
        }
        other => Err(LeafError::unsupported(format!(
            "operand {other} in residual filter (only columns and literals)"
        ))),
    }
}

fn in_list(e: &Expression) -> Result<Vec<Scalar>> {
    match e {
        Expression::Literal(Scalar::Array(list)) => {
            let elems = list.array_elements().to_vec();
            if elems
                .iter()
                .any(|e| matches!(e, Scalar::Struct(_) | Scalar::Array(_) | Scalar::Map(_)))
            {
                return Err(LeafError::unsupported("IN list with nested literals"));
            }
            elems.iter().try_for_each(check_literal)?;
            Ok(elems)
        }
        _ => Err(LeafError::unsupported(
            "IN is supported only against a literal list",
        )),
    }
}

/// The leaf's Arrow type of an operand: a working column's (`work`) or a literal's.
fn operand_type(o: &Operand, work: &StructType) -> Result<ArrowType> {
    match o {
        Operand::Literal(s) => arrow_type(&s.data_type()),
        Operand::Column(path) => {
            let unknown = || LeafError::invalid(format!("unknown column {}", path.join(".")));
            let (first, rest) = path.split_first().ok_or_else(unknown)?;
            let mut dt = work.field(first).ok_or_else(unknown)?.data_type().clone();
            for name in rest {
                let DataType::Struct(s) = &dt else {
                    return Err(unknown());
                };
                dt = s.field(name).ok_or_else(unknown)?.data_type().clone();
            }
            arrow_type(&dt)
        }
    }
}

fn numeric(t: &ArrowType) -> bool {
    t.is_integer() || t.is_floating() || matches!(t, ArrowType::Decimal128(..))
}

/// Routes `p` (shape-checked) to kernel or Axon by its operand types.
fn route(p: &Predicate, work: &StructType) -> Result<Node> {
    let kernel = |p: Predicate| Ok(Node::Kernel(p));
    match p {
        Predicate::BooleanExpression(Expression::Column(c)) => {
            let t = operand_type(&Operand::Column(column_path(c)?), work)?;
            if t != ArrowType::Boolean {
                return Err(LeafError::invalid(format!(
                    "column {c} used as a predicate is {t}, not boolean"
                )));
            }
            kernel(p.clone())
        }
        // A NULL literal of any type is an unknown predicate value: typed boolean for kernel.
        Predicate::BooleanExpression(Expression::Literal(Scalar::Null(_))) => kernel(
            Predicate::BooleanExpression(Expression::Literal(Scalar::Null(DataType::BOOLEAN))),
        ),
        Predicate::BooleanExpression(Expression::Predicate(inner)) => route(inner, work),
        Predicate::Not(inner) => Ok(match route(inner, work)? {
            Node::Kernel(q) => Node::Kernel(Predicate::not(q)),
            other => Node::Not(Box::new(other)),
        }),
        Predicate::Binary(BinaryPredicate {
            op: BinaryPredicateOp::In,
            left,
            right,
        }) => {
            let value = operand(left)?;
            let list = in_list(right)?;
            let vt = operand_type(&value, work)?;
            for e in &list {
                let et = arrow_type(&e.data_type())?;
                if !(et == vt || matches!(e, Scalar::Null(_)) || numeric(&et) && numeric(&vt)) {
                    return Err(LeafError::unsupported(format!(
                        "IN between {vt} and a {et} literal"
                    )));
                }
            }
            Ok(Node::In(value, list))
        }
        Predicate::Binary(BinaryPredicate { op, left, right }) => {
            let (l, r) = (operand(left)?, operand(right)?);
            let (lt, rt) = (operand_type(&l, work)?, operand_type(&r, work)?);
            if lt == rt {
                return kernel(p.clone());
            }
            if !(numeric(&lt) && numeric(&rt)) {
                return Err(LeafError::unsupported(format!(
                    "comparison between {lt} and {rt}"
                )));
            }
            let op = match op {
                BinaryPredicateOp::Equal => CmpOp::Eq,
                BinaryPredicateOp::LessThan => CmpOp::Lt,
                BinaryPredicateOp::GreaterThan => CmpOp::Gt,
                BinaryPredicateOp::Distinct => CmpOp::Distinct,
                other => {
                    return Err(LeafError::unsupported(format!(
                        "residual predicate operator {other:?}"
                    )))
                }
            };
            Ok(Node::Coerced(op, l, r))
        }
        Predicate::Junction(JunctionPredicate { op, preds }) => {
            let nodes = preds
                .iter()
                .map(|p| route(p, work))
                .collect::<Result<Vec<_>>>()?;
            if nodes.iter().all(|n| matches!(n, Node::Kernel(_))) {
                let preds = nodes
                    .into_iter()
                    .filter_map(|n| match n {
                        Node::Kernel(p) => Some(p),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                return kernel(Predicate::junction(*op, preds));
            }
            Ok(match op {
                JunctionPredicateOp::And => Node::And(nodes),
                JunctionPredicateOp::Or => Node::Or(nodes),
            })
        }
        // Literal booleans and IS NULL: kernel, whatever the operand type.
        other => {
            if let Predicate::Unary(UnaryPredicate { expr, .. }) = other {
                operand_type(&operand(expr)?, work)?;
            }
            kernel(other.clone())
        }
    }
}

impl Pred {
    /// Evaluates to a three-valued mask (null = unknown) over `batch`, the working columns.
    pub(crate) fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let n = batch.num_rows();
        Ok(match self {
            Pred::Kernel(evaluator) => {
                let out = evaluator
                    .evaluate(&ArrowEngineData::new(batch.clone()))
                    .and_then(ArrowEngineData::try_from_engine_data)
                    .map_err(|e| LeafError::internal(format!("residual filter: {e}")))?;
                let mask = out
                    .record_batch()
                    .columns()
                    .first()
                    .and_then(|c| c.as_boolean_opt().cloned())
                    .ok_or_else(|| LeafError::internal("residual filter: no boolean result"))?;
                if mask.len() != n {
                    return Err(LeafError::internal(format!(
                        "residual filter: {} results for {n} rows",
                        mask.len()
                    )));
                }
                mask
            }
            Pred::Not(p) => not(&p.evaluate(batch)?)?,
            Pred::Coerced(op, l, r) => {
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
                        e => literal_array(e, n)?,
                    };
                    let (l, r) = coerce(value.clone(), elem)?;
                    acc = or_kleene(&acc, &cmp::eq(&l, &r)?)?;
                }
                // A NULL probe is unknown even against an empty list.
                let null_probe = is_null(value.as_ref())?;
                let unknown = BooleanArray::new_null(n);
                let zipped = arrow_select::zip::zip(&null_probe, &unknown, &acc)?;
                zipped
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .cloned()
                    .ok_or_else(|| LeafError::internal("IN produced a non-boolean array"))?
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

/// `n` copies of a literal, materialized by kernel (`Scalar::to_array`).
fn literal_array(s: &Scalar, n: usize) -> Result<ArrayRef> {
    s.to_array(n)
        .map_err(|e| LeafError::invalid(format!("residual filter literal {s}: {e}")))
}

fn eval_operand(o: &Operand, batch: &RecordBatch) -> Result<ArrayRef> {
    match o {
        Operand::Column(path) => column(batch, path),
        Operand::Literal(s) => literal_array(s, batch.num_rows()),
    }
}

/// Resolves a (possibly nested) logical column path; a null parent makes the child null.
fn column(batch: &RecordBatch, path: &[String]) -> Result<ArrayRef> {
    let missing = || LeafError::invalid(format!("unknown column {}", path.join(".")));
    let (first, rest) = path.split_first().ok_or_else(missing)?;
    let mut col = batch.column_by_name(first).cloned().ok_or_else(missing)?;
    for name in rest {
        let s = col
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(missing)?;
        let child = s.column_by_name(name).ok_or_else(missing)?.clone();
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

/// Brings two numeric comparison operands to a common type.
fn coerce(l: ArrayRef, r: ArrayRef) -> Result<(ArrayRef, ArrayRef)> {
    use ArrowType::*;
    let (lt, rt) = (l.data_type().clone(), r.data_type().clone());
    if lt == rt {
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

    fn work() -> StructType {
        serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "x", "type": "integer", "nullable": true, "metadata": {}},
            {"name": "s", "type": "string", "nullable": true, "metadata": {}},
        ]}))
        .unwrap()
    }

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

    fn bound(p: serde_json::Value) -> Result<Pred> {
        parse(&p)?.bind(&work())
    }

    fn refused(p: serde_json::Value) -> LeafError {
        match bound(p) {
            Err(e) => e,
            Ok(_) => panic!("bound"),
        }
    }

    fn eval(p: serde_json::Value) -> Vec<Option<bool>> {
        bound(p)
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
        let lit = |v: i32| json!({"Literal": {"Integer": v}});
        assert!(matches!(
            bound(bin("GreaterThan", col("x"), lit(1))).unwrap(),
            Pred::Kernel(_)
        ));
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
        // A constant on a multi-row batch has one result per row.
        assert_eq!(
            eval(json!({"BooleanExpression": {"Literal": {"Null": "integer"}}})),
            vec![None; 4]
        );
    }

    #[test]
    fn mixed_numeric_comparisons_are_coerced_by_the_leaf() {
        let long = json!({"Literal": {"Long": 2}});
        assert!(matches!(
            bound(bin("Equal", col("x"), long.clone())).unwrap(),
            Pred::Coerced(..)
        ));
        assert_eq!(
            eval(bin("Equal", col("x"), long)),
            vec![Some(false), Some(true), None, Some(false)]
        );
        // Inside a junction, the kernel-evaluable sibling stays with kernel.
        let mixed = json!({"Junction": {"op": "And", "preds": [
            bin("GreaterThan", col("x"), json!({"Literal": {"Double": 1.5}})),
            {"Not": {"Unary": {"op": "IsNull", "expr": col("s")}}}
        ]}});
        match bound(mixed.clone()).unwrap() {
            Pred::And(children) => {
                assert!(matches!(children[0], Pred::Coerced(..)));
                assert!(matches!(children[1], Pred::Kernel(_)));
            }
            _ => panic!("expected a split junction"),
        }
        // NULL > 1.5 is NULL, and NULL AND TRUE is NULL.
        assert_eq!(
            eval(mixed),
            vec![Some(false), Some(false), None, Some(true)]
        );
    }

    #[test]
    fn in_list_follows_sql() {
        let list = |elems: serde_json::Value| json!({"Literal": {"Array": {"tpe": {"type": "array", "elementType": "integer", "containsNull": true}, "elements": elems}}});
        let in_pred = |elems| bin("In", col("x"), list(elems));
        assert!(matches!(
            bound(in_pred(json!([{"Integer": 1}]))).unwrap(),
            Pred::In(..)
        ));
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
        use axon_scan_task::LeafErrorKindV1::*;
        let add = json!({"Binary": {"op": "Plus", "left": col("x"), "right": col("x")}});
        assert_eq!(
            parse(&bin("Equal", add, col("x"))).unwrap_err().kind,
            UnsupportedFeature
        );
        assert_eq!(
            parse(&json!({"Unknown": "udf()"})).unwrap_err().kind,
            UnsupportedFeature
        );
        assert_eq!(parse(&json!({"Bogus": 1})).unwrap_err().kind, InvalidTask);
        // Kernel 0.31 predicate shapes the leaf does not admit.
        let map_has_key = bin("MapHasKey", col("x"), json!({"Literal": {"Integer": 1}}));
        assert_eq!(parse(&map_has_key).unwrap_err().kind, UnsupportedFeature);
        // Operand types are checked when the filter is bound, before any read.
        let e = refused(bin("Equal", col("s"), json!({"Literal": {"Integer": 1}})));
        assert_eq!(e.kind, UnsupportedFeature);
        let e = refused(bin(
            "Equal",
            col("nope"),
            json!({"Literal": {"Integer": 1}}),
        ));
        assert_eq!(e.kind, InvalidTask);
        let e = refused(json!({"BooleanExpression": col("x")}));
        assert_eq!(e.kind, InvalidTask);
    }
}
