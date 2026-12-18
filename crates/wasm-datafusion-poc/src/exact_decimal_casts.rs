//! Exact planning for explicit DECIMAL casts of plain decimal literals.
//!
//! DataFusion plans an unquoted numeric literal as Int64 or UInt64 when it fits, and otherwise as
//! Float64. `parse_float_as_decimal` stays off, so `CAST(-12345678901234567890.12 AS
//! DECIMAL(24,2))` rounds the literal through binary floating point before the decimal cast. The
//! quoted spelling `CAST('-12345678901234567890.12' AS DECIMAL(24,2))` goes through Arrow's exact
//! string-to-decimal cast instead.
//!
//! [`plan_sql`] plans like `SessionContext::sql`, with one step added between
//! `sql_to_statement` and `statement_to_plan`. That step rewrites a plain decimal literal,
//! optionally signed, when it sits directly inside `CAST`, `TRY_CAST`, `SAFE_CAST` or `::` to
//! `DECIMAL(p)` or `DECIMAL(p, s)` (or `NUMERIC`). The literal becomes a quoted string with the
//! same characters. Overflow still errors under `CAST` and yields NULL under `TRY_CAST`, because
//! Arrow's cast decides both.
//!
//! Left on DataFusion's existing path, deliberately:
//! - unquoted literals outside a decimal cast, so `SELECT 1.5` is still Float64;
//! - casts to non-decimal types;
//! - exponent or other non-plain spellings, such as `1.5E+3`;
//! - a bare `DECIMAL` or `NUMERIC` without arguments, whose default scale DataFusion chooses;
//! - a scale above the precision, a precision above 76, or a negative scale;
//! - literals whose significant integer digits plus scale exceed 76, or whose fraction has more
//!   than 76 digits;
//! - parameters, and literals wrapped in parentheses;
//! - a cast inside an unaliased select item that is not the whole item, such as `SELECT
//!   CAST(7.0 AS DECIMAL(10,2)) + 1`, or inside a subquery of such an item. The enclosing
//!   expression's derived name depends on the literal, so the literal keeps DataFusion's path.
//! - every literal of a statement with an identity-coupled query at any depth: ORDER BY, GROUP
//!   BY or GROUPING SETS, HAVING, QUALIFY, DISTINCT, the Hive sort, cluster and distribute lists,
//!   and set operations such as `UNION`, including a parenthesized branch of one. The statement
//!   keeps DataFusion's original plan throughout, so no expression is rewritten on one side only.
//!
//! Field names are preserved. A direct unaliased cast item becomes an explicit alias equal to the
//! name DataFusion derives for the original cast, so `SELECT CAST(7.0 AS DECIMAL(10,2)), CAST('7.0'
//! AS DECIMAL(10,2))` keeps two distinct columns. Explicit aliases are never changed.

use std::ops::ControlFlow;

use datafusion::common::DFSchema;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::SessionState;
use datafusion::prelude::{DataFrame, SQLOptions, SessionContext};
use datafusion::sql::parser::{CopyToSource, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{
    DataType as SqlDataType, ExactNumberInfo, Expr, ExprWithAlias, GroupByExpr, Ident, Query,
    SelectItem, SetExpr, UnaryOperator, Value, ValueWithSpan, Visit, VisitMut, Visitor, VisitorMut,
};

/// Largest decimal precision DataFusion plans, as Decimal256. It is also the digit budget for
/// Arrow's exact string parser (`parse_string_to_decimal_native` in arrow-cast 58.3.0, pinned at
/// 7fda638). Accepted literals have at most 76 significant integer digits plus scale, and at most
/// 76 fraction digits. Then the largest intermediate value is `integer * 10^scale < 10^76`, and
/// rounding adds at most one unit in the last place, which stays below 10^76. That is inside i256,
/// so the parser's `mul_wrapping` and `add_wrapping` never wrap.
const MAX_DECIMAL_DIGITS: usize = 76;

/// Plans `sql` the way `SessionContext::sql` does, with exact DECIMAL-cast literals rewritten.
pub(crate) async fn plan_sql(ctx: &SessionContext, sql: &str) -> DataFusionResult<DataFrame> {
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let mut statement = state.sql_to_statement(sql, &dialect)?;
    rewrite_statement(&state, &mut statement);
    let plan = state.statement_to_plan(statement).await?;
    SQLOptions::new().verify_plan(&plan)?;
    ctx.execute_logical_plan(plan).await
}

/// Rewrites a statement, or leaves it untouched when any of its queries is identity-coupled.
///
/// The gate covers the whole statement, nested scopes included. Rewriting some scopes of a
/// statement and not others can make one expression differ between its branches, for example
/// `SELECT CAST(..) UNION (SELECT CAST(..))`, where the unparenthesized branch is coupled to the
/// set operation and the parenthesized one is not.
fn rewrite_statement(state: &SessionState, statement: &mut DfStatement) {
    if statement_is_coupled(statement) {
        return;
    }
    rewrite_eligible_statement(state, statement);
}

fn rewrite_eligible_statement(state: &SessionState, statement: &mut DfStatement) {
    match statement {
        DfStatement::Statement(inner) => {
            let _ = inner.visit(&mut ExactDecimalCasts { state });
        }
        DfStatement::Explain(explain) => rewrite_eligible_statement(state, &mut explain.statement),
        DfStatement::CopyTo(copy) => {
            if let CopyToSource::Query(query) = &mut copy.source {
                let _ = query.visit(&mut ExactDecimalCasts { state });
            }
        }
        DfStatement::CreateExternalTable(_) | DfStatement::Reset(_) => {}
    }
}

/// Whether any query in `statement`, at any depth, is identity-coupled. See `is_coupled`.
fn statement_is_coupled(statement: &DfStatement) -> bool {
    let mut scan = CoupledScan { coupled: false };
    match statement {
        DfStatement::Statement(inner) => {
            let _ = inner.visit(&mut scan);
        }
        DfStatement::Explain(explain) => return statement_is_coupled(&explain.statement),
        DfStatement::CopyTo(copy) => {
            if let CopyToSource::Query(query) = &copy.source {
                let _ = query.visit(&mut scan);
            }
        }
        DfStatement::CreateExternalTable(_) | DfStatement::Reset(_) => {}
    }
    scan.coupled
}

/// Reports whether any query it visits is identity-coupled, stopping at the first one.
struct CoupledScan {
    coupled: bool,
}

impl Visitor for CoupledScan {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if is_coupled(query) {
            self.coupled = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

/// Rewrites exact DECIMAL-cast literals in place, for a statement that no query couples.
///
/// DataFusion names an unaliased select item from its expression, so rewriting a literal would
/// rename the column. Before a query's children are visited, its unaliased items are handled:
/// a direct cast item gets an explicit alias equal to the name DataFusion derives for the
/// original cast, and any other unaliased item keeps its literals (see `neutralize_nested_casts`).
/// The post-order pass then rewrites the remaining casts.
struct ExactDecimalCasts<'a> {
    state: &'a SessionState,
}

impl VisitorMut for ExactDecimalCasts<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        if let SetExpr::Select(select) = &mut *query.body {
            for item in select.projection.iter_mut() {
                self.preserve_item_name(item);
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Some(text) = rewritten_literal(expr) {
            if let Expr::Cast { expr: operand, .. } = expr {
                **operand = Expr::Value(Value::SingleQuotedString(text).with_empty_span());
            }
        }
        ControlFlow::Continue(())
    }
}

impl ExactDecimalCasts<'_> {
    fn preserve_item_name(&self, item: &mut SelectItem) {
        if let SelectItem::UnnamedExpr(expr) = item {
            if rewritten_literal(expr).is_some() {
                if let Some(name) = self.derived_name(expr) {
                    let aliased = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: Ident::with_quote('"', name),
                    };
                    *item = aliased;
                    return;
                }
            }
            neutralize_nested_casts(expr);
        }
    }

    /// The name DataFusion derives for `cast` before any rewrite, from planning the cast alone.
    /// A rewritable cast has only a literal operand, so an empty schema is enough. `None` means
    /// the cast could not be planned, and the caller keeps the original literal.
    fn derived_name(&self, cast: &Expr) -> Option<String> {
        let sql_expr = ExprWithAlias {
            expr: cast.clone(),
            alias: None,
        };
        let expr = self
            .state
            .create_logical_expr_from_sql_expr(sql_expr, &DFSchema::empty())
            .ok()?;
        let name = expr.schema_name().to_string();
        Some(name)
    }
}

/// The quoted replacement text when `expr` is an explicit DECIMAL cast of a plain decimal literal.
fn rewritten_literal(expr: &Expr) -> Option<String> {
    let Expr::Cast {
        expr: operand,
        data_type,
        array,
        format,
        ..
    } = expr
    else {
        return None;
    };
    if *array || format.is_some() {
        return None;
    }
    plain_decimal_text(operand, decimal_scale(data_type)?)
}

/// Wraps the literal operand of each rewritable cast in `expr` in parentheses, which skips the
/// rewrite. DataFusion plans a parenthesized literal as the same expression, so the name derived
/// for the enclosing item stays the same. Casts inside subqueries are skipped, because those
/// queries preserve their own names.
fn neutralize_nested_casts(expr: &mut Expr) {
    let _ = expr.visit(&mut NeutralizeCasts { subquery_depth: 0 });
}

/// Whether `query` ties a projected expression to other expressions of the same query by
/// identity, or otherwise makes its projection depend on more than its own row values.
///
/// That is an ORDER BY, a GROUP BY or GROUPING SETS, a HAVING or QUALIFY, a DISTINCT, the Hive
/// sort, cluster and distribute lists, or a body other than a plain SELECT or VALUES, such as a
/// set operation. A statement containing any coupled query, at any depth, is not rewritten at all
/// (see `rewrite_statement`).
fn is_coupled(query: &Query) -> bool {
    if query.order_by.is_some() {
        return true;
    }
    match query.body.as_ref() {
        SetExpr::Select(select) => {
            select.distinct.is_some()
                || select.having.is_some()
                || select.qualify.is_some()
                || !select.sort_by.is_empty()
                || !select.cluster_by.is_empty()
                || !select.distribute_by.is_empty()
                || group_by_present(&select.group_by)
        }
        SetExpr::Values(_) => false,
        _ => true,
    }
}

fn group_by_present(group_by: &GroupByExpr) -> bool {
    match group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(exprs, modifiers) => !exprs.is_empty() || !modifiers.is_empty(),
    }
}

/// Counts subquery depth, so casts inside a subquery are left to that query.
struct NeutralizeCasts {
    subquery_depth: usize,
}

impl VisitorMut for NeutralizeCasts {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.subquery_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.subquery_depth -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.subquery_depth == 0 && rewritten_literal(expr).is_some() {
            if let Expr::Cast { expr: operand, .. } = expr {
                let inner = (**operand).clone();
                **operand = Expr::Nested(Box::new(inner));
            }
        }
        ControlFlow::Continue(())
    }
}

/// Scale of an explicit `DECIMAL` or `NUMERIC` target that DataFusion plans as Decimal128 or
/// Decimal256. Returns `None` for every other type, including bare `DECIMAL`.
fn decimal_scale(data_type: &SqlDataType) -> Option<u8> {
    let info = match data_type {
        SqlDataType::Decimal(info) | SqlDataType::Numeric(info) => info,
        _ => return None,
    };
    let (precision, scale) = match info {
        ExactNumberInfo::Precision(precision) => (*precision, 0_i64),
        ExactNumberInfo::PrecisionAndScale(precision, scale) => (*precision, *scale),
        ExactNumberInfo::None => return None,
    };
    let precision = u8::try_from(precision).ok()?;
    let scale = u8::try_from(scale).ok()?;
    if precision == 0 || usize::from(precision) > MAX_DECIMAL_DIGITS || scale > precision {
        return None;
    }
    Some(scale)
}

/// Canonical `[-]int.frac` text for a plain decimal literal, or `None` when the literal must keep
/// DataFusion's existing path.
///
/// Accepts ASCII digits with at most one decimal point. The sign comes from unary `+` or `-`, a
/// leading `-` in the token, or both (which cancel). Exponents, hex and every other spelling are
/// rejected, as are digits past the exact bound described in the module docs.
fn plain_decimal_text(expr: &Expr, scale: u8) -> Option<String> {
    let (operand, unary_negative) = match expr {
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
        } => (inner.as_ref(), false),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => (inner.as_ref(), true),
        other => (other, false),
    };
    let token = number_token(operand)?;
    let (token_negative, digits) = match token.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, token.as_str()),
    };
    let (int_part, frac_part) = digits.split_once('.').unwrap_or((digits, ""));
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part
        .bytes()
        .chain(frac_part.bytes())
        .all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let int_digits = int_part.trim_start_matches('0');
    if int_digits.len() + usize::from(scale) > MAX_DECIMAL_DIGITS
        || frac_part.len() > MAX_DECIMAL_DIGITS
    {
        return None;
    }
    let negative = unary_negative != token_negative;
    let int_text = if int_digits.is_empty() {
        "0"
    } else {
        int_digits
    };
    let frac_text = if frac_part.is_empty() { "0" } else { frac_part };
    let sign = if negative { "-" } else { "" };
    Some(format!("{sign}{int_text}.{frac_text}"))
}

fn number_token(expr: &Expr) -> Option<&String> {
    match expr {
        Expr::Value(ValueWithSpan {
            value: Value::Number(token, false),
            ..
        }) => Some(token),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;

    use arrow_array::{Array, Decimal128Array, Decimal256Array};
    use arrow_schema::DataType as ArrowDataType;

    use super::*;
    use crate::WasmDataFusionEngine;

    /// Parses `sql` and applies the rewrite, returning the statement's canonical text.
    fn rewritten(sql: &str) -> String {
        let state = SessionContext::new().state();
        let dialect = state.config().options().sql_parser.dialect;
        let mut statement = state
            .sql_to_statement(sql, &dialect)
            .expect("test SQL should parse");
        rewrite_statement(&state, &mut statement);
        statement.to_string()
    }

    /// The canonical text of `sql` without any rewrite.
    fn parsed(sql: &str) -> String {
        let state = SessionContext::new().state();
        let dialect = state.config().options().sql_parser.dialect;
        state
            .sql_to_statement(sql, &dialect)
            .expect("test SQL should parse")
            .to_string()
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Runtime::new().expect("test runtime should construct")
    }

    fn decimal_text(column: &dyn Array, row: usize) -> String {
        if let Some(values) = column.as_any().downcast_ref::<Decimal128Array>() {
            return values.value_as_string(row);
        }
        if let Some(values) = column.as_any().downcast_ref::<Decimal256Array>() {
            return values.value_as_string(row);
        }
        panic!("expected a decimal column, found {}", column.data_type());
    }

    /// Runs `sql` through the engine and returns the first column's type and rendered values.
    async fn first_column(sql: &str) -> (ArrowDataType, Vec<Option<String>>) {
        let engine = WasmDataFusionEngine::new();
        let (schema, batches) = engine
            .sql_to_record_batches(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        let data_type = schema.field(0).data_type().clone();
        let mut values = Vec::new();
        for batch in &batches {
            let column = batch.column(0);
            for row in 0..column.len() {
                values.push((!column.is_null(row)).then(|| decimal_text(column.as_ref(), row)));
            }
        }
        (data_type, values)
    }

    /// Runs `sql` through the engine and returns only the first column's type, for non-decimal
    /// outputs whose values are not rendered here.
    async fn first_column_type(sql: &str) -> ArrowDataType {
        let (schema, _batches) = WasmDataFusionEngine::new()
            .sql_to_record_batches(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        schema.field(0).data_type().clone()
    }

    fn block_on<F: Future<Output = ()>>(future: F) {
        runtime().block_on(future);
    }

    #[test]
    fn reported_literal_plans_as_its_quoted_spelling() {
        assert_eq!(
            rewritten("SELECT CAST(-12345678901234567890.12 AS DECIMAL(24,2)) AS numeric_token"),
            parsed("SELECT CAST('-12345678901234567890.12' AS DECIMAL(24,2)) AS numeric_token"),
        );
    }

    #[test]
    fn plain_decimal_literals_become_their_quoted_spelling() {
        // Aliased, so the select item keeps its name and only the literal changes.
        for (sql, quoted) in [
            (
                "SELECT CAST(1.5 AS DECIMAL(10,2)) AS v",
                "SELECT CAST('1.5' AS DECIMAL(10,2)) AS v",
            ),
            (
                "SELECT CAST(+2.5 AS DECIMAL(10,1)) AS v",
                "SELECT CAST('2.5' AS DECIMAL(10,1)) AS v",
            ),
            (
                "SELECT CAST(-0.125 AS NUMERIC(10,2)) AS v",
                "SELECT CAST('-0.125' AS NUMERIC(10,2)) AS v",
            ),
            (
                "SELECT TRY_CAST(-1.5 AS DECIMAL(10,2)) AS v",
                "SELECT TRY_CAST('-1.5' AS DECIMAL(10,2)) AS v",
            ),
            (
                "SELECT 7::DECIMAL(10,2) AS v",
                "SELECT '7.0'::DECIMAL(10,2) AS v",
            ),
        ] {
            assert_eq!(rewritten(sql), parsed(quoted), "{sql}");
        }
    }

    #[test]
    fn unaliased_direct_cast_gets_the_name_datafusion_derives() {
        // The original cast is named by its literal, `Float64(1.5)`, so the rewrite keeps that
        // name as an explicit alias.
        assert_eq!(
            rewritten("SELECT CAST(1.5 AS DECIMAL(10,2))"),
            parsed("SELECT CAST('1.5' AS DECIMAL(10,2)) AS \"Float64(1.5)\"")
        );
    }

    #[test]
    fn everything_outside_the_exact_shape_keeps_its_statement() {
        let long_fraction = format!("SELECT CAST(0.{} AS DECIMAL(76,76))", "1".repeat(77));
        let long_integer = format!("SELECT CAST({}.5 AS DECIMAL(76,2))", "1".repeat(75));
        for sql in [
            // Uncast literals keep DataFusion's Float64 planning.
            "SELECT -12345678901234567890.12",
            // Casts to non-decimal types keep their numeric operand.
            "SELECT CAST(-12345678901234567890.12 AS DOUBLE)",
            // An exponent is not a plain decimal spelling.
            "SELECT CAST(1.5E+3 AS DECIMAL(10,2))",
            // A parameter stays a typed placeholder.
            "SELECT CAST($1 AS DECIMAL(24,2))",
            // A bare DECIMAL leaves its default scale to DataFusion.
            "SELECT CAST(1.5 AS DECIMAL)",
            // A precision above 76 is rejected by DataFusion itself.
            "SELECT CAST(1.5 AS DECIMAL(77,2))",
            // A parenthesized literal is an expression, not a literal.
            "SELECT CAST((1.5) AS DECIMAL(10,2))",
            // More fraction digits than the exact bound.
            long_fraction.as_str(),
            // More significant integer digits plus scale than the exact bound.
            long_integer.as_str(),
        ] {
            assert_eq!(rewritten(sql), parsed(sql), "{sql}");
        }
    }

    #[test]
    fn reported_literal_reads_back_every_digit() {
        block_on(async {
            let (data_type, values) =
                first_column("SELECT CAST(-12345678901234567890.12 AS DECIMAL(24,2)) AS v").await;
            assert_eq!(data_type, ArrowDataType::Decimal128(24, 2));
            assert_eq!(values, vec![Some("-12345678901234567890.12".to_string())]);
        });
    }

    #[test]
    fn decimal128_and_decimal256_targets_keep_exact_digits() {
        block_on(async {
            let (data_type, values) = first_column(
                "SELECT CAST(12345678901234567890123456789012345.67 AS DECIMAL(38,2)) AS v",
            )
            .await;
            assert_eq!(data_type, ArrowDataType::Decimal128(38, 2));
            assert_eq!(
                values,
                vec![Some("12345678901234567890123456789012345.67".to_string())]
            );

            let (data_type, values) = first_column(
                "SELECT CAST(-1234567890123456789012345678901234567890.125 AS DECIMAL(50,2)) AS v",
            )
            .await;
            assert_eq!(data_type, ArrowDataType::Decimal256(50, 2));
            assert_eq!(
                values,
                vec![Some(
                    "-1234567890123456789012345678901234567890.13".to_string()
                )]
            );
        });
    }

    #[test]
    fn rounding_is_half_away_from_zero_for_both_signs() {
        block_on(async {
            for (sql, expected) in [
                ("SELECT CAST(0.125 AS DECIMAL(10,2)) AS v", "0.13"),
                ("SELECT CAST(-0.125 AS DECIMAL(10,2)) AS v", "-0.13"),
                ("SELECT CAST(0.124 AS DECIMAL(10,2)) AS v", "0.12"),
                ("SELECT CAST(-0.124 AS DECIMAL(10,2)) AS v", "-0.12"),
            ] {
                let (_, values) = first_column(sql).await;
                assert_eq!(values, vec![Some(expected.to_string())], "{sql}");
            }
        });
    }

    #[test]
    fn overflow_errors_under_cast_and_nulls_under_try_cast() {
        block_on(async {
            let engine = WasmDataFusionEngine::new();
            let strict = engine
                .sql_to_record_batches("SELECT CAST(12345.5 AS DECIMAL(5,1)) AS v")
                .await;
            assert!(
                strict.is_err(),
                "strict CAST must reject an out-of-range value"
            );

            let (_, values) = first_column("SELECT TRY_CAST(12345.5 AS DECIMAL(5,1)) AS v").await;
            assert_eq!(values, vec![None]);
        });
    }

    #[test]
    fn uncast_and_float_cast_controls_keep_float64() {
        block_on(async {
            let data_type = first_column_type("SELECT -12345678901234567890.12 AS v").await;
            assert_eq!(data_type, ArrowDataType::Float64);

            let data_type =
                first_column_type("SELECT CAST(-12345678901234567890.12 AS DOUBLE) AS v").await;
            assert_eq!(data_type, ArrowDataType::Float64);
        });
    }

    fn field_names(schema: &arrow_schema::SchemaRef) -> Vec<String> {
        schema
            .fields()
            .iter()
            .map(|field| field.name().to_string())
            .collect()
    }

    /// Field names DataFusion derives for `sql` without this crate's rewrite.
    async fn baseline_field_names(sql: &str) -> Vec<String> {
        let frame = SessionContext::new()
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        field_names(frame.schema().inner())
    }

    /// Field names for `sql` through `plan_sql`, the path the engine plans with.
    async fn planned_field_names(sql: &str) -> Vec<String> {
        let frame = plan_sql(&SessionContext::new(), sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        field_names(frame.schema().inner())
    }

    /// Runs `sql` through the engine and renders every output cell as decimal text.
    async fn decimal_rows(sql: &str) -> Vec<Vec<Option<String>>> {
        let (_schema, batches) = WasmDataFusionEngine::new()
            .sql_to_record_batches(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                rows.push(
                    (0..batch.num_columns())
                        .map(|column| {
                            let array = batch.column(column);
                            (!array.is_null(row)).then(|| decimal_text(array.as_ref(), row))
                        })
                        .collect(),
                );
            }
        }
        rows
    }

    #[test]
    fn single_unaliased_cast_keeps_its_derived_field_name() {
        block_on(async {
            let sql = "SELECT CAST(7.0 AS DECIMAL(10,2))";
            assert_eq!(
                planned_field_names(sql).await,
                baseline_field_names(sql).await
            );
            assert_eq!(
                decimal_rows(sql).await,
                vec![vec![Some("7.00".to_string())]]
            );
        });
    }

    #[test]
    fn mixed_unaliased_casts_keep_distinct_field_names() {
        block_on(async {
            let sql = "SELECT CAST(7.0 AS DECIMAL(10,2)), CAST('7.0' AS DECIMAL(10,2))";
            assert_eq!(
                planned_field_names(sql).await,
                baseline_field_names(sql).await
            );
            assert_eq!(
                decimal_rows(sql).await,
                vec![vec![Some("7.00".to_string()), Some("7.00".to_string())]]
            );
        });
    }

    #[test]
    fn explicit_aliases_and_nested_selects_keep_their_field_names() {
        block_on(async {
            for sql in [
                "SELECT CAST(7.0 AS DECIMAL(10,2)) AS a, CAST('7.0' AS DECIMAL(10,2)) AS b",
                "SELECT CAST(7.0 AS DECIMAL(10,2)) + 1",
                "SELECT * FROM (SELECT CAST(7.0 AS DECIMAL(10,2)), CAST('7.0' AS DECIMAL(10,2))) AS s",
                "SELECT * FROM (SELECT CAST(7.0 AS DECIMAL(10,2)) UNION ALL SELECT CAST('7.0' AS DECIMAL(10,2))) AS s",
            ] {
                assert_eq!(
                    planned_field_names(sql).await,
                    baseline_field_names(sql).await,
                    "{sql}"
                );
            }
        });
    }

    #[test]
    fn decimal38_high_scale_rounds_and_overflows_like_quoted_values() {
        block_on(async {
            let (data_type, values) = first_column(
                "SELECT CAST(0.340282366920938463463374607431768211456 AS DECIMAL(38,38)) AS v",
            )
            .await;
            assert_eq!(data_type, ArrowDataType::Decimal128(38, 38));
            assert_eq!(
                values,
                vec![Some("0.34028236692093846346337460743176821146".to_string())]
            );

            let (_, values) = first_column(
                "SELECT TRY_CAST(3.40282366920938463463374607431768211456 AS DECIMAL(38,38)) AS v",
            )
            .await;
            assert_eq!(values, vec![None]);

            let strict = WasmDataFusionEngine::new()
                .sql_to_record_batches(
                    "SELECT CAST(3.40282366920938463463374607431768211456 AS DECIMAL(38,38)) AS v",
                )
                .await;
            assert!(
                strict.is_err(),
                "strict CAST must reject an out-of-range value"
            );
        });
    }

    #[test]
    fn maximum_digit_carry_stays_exact_for_both_signs() {
        block_on(async {
            let nines = "9".repeat(75);
            let (data_type, values) =
                first_column(&format!("SELECT CAST({nines}.5 AS DECIMAL(76,0)) AS v")).await;
            assert_eq!(data_type, ArrowDataType::Decimal256(76, 0));
            assert_eq!(values, vec![Some(format!("1{}", "0".repeat(75)))]);

            let (_, values) =
                first_column(&format!("SELECT CAST(-{nines}.5 AS DECIMAL(76,0)) AS v")).await;
            assert_eq!(values, vec![Some(format!("-1{}", "0".repeat(75)))]);
        });
    }

    /// Rows of `batches` as sorted display strings, so result sets compare regardless of order.
    fn sorted_rows(batches: &[arrow_array::RecordBatch]) -> Vec<Vec<String>> {
        let mut rows = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                rows.push(
                    (0..batch.num_columns())
                        .map(|column| {
                            datafusion::common::ScalarValue::try_from_array(
                                batch.column(column).as_ref(),
                                row,
                            )
                            .expect("column should yield a scalar")
                            .to_string()
                        })
                        .collect(),
                );
            }
        }
        rows.sort();
        rows
    }

    /// Rows of `sql` planned by DataFusion without this crate's rewrite.
    async fn original_rows(sql: &str) -> Vec<Vec<String>> {
        let ctx = SessionContext::new();
        let frame = ctx
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let batches = frame
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        sorted_rows(&batches)
    }

    /// Rows of `sql` planned through `plan_sql`, the path the engine uses.
    async fn planned_rows(sql: &str) -> Vec<Vec<String>> {
        let ctx = SessionContext::new();
        let frame = plan_sql(&ctx, sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let batches = frame
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        sorted_rows(&batches)
    }

    #[test]
    fn grouped_and_ordered_casts_keep_their_original_results() {
        block_on(async {
            let grouped = "SELECT x + CAST(7.0 AS DECIMAL(10,2)), COUNT(*) FROM (VALUES (1), (2)) AS t(x) GROUP BY x + CAST(7.0 AS DECIMAL(10,2))";
            let planned = planned_rows(grouped).await;
            assert_eq!(planned.len(), 2, "two groups: {planned:?}");
            assert_eq!(planned, original_rows(grouped).await, "{grouped}");

            for sql in [
                // ORDER BY and DISTINCT tie the projection to other expressions.
                "SELECT CAST(7.0 AS DECIMAL(10,2)) AS a FROM (VALUES (1), (2)) AS t(x) ORDER BY CAST(7.0 AS DECIMAL(10,2))",
                "SELECT DISTINCT CAST(7.0 AS DECIMAL(10,2)) AS a FROM (VALUES (1), (2)) AS t(x)",
                // A set operation is not a single projection, so its literals keep the original path.
                "SELECT CAST(7.0 AS DECIMAL(10,2)) AS a FROM (VALUES (1)) AS t(x) UNION ALL SELECT CAST('7.0' AS DECIMAL(10,2)) AS a FROM (VALUES (1)) AS u(y)",
                // A wide cast in a grouped block keeps the original path, a documented fallback.
                "SELECT CAST(-12345678901234567890.12 AS DECIMAL(24,2)) AS v, COUNT(*) FROM (VALUES (1)) AS t(x) GROUP BY x",
            ] {
                assert_eq!(planned_rows(sql).await, original_rows(sql).await, "{sql}");
            }
        });
    }

    /// Field names and data types of a planned frame, as text.
    fn frame_types(frame: &DataFrame) -> Vec<String> {
        frame
            .schema()
            .inner()
            .fields()
            .iter()
            .map(|field| format!("{}: {}", field.name(), field.data_type()))
            .collect()
    }

    /// Field names and data types of `sql` planned by DataFusion without this crate's rewrite.
    async fn original_types(sql: &str) -> Vec<String> {
        let ctx = SessionContext::new();
        let frame = ctx
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        frame_types(&frame)
    }

    /// Field names and data types of `sql` planned through `plan_sql`.
    async fn planned_types(sql: &str) -> Vec<String> {
        let frame = plan_sql(&SessionContext::new(), sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        frame_types(&frame)
    }

    #[test]
    fn parenthesized_union_distinct_matches_the_original_plan() {
        block_on(async {
            // The left branch is coupled to the set operation, so the whole statement keeps the
            // original plan. The parenthesized right branch must not be rewritten on its own, or
            // the two branches would produce distinct values and UNION would return two rows.
            let sql = "SELECT CAST(-12345678901234567890.12 AS DECIMAL(24,2)) AS v UNION (SELECT CAST(-12345678901234567890.12 AS DECIMAL(24,2)) AS v)";
            let original = original_rows(sql).await;
            assert_eq!(
                original.len(),
                1,
                "UNION DISTINCT keeps one row: {original:?}"
            );
            assert_eq!(planned_rows(sql).await, original, "{sql}");
            assert_eq!(
                planned_types(sql).await,
                vec!["v: Decimal128(24, 2)".to_string()],
                "{sql}"
            );
            assert_eq!(planned_types(sql).await, original_types(sql).await, "{sql}");
        });
    }

    #[test]
    fn reported_literal_also_plans_for_arrow_ipc_output() {
        block_on(async {
            let engine = WasmDataFusionEngine::new();
            let result = engine
                .sql_to_arrow_ipc_result(
                    "SELECT CAST(-12345678901234567890.12 AS DECIMAL(24,2)) AS v",
                )
                .await
                .expect("exact decimal cast should plan for Arrow IPC output");
            assert_eq!(result.row_count, 1);
        });
    }
}
