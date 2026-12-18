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
//! - parameters and literals wrapped in parentheses or other expressions.

use std::ops::ControlFlow;

use datafusion::error::Result as DataFusionResult;
use datafusion::prelude::{DataFrame, SQLOptions, SessionContext};
use datafusion::sql::parser::{CopyToSource, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{
    DataType as SqlDataType, ExactNumberInfo, Expr, UnaryOperator, Value, ValueWithSpan, VisitMut,
    VisitorMut,
};

/// Largest decimal precision DataFusion plans, as Decimal256. It is also the digit budget for
/// Arrow's exact string parser: at most 76 digits keep every intermediate value below 10^76,
/// which fits in i256, so its integer and fraction arithmetic cannot wrap.
const MAX_DECIMAL_DIGITS: usize = 76;

/// Plans `sql` the way `SessionContext::sql` does, with exact DECIMAL-cast literals rewritten.
pub(crate) async fn plan_sql(ctx: &SessionContext, sql: &str) -> DataFusionResult<DataFrame> {
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let mut statement = state.sql_to_statement(sql, &dialect)?;
    rewrite_statement(&mut statement);
    let plan = state.statement_to_plan(statement).await?;
    SQLOptions::new().verify_plan(&plan)?;
    ctx.execute_logical_plan(plan).await
}

fn rewrite_statement(statement: &mut DfStatement) {
    match statement {
        DfStatement::Statement(inner) => {
            let _ = inner.visit(&mut ExactDecimalCasts);
        }
        DfStatement::Explain(explain) => rewrite_statement(&mut explain.statement),
        DfStatement::CopyTo(copy) => {
            if let CopyToSource::Query(query) = &mut copy.source {
                let _ = query.visit(&mut ExactDecimalCasts);
            }
        }
        DfStatement::CreateExternalTable(_) | DfStatement::Reset(_) => {}
    }
}

/// Rewrites exact DECIMAL-cast literals in place. The visitor runs after a node's children, so
/// the cast sees its operand in final form.
struct ExactDecimalCasts;

impl VisitorMut for ExactDecimalCasts {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Cast {
            data_type,
            expr: operand,
            array,
            format,
            ..
        } = expr
        {
            if !*array && format.is_none() {
                let text = match decimal_scale(data_type) {
                    Some(scale) => plain_decimal_text(operand, scale),
                    None => None,
                };
                if let Some(text) = text {
                    **operand = Expr::Value(Value::SingleQuotedString(text).with_empty_span());
                }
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
            value: Value::Number(token, _),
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
        rewrite_statement(&mut statement);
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
        for (sql, quoted) in [
            (
                "SELECT CAST(1.5 AS DECIMAL(10,2))",
                "SELECT CAST('1.5' AS DECIMAL(10,2))",
            ),
            (
                "SELECT CAST(+2.5 AS DECIMAL(10,1))",
                "SELECT CAST('2.5' AS DECIMAL(10,1))",
            ),
            (
                "SELECT CAST(-0.125 AS NUMERIC(10,2))",
                "SELECT CAST('-0.125' AS NUMERIC(10,2))",
            ),
            (
                "SELECT TRY_CAST(-1.5 AS DECIMAL(10,2))",
                "SELECT TRY_CAST('-1.5' AS DECIMAL(10,2))",
            ),
            ("SELECT 7::DECIMAL(10,2)", "SELECT '7.0'::DECIMAL(10,2)"),
        ] {
            assert_eq!(rewritten(sql), parsed(quoted), "{sql}");
        }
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
