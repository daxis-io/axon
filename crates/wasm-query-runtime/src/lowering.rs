use std::collections::{BTreeMap, BTreeSet};

use query_contract::QueryError;
use sqlparser::ast::{
    BinaryOperator as SqlBinaryOperator, Expr as SqlExpr, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, ObjectNamePart, OrderByKind, Query as SqlQuery, Select,
    SelectItem, TableFactor as SqlTableFactor, UnaryOperator as SqlUnaryOperator,
    Value as SqlValue,
};

use crate::{
    browser_scan_plan, execution_plan_error, expr_i64_literal, expr_named_column, normalize_name,
    object_name_to_relation_name, reverse_binary_operator, BootstrappedBrowserSnapshot,
    BrowserAggregateFunction, BrowserAggregateMeasure, BrowserAggregationPlan, BrowserComparisonOp,
    BrowserExecutionOutput, BrowserExecutionOutputKind, BrowserExecutionPlan,
    BrowserExecutionValueType, BrowserFilterExpr, BrowserParquetConvertedType,
    BrowserParquetLogicalType, BrowserParquetPhysicalType, BrowserPlannedQuery, BrowserScalarValue,
    BrowserSnapshotSchema, BrowserSortKey, PartitionPruningConstraints, PartitionValueConstraint,
    DEFAULT_TABLE_NAME,
};

#[derive(Clone, Debug)]
enum BrowserSourceBindings<'a> {
    BaseTable(&'a BrowserSnapshotSchema),
    Named(BTreeMap<String, String>),
}

impl BrowserSourceBindings<'_> {
    fn resolve_passthrough_expr(&self, expr: &SqlExpr) -> Option<String> {
        match self {
            Self::BaseTable(schema) => {
                let ident = crate::column_identifier(expr)?;
                base_column_key(schema, &ident.value, ident.quote_style.is_some())
            }
            Self::Named(bindings) => {
                passthrough_binding_name(expr).and_then(|name| bindings.get(&name).cloned())
            }
        }
    }
}

fn base_column_key(schema: &BrowserSnapshotSchema, name: &str, quoted: bool) -> Option<String> {
    let key = normalize_name(name);
    let mut matches = schema
        .fields
        .iter()
        .map(|field| &field.name)
        .chain(&schema.partition_columns)
        .filter(|column| column.eq_ignore_ascii_case(name));
    let mut peers = matches.clone();
    let first = peers.next()?;
    if peers.any(|other| other != first) {
        let exact = if quoted { name } else { &key };
        return matches.find(|column| column.as_str() == exact).cloned();
    }
    // Keep normalized plan keys for unique columns.
    (!quoted || first == name).then_some(key)
}

pub(super) fn lower_browser_execution_plan(
    query: &SqlQuery,
    snapshot: &BootstrappedBrowserSnapshot,
    planned: &BrowserPlannedQuery,
) -> Result<BrowserExecutionPlan, QueryError> {
    lower_browser_execution_plan_with_applied_partition_constraints(query, snapshot, planned, None)
}

pub(super) fn lower_browser_execution_plan_with_applied_partition_constraints(
    query: &SqlQuery,
    snapshot: &BootstrappedBrowserSnapshot,
    planned: &BrowserPlannedQuery,
    applied_partition_constraints: Option<PartitionPruningConstraints>,
) -> Result<BrowserExecutionPlan, QueryError> {
    let select = query
        .body
        .as_select()
        .ok_or_else(|| execution_plan_error("browser execution plans require a SELECT query"))?;
    let summary = snapshot.summarize()?;
    let source_bindings = lower_query_source_bindings(query, &summary.schema)?;
    let group_by_columns = lower_group_by_columns(select, &source_bindings)?;
    if select.having.is_some() {
        return Err(execution_plan_error(
            "HAVING is not supported in browser execution plans",
        ));
    }

    let (outputs, measures) = lower_select_outputs(select, &source_bindings, &summary.schema)?;
    validate_unique_execution_output_names(&outputs)?;
    let grouped_query = !group_by_columns.is_empty();
    let aggregate_query = grouped_query || !measures.is_empty();
    if aggregate_query {
        let grouped_columns = group_by_columns.iter().cloned().collect::<BTreeSet<_>>();
        for output in &outputs {
            if let BrowserExecutionOutputKind::Passthrough { source_column } = output.kind() {
                if !grouped_columns.contains(source_column) {
                    return Err(execution_plan_error(
                        "non-aggregate outputs must be grouped columns in browser execution plans",
                    ));
                }
            }
        }
    }

    let aggregation = aggregate_query.then(|| BrowserAggregationPlan {
        group_by_columns,
        measures,
    });
    // Use the same plan keys as the residual filter, including any physical case peers.
    let applied = applied_partition_constraints.map(|constraints| PartitionPruningConstraints {
        by_column: constraints
            .by_column
            .into_iter()
            .filter_map(|(name, constraint)| {
                base_column_key(&summary.schema, &name, true).map(|key| (key, constraint))
            })
            .collect(),
    });
    let filter = strip_applied_partition_filter(
        lower_execution_filter(select.selection.as_ref(), &source_bindings)?,
        applied.as_ref(),
    );
    let order_by = lower_order_by_keys(query, &outputs)?;
    let required_columns = lower_required_columns(filter.as_ref(), &outputs, aggregation.as_ref());

    Ok(BrowserExecutionPlan {
        table_uri: planned.table_uri.clone(),
        snapshot_version: planned.snapshot_version,
        scan: browser_scan_plan(snapshot, planned, required_columns)?,
        filter,
        outputs,
        aggregation,
        order_by,
        limit: planned.query_shape.limit,
        pruning: planned.pruning.clone(),
        footer_reads: snapshot.footer_reads(),
        range_read_metrics: snapshot.range_read_metrics().clone(),
        snapshot_bootstrap_duration_ms: snapshot.snapshot_bootstrap_duration_ms(),
        access_mode: snapshot.access_mode(),
    })
}

fn strip_applied_partition_filter(
    filter: Option<BrowserFilterExpr>,
    applied_partition_constraints: Option<&PartitionPruningConstraints>,
) -> Option<BrowserFilterExpr> {
    match (filter, applied_partition_constraints) {
        (Some(filter), Some(constraints)) => {
            strip_applied_partition_filter_expr(filter, constraints)
        }
        (filter, None) => filter,
        (None, Some(_)) => None,
    }
}

fn strip_applied_partition_filter_expr(
    filter: BrowserFilterExpr,
    constraints: &PartitionPruningConstraints,
) -> Option<BrowserFilterExpr> {
    if filter_matches_applied_partition_constraint(&filter, constraints) {
        return None;
    }

    match filter {
        BrowserFilterExpr::And { children } => {
            let mut retained_children = children
                .into_iter()
                .filter_map(|child| strip_applied_partition_filter_expr(child, constraints))
                .collect::<Vec<_>>();
            match retained_children.len() {
                0 => None,
                1 => retained_children.pop(),
                _ => Some(BrowserFilterExpr::And {
                    children: retained_children,
                }),
            }
        }
        other => Some(other),
    }
}

fn filter_matches_applied_partition_constraint(
    filter: &BrowserFilterExpr,
    constraints: &PartitionPruningConstraints,
) -> bool {
    match filter {
        BrowserFilterExpr::Compare {
            source_column,
            comparison: BrowserComparisonOp::Eq,
            literal,
        } => match constraints.by_column.get(source_column) {
            Some(PartitionValueConstraint::AllowedValues(values)) => {
                values.len() == 1 && values.contains(&browser_scalar_to_partition_literal(literal))
            }
            Some(PartitionValueConstraint::NotNull) | None => false,
        },
        BrowserFilterExpr::InList {
            source_column,
            literals,
        } => match constraints.by_column.get(source_column) {
            Some(PartitionValueConstraint::AllowedValues(values)) => {
                browser_scalars_to_partition_literals(literals) == *values
            }
            Some(PartitionValueConstraint::NotNull) | None => false,
        },
        BrowserFilterExpr::IsNull { source_column } => {
            matches!(
                constraints.by_column.get(source_column),
                Some(PartitionValueConstraint::AllowedValues(values))
                    if values == &BTreeSet::from([None])
            )
        }
        BrowserFilterExpr::IsNotNull { source_column } => matches!(
            constraints.by_column.get(source_column),
            Some(PartitionValueConstraint::NotNull)
        ),
        BrowserFilterExpr::And { .. } => false,
        BrowserFilterExpr::Compare { .. } => false,
    }
}

fn browser_scalars_to_partition_literals(
    literals: &[BrowserScalarValue],
) -> BTreeSet<Option<String>> {
    literals
        .iter()
        .map(browser_scalar_to_partition_literal)
        .collect()
}

fn browser_scalar_to_partition_literal(literal: &BrowserScalarValue) -> Option<String> {
    match literal {
        BrowserScalarValue::Int64(value) => Some(value.to_string()),
        BrowserScalarValue::String(value) => Some(value.clone()),
        BrowserScalarValue::Boolean(value) => Some(value.to_string()),
        BrowserScalarValue::Null => None,
    }
}

fn lower_query_source_bindings<'a>(
    query: &SqlQuery,
    schema: &'a BrowserSnapshotSchema,
) -> Result<BrowserSourceBindings<'a>, QueryError> {
    let mut cte_bindings = BTreeMap::new();
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            if !cte.alias.columns.is_empty() {
                return Err(execution_plan_error(
                    "CTE column lists are not supported in browser execution plans",
                ));
            }

            let bindings =
                lower_query_passthrough_bindings(schema, cte.query.as_ref(), &cte_bindings)?;
            cte_bindings.insert(crate::identifier_name(&cte.alias.name), bindings);
        }
    }

    let select = query
        .body
        .as_select()
        .ok_or_else(|| execution_plan_error("browser execution plans require a SELECT query"))?;
    let source = select.from.first().ok_or_else(|| {
        execution_plan_error("browser execution plans require a single source relation")
    })?;
    if !source.joins.is_empty() {
        return Err(execution_plan_error(
            "browser execution plans require a single source relation",
        ));
    }

    lower_table_factor_bindings(schema, &source.relation, &cte_bindings)
}

fn lower_table_factor_bindings<'a>(
    schema: &'a BrowserSnapshotSchema,
    table_factor: &SqlTableFactor,
    cte_bindings: &BTreeMap<String, BTreeMap<String, String>>,
) -> Result<BrowserSourceBindings<'a>, QueryError> {
    match table_factor {
        SqlTableFactor::Table { name, alias, .. } => {
            if alias
                .as_ref()
                .is_some_and(|alias| !alias.columns.is_empty())
            {
                return Err(execution_plan_error(
                    "table alias column lists are not supported in browser execution plans",
                ));
            }

            let relation_name = object_name_to_relation_name(name)
                .ok_or_else(|| execution_plan_error("query must read only from axon_table"))?;
            if let Some(bindings) = cte_bindings.get(&relation_name) {
                Ok(BrowserSourceBindings::Named(bindings.clone()))
            } else if relation_name == DEFAULT_TABLE_NAME {
                Ok(BrowserSourceBindings::BaseTable(schema))
            } else {
                Err(execution_plan_error("query must read only from axon_table"))
            }
        }
        SqlTableFactor::Derived {
            subquery, alias, ..
        } => {
            if alias
                .as_ref()
                .is_some_and(|alias| !alias.columns.is_empty())
            {
                return Err(execution_plan_error(
                    "derived-table alias column lists are not supported in browser execution plans",
                ));
            }

            Ok(BrowserSourceBindings::Named(
                lower_query_passthrough_bindings(schema, subquery.as_ref(), cte_bindings)?,
            ))
        }
        _ => Err(execution_plan_error("query must read only from axon_table")),
    }
}

fn lower_query_passthrough_bindings(
    schema: &BrowserSnapshotSchema,
    query: &SqlQuery,
    cte_bindings: &BTreeMap<String, BTreeMap<String, String>>,
) -> Result<BTreeMap<String, String>, QueryError> {
    if query.with.is_some() {
        return Err(execution_plan_error(
            "nested WITH is not supported in CTEs or derived tables in browser execution plans",
        ));
    }
    if query.order_by.is_some() || query.limit_clause.is_some() {
        return Err(execution_plan_error(
            "CTE and derived queries must remain pure passthrough projections in browser execution plans",
        ));
    }

    let select = query.body.as_select().ok_or_else(|| {
        execution_plan_error(
            "CTE and derived queries must remain pure passthrough projections in browser execution plans",
        )
    })?;
    if select.selection.is_some() {
        return Err(execution_plan_error(
            "WHERE inside a CTE or derived table is not supported in browser execution plans",
        ));
    }
    if select.having.is_some()
        || matches!(select.group_by, GroupByExpr::All(_))
        || matches!(&select.group_by, GroupByExpr::Expressions(expressions, _) if !expressions.is_empty())
    {
        return Err(execution_plan_error(
            "CTE and derived queries must remain pure passthrough projections in browser execution plans",
        ));
    }

    let source = select.from.first().ok_or_else(|| {
        execution_plan_error(
            "CTE and derived queries must remain pure passthrough projections in browser execution plans",
        )
    })?;
    if !source.joins.is_empty() {
        return Err(execution_plan_error(
            "CTE and derived queries must remain pure passthrough projections in browser execution plans",
        ));
    }

    let source_bindings = lower_table_factor_bindings(schema, &source.relation, cte_bindings)?;
    let mut bindings = BTreeMap::new();
    for select_item in &select.projection {
        let (output_name, source_column) =
            passthrough_output_binding(select_item, &source_bindings)?;
        if bindings.insert(output_name, source_column).is_some() {
            return Err(execution_plan_error(
                "duplicate output columns are not supported in browser execution plans",
            ));
        }
    }

    Ok(bindings)
}

fn passthrough_output_binding(
    select_item: &SelectItem,
    source_bindings: &BrowserSourceBindings<'_>,
) -> Result<(String, String), QueryError> {
    let resolve = |expr: &SqlExpr| {
        source_bindings.resolve_passthrough_expr(expr).ok_or_else(|| {
            if crate::column_identifier(expr).is_some_and(|ident| ident.quote_style.is_some()) {
                execution_plan_error("quoted projection columns require the exact spelling of a source column")
            } else {
                execution_plan_error("projection expressions must be unambiguous passthrough column references in browser execution plans")
            }
        })
    };
    match select_item {
        SelectItem::ExprWithAlias { expr, alias } => {
            let source_column = resolve(expr)?;
            Ok((normalize_name(&alias.value), source_column))
        }
        SelectItem::UnnamedExpr(expr) => {
            let source_column = resolve(expr)?;
            let output_name = passthrough_output_name(expr).ok_or_else(|| {
                execution_plan_error(
                    "projection expressions must be passthrough column references in browser execution plans",
                )
            })?;
            Ok((output_name, source_column))
        }
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => Err(execution_plan_error(
            "wildcard projections are not supported in browser execution plans",
        )),
    }
}

fn lower_group_by_columns(
    select: &Select,
    source_bindings: &BrowserSourceBindings<'_>,
) -> Result<Vec<String>, QueryError> {
    match &select.group_by {
        GroupByExpr::All(_) => Err(execution_plan_error(
            "GROUP BY ALL is not supported in browser execution plans",
        )),
        GroupByExpr::Expressions(expressions, _) => expressions
            .iter()
            .map(|expression| {
                source_bindings
                    .resolve_passthrough_expr(expression)
                    .ok_or_else(|| {
                        execution_plan_error(
                            "GROUP BY expressions must be passthrough column references in browser execution plans",
                        )
                    })
            })
            .collect(),
    }
}

fn lower_select_outputs(
    select: &Select,
    source_bindings: &BrowserSourceBindings<'_>,
    schema: &BrowserSnapshotSchema,
) -> Result<(Vec<BrowserExecutionOutput>, Vec<BrowserAggregateMeasure>), QueryError> {
    let mut outputs = Vec::new();
    let mut measures = Vec::new();

    for select_item in &select.projection {
        if let Some((output, measure)) =
            lower_aggregate_output(select_item, source_bindings, schema)?
        {
            outputs.push(output);
            measures.push(measure);
        } else {
            outputs.push(lower_passthrough_output(
                select_item,
                source_bindings,
                schema,
            )?);
        }
    }

    Ok((outputs, measures))
}

fn lower_aggregate_output(
    select_item: &SelectItem,
    source_bindings: &BrowserSourceBindings<'_>,
    schema: &BrowserSnapshotSchema,
) -> Result<Option<(BrowserExecutionOutput, BrowserAggregateMeasure)>, QueryError> {
    let (expr, output_name) = match select_item {
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(normalize_name(&alias.value))),
        SelectItem::UnnamedExpr(expr) => (expr, None),
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
            return Err(execution_plan_error(
                "wildcard projections are not supported in browser execution plans",
            ))
        }
    };

    let SqlExpr::Function(function) = expr else {
        return Ok(None);
    };
    let function_name = function
        .name
        .0
        .last()
        .and_then(ObjectNamePart::as_ident)
        .map(|ident| normalize_name(&ident.value))
        .ok_or_else(|| {
            execution_plan_error(
                "aggregate projections are not supported in browser execution plans",
            )
        })?;

    let aggregate_function = match function_name.as_str() {
        "avg" => {
            lower_single_column_aggregate(function, source_bindings, BrowserAggregateFunction::Avg)?
        }
        "array_agg" => lower_single_column_aggregate(
            function,
            source_bindings,
            BrowserAggregateFunction::ArrayAgg,
        )?,
        "bool_and" => lower_single_column_aggregate(
            function,
            source_bindings,
            BrowserAggregateFunction::BoolAnd,
        )?,
        "bool_or" => lower_single_column_aggregate(
            function,
            source_bindings,
            BrowserAggregateFunction::BoolOr,
        )?,
        "count" => lower_count_aggregate(function, source_bindings)?,
        "sum" => {
            lower_single_column_aggregate(function, source_bindings, BrowserAggregateFunction::Sum)?
        }
        "min" => {
            lower_single_column_aggregate(function, source_bindings, BrowserAggregateFunction::Min)?
        }
        "max" => {
            lower_single_column_aggregate(function, source_bindings, BrowserAggregateFunction::Max)?
        }
        _ => return Ok(None),
    };
    let output_name = output_name.ok_or_else(|| {
        execution_plan_error(
            "aggregate projections must use explicit aliases in browser execution plans",
        )
    })?;

    let measure = BrowserAggregateMeasure {
        output_name: output_name.clone(),
        function: aggregate_function.0,
        source_column: aggregate_function.1.clone(),
    };
    let output = BrowserExecutionOutput {
        output_name,
        kind: BrowserExecutionOutputKind::Aggregate {
            function: measure.function.clone(),
            source_column: measure.source_column.clone(),
        },
        value_type: aggregate_output_value_type(schema, &measure),
    };

    Ok(Some((output, measure)))
}

fn lower_count_aggregate(
    function: &sqlparser::ast::Function,
    source_bindings: &BrowserSourceBindings<'_>,
) -> Result<(BrowserAggregateFunction, Option<String>), QueryError> {
    validate_supported_aggregate_function(function)?;
    let args = single_function_argument(function)?;
    match args {
        FunctionArgExpr::Wildcard => Ok((BrowserAggregateFunction::CountStar, None)),
        FunctionArgExpr::Expr(expr) => {
            let source_column = source_bindings.resolve_passthrough_expr(expr).ok_or_else(|| {
                execution_plan_error(
                    "aggregate arguments must be passthrough column references in browser execution plans",
                )
            })?;
            Ok((BrowserAggregateFunction::Count, Some(source_column)))
        }
        FunctionArgExpr::QualifiedWildcard(_) => Err(execution_plan_error(
            "qualified wildcard aggregates are not supported in browser execution plans",
        )),
    }
}

fn lower_single_column_aggregate(
    function: &sqlparser::ast::Function,
    source_bindings: &BrowserSourceBindings<'_>,
    aggregate_function: BrowserAggregateFunction,
) -> Result<(BrowserAggregateFunction, Option<String>), QueryError> {
    validate_supported_aggregate_function(function)?;
    let FunctionArgExpr::Expr(expr) = single_function_argument(function)? else {
        return Err(execution_plan_error(
            "aggregate arguments must be passthrough column references in browser execution plans",
        ));
    };
    let source_column = source_bindings
        .resolve_passthrough_expr(expr)
        .ok_or_else(|| {
            execution_plan_error(
                "aggregate arguments must be passthrough column references in browser execution plans",
            )
        })?;

    Ok((aggregate_function, Some(source_column)))
}

fn validate_supported_aggregate_function(
    function: &sqlparser::ast::Function,
) -> Result<(), QueryError> {
    if function.uses_odbc_syntax
        || !matches!(function.parameters, FunctionArguments::None)
        || function.filter.is_some()
        || function.null_treatment.is_some()
        || function.over.is_some()
        || !function.within_group.is_empty()
    {
        return Err(execution_plan_error(
            "aggregate function form is not supported in browser execution plans",
        ));
    }

    let FunctionArguments::List(arguments) = &function.args else {
        return Err(execution_plan_error(
            "aggregate function form is not supported in browser execution plans",
        ));
    };
    if arguments.duplicate_treatment.is_some() || !arguments.clauses.is_empty() {
        return Err(execution_plan_error(
            "aggregate function form is not supported in browser execution plans",
        ));
    }

    Ok(())
}

fn single_function_argument(
    function: &sqlparser::ast::Function,
) -> Result<&FunctionArgExpr, QueryError> {
    let FunctionArguments::List(arguments) = &function.args else {
        return Err(execution_plan_error(
            "aggregate function form is not supported in browser execution plans",
        ));
    };
    let [argument] = arguments.args.as_slice() else {
        return Err(execution_plan_error(
            "aggregate functions must take exactly one argument in browser execution plans",
        ));
    };

    match argument {
        FunctionArg::Named { arg, .. }
        | FunctionArg::ExprNamed { arg, .. }
        | FunctionArg::Unnamed(arg) => Ok(arg),
    }
}

fn lower_passthrough_output(
    select_item: &SelectItem,
    source_bindings: &BrowserSourceBindings<'_>,
    schema: &BrowserSnapshotSchema,
) -> Result<BrowserExecutionOutput, QueryError> {
    let (output_name, source_column) = passthrough_output_binding(select_item, source_bindings)?;
    let value_type = execution_value_type_for_source_column(schema, &source_column);
    Ok(BrowserExecutionOutput {
        output_name,
        kind: BrowserExecutionOutputKind::Passthrough { source_column },
        value_type,
    })
}

fn aggregate_output_value_type(
    schema: &BrowserSnapshotSchema,
    measure: &BrowserAggregateMeasure,
) -> Option<BrowserExecutionValueType> {
    match measure.function() {
        BrowserAggregateFunction::Count
        | BrowserAggregateFunction::CountStar
        | BrowserAggregateFunction::Sum
        | BrowserAggregateFunction::Avg => Some(BrowserExecutionValueType::Int64),
        BrowserAggregateFunction::Min | BrowserAggregateFunction::Max => {
            measure.source_column().and_then(|source_column| {
                execution_value_type_for_source_column(schema, source_column)
            })
        }
        BrowserAggregateFunction::ArrayAgg
        | BrowserAggregateFunction::BoolAnd
        | BrowserAggregateFunction::BoolOr => None,
    }
}

fn execution_value_type_for_source_column(
    schema: &BrowserSnapshotSchema,
    source_column: &str,
) -> Option<BrowserExecutionValueType> {
    let field = schema
        .fields
        .iter()
        .find(|field| field.name == source_column);
    if let Some(field) = field {
        return execution_value_type_for_field(field);
    }
    if let Some(partition_type) = schema
        .partition_column_types
        .get(source_column)
        .or_else(|| {
            schema
                .partition_column_types
                .iter()
                .find_map(|(name, ty)| name.eq_ignore_ascii_case(source_column).then_some(ty))
        })
    {
        return match partition_type {
            query_contract::PartitionColumnType::String => Some(BrowserExecutionValueType::String),
            query_contract::PartitionColumnType::Boolean => {
                Some(BrowserExecutionValueType::Boolean)
            }
            query_contract::PartitionColumnType::Int64 => Some(BrowserExecutionValueType::Int64),
            query_contract::PartitionColumnType::Unsupported => None,
        };
    }

    schema
        .fields
        .iter()
        .find(|field| field.name.eq_ignore_ascii_case(source_column))
        .and_then(execution_value_type_for_field)
}

fn execution_value_type_for_field(
    field: &crate::BrowserParquetField,
) -> Option<BrowserExecutionValueType> {
    match field.physical_type {
        BrowserParquetPhysicalType::Boolean => Some(BrowserExecutionValueType::Boolean),
        BrowserParquetPhysicalType::Int32 | BrowserParquetPhysicalType::Int64 => {
            if field.converted_type == Some(BrowserParquetConvertedType::Decimal)
                || matches!(
                    field.logical_type,
                    Some(BrowserParquetLogicalType::Decimal { .. })
                )
            {
                None
            } else {
                Some(BrowserExecutionValueType::Int64)
            }
        }
        BrowserParquetPhysicalType::ByteArray | BrowserParquetPhysicalType::FixedLenByteArray => {
            match (&field.logical_type, &field.converted_type) {
                (Some(BrowserParquetLogicalType::String), _)
                | (_, Some(BrowserParquetConvertedType::Utf8)) => {
                    Some(BrowserExecutionValueType::String)
                }
                _ => None,
            }
        }
        BrowserParquetPhysicalType::Int96
        | BrowserParquetPhysicalType::Float
        | BrowserParquetPhysicalType::Double => None,
    }
}

fn passthrough_output_name(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Nested(expr) => passthrough_output_name(expr),
        SqlExpr::Identifier(ident) => Some(normalize_name(&ident.value)),
        SqlExpr::CompoundIdentifier(parts) => Some(normalize_name(&parts.last()?.value)),
        _ => None,
    }
}

fn passthrough_binding_name(expr: &SqlExpr) -> Option<String> {
    passthrough_output_name(expr)
}

fn lower_order_by_keys(
    query: &SqlQuery,
    outputs: &[BrowserExecutionOutput],
) -> Result<Vec<BrowserSortKey>, QueryError> {
    let output_names = outputs
        .iter()
        .map(|output| output.output_name.clone())
        .collect::<BTreeSet<_>>();
    let Some(order_by) = &query.order_by else {
        return Ok(Vec::new());
    };
    let OrderByKind::Expressions(expressions) = &order_by.kind else {
        return Err(execution_plan_error(
            "ORDER BY expressions are not supported in browser execution plans",
        ));
    };

    expressions
        .iter()
        .map(|expression| {
            if expression.with_fill.is_some() || expression.options.nulls_first.is_some() {
                return Err(execution_plan_error(
                    "ORDER BY options are not supported in browser execution plans",
                ));
            }

            let output_name =
                expr_named_column(&expression.expr, &output_names).ok_or_else(|| {
                    execution_plan_error(
                        "ORDER BY expressions must reference projected output columns in browser execution plans",
                    )
                })?;
            Ok(BrowserSortKey {
                output_name,
                descending: expression.options.asc == Some(false),
            })
        })
        .collect()
}

fn lower_execution_filter(
    selection: Option<&SqlExpr>,
    source_bindings: &BrowserSourceBindings<'_>,
) -> Result<Option<BrowserFilterExpr>, QueryError> {
    selection
        .map(|expr| lower_execution_filter_expr(expr, source_bindings))
        .transpose()
}

fn lower_execution_filter_expr(
    expr: &SqlExpr,
    source_bindings: &BrowserSourceBindings<'_>,
) -> Result<BrowserFilterExpr, QueryError> {
    match expr {
        SqlExpr::Nested(expr) => lower_execution_filter_expr(expr, source_bindings),
        SqlExpr::BinaryOp { left, op, right } if *op == SqlBinaryOperator::And => {
            let mut children = Vec::new();
            push_filter_child(
                &mut children,
                lower_execution_filter_expr(left, source_bindings)?,
            );
            push_filter_child(
                &mut children,
                lower_execution_filter_expr(right, source_bindings)?,
            );
            Ok(BrowserFilterExpr::And { children })
        }
        SqlExpr::InList {
            expr,
            list,
            negated,
        } if !negated => {
            let source_column = source_bindings
                .resolve_passthrough_expr(expr)
                .ok_or_else(where_filter_error)?;
            let literals = list
                .iter()
                .map(|item| expr_non_null_scalar_value(item).ok_or_else(where_filter_error))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(BrowserFilterExpr::InList {
                source_column,
                literals,
            })
        }
        SqlExpr::IsNull(expr) => Ok(BrowserFilterExpr::IsNull {
            source_column: source_bindings
                .resolve_passthrough_expr(expr)
                .ok_or_else(where_filter_error)?,
        }),
        SqlExpr::IsNotNull(expr) => Ok(BrowserFilterExpr::IsNotNull {
            source_column: source_bindings
                .resolve_passthrough_expr(expr)
                .ok_or_else(where_filter_error)?,
        }),
        SqlExpr::BinaryOp { left, op, right } => {
            lower_compare_filter(left, op, right, source_bindings).ok_or_else(where_filter_error)
        }
        _ => Err(where_filter_error()),
    }
}

fn push_filter_child(children: &mut Vec<BrowserFilterExpr>, child: BrowserFilterExpr) {
    match child {
        BrowserFilterExpr::And { children: nested } => children.extend(nested),
        other => children.push(other),
    }
}

fn lower_compare_filter(
    left: &SqlExpr,
    op: &SqlBinaryOperator,
    right: &SqlExpr,
    source_bindings: &BrowserSourceBindings<'_>,
) -> Option<BrowserFilterExpr> {
    if let Some(source_column) = source_bindings.resolve_passthrough_expr(left) {
        let literal = expr_non_null_scalar_value(right)?;
        let comparison = browser_comparison_op(op)?;
        return Some(BrowserFilterExpr::Compare {
            source_column,
            comparison,
            literal,
        });
    }

    let source_column = source_bindings.resolve_passthrough_expr(right)?;
    let literal = expr_non_null_scalar_value(left)?;
    let reversed = reverse_binary_operator(op)?;
    let comparison = browser_comparison_op(&reversed)?;
    Some(BrowserFilterExpr::Compare {
        source_column,
        comparison,
        literal,
    })
}

fn browser_comparison_op(op: &SqlBinaryOperator) -> Option<BrowserComparisonOp> {
    Some(match op {
        SqlBinaryOperator::Eq => BrowserComparisonOp::Eq,
        SqlBinaryOperator::Gt => BrowserComparisonOp::Gt,
        SqlBinaryOperator::GtEq => BrowserComparisonOp::Gte,
        SqlBinaryOperator::Lt => BrowserComparisonOp::Lt,
        SqlBinaryOperator::LtEq => BrowserComparisonOp::Lte,
        _ => return None,
    })
}

fn expr_scalar_value(expr: &SqlExpr) -> Option<BrowserScalarValue> {
    match expr {
        SqlExpr::Nested(expr) => expr_scalar_value(expr),
        SqlExpr::UnaryOp { op, expr } => match op {
            SqlUnaryOperator::Plus => Some(BrowserScalarValue::Int64(expr_i64_literal(expr)?)),
            SqlUnaryOperator::Minus => Some(BrowserScalarValue::Int64(
                expr_i64_literal(expr)?.checked_neg()?,
            )),
            _ => None,
        },
        SqlExpr::Value(value) => {
            if let Some(string) = value.value.clone().into_string() {
                return Some(BrowserScalarValue::String(string));
            }

            match &value.value {
                SqlValue::Number(number, _) => {
                    number.parse::<i64>().ok().map(BrowserScalarValue::Int64)
                }
                SqlValue::Boolean(value) => Some(BrowserScalarValue::Boolean(*value)),
                SqlValue::Null => Some(BrowserScalarValue::Null),
                _ => None,
            }
        }
        _ => None,
    }
}

fn expr_non_null_scalar_value(expr: &SqlExpr) -> Option<BrowserScalarValue> {
    match expr_scalar_value(expr)? {
        BrowserScalarValue::Null => None,
        value => Some(value),
    }
}

fn lower_required_columns(
    filter: Option<&BrowserFilterExpr>,
    outputs: &[BrowserExecutionOutput],
    aggregation: Option<&BrowserAggregationPlan>,
) -> Vec<String> {
    let mut required_columns = BTreeSet::new();

    if let Some(filter) = filter {
        collect_required_filter_columns(filter, &mut required_columns);
    }

    for output in outputs {
        match output.kind() {
            BrowserExecutionOutputKind::Passthrough { source_column } => {
                required_columns.insert(source_column.clone());
            }
            BrowserExecutionOutputKind::Aggregate { source_column, .. } => {
                if let Some(source_column) = source_column {
                    required_columns.insert(source_column.clone());
                }
            }
        }
    }

    if let Some(aggregation) = aggregation {
        required_columns.extend(aggregation.group_by_columns.iter().cloned());
        for measure in &aggregation.measures {
            if let Some(source_column) = &measure.source_column {
                required_columns.insert(source_column.clone());
            }
        }
    }

    required_columns.into_iter().collect()
}

fn collect_required_filter_columns(
    filter: &BrowserFilterExpr,
    required_columns: &mut BTreeSet<String>,
) {
    match filter {
        BrowserFilterExpr::And { children } => {
            for child in children {
                collect_required_filter_columns(child, required_columns);
            }
        }
        BrowserFilterExpr::Compare { source_column, .. }
        | BrowserFilterExpr::InList { source_column, .. }
        | BrowserFilterExpr::IsNull { source_column }
        | BrowserFilterExpr::IsNotNull { source_column } => {
            required_columns.insert(source_column.clone());
        }
    }
}

fn where_filter_error() -> QueryError {
    execution_plan_error("WHERE filters must be lowerable into browser execution plans")
}

fn validate_unique_execution_output_names(
    outputs: &[BrowserExecutionOutput],
) -> Result<(), QueryError> {
    let mut seen = BTreeSet::new();
    let mut duplicates = BTreeSet::new();

    for output in outputs {
        if !seen.insert(output.output_name.clone()) {
            duplicates.insert(output.output_name.clone());
        }
    }

    if duplicates.is_empty() {
        return Ok(());
    }

    Err(execution_plan_error(format!(
        "duplicate output columns are not supported in browser execution plans [{}]",
        duplicates
            .iter()
            .map(|name| format!("'{name}'"))
            .collect::<Vec<_>>()
            .join(", ")
    )))
}
