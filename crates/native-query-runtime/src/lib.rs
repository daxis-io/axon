//! Native reference runtime for trusted Delta + DataFusion execution.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use delta_runtime_support::{
    map_datafusion_error as map_shared_datafusion_error, map_delta_error, normalize_table_uri,
    run_on_runtime, snapshot_version_for_delta, snapshot_version_from_delta,
    table_uses_unknown_protocol_features, validate_snapshot_version,
};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::datafusion::common::tree_node::TreeNodeRecursion;
use deltalake::datafusion::common::{DataFusionError, TableReference};
use deltalake::datafusion::execution::context::SQLOptions;
use deltalake::datafusion::logical_expr::LogicalPlan;
use deltalake::datafusion::physical_plan::metrics::MetricsSet;
use deltalake::datafusion::physical_plan::{
    collect as collect_physical_plan, visit_execution_plan, ExecutionPlan, ExecutionPlanVisitor,
};
use deltalake::datafusion::prelude::SessionContext;
use deltalake::datafusion::sql::parser::{DFParser, Statement as ParsedStatement};
use deltalake::datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use deltalake::datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, Ident, LimitClause, ObjectName, Offset, OffsetRows, Query as SqlQuery,
    Select, SelectFlavor, SelectItem, SetExpr, Statement as SqlStatement, TableAlias, TableFactor,
    TableWithJoins, Value, WildcardAdditionalOptions,
};
use deltalake::kernel::{DataType, PrimitiveType, StructField};
use deltalake::table::{config::TablePropertiesExt, state::DeltaTableState};
use deltalake::{open_table, open_table_with_version, DeltaTable};
use query_contract::{
    CapabilityKey, CapabilityReport, CapabilityState, ExecutionTarget, QueryError, QueryErrorCode,
    QueryMetricsSummary, QueryRequest, QueryResultPage, MAX_QUERY_RESULT_PAGE_LIMIT,
};

mod managed_delta;
pub use managed_delta::{
    execute_managed_delta_fixture, execute_managed_delta_snapshots, managed_delta_fixture_response,
    ManagedDeltaFixtureRequest, ManagedDeltaFixtureResponse, ManagedDeltaFixtureResult,
    ManagedDeltaSnapshot, ManagedDeltaSnapshotsRequest, ManagedDeltaSnapshotsResult,
    ScopedS3Storage, MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION, MANAGED_DELTA_FIXTURE_SQL,
    MANAGED_DELTA_MAX_READ_BYTES,
};

pub const OWNER: &str = "Runtime / engine team";
pub const RESPONSIBILITY: &str = "Authoritative native execution path and fallback runtime.";
pub const DEFAULT_TABLE_NAME: &str = "axon_table";

pub fn runtime_target() -> ExecutionTarget {
    ExecutionTarget::Native
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeTableBootstrap {
    pub table_uri: String,
    pub version: i64,
    pub active_files: u64,
}

#[derive(Debug)]
pub struct NativeQueryResult {
    pub batches: Vec<RecordBatch>,
    pub explain_lines: Option<Vec<String>>,
    pub metrics: QueryMetricsSummary,
    pub capabilities: CapabilityReport,
}

pub fn bootstrap_table(table_uri: &str) -> Result<NativeTableBootstrap, QueryError> {
    let table_uri = table_uri.to_string();

    run_on_runtime(
        async move {
            let prepared = PreparedTable::load(&table_uri, None).await?;

            Ok(NativeTableBootstrap {
                table_uri: prepared.table_uri,
                version: prepared.version,
                active_files: prepared.active_files,
            })
        },
        "native query runtime thread panicked",
        runtime_target(),
    )
}

pub fn execute_query(request: QueryRequest) -> Result<NativeQueryResult, QueryError> {
    run_on_runtime(
        async move { execute_query_async(request).await },
        "native query runtime thread panicked",
        runtime_target(),
    )
}

async fn execute_query_async(request: QueryRequest) -> Result<NativeQueryResult, QueryError> {
    let operation_started_at = Instant::now();

    request.require_unparameterized(runtime_target())?;
    if request.sql.trim().is_empty() {
        return Err(QueryError::new(
            QueryErrorCode::InvalidRequest,
            "sql must not be empty",
            ExecutionTarget::Native,
        ));
    }

    validate_snapshot_version(request.snapshot_version, runtime_target())?;
    validate_native_runtime_limits(request.options.runtime_limits)?;
    validate_query_sql(&request.sql)?;
    let execution_sql = native_sql_with_result_page(&request.sql, request.options.result_page)?;

    let prepared = PreparedTable::load(&request.table_uri, request.snapshot_version).await?;
    let query = prepared
        .session
        .sql_with_options(execution_sql.as_ref(), read_only_sql_options())
        .await
        .map_err(map_datafusion_error)?;

    ensure_query_scans_only_registered_table(&query.clone().into_unoptimized_plan())?;

    let task_ctx = Arc::new(query.task_ctx());
    let physical_plan = query
        .create_physical_plan()
        .await
        .map_err(map_datafusion_error)?;
    let batches = collect_physical_plan(Arc::clone(&physical_plan), task_ctx)
        .await
        .map_err(map_datafusion_error)?;

    let explain_lines = if request.options.include_explain {
        Some(collect_explain_lines(&prepared.session, execution_sql.as_ref()).await?)
    } else {
        None
    };

    let metrics = if request.options.collect_metrics {
        collect_query_metrics(
            physical_plan.as_ref(),
            prepared.active_files,
            operation_started_at,
        )
        .map_err(map_datafusion_error)?
    } else {
        QueryMetricsSummary::default()
    };

    Ok(NativeQueryResult {
        batches,
        explain_lines,
        metrics,
        capabilities: prepared.capabilities,
    })
}

fn wall_clock_duration_ms(started_at: Instant) -> u64 {
    started_at.elapsed().as_millis().max(1) as u64
}

async fn collect_explain_lines(
    session: &SessionContext,
    sql: &str,
) -> Result<Vec<String>, QueryError> {
    let explain_sql = format!("EXPLAIN VERBOSE {sql}");
    let explain_batches = session
        .sql(&explain_sql)
        .await
        .map_err(map_datafusion_error)?
        .collect()
        .await
        .map_err(map_datafusion_error)?;

    Ok(
        deltalake::arrow::util::pretty::pretty_format_batches(&explain_batches)
            .map_err(map_arrow_error)?
            .to_string()
            .lines()
            .map(ToOwned::to_owned)
            .collect(),
    )
}

fn read_only_sql_options() -> SQLOptions {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
}

fn validate_native_runtime_limits(
    runtime_limits: Option<query_contract::QueryRuntimeLimits>,
) -> Result<(), QueryError> {
    if runtime_limits.is_some() {
        return Err(invalid_query_request(
            "native runtime does not support QueryRequest.options.runtime_limits; route bounded browser reads to a browser runtime",
        ));
    }

    Ok(())
}

fn native_sql_with_result_page(
    sql: &str,
    result_page: Option<QueryResultPage>,
) -> Result<Cow<'_, str>, QueryError> {
    let Some(result_page) = result_page else {
        return Ok(Cow::Borrowed(sql));
    };

    if result_page.limit == 0 {
        return Err(invalid_query_request(
            "native query result page limit must be at least 1",
        ));
    }
    if result_page.limit > MAX_QUERY_RESULT_PAGE_LIMIT {
        return Err(invalid_query_request(format!(
            "native query result page limit {} exceeds maximum {}",
            result_page.limit, MAX_QUERY_RESULT_PAGE_LIMIT
        )));
    }

    // The page is applied to the parsed statement and rendered back to SQL, so comments, trailing
    // semicolons and the user's own LIMIT cannot swallow or collide with the page clause.
    let mut statements = DFParser::parse_sql(sql).map_err(map_datafusion_error)?;
    if statements.len() != 1 {
        return Err(invalid_query_request(
            "native query result page requires exactly one SQL statement",
        ));
    }
    let ParsedStatement::Statement(statement) = statements
        .pop_front()
        .expect("statement length already checked")
    else {
        return Err(invalid_query_request(format!(
            "only read-only SELECT queries over {DEFAULT_TABLE_NAME} are supported"
        )));
    };
    let SqlStatement::Query(query) = *statement else {
        return Err(invalid_query_request(format!(
            "only read-only SELECT queries over {DEFAULT_TABLE_NAME} are supported"
        )));
    };

    Ok(Cow::Owned(
        SqlStatement::Query(Box::new(sql_query_with_result_page(*query, result_page))).to_string(),
    ))
}

fn sql_query_with_result_page(query: SqlQuery, result_page: QueryResultPage) -> SqlQuery {
    let mut query = if query.limit_clause.is_some() || query.fetch.is_some() {
        sql_result_page_derived_query(query)
    } else {
        query
    };
    query.limit_clause = Some(LimitClause::LimitOffset {
        limit: Some(sql_number(result_page.limit)),
        offset: Some(Offset {
            value: sql_number(result_page.offset),
            rows: OffsetRows::None,
        }),
        limit_by: Vec::new(),
    });
    query
}

// `SELECT * FROM (<query>) AS axon_result_page`, so the page applies after the query's own
// LIMIT, OFFSET or FETCH.
fn sql_result_page_derived_query(query: SqlQuery) -> SqlQuery {
    let select = Select {
        select_token: AttachedToken::empty(),
        optimizer_hint: None,
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection: vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())],
        exclude: None,
        into: None,
        from: vec![TableWithJoins {
            relation: TableFactor::Derived {
                lateral: false,
                subquery: Box::new(query),
                alias: Some(TableAlias {
                    explicit: true,
                    name: Ident::new("axon_result_page"),
                    columns: Vec::new(),
                }),
                sample: None,
            },
            joins: Vec::new(),
        }],
        lateral_views: Vec::new(),
        prewhere: None,
        selection: None,
        connect_by: Vec::new(),
        group_by: GroupByExpr::Expressions(Vec::new(), Vec::new()),
        cluster_by: Vec::new(),
        distribute_by: Vec::new(),
        sort_by: Vec::new(),
        having: None,
        named_window: Vec::new(),
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: SelectFlavor::Standard,
    };

    SqlQuery {
        with: None,
        body: Box::new(SetExpr::Select(Box::new(select))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

fn sql_number(value: u64) -> Expr {
    Expr::value(Value::Number(value.to_string(), false))
}

fn validate_query_sql(sql: &str) -> Result<(), QueryError> {
    let mut statements = DFParser::parse_sql(sql).map_err(map_datafusion_error)?;
    if statements.len() != 1 {
        return Err(invalid_query_request(format!(
            "sql must contain exactly one read-only query over {DEFAULT_TABLE_NAME}"
        )));
    }

    match statements
        .pop_front()
        .expect("statement length already checked")
    {
        ParsedStatement::Statement(statement) => match *statement {
            SqlStatement::Query(query) => validate_query_sources(&query, &HashSet::new()),
            _ => Err(invalid_query_request(format!(
                "only read-only SELECT queries over {DEFAULT_TABLE_NAME} are supported"
            ))),
        },
        _ => Err(invalid_query_request(format!(
            "only read-only SELECT queries over {DEFAULT_TABLE_NAME} are supported"
        ))),
    }
}

fn validate_query_sources(
    query: &SqlQuery,
    outer_scope: &HashSet<String>,
) -> Result<(), QueryError> {
    let mut scope = outer_scope.clone();

    if let Some(with) = &query.with {
        if with.recursive {
            return Err(invalid_query_request(format!(
                "recursive queries are not supported; only read-only SELECT queries over {DEFAULT_TABLE_NAME} are supported"
            )));
        }

        for cte in &with.cte_tables {
            scope.insert(normalize_name(&cte.alias.name.value));
        }

        for cte in &with.cte_tables {
            validate_query_sources(&cte.query, &scope)?;
        }
    }

    validate_set_expr_sources(&query.body, &scope)
}

fn validate_set_expr_sources(
    set_expr: &SetExpr,
    scope: &HashSet<String>,
) -> Result<(), QueryError> {
    match set_expr {
        SetExpr::Select(select) => {
            for table_with_joins in &select.from {
                validate_table_with_joins(table_with_joins, scope)?;
            }
            Ok(())
        }
        SetExpr::Query(query) => validate_query_sources(query, scope),
        SetExpr::SetOperation { left, right, .. } => {
            validate_set_expr_sources(left, scope)?;
            validate_set_expr_sources(right, scope)
        }
        _ => Err(invalid_query_request(format!(
            "only read-only SELECT queries over {DEFAULT_TABLE_NAME} are supported"
        ))),
    }
}

fn validate_table_with_joins(
    table_with_joins: &TableWithJoins,
    scope: &HashSet<String>,
) -> Result<(), QueryError> {
    validate_table_factor(&table_with_joins.relation, scope)?;
    for join in &table_with_joins.joins {
        validate_table_factor(&join.relation, scope)?;
    }
    Ok(())
}

fn validate_table_factor(
    table_factor: &TableFactor,
    scope: &HashSet<String>,
) -> Result<(), QueryError> {
    match table_factor {
        TableFactor::Table {
            name,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_hints,
            ..
        } => {
            let relation_name = object_name_to_relation_name(name).ok_or_else(|| {
                invalid_query_request(format!("query must read only from {DEFAULT_TABLE_NAME}"))
            })?;

            if args.is_some()
                || !with_hints.is_empty()
                || version.is_some()
                || *with_ordinality
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_hints.is_empty()
            {
                return Err(invalid_query_request(format!(
                    "query must read only from {DEFAULT_TABLE_NAME}"
                )));
            }

            if relation_name == DEFAULT_TABLE_NAME || scope.contains(&relation_name) {
                Ok(())
            } else {
                Err(invalid_query_request(format!(
                    "query must read only from {DEFAULT_TABLE_NAME}"
                )))
            }
        }
        TableFactor::Derived { subquery, .. } => validate_query_sources(subquery, scope),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => validate_table_with_joins(table_with_joins, scope),
        _ => Err(invalid_query_request(format!(
            "query must read only from {DEFAULT_TABLE_NAME}"
        ))),
    }
}

fn object_name_to_relation_name(name: &ObjectName) -> Option<String> {
    let [part] = name.0.as_slice() else {
        return None;
    };

    Some(normalize_name(&part.as_ident()?.value))
}

fn normalize_name(name: &str) -> String {
    name.to_ascii_lowercase()
}

fn ensure_query_scans_only_registered_table(plan: &LogicalPlan) -> Result<(), QueryError> {
    let expected_table = TableReference::bare(DEFAULT_TABLE_NAME);
    let mut saw_table_scan = false;
    let mut invalid_query = None;

    plan.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::TableScan(scan) => {
                saw_table_scan = true;
                if !scan.table_name.resolved_eq(&expected_table) {
                    invalid_query = Some(invalid_query_request(format!(
                        "query must read only from {DEFAULT_TABLE_NAME}"
                    )));
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            LogicalPlan::EmptyRelation(_) => {
                invalid_query = Some(invalid_query_request(format!(
                    "query must read only from {DEFAULT_TABLE_NAME}"
                )));
                return Ok(TreeNodeRecursion::Stop);
            }
            _ => {}
        }

        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(map_datafusion_error)?;

    if let Some(error) = invalid_query {
        return Err(error);
    }

    if saw_table_scan {
        Ok(())
    } else {
        Err(invalid_query_request(format!(
            "query must read from {DEFAULT_TABLE_NAME}"
        )))
    }
}

fn invalid_query_request(message: impl Into<String>) -> QueryError {
    QueryError::new(
        QueryErrorCode::InvalidRequest,
        message,
        ExecutionTarget::Native,
    )
}

struct PreparedTable {
    capabilities: CapabilityReport,
    active_files: u64,
    session: SessionContext,
    table_uri: String,
    version: i64,
}

impl PreparedTable {
    async fn load(table_uri: &str, snapshot_version: Option<i64>) -> Result<Self, QueryError> {
        let normalized_uri = normalize_table_uri(table_uri, runtime_target())?;
        let snapshot_version = snapshot_version_for_delta(snapshot_version, runtime_target())?;
        let table = match snapshot_version {
            Some(version) => open_table_with_version(normalized_uri.clone(), version)
                .await
                .map_err(|error| map_delta_error(error, runtime_target()))?,
            None => open_table(normalized_uri.clone())
                .await
                .map_err(|error| map_delta_error(error, runtime_target()))?,
        };
        Self::register(table, normalized_uri.to_string(), SessionContext::new()).await
    }

    async fn register(
        table: DeltaTable,
        table_uri: String,
        session: SessionContext,
    ) -> Result<Self, QueryError> {
        let snapshot = table
            .snapshot()
            .map_err(|error| map_delta_error(error, runtime_target()))?;
        let capability_analysis = analyze_table_capabilities(snapshot);
        ensure_supported_table_shape(&capability_analysis)?;

        table
            .update_datafusion_session(&session.state())
            .map_err(|error| map_delta_error(error, runtime_target()))?;
        let provider = table.table_provider().await.map_err(map_datafusion_error)?;
        session
            .register_table(DEFAULT_TABLE_NAME, provider)
            .map_err(map_datafusion_error)?;

        let active_files = snapshot.log_data().num_files() as u64;

        Ok(Self {
            capabilities: capability_analysis.report,
            active_files,
            session,
            table_uri,
            version: snapshot_version_from_delta(snapshot.version(), runtime_target())?,
        })
    }
}

struct CapabilityAnalysis {
    report: CapabilityReport,
    unsupported_capability: Option<CapabilityKey>,
}

fn analyze_table_capabilities(snapshot: &DeltaTableState) -> CapabilityAnalysis {
    let schema = snapshot.schema();
    let deletion_vectors_enabled = table_uses_deletion_vectors(snapshot);
    let change_data_feed_enabled = table_uses_change_data_feed(snapshot);
    let column_mapping_present = schema.fields().any(field_uses_column_mapping);
    let timestamp_ntz_present = schema.fields().any(field_uses_timestamp_ntz);
    let unknown_protocol_features_present = table_uses_unknown_protocol_features(snapshot);

    let mut report = CapabilityReport::from_pairs([
        (
            CapabilityKey::BrowserExternalMemory,
            CapabilityState::Unsupported,
        ),
        (CapabilityKey::ChangeDataFeed, CapabilityState::Unsupported),
        (CapabilityKey::ColumnMapping, CapabilityState::Unsupported),
        (CapabilityKey::DeletionVectors, CapabilityState::Unsupported),
        (
            CapabilityKey::MultiPartitionExecution,
            CapabilityState::Supported,
        ),
        (CapabilityKey::ProxyAccess, CapabilityState::Unsupported),
        (CapabilityKey::RangeReads, CapabilityState::Supported),
        (CapabilityKey::SignedUrlAccess, CapabilityState::Unsupported),
        (CapabilityKey::TimeTravel, CapabilityState::Supported),
        (CapabilityKey::TimestampNtz, CapabilityState::Unsupported),
        (
            CapabilityKey::UnknownProtocolFeatures,
            CapabilityState::Unsupported,
        ),
    ]);

    if change_data_feed_enabled {
        report.insert(CapabilityKey::ChangeDataFeed, CapabilityState::Experimental);
    }

    if column_mapping_present {
        report.insert(CapabilityKey::ColumnMapping, CapabilityState::Experimental);
    }

    if deletion_vectors_enabled {
        report.insert(
            CapabilityKey::DeletionVectors,
            CapabilityState::Experimental,
        );
    }

    if timestamp_ntz_present {
        report.insert(CapabilityKey::TimestampNtz, CapabilityState::Experimental);
    }

    let unsupported_capability = [
        (change_data_feed_enabled, CapabilityKey::ChangeDataFeed),
        (column_mapping_present, CapabilityKey::ColumnMapping),
        (deletion_vectors_enabled, CapabilityKey::DeletionVectors),
        (timestamp_ntz_present, CapabilityKey::TimestampNtz),
        (
            unknown_protocol_features_present,
            CapabilityKey::UnknownProtocolFeatures,
        ),
    ]
    .into_iter()
    .find_map(|(present, capability)| present.then_some(capability));

    CapabilityAnalysis {
        report,
        unsupported_capability,
    }
}

fn table_uses_change_data_feed(snapshot: &DeltaTableState) -> bool {
    if !snapshot.table_config().enable_change_data_feed() {
        return false;
    }

    let protocol = snapshot.protocol();
    if protocol.min_writer_version() == 7 {
        return protocol_has_writer_feature(protocol, "changeDataFeed");
    }

    protocol.min_writer_version() >= 4
}

fn table_uses_deletion_vectors(snapshot: &DeltaTableState) -> bool {
    if snapshot
        .log_data()
        .iter()
        .any(|file| file.deletion_vector_descriptor().is_some())
    {
        return true;
    }

    snapshot.table_config().enable_deletion_vectors == Some(true)
        && (protocol_has_reader_feature(snapshot.protocol(), "deletionVectors")
            || protocol_has_writer_feature(snapshot.protocol(), "deletionVectors"))
}

fn protocol_has_reader_feature(protocol: &deltalake::kernel::Protocol, feature_name: &str) -> bool {
    protocol.reader_features().is_some_and(|features| {
        features
            .iter()
            .any(|feature| feature.to_string() == feature_name)
    })
}

fn protocol_has_writer_feature(protocol: &deltalake::kernel::Protocol, feature_name: &str) -> bool {
    protocol.writer_features().is_some_and(|features| {
        features
            .iter()
            .any(|feature| feature.to_string() == feature_name)
    })
}

fn ensure_supported_table_shape(
    capability_analysis: &CapabilityAnalysis,
) -> Result<(), QueryError> {
    if let Some(capability) = capability_analysis.unsupported_capability {
        let state = capability_analysis
            .report
            .state(capability)
            .unwrap_or(CapabilityState::Unsupported);

        return Err(QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            format!(
                "table requires {:?} support, but Sprint 2 only allows capabilities marked supported; current state is {:?}",
                capability, state
            ),
            ExecutionTarget::Native,
        ));
    }

    Ok(())
}

fn field_uses_timestamp_ntz(field: &StructField) -> bool {
    data_type_uses_timestamp_ntz(&field.data_type)
}

fn data_type_uses_timestamp_ntz(data_type: &DataType) -> bool {
    match data_type {
        DataType::Primitive(PrimitiveType::TimestampNtz) => true,
        DataType::Array(array_type) => data_type_uses_timestamp_ntz(array_type.element_type()),
        DataType::Struct(struct_type) | DataType::Variant(struct_type) => {
            struct_type.fields().any(field_uses_timestamp_ntz)
        }
        DataType::Map(map_type) => {
            data_type_uses_timestamp_ntz(map_type.key_type())
                || data_type_uses_timestamp_ntz(map_type.value_type())
        }
        DataType::Primitive(_) => false,
    }
}

fn field_uses_column_mapping(field: &StructField) -> bool {
    field
        .metadata
        .keys()
        .any(|key| key.starts_with("delta.columnMapping."))
        || data_type_uses_column_mapping(&field.data_type)
}

fn data_type_uses_column_mapping(data_type: &DataType) -> bool {
    match data_type {
        DataType::Array(array_type) => data_type_uses_column_mapping(array_type.element_type()),
        DataType::Struct(struct_type) | DataType::Variant(struct_type) => {
            struct_type.fields().any(field_uses_column_mapping)
        }
        DataType::Map(map_type) => {
            data_type_uses_column_mapping(map_type.key_type())
                || data_type_uses_column_mapping(map_type.value_type())
        }
        DataType::Primitive(_) => false,
    }
}

#[derive(Default)]
struct ExecutionMetricCollector {
    bytes_scanned: u64,
    files_scanned: u64,
    files_pruned: u64,
    saw_bytes_scanned: bool,
    saw_files_scanned: bool,
    saw_files_pruned: bool,
}

impl ExecutionMetricCollector {
    fn record_metric(total: &mut u64, saw_metric: &mut bool, metrics: &MetricsSet, names: &[&str]) {
        if let Some(value) = metric_value(metrics, names) {
            *total += value;
            *saw_metric = true;
        }
    }
}

impl ExecutionPlanVisitor for ExecutionMetricCollector {
    type Error = DataFusionError;

    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> std::result::Result<bool, Self::Error> {
        let Some(metrics) = plan.metrics() else {
            return Ok(true);
        };

        Self::record_metric(
            &mut self.bytes_scanned,
            &mut self.saw_bytes_scanned,
            &metrics,
            &["bytes_scanned"],
        );
        Self::record_metric(
            &mut self.files_scanned,
            &mut self.saw_files_scanned,
            &metrics,
            &["count_files_scanned", "files_scanned"],
        );
        Self::record_metric(
            &mut self.files_pruned,
            &mut self.saw_files_pruned,
            &metrics,
            &["count_files_pruned", "files_pruned"],
        );

        Ok(true)
    }
}

fn collect_query_metrics(
    plan: &dyn ExecutionPlan,
    active_files: u64,
    operation_started_at: Instant,
) -> Result<QueryMetricsSummary, DataFusionError> {
    let mut collector = ExecutionMetricCollector::default();
    visit_execution_plan(plan, &mut collector)?;

    let files_touched = collector.files_scanned;
    let files_skipped = if collector.saw_files_pruned {
        collector.files_pruned
    } else {
        active_files.saturating_sub(files_touched.min(active_files))
    };

    Ok(QueryMetricsSummary {
        bytes_fetched: collector.bytes_scanned,
        duration_ms: wall_clock_duration_ms(operation_started_at),
        files_touched,
        files_skipped,
        prebootstrap_fail_open_count: None,
        prebootstrap_files_pruned: None,
        footer_reads_avoided: None,
        prebootstrap_candidate_files: None,
        row_groups_touched: 0,
        row_groups_skipped: 0,
        footer_reads: None,
        bootstrap_footer_range_reads: None,
        scan_footer_range_reads: None,
        scan_data_range_reads: None,
        duplicate_range_reads: None,
        coalesced_range_reads: None,
        coalesced_gap_bytes_fetched: None,
        scan_overfetch_bytes: None,
        footer_cache_hits: None,
        footer_cache_misses: None,
        footer_range_reads_avoided: None,
        footer_cache_degraded_identity_reads: None,
        identity_present_range_reads: None,
        identity_missing_range_reads: None,
        range_cache_hits: None,
        range_cache_misses: None,
        range_cache_bytes_reused: None,
        range_cache_bytes_stored: None,
        range_cache_validation_misses: None,
        range_cache_degraded_identity_reads: None,
        range_readahead_requests: None,
        range_readahead_bytes_fetched: None,
        range_readahead_bytes_used: None,
        range_readahead_wasted_bytes: None,
        descriptor_resolution_count: None,
        delta_log_manifest_list_count: None,
        delta_log_manifest_list_duration_ms: None,
        snapshot_resolve_count: None,
        snapshot_resolve_duration_ms: None,
        descriptor_cache_hit: None,
        session_reuse_count: None,
        opened_table_reuse_count: None,
        identity_refresh_count: None,
        access_envelope_refresh_count: None,
        rows_emitted: 0,
        snapshot_bootstrap_duration_ms: None,
        access_mode: None,
        arrow_ipc_bytes: None,
        arrow_ipc_chunk_count: None,
        preview_rows: None,
        preview_string_bytes: None,
        planning_duration_ms: None,
        arrow_ipc_encode_duration_ms: None,
        preview_duration_ms: None,
        coordinator_peak_staged_bytes: None,
        coordinator_staging_limit_bytes: None,
        cursor_peak_pending_encoded_bytes: None,
        cursor_peak_transport_chunk_bytes: None,
        ..QueryMetricsSummary::default()
    })
}

fn metric_value(metrics: &MetricsSet, names: &[&str]) -> Option<u64> {
    names.iter().find_map(|name| {
        metrics
            .sum_by_name(name)
            .map(|metric| metric.as_usize() as u64)
    })
}

fn map_arrow_error(error: deltalake::arrow::error::ArrowError) -> QueryError {
    QueryError::new(
        QueryErrorCode::ExecutionFailed,
        format!("failed to format arrow batches: {error}"),
        ExecutionTarget::Native,
    )
}

fn map_datafusion_error(error: DataFusionError) -> QueryError {
    map_shared_datafusion_error(error, runtime_target())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use delta_runtime_support::query_error_from_unavailable_snapshot_message;
    use deltalake::errors::DeltaTableError;

    #[test]
    fn permission_denied_object_store_errors_map_to_access_denied() {
        let error = delta_runtime_support::map_object_store_error(
            deltalake::ObjectStoreError::PermissionDenied {
                path: "_delta_log/00000000000000000000.json".to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "permission denied",
                )),
            },
            runtime_target(),
        );

        assert_eq!(error.code, QueryErrorCode::AccessDenied);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn invalid_table_locations_map_to_invalid_request() {
        let error = map_delta_error(
            DeltaTableError::InvalidTableLocation("bad gs uri".to_string()),
            runtime_target(),
        );

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn invalid_snapshot_versions_map_to_invalid_request() {
        let error = map_delta_error(DeltaTableError::InvalidVersion(42), runtime_target());

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn unavailable_snapshot_messages_map_to_invalid_request() {
        let error = query_error_from_unavailable_snapshot_message(
            "Generic delta kernel error: LogSegment end version 2 not the same as the specified end version 99",
            runtime_target(),
        )
        .expect("snapshot-version mismatch should be recognized");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
        assert!(error.message.contains("requested snapshot version"));
    }

    #[test]
    fn wall_clock_duration_ms_reports_elapsed_millis() {
        let started_at = Instant::now() - Duration::from_millis(25);

        assert!(wall_clock_duration_ms(started_at) >= 25);
    }

    #[test]
    fn not_found_execution_errors_map_to_object_store_protocol() {
        let error = map_datafusion_error(DataFusionError::Execution(
            "object store not found".to_string(),
        ));

        assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn schema_errors_containing_unauthorized_stay_invalid_request() {
        let error = map_datafusion_error(DataFusionError::SchemaError(
            Box::new(deltalake::datafusion::common::SchemaError::FieldNotFound {
                field: Box::new(deltalake::datafusion::common::Column::from_name(
                    "unauthorized",
                )),
                valid_fields: vec![],
            }),
            Box::new(None),
        ));

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn schema_errors_containing_404_stay_invalid_request() {
        let error = map_datafusion_error(DataFusionError::SchemaError(
            Box::new(deltalake::datafusion::common::SchemaError::FieldNotFound {
                field: Box::new(deltalake::datafusion::common::Column::from_name(
                    "404_status",
                )),
                valid_fields: vec![],
            }),
            Box::new(None),
        ));

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
    }
}
