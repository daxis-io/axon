#![cfg(target_arch = "wasm32")]

use std::io::Cursor;

use arrow_array::{cast::AsArray, RecordBatch};
use arrow_ipc::reader::StreamReader;
use query_contract::{CapabilityKey, CapabilityState, FallbackReason, QueryError, QueryErrorCode};
use wasm_bindgen_test::wasm_bindgen_test;

#[wasm_bindgen_test]
fn datafusion_session_context_constructs_in_wasm() {
    let engine = wasm_datafusion_poc::WasmDataFusionEngine::new();
    let marker = wasm_datafusion_poc::datafusion_compile_marker();

    assert_eq!(marker.table_name, "t");
    assert!(marker.datafusion_version.starts_with("55."));
    assert_eq!(
        engine.memory_metrics().limit_bytes,
        wasm_datafusion_poc::DEFAULT_BROWSER_DATAFUSION_MEMORY_POOL_BYTES as u64
    );
}

#[wasm_bindgen_test]
async fn datafusion_queries_record_batches_in_wasm() {
    let batch =
        wasm_datafusion_poc::synthetic_record_batch().expect("synthetic batch should construct");
    let result = wasm_datafusion_poc::query_record_batch(wasm_datafusion_poc::SMOKE_SQL, batch)
        .await
        .expect("DataFusion query should run in wasm");

    assert_eq!(result.row_count, 2);
    assert_eq!(result.column_names, vec!["id", "value"]);
}

#[wasm_bindgen_test]
async fn wasm_bindgen_export_returns_arrow_ipc_for_synthetic_query() {
    let ipc = wasm_datafusion_poc::run_datafusion_smoke_query()
        .await
        .expect("wasm export should return Arrow IPC");
    let decoded = decode_ipc(&ipc);

    assert_eq!(decoded.schema().field(0).name(), "id");
    assert_eq!(decoded.schema().field(1).name(), "value");
    assert_eq!(decoded.num_rows(), 2);
    assert_eq!(int32_values(&decoded, 0), vec![2, 3]);
    assert_eq!(int32_values(&decoded, 1), vec![12, 25]);
}

// A set operation plans one output partition per input even at `target_partitions = 1`, and
// DataFusion merges unordered partitions by spawning one task per partition onto a Tokio runtime.
// wasm32-unknown-unknown has none, so running such a plan aborts the whole module. The engine has
// to refuse it instead. The union sits in an expression subquery because that is the one place the
// session's SQL scope lets a set operation through.
//
// The union feeds the probe side of the semi join, so the plan root itself has two partitions.
const MULTI_PARTITION_ROOT_SQL: &str =
    "SELECT id FROM t WHERE id IN (SELECT id FROM t UNION ALL SELECT id FROM t)";
// The session pages every statement, and a limit needs one partition, so here the merge is planned
// as a CoalescePartitionsExec inside the plan.
const PARTITION_MERGE_UNDER_LIMIT_SQL: &str =
    "SELECT id FROM t WHERE id IN (SELECT id FROM t UNION ALL SELECT id FROM t) LIMIT 501 OFFSET 0";

#[wasm_bindgen_test]
async fn record_batch_query_refuses_a_multi_partition_root_in_wasm() {
    let engine = engine_with_synthetic_table().await;
    assert_plan_contains(&engine, MULTI_PARTITION_ROOT_SQL, "UnionExec").await;

    let error = engine
        .sql_to_record_batches(MULTI_PARTITION_ROOT_SQL)
        .await
        .expect_err("a multi-partition root cannot run in wasm");

    assert_multi_partition_fallback(&error);
}

#[wasm_bindgen_test]
async fn arrow_ipc_query_refuses_a_multi_partition_root_in_wasm() {
    let engine = engine_with_synthetic_table().await;

    let error = engine
        .sql_to_arrow_ipc(MULTI_PARTITION_ROOT_SQL)
        .await
        .expect_err("a multi-partition root cannot run in wasm");

    assert_multi_partition_fallback(&error);
}

#[wasm_bindgen_test]
async fn record_batch_query_refuses_a_partition_merge_under_a_limit_in_wasm() {
    let engine = engine_with_synthetic_table().await;
    assert_plan_contains(
        &engine,
        PARTITION_MERGE_UNDER_LIMIT_SQL,
        "CoalescePartitionsExec",
    )
    .await;

    let error = engine
        .sql_to_record_batches(PARTITION_MERGE_UNDER_LIMIT_SQL)
        .await
        .expect_err("an unordered partition merge cannot run in wasm");

    assert_multi_partition_fallback(&error);
}

#[wasm_bindgen_test]
async fn arrow_ipc_query_refuses_a_partition_merge_under_a_limit_in_wasm() {
    let engine = engine_with_synthetic_table().await;

    let error = engine
        .sql_to_arrow_ipc(PARTITION_MERGE_UNDER_LIMIT_SQL)
        .await
        .expect_err("an unordered partition merge cannot run in wasm");

    assert_multi_partition_fallback(&error);
}

// An ordered merge polls its inputs in place when no multi-threaded runtime is present, so this
// multi-partition plan does run in wasm and must keep running.
#[wasm_bindgen_test]
async fn ordered_union_still_runs_in_wasm() {
    const ORDERED_UNION_SQL: &str = "SELECT id FROM t UNION ALL SELECT id FROM t ORDER BY id";
    let engine = engine_with_synthetic_table().await;
    assert_plan_contains(&engine, ORDERED_UNION_SQL, "SortPreservingMergeExec").await;

    let (_schema, batches) = engine
        .sql_to_record_batches(ORDERED_UNION_SQL)
        .await
        .expect("an ordered union should run in wasm");

    let ids = batches
        .iter()
        .flat_map(|batch| int32_values(batch, 0))
        .collect::<Vec<_>>();
    assert_eq!(ids, vec![1, 1, 2, 2, 3, 3, 4, 4]);
}

async fn assert_plan_contains(
    engine: &wasm_datafusion_poc::WasmDataFusionEngine,
    sql: &str,
    operator: &str,
) {
    let plan = explain_text(engine, sql).await;
    assert!(
        plan.contains(operator),
        "expected {operator} in the plan for {sql:?}:\n{plan}"
    );
}

async fn engine_with_synthetic_table() -> wasm_datafusion_poc::WasmDataFusionEngine {
    let batch =
        wasm_datafusion_poc::synthetic_record_batch().expect("synthetic batch should construct");
    let mut engine = wasm_datafusion_poc::WasmDataFusionEngine::new();
    engine
        .register_record_batches("t", batch.schema(), vec![batch])
        .await
        .expect("synthetic table should register");
    engine
}

async fn explain_text(engine: &wasm_datafusion_poc::WasmDataFusionEngine, sql: &str) -> String {
    let (_schema, batches) = engine
        .sql_to_record_batches(&format!("EXPLAIN {sql}"))
        .await
        .expect("EXPLAIN should plan without executing");
    let mut lines = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            for column in 0..batch.num_columns() {
                lines.push(
                    batch
                        .column(column)
                        .as_string::<i32>()
                        .value(row)
                        .to_string(),
                );
            }
        }
    }
    lines.join("\n")
}

fn assert_multi_partition_fallback(error: &QueryError) {
    assert_eq!(error.code, QueryErrorCode::FallbackRequired, "{error:?}");
    assert_eq!(
        error.fallback_reason,
        Some(FallbackReason::CapabilityGate {
            capability: CapabilityKey::MultiPartitionExecution,
            required_state: CapabilityState::NativeOnly,
        }),
        "{error:?}"
    );
}

fn decode_ipc(ipc: &[u8]) -> RecordBatch {
    let reader = StreamReader::try_new(Cursor::new(ipc), None).expect("ipc should decode");
    let batches = reader
        .collect::<Result<Vec<_>, _>>()
        .expect("ipc batches should decode");

    assert_eq!(batches.len(), 1);
    batches.into_iter().next().expect("one decoded batch")
}

fn int32_values(batch: &RecordBatch, column_index: usize) -> Vec<i32> {
    batch
        .column(column_index)
        .as_primitive::<arrow_array::types::Int32Type>()
        .values()
        .to_vec()
}
