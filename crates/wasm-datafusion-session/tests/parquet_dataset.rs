#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::Decimal128Array;
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::add_encoded_arrow_schema_to_metadata;
use parquet::basic::Compression;
use parquet::data_type::{FixedLenByteArrayType, Int32Type, Int64Type};
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use query_contract::{
    BrowserHttpFileDescriptor, BrowserHttpParquetDatasetDescriptor, BrowserHttpSnapshotDescriptor,
    CapabilityReport, ExecutionTarget, PageIndexMode, PageIndexPlan, PartitionColumnType,
    QueryErrorCode, QueryExecutionOptions, QueryRequest, QueryRuntimeLimits,
};
use wasm_datafusion_session::{
    BrowserDataFusionIpcCursorItem, BrowserDataFusionSession, IpcStreamLimits, QueryTerminalStatus,
};
use wasm_query_runtime::{BrowserExecutionBudget, BrowserObjectAccessMode, BrowserRuntimeConfig};

#[path = "../../wasm-datafusion-poc/tests/support/mod.rs"]
mod support;

use support::{CapturedRequest, RequestCapturingServer};

static PARQUET_DATASET_TEST_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn session_opens_standard_parquet_dataset_without_delta_snapshot_version() {
    runtime().block_on(async {
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: Vec::new(),
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset.clone())
            .await
            .expect("standard Parquet dataset should open");
        let table = session
            .table("events")
            .expect("standard Parquet dataset should be registered");
        assert_eq!(table.descriptor().table_uri, dataset.table_uri);
        assert_eq!(table.descriptor().snapshot_version, 0);
        assert!(table.descriptor().active_files.is_empty());

        let request = QueryRequest::new(
            table.descriptor().table_uri.clone(),
            "SELECT COUNT(*) AS rows FROM events",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("SQL should execute against the standard Parquet dataset");

        assert_eq!(result.runtime_result.row_count, 1);
        assert_eq!(result.response.metrics.files_touched, 0);
    });
}

#[test]
fn session_queries_standard_parquet_dataset_over_loopback_range_reads() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_columns(&[(3, 25), (1, 5), (2, 12)]);
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let server = RequestCapturingServer::new(object);
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![BrowserHttpFileDescriptor {
                path: "part-000.parquet".to_string(),
                url: server.url(),
                size_bytes: object_size,
                partition_values: BTreeMap::new(),
                stats: None,
                object_etag: None,
            }],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("standard Parquet dataset should open");

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("SQL should execute against the standard Parquet dataset");

        assert_eq!(result.runtime_result.row_count, 2);
        assert_eq!(result.response.metrics.files_touched, 1);
        assert_eq!(result.response.metrics.footer_reads, Some(1));
        assert_eq!(
            result.response.metrics.bootstrap_footer_range_reads,
            Some(2),
            "open should report the trailer and footer payload ranges fetched during bootstrap"
        );
        assert!(
            result
                .response
                .metrics
                .scan_footer_range_reads
                .unwrap_or_default()
                >= 2,
            "SQL should report Parquet metadata ranges fetched by the scan"
        );
        assert!(
            result
                .response
                .metrics
                .scan_data_range_reads
                .unwrap_or_default()
                > 0,
            "SQL should report data-page ranges separately from scan footer ranges"
        );
        assert!(
            result
                .response
                .metrics
                .duplicate_range_reads
                .unwrap_or_default()
                >= 2,
            "open plus SQL should expose repeated trailer/footer ranges before caching exists"
        );
        assert_eq!(
            result.response.metrics.identity_present_range_reads,
            Some(0),
            "missing ETag metadata should be counted as the degraded identity path"
        );
        assert!(
            result
                .response
                .metrics
                .identity_missing_range_reads
                .unwrap_or_default()
                > 0,
            "range metrics should expose identity-missing reads"
        );
        assert!(
            server
                .recorded_requests()
                .iter()
                .all(|request| request.headers.contains_key("range")),
            "standard Parquet scans should use browser range I/O"
        );
    });
}

#[test]
fn session_returns_exact_decimal_ipc_for_all_supported_parquet_encodings() {
    let _guard = PARQUET_DATASET_TEST_LOCK.lock().unwrap();
    runtime().block_on(async {
        let (_server, mut session) = open_decimal_dataset(false).await;
        let result = session
            .sql(
                "amounts",
                &QueryRequest::new(
                    DECIMAL_DATASET_URI,
                    r#"SELECT d32, d64, "Fixed" FROM amounts ORDER BY d32 NULLS LAST"#,
                    ExecutionTarget::BrowserWasm,
                ),
            )
            .await
            .unwrap();
        let mut ipc =
            StreamReader::try_new(result.runtime_result.ipc_bytes.as_ref(), None).unwrap();
        let batch = ipc.next().unwrap().unwrap();
        assert!(ipc.next().is_none());
        for (index, (precision, scale, magnitude)) in [
            (9, 2, 999_999_999),
            (18, 4, 999_999_999_999_999_999),
            (4, 2, 9_999),
        ]
        .into_iter()
        .enumerate()
        {
            let field = batch.schema().field(index).clone();
            assert_eq!(field.data_type(), &DataType::Decimal128(precision, scale));
            assert!(field.is_nullable());
            let values = batch
                .column(index)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap();
            assert_eq!(
                values.iter().collect::<Vec<_>>(),
                [Some(-magnitude), Some(magnitude), None, None]
            );
        }
    });
}

#[test]
fn session_rejects_out_of_precision_decimals_in_normal_and_indexed_scans() {
    let _guard = PARQUET_DATASET_TEST_LOCK.lock().unwrap();
    runtime().block_on(async {
        let (_server, mut session) = open_decimal_dataset(true).await;
        for mode in [PageIndexMode::Skip, PageIndexMode::Predicate] {
            session.set_page_index_mode(mode, None).unwrap();
            for (column, precision, scale) in [("d32", 9, 2), ("d64", 18, 4), ("Fixed", 4, 2)] {
                let sql = format!(r#"SELECT SUM("{column}") FROM amounts WHERE id < 2"#);
                let error = session
                    .sql("amounts", &QueryRequest::new(DECIMAL_DATASET_URI, sql, ExecutionTarget::BrowserWasm))
                    .await
                    .unwrap_err();
                assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
                assert!(error.message.contains(&format!(
                    "Parquet file 'part-000.parquet' field '{column}' has a value outside DECIMAL({precision},{scale})"
                )), "{mode:?}: {}", error.message);
            }
        }

        let result = session
            .sql("amounts", &QueryRequest::new(
                DECIMAL_DATASET_URI,
                r#"SELECT d32, d64, "Fixed" FROM amounts WHERE id >= 2 ORDER BY id"#,
                ExecutionTarget::BrowserWasm,
            ))
            .await
            .unwrap();
        let decision = result.response.metrics.page_index_decision.unwrap();
        assert_eq!(decision.chosen_plan, PageIndexPlan::Predicate);
        assert!(decision.pages_skipped > 0);
        let mut ipc = StreamReader::try_new(result.runtime_result.ipc_bytes.as_ref(), None).unwrap();
        let batch = ipc.next().unwrap().unwrap();
        assert!(ipc.next().is_none());
        for (column, value) in batch.columns().iter().zip([-999_999_999, -999_999_999_999_999_999, -9_999]) {
            let values = column.as_any().downcast_ref::<Decimal128Array>().unwrap();
            assert_eq!(values.iter().collect::<Vec<_>>(), [Some(value), None]);
        }
    });
}

const DECIMAL_DATASET_URI: &str = "https://example.invalid/datasets/amounts";

#[test]
fn session_decimal_predicate_agrees_with_and_without_page_index_pruning() {
    let _guard = PARQUET_DATASET_TEST_LOCK.lock().unwrap();
    runtime().block_on(async {
        let (_server, mut session) = open_decimal_dataset(false).await;
        for mode in [PageIndexMode::Skip, PageIndexMode::Predicate] {
            session.set_page_index_mode(mode, None).unwrap();
            for (id_filter, expected) in [
                ("", &[Some(999_999_999), Some(-999_999_999)][..]),
                (" AND id >= 2", &[Some(-999_999_999)][..]),
            ] {
                // -9999999.99 matches this bound, while its unscaled -999999999 does not.
                let sql =
                    format!("SELECT d32 FROM amounts WHERE d32 > -10000000{id_filter} ORDER BY id");
                let result = session
                    .sql(
                        "amounts",
                        &QueryRequest::new(DECIMAL_DATASET_URI, sql, ExecutionTarget::BrowserWasm),
                    )
                    .await
                    .unwrap();
                let decision = result.response.metrics.page_index_decision.unwrap();
                if mode == PageIndexMode::Predicate && !id_filter.is_empty() {
                    assert_eq!(decision.chosen_plan, PageIndexPlan::Predicate);
                    assert!(decision.pages_skipped > 0);
                } else {
                    assert_eq!(decision.chosen_plan, PageIndexPlan::Skip);
                }
                let ipc =
                    StreamReader::try_new(result.runtime_result.ipc_bytes.as_ref(), None).unwrap();
                let values = ipc
                    .flat_map(|batch| {
                        let batch = batch.unwrap();
                        let values = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Decimal128Array>()
                            .unwrap();
                        values.iter().collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(values, expected, "{mode:?} {id_filter}");
            }
        }
    });
}

async fn open_decimal_dataset(
    invalid_values: bool,
) -> (RequestCapturingServer, BrowserDataFusionSession) {
    let object = parquet_bytes_with_decimal_columns(invalid_values);
    let size_bytes = object.len() as u64;
    let etag = "\"decimal-fixture\"";
    let server = RequestCapturingServer::new_with_etag(object, Some(etag.to_string()));
    let dataset = single_identity_dataset(DECIMAL_DATASET_URI, server.url(), size_bytes, etag);
    let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX).unwrap();
    session
        .open_parquet_dataset("amounts", dataset)
        .await
        .unwrap();
    (server, session)
}

fn parquet_bytes_with_decimal_columns(invalid_values: bool) -> Vec<u8> {
    let schema = parse_message_type(
        "message schema {
            REQUIRED INT64 id;
            OPTIONAL INT32 d32 (DECIMAL(9,2));
            OPTIONAL INT64 d64 (DECIMAL(18,4));
            OPTIONAL FIXED_LEN_BYTE_ARRAY(2) Fixed (DECIMAL(4,2));
        }",
    )
    .unwrap();
    let mut properties = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(2)
        .set_write_batch_size(2)
        .set_dictionary_enabled(false)
        .build();
    add_encoded_arrow_schema_to_metadata(
        &Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("d32", DataType::Decimal32(9, 3), true),
            Field::new("d64", DataType::Decimal64(18, 4), true),
            Field::new("Fixed", DataType::Decimal128(4, 2), true),
        ]),
        &mut properties,
    );
    let mut output = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut output, Arc::new(schema), Arc::new(properties)).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let levels = Some([1, 0, 1, 0].as_slice());
    let (d32, d64, fixed): (i32, i64, i16) = if invalid_values {
        (1_000_000_000, -1_000_000_000_000_000_000, -10_000)
    } else {
        (999_999_999, 999_999_999_999_999_999, 9_999)
    };
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<Int64Type>()
        .write_batch(&[0, 1, 2, 3], None, None)
        .unwrap();
    column.close().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<Int32Type>()
        .write_batch(&[d32, -999_999_999], levels, None)
        .unwrap();
    column.close().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<Int64Type>()
        .write_batch(&[d64, -999_999_999_999_999_999], levels, None)
        .unwrap();
    column.close().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<FixedLenByteArrayType>()
        .write_batch(
            &[fixed, -9_999].map(|value| value.to_be_bytes().to_vec().into()),
            levels,
            None,
        )
        .unwrap();
    column.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    output
}

#[test]
fn session_preserves_bootstrapped_etag_for_datafusion_scan_if_range() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_columns(&[(3, 25), (1, 5), (2, 12)]);
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let object_etag = "\"part-000-v1\"".to_string();
        let server = RequestCapturingServer::new_with_etag(object, Some(object_etag.clone()));
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![BrowserHttpFileDescriptor {
                path: "part-000.parquet".to_string(),
                url: server.url(),
                size_bytes: object_size,
                partition_values: BTreeMap::new(),
                stats: None,
            object_etag: None,
            }],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("standard Parquet dataset should open");

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("SQL should execute against the standard Parquet dataset");

        assert_eq!(result.runtime_result.row_count, 2);
        assert!(
            server
                .recorded_requests()
                .iter()
                .any(|request| request.headers.get("if-range") == Some(&object_etag)),
            "scan range requests should carry If-Range once bootstrap captured an ETag"
        );
        assert!(
            result
                .response
                .metrics
                .identity_present_range_reads
                .unwrap_or_default()
                > 0,
            "range metrics should expose identity-present reads"
        );
        assert!(
            result
                .response
                .metrics
                .identity_missing_range_reads
                .unwrap_or_default()
                > 0,
            "bootstrap ranges should remain visible as identity-missing reads"
        );
        assert!(
            result
                .response
                .metrics
                .scan_footer_range_reads
                .unwrap_or_default()
                == 0,
            "scan metadata should reuse the bootstrapped Parquet footer once object identity is available"
        );
        assert_eq!(
            result.response.metrics.duplicate_range_reads,
            Some(0),
            "open plus SQL should avoid repeating exact trailer/footer ranges once object identity is available"
        );
        assert!(
            result.response.metrics.coalesced_range_reads.is_some(),
            "coalesced range metrics should surface through the DataFusion session path"
        );
        assert!(
            result
                .response
                .metrics
                .coalesced_gap_bytes_fetched
                .is_some(),
            "coalesced gap metrics should surface through the DataFusion session path"
        );
        assert_eq!(result.response.metrics.footer_cache_hits, Some(1));
        assert_eq!(result.response.metrics.footer_cache_misses, Some(1));
        assert_eq!(result.response.metrics.footer_range_reads_avoided, Some(2));
        assert_eq!(
            result
                .response
                .metrics
                .footer_cache_degraded_identity_reads,
            Some(1),
            "bootstrap discovers identity after starting in the conservative missing-identity path"
        );
    });
}

#[test]
fn session_reuses_prepared_snapshot_for_repeated_sql_when_identity_matches() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_columns(&[(3, 25), (1, 5), (2, 12)]);
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let server =
            RequestCapturingServer::new_with_etag(object, Some("\"part-000-v1\"".to_string()));
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![BrowserHttpFileDescriptor {
                path: "part-000.parquet".to_string(),
                url: server.url(),
                size_bytes: object_size,
                partition_values: BTreeMap::new(),
                stats: None,
                object_etag: None,
            }],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("standard Parquet dataset should open");

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        let first = session
            .sql("events", &request)
            .await
            .expect("first SQL should prepare the table");
        let second = session
            .sql("events", &request)
            .await
            .expect("second SQL should reuse the prepared table");
        let third = session
            .sql("events", &request)
            .await
            .expect("third SQL should reuse the prepared table");

        assert_eq!(second.runtime_result.row_count, 2);
        assert_eq!(second.response.metrics.session_reuse_count, Some(1));
        assert_eq!(second.response.metrics.opened_table_reuse_count, Some(1));
        assert_eq!(
            second.response.metrics.bootstrap_footer_range_reads,
            Some(0)
        );
        assert!(
            first
                .response
                .metrics
                .range_cache_misses
                .unwrap_or_default()
                > 0
        );
        assert_eq!(
            first.response.metrics.range_readahead_requests,
            Some(0),
            "the coalesced DataFusion read should retain its planned physical boundary"
        );
        assert_eq!(
            first.response.metrics.range_readahead_bytes_fetched,
            Some(0)
        );
        assert_eq!(first.response.metrics.range_readahead_bytes_used, Some(0));
        assert_eq!(first.response.metrics.range_readahead_wasted_bytes, Some(0));
        assert_eq!(
            first.response.metrics.range_readahead_bytes_fetched,
            Some(
                first
                    .response
                    .metrics
                    .range_readahead_bytes_used
                    .unwrap_or_default()
                    + first
                        .response
                        .metrics
                        .range_readahead_wasted_bytes
                        .unwrap_or_default()
            )
        );
        assert_eq!(second.response.metrics.bytes_fetched, 0);
        assert_eq!(third.response.metrics.bytes_fetched, 0);
        assert_eq!(second.response.metrics.range_readahead_requests, Some(0));
        assert_eq!(second.response.metrics.range_readahead_bytes_used, Some(0));
        assert_eq!(
            second.response.metrics.range_cache_hits,
            third.response.metrics.range_cache_hits
        );
        assert_eq!(
            second.response.metrics.range_cache_bytes_reused,
            third.response.metrics.range_cache_bytes_reused
        );
    });
}

#[test]
fn session_keeps_batched_row_group_reads_outside_readahead_admission() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_row_groups(&[&[1, 2, 3], &[10, 11, 12]]);
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let server =
            RequestCapturingServer::new_with_etag(object, Some("\"part-000-v1\"".to_string()));
        let dataset = single_identity_dataset(
            "https://example.invalid/datasets/events",
            server.url(),
            object_size,
            "\"part-000-v1\"",
        );
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");
        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("standard Parquet dataset should open");

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("row-group query should execute");

        assert_eq!(result.runtime_result.row_count, 6);
        assert_eq!(result.response.metrics.scan_data_range_reads, Some(2));
        assert_eq!(
            result.response.metrics.range_readahead_requests,
            Some(0),
            "DataFusion row-group batches must not seed single-read admission history"
        );
        assert_eq!(
            result.response.metrics.range_readahead_bytes_fetched,
            Some(0)
        );
        assert_eq!(result.response.metrics.range_readahead_bytes_used, Some(0));
        assert_eq!(
            result.response.metrics.range_readahead_wasted_bytes,
            Some(0)
        );
    });
}

#[test]
fn session_runtime_limit_changes_reuse_immutable_prepared_state() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_columns(&[(3, 25), (1, 5), (2, 12)]);
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let server =
            RequestCapturingServer::new_with_etag(object, Some("\"part-000-v1\"".to_string()));
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![BrowserHttpFileDescriptor {
                path: "part-000.parquet".to_string(),
                url: server.url(),
                size_bytes: object_size,
                partition_values: BTreeMap::new(),
                stats: None,
                object_etag: None,
            }],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("standard Parquet dataset should open");

        let base_request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        session
            .sql("events", &base_request)
            .await
            .expect("first SQL should prepare the table");
        let limited_request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        )
        .with_options(QueryExecutionOptions {
            runtime_limits: Some(QueryRuntimeLimits {
                max_result_rows: Some(10),
                max_arrow_ipc_bytes: None,
                max_preview_string_bytes: None,
                max_scan_bytes: None,
                max_scan_overfetch_bytes: None,
            }),
            ..QueryExecutionOptions::default()
        });

        let result = session
            .sql("events", &limited_request)
            .await
            .expect("runtime-limit-only changes should reuse immutable prepared state");

        assert_eq!(result.runtime_result.row_count, 2);
        assert_eq!(result.response.metrics.session_reuse_count, Some(1));
        assert_eq!(
            result.response.metrics.bootstrap_footer_range_reads,
            Some(0)
        );
    });
}

#[test]
fn session_reuses_prepared_state_across_access_envelope_refresh_when_identity_matches() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_columns(&[(3, 25), (1, 5), (2, 12)]);
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let first_server = RequestCapturingServer::new_with_etag(
            object.clone(),
            Some("\"part-000-v1\"".to_string()),
        );
        let refreshed_server =
            RequestCapturingServer::new_with_etag(object, Some("\"part-000-v1\"".to_string()));
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");
        let first_dataset = single_identity_dataset(
            "https://example.invalid/datasets/events",
            first_server.url(),
            object_size,
            "\"part-000-v1\"",
        );
        let refreshed_dataset = single_identity_dataset(
            "https://example.invalid/datasets/events",
            refreshed_server.url(),
            object_size,
            "\"part-000-v1\"",
        );

        session
            .open_parquet_dataset("events", first_dataset)
            .await
            .expect("initial dataset should open");
        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        session
            .sql("events", &request)
            .await
            .expect("first SQL should prepare immutable state");

        session
            .open_parquet_dataset("events", refreshed_dataset)
            .await
            .expect("refreshed access envelope should reopen");
        let result = session
            .sql("events", &request)
            .await
            .expect("matching identity should reuse prepared state");

        assert_eq!(result.runtime_result.row_count, 2);
        assert_eq!(result.response.metrics.session_reuse_count, Some(1));
        assert_eq!(
            result.response.metrics.access_envelope_refresh_count,
            Some(1)
        );
        assert_eq!(result.response.metrics.identity_refresh_count, Some(0));
        assert_eq!(
            result.response.metrics.bootstrap_footer_range_reads,
            Some(0)
        );
        assert!(
            refreshed_server.recorded_requests().len() > 0,
            "the refreshed descriptor URL should be used for scan reads"
        );
    });
}

#[test]
fn session_drops_prepared_state_across_reopen_when_strong_etag_drifts() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_columns(&[(3, 25), (1, 5), (2, 12)]);
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let first_server = RequestCapturingServer::new_with_etag(
            object.clone(),
            Some("\"part-000-v1\"".to_string()),
        );
        let drifted_server =
            RequestCapturingServer::new_with_etag(object, Some("\"part-000-v2\"".to_string()));
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset(
                "events",
                single_identity_dataset(
                    "https://example.invalid/datasets/events",
                    first_server.url(),
                    object_size,
                    "\"part-000-v1\"",
                ),
            )
            .await
            .expect("initial dataset should open");
        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        session
            .sql("events", &request)
            .await
            .expect("first SQL should prepare immutable state");

        session
            .open_parquet_dataset(
                "events",
                single_identity_dataset(
                    "https://example.invalid/datasets/events",
                    drifted_server.url(),
                    object_size,
                    "\"part-000-v2\"",
                ),
            )
            .await
            .expect("drifted identity descriptor should reopen");
        let result = session
            .sql("events", &request)
            .await
            .expect("drifted identity should rebuild prepared state");

        assert_eq!(result.runtime_result.row_count, 2);
        assert_eq!(result.response.metrics.session_reuse_count, Some(0));
        assert_eq!(result.response.metrics.identity_refresh_count, Some(1));
        assert_eq!(
            result.response.metrics.access_envelope_refresh_count,
            Some(0)
        );
        assert!(
            result
                .response
                .metrics
                .bootstrap_footer_range_reads
                .unwrap_or(0)
                > 0,
            "drifted identity should force footer/bootstrap work"
        );
    });
}

#[test]
fn session_treats_weak_etag_as_missing_if_range_identity() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_columns(&[(3, 25), (1, 5), (2, 12)]);
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let server =
            RequestCapturingServer::new_with_etag(object, Some("W/\"part-000-v1\"".to_string()));
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![BrowserHttpFileDescriptor {
                path: "part-000.parquet".to_string(),
                url: server.url(),
                size_bytes: object_size,
                partition_values: BTreeMap::new(),
                stats: None,
                object_etag: None,
            }],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("standard Parquet dataset should open");

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("SQL should still execute when only weak ETag metadata is available");

        assert_eq!(result.runtime_result.row_count, 2);
        assert!(
            server
                .recorded_requests()
                .iter()
                .all(|request| !request.headers.contains_key("if-range")),
            "weak ETags must not be sent as If-Range validators"
        );
        assert_eq!(
            result.response.metrics.identity_present_range_reads,
            Some(0),
            "weak ETags are not strong object identity for range validation"
        );
        assert!(
            result
                .response
                .metrics
                .identity_missing_range_reads
                .unwrap_or_default()
                > 0
        );
        assert_eq!(result.response.metrics.footer_cache_hits, Some(0));
        assert_eq!(result.response.metrics.footer_cache_misses, Some(2));
        assert_eq!(
            result.response.metrics.footer_cache_degraded_identity_reads,
            Some(2),
            "weak ETags should keep both bootstrap and scan metadata reads on the degraded path"
        );
    });
}

#[test]
fn session_prunes_partitions_before_footer_bootstrap() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let matching_object = parquet_bytes_with_i64_columns(&[(1, 12), (2, 18)]);
        let pruned_object = parquet_bytes_with_i64_columns(&[(3, 30)]);
        let matching_server = RequestCapturingServer::new(matching_object.clone());
        let pruned_server = RequestCapturingServer::new(pruned_object.clone());
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::from([(
                "event_date".to_string(),
                PartitionColumnType::String,
            )]),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![
                BrowserHttpFileDescriptor {
                    path: "event_date=2026-06-25/part-000.parquet".to_string(),
                    url: matching_server.url(),
                    size_bytes: u64::try_from(matching_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::from([(
                        "event_date".to_string(),
                        Some("2026-06-25".to_string()),
                    )]),
                    stats: None,
                    object_etag: None,
                },
                BrowserHttpFileDescriptor {
                    path: "event_date=2026-06-24/part-000.parquet".to_string(),
                    url: pruned_server.url(),
                    size_bytes: u64::try_from(pruned_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::from([(
                        "event_date".to_string(),
                        Some("2026-06-24".to_string()),
                    )]),
                    stats: None,
                    object_etag: None,
                },
            ],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("dataset open should not eagerly bootstrap nonempty footers");
        assert!(matching_server.recorded_requests().is_empty());
        assert!(pruned_server.recorded_requests().is_empty());

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE event_date = '2026-06-25' ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("SQL should execute after prebootstrap partition pruning");

        assert_eq!(result.runtime_result.row_count, 2);
        assert!(!matching_server.recorded_requests().is_empty());
        assert!(
            pruned_server.recorded_requests().is_empty(),
            "nonmatching partition file should not be requested before DataFusion registration"
        );
        assert_eq!(
            result.response.metrics.prebootstrap_candidate_files,
            Some(1)
        );
        assert_eq!(result.response.metrics.prebootstrap_files_pruned, Some(1));
        assert_eq!(result.response.metrics.footer_reads_avoided, Some(1));
        assert_eq!(
            result.response.metrics.prebootstrap_fail_open_count,
            Some(0)
        );
        assert_eq!(result.response.metrics.footer_reads, Some(1));
        assert_eq!(result.response.metrics.files_skipped, 1);
    });
}

#[test]
fn open_delta_never_prunes_matching_files_from_descriptor_stats() {
    let _guard = PARQUET_DATASET_TEST_LOCK.lock().unwrap();
    runtime().block_on(async {
        let left = parquet_bytes_with_i64_columns(&[(1, 25)]);
        let right = parquet_bytes_with_i64_columns(&[(2, 30)]);
        let left_size = left.len() as u64;
        let right_size = right.len() as u64;
        let left = RequestCapturingServer::new_with_etag(left, Some("\"left-v1\"".into()));
        let right = RequestCapturingServer::new_with_etag(right, Some("\"right-v1\"".into()));
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX).unwrap();

        for stats in [
            Some(delta_i64_stats_json("value", 1, 7)),
            None,
            Some("not-json".into()),
            Some(r#"{"maxValues":{"value":7}}"#.into()),
            Some(delta_i64_stats_json("value", 9, 1)),
            Some(r#"{"minValues":{"value":null},"maxValues":{"value":null},"nullCount":{"value":1}}"#.into()),
        ] {
            let descriptor = BrowserHttpSnapshotDescriptor {
                table_uri: "s3://test/events".into(),
                snapshot_version: 2,
                partition_column_types: BTreeMap::new(),
                browser_compatibility: CapabilityReport::default(),
                required_capabilities: CapabilityReport::default(),
                active_files: vec![
                    BrowserHttpFileDescriptor {
                        path: "left.parquet".into(), url: left.url(), size_bytes: left_size,
                        partition_values: BTreeMap::new(), stats: stats.clone(), object_etag: None,
                    },
                    BrowserHttpFileDescriptor {
                        path: "right.parquet".into(), url: right.url(), size_bytes: right_size,
                        partition_values: BTreeMap::new(), stats: Some(delta_i64_stats_json("value", 30, 30)), object_etag: None,
                    },
                ],
            };
            session.open_delta_table("events", descriptor.clone()).await.unwrap();
            assert_eq!(session.table("events").unwrap().descriptor(), &descriptor);
            for (sql, rows) in [
                ("SELECT id FROM events WHERE value > 10 ORDER BY id", 2),
                ("SELECT id FROM events WHERE value > 10 ORDER BY id", 2),
                ("SELECT value FROM events AS e(value, id) WHERE id > 10 ORDER BY value", 2),
                ("SELECT id FROM events WHERE value > 26 AND (SELECT MIN(value) FROM events) < 26", 1),
            ] {
                let result = session.sql("events", &QueryRequest::new(
                    &descriptor.table_uri, sql, ExecutionTarget::BrowserWasm,
                )).await.unwrap();
                assert_eq!(result.runtime_result.row_count, rows, "{stats:?}, {sql}");
                assert_eq!(result.response.metrics.prebootstrap_files_pruned, Some(0));
                assert_eq!(result.response.metrics.footer_reads_avoided, Some(0));
            }
        }
        assert!(!left.recorded_requests().is_empty());
    });
}

fn events_snapshot() -> (BrowserHttpSnapshotDescriptor, Vec<RequestCapturingServer>) {
    let mut servers = Vec::new();
    let mut active_files = Vec::new();
    for (name, rows) in [("low", [(1, 5), (2, 7)]), ("high", [(3, 25), (4, 30)])] {
        let bytes = parquet_bytes_with_i64_columns(&rows);
        let size_bytes = bytes.len() as u64;
        let etag = format!("\"{name}-v1\"");
        let server = RequestCapturingServer::new_with_etag(bytes, Some(etag.clone()));
        active_files.push(BrowserHttpFileDescriptor {
            path: format!("{name}.parquet"),
            url: server.url(),
            size_bytes,
            partition_values: BTreeMap::new(),
            stats: None,
            object_etag: Some(etag),
        });
        servers.push(server);
    }
    (
        BrowserHttpSnapshotDescriptor {
            table_uri: "https://example.invalid/events".into(),
            snapshot_version: 2,
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            active_files,
        },
        servers,
    )
}

fn integers(bytes: &[u8]) -> Vec<i64> {
    let mut values = Vec::new();
    for batch in StreamReader::try_new(bytes, None).unwrap() {
        let batch = batch.unwrap();
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        values.extend_from_slice(column.values());
    }
    values
}

#[test]
fn footer_admission_requires_a_direct_physical_column() {
    let _guard = PARQUET_DATASET_TEST_LOCK.lock().unwrap();
    runtime().block_on(async {
        let (snapshot, _servers) = events_snapshot();
        let cap = snapshot.active_files[1].size_bytes;
        let mut session =
            BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX).unwrap();
        let mut request = QueryRequest::new(
            &snapshot.table_uri,
            "SELECT id FROM (SELECT id, 11 AS value FROM events) AS t WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        session.open_delta_table("events", snapshot).await.unwrap();
        let full = session.sql("events", &request).await.unwrap();
        assert_eq!(integers(&full.runtime_result.ipc_bytes), [1, 2, 3, 4]);
        request.options.runtime_limits = Some(QueryRuntimeLimits {
            max_scan_bytes: Some(cap),
            ..Default::default()
        });
        let mut direct = request.clone();
        direct.sql = "SELECT id FROM events AS e WHERE value > 10 ORDER BY id".into();
        let result = session.sql("events", &direct).await.unwrap();
        assert_eq!(integers(&result.runtime_result.ipc_bytes), [3, 4]);
        let result = session.sql("events", &request).await;
        match result {
            Ok(result) => panic!(
                "derived predicate admitted under {cap} bytes with IDs {:?}",
                integers(&result.runtime_result.ipc_bytes)
            ),
            Err(error) => assert_eq!(error.code, QueryErrorCode::FallbackRequired),
        }
    });
}

#[test]
fn quoted_table_cannot_read_another_snapshot() {
    let _guard = PARQUET_DATASET_TEST_LOCK.lock().unwrap();
    runtime().block_on(async {
        let (snapshot, _servers) = events_snapshot();
        let mut session =
            BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX).unwrap();
        let mut request = QueryRequest::new(
            &snapshot.table_uri,
            "SELECT count(*) FROM events",
            ExecutionTarget::BrowserWasm,
        );
        request.snapshot_version = Some(2);
        let other = BrowserHttpSnapshotDescriptor {
            table_uri: "https://example.invalid/other".into(),
            snapshot_version: 99,
            active_files: vec![],
            ..snapshot.clone()
        };
        session.open_delta_table("events", snapshot).await.unwrap();
        for alias in ["EVENTS", "public.events", "\"events\""] {
            let err = session
                .open_delta_table(alias, other.clone())
                .await
                .unwrap_err();
            assert_eq!(err.code, QueryErrorCode::InvalidRequest, "{alias}");
        }
        session
            .open_delta_table("\"EVENTS\"", other.clone())
            .await
            .unwrap();
        let result = session.sql("events", &request).await.unwrap();
        assert_eq!(integers(&result.runtime_result.ipc_bytes), [4]);
        for sql in [
            "SELECT count(*) FROM \"EVENTS\"",
            "SELECT (SELECT count(*) FROM \"EVENTS\") FROM events LIMIT 1",
            "SELECT count(*) FROM events WHERE EXISTS (SELECT 1 FROM \"EVENTS\")",
            "WITH t AS (SELECT * FROM \"EVENTS\") SELECT count(*) FROM t",
        ] {
            request.sql = sql.into();
            match session.sql("events", &request).await {
                Ok(result) => panic!(
                    "{sql} returned {:?} for snapshot v2",
                    integers(&result.runtime_result.ipc_bytes)
                ),
                Err(error) => assert_eq!(error.code, QueryErrorCode::InvalidRequest, "{sql}"),
            }
        }

        request.sql = "SELECT count(*) FROM EVENTS".into();
        session
            .open_delta_table("events", other.clone())
            .await
            .unwrap();
        assert_eq!(
            session.sql("events", &request).await.unwrap_err().code,
            QueryErrorCode::InvalidRequest
        );
        request.table_uri = other.table_uri;
        request.snapshot_version = Some(99);
        let result = session.sql("events", &request).await.unwrap();
        assert_eq!(integers(&result.runtime_result.ipc_bytes), [0]);
        assert!(session.dispose_table("events"));
        assert_eq!(
            session.sql("events", &request).await.unwrap_err().code,
            QueryErrorCode::InvalidRequest
        );
        request.sql = "SELECT count(*) FROM \"EVENTS\"".into();
        let result = session.sql("\"EVENTS\"", &request).await.unwrap();
        assert_eq!(integers(&result.runtime_result.ipc_bytes), [0]);
    });
}

#[test]
fn open_delta_recovers_single_bound_admission_only_from_strong_footer_evidence() {
    let _guard = PARQUET_DATASET_TEST_LOCK.lock().unwrap();
    runtime().block_on(async {
        for etag in [Some("\"low-v1\""), None] {
            let low_bytes = parquet_bytes_with_i64_columns(&[(1, 5), (2, 7)]);
            let high_bytes = parquet_bytes_with_i64_columns(&[(3, 25), (4, 30)]);
            let low_size = low_bytes.len() as u64;
            let high_size = high_bytes.len() as u64;
            let low = RequestCapturingServer::new_with_etag(low_bytes, etag.map(str::to_owned));
            let high =
                RequestCapturingServer::new_with_etag(high_bytes, Some("\"high-v1\"".into()));
            let files = vec![
                BrowserHttpFileDescriptor {
                    path: "low.parquet".into(),
                    url: low.url(),
                    size_bytes: low_size,
                    partition_values: BTreeMap::new(),
                    stats: Some(delta_i64_stats_json("value", 5, 7)),
                    object_etag: None,
                },
                BrowserHttpFileDescriptor {
                    path: "high.parquet".into(),
                    url: high.url(),
                    size_bytes: high_size,
                    partition_values: BTreeMap::new(),
                    stats: Some(delta_i64_stats_json("value", 25, 30)),
                    object_etag: None,
                },
            ];
            let table_uri = "https://example.invalid/events".to_string();
            let config = BrowserRuntimeConfig {
                execution_budget: Some(BrowserExecutionBudget {
                    max_rows: 2,
                    max_bytes: high_size,
                }),
                ..browser_safe_http_config()
            };
            let mut session = BrowserDataFusionSession::new(config, u64::MAX).unwrap();
            let request = QueryRequest::new(
                &table_uri,
                "SELECT id FROM events WHERE value > 10 ORDER BY id",
                ExecutionTarget::BrowserWasm,
            );
            session
                .open_parquet_dataset(
                    "events",
                    BrowserHttpParquetDatasetDescriptor {
                        table_uri: table_uri.clone(),
                        partition_column_types: BTreeMap::new(),
                        browser_compatibility: CapabilityReport::default(),
                        required_capabilities: CapabilityReport::default(),
                        files: files.clone(),
                    },
                )
                .await
                .unwrap();
            let control = session.sql("events", &request).await.unwrap();
            assert_eq!(control.runtime_result.row_count, 2);
            assert_eq!(control.response.metrics.footer_reads_avoided, Some(1));
            assert!(low.recorded_requests().is_empty());

            session
                .open_delta_table(
                    "events",
                    BrowserHttpSnapshotDescriptor {
                        table_uri,
                        snapshot_version: 2,
                        partition_column_types: BTreeMap::new(),
                        browser_compatibility: CapabilityReport::default(),
                        required_capabilities: CapabilityReport::default(),
                        active_files: files,
                    },
                )
                .await
                .unwrap();
            for round in 1..=2 {
                let result = session.sql("events", &request).await;
                if etag.is_some() {
                    let result = result.unwrap();
                    assert_eq!(
                        result.runtime_result.ipc_bytes,
                        control.runtime_result.ipc_bytes
                    );
                    assert_eq!(result.response.metrics.footer_reads, Some(2));
                    assert_eq!(result.response.metrics.footer_reads_avoided, Some(0));
                    assert_eq!(result.response.metrics.files_skipped, 1);
                    assert_eq!(result.response.metrics.files_touched, 1);
                } else {
                    assert_eq!(result.unwrap_err().code, QueryErrorCode::FallbackRequired);
                }
                assert_eq!(
                    low.recorded_requests().len(),
                    round * 2,
                    "every admission checks the excluded object's footer"
                );
            }
            let alias = QueryRequest::new(
                &request.table_uri,
                "SELECT value FROM events AS e(value, id) WHERE id > 4",
                ExecutionTarget::BrowserWasm,
            );
            assert_eq!(
                session.sql("events", &alias).await.unwrap_err().code,
                QueryErrorCode::FallbackRequired
            );
        }
    });
}

#[test]
fn open_delta_max_scan_bytes_requires_matching_strong_footer_identity_to_narrow() {
    let _guard = PARQUET_DATASET_TEST_LOCK.lock().unwrap();
    runtime().block_on(async {
        for (case, descriptor_etag, footer_etag, admitted) in [
            ("strong footer only", None, "\"low-v1\"", true),
            (
                "descriptor and footer disagree",
                Some("\"low-v2\""),
                "\"low-v1\"",
                false,
            ),
            ("weak footer", None, "W/\"low-v1\"", false),
        ] {
            let low_bytes = parquet_bytes_with_i64_row_groups(&[&[1, 2]]);
            let high_bytes = parquet_bytes_with_i64_row_groups(&[&[3, 4], &[25, 30]]);
            let low_payload = row_group_payload_ranges(&low_bytes);
            let high_payload = row_group_payload_ranges(&high_bytes);
            let low_size = low_bytes.len() as u64;
            let high_size = high_bytes.len() as u64;
            let low = RequestCapturingServer::new_with_etag(low_bytes, Some(footer_etag.into()));
            let high =
                RequestCapturingServer::new_with_etag(high_bytes, Some("\"high-v1\"".into()));
            let descriptor = BrowserHttpSnapshotDescriptor {
                table_uri: "s3://test/events".into(),
                snapshot_version: 2,
                partition_column_types: BTreeMap::new(),
                browser_compatibility: CapabilityReport::default(),
                required_capabilities: CapabilityReport::default(),
                active_files: vec![
                    BrowserHttpFileDescriptor {
                        path: "low.parquet".into(),
                        url: low.url(),
                        size_bytes: low_size,
                        partition_values: BTreeMap::new(),
                        stats: Some(delta_i64_stats_json("id", 1, 2)),
                        object_etag: descriptor_etag.map(str::to_owned),
                    },
                    BrowserHttpFileDescriptor {
                        path: "high.parquet".into(),
                        url: high.url(),
                        size_bytes: high_size,
                        partition_values: BTreeMap::new(),
                        stats: Some(delta_i64_stats_json("id", 3, 30)),
                        object_etag: None,
                    },
                ],
            };
            let config = browser_safe_http_config();
            assert!(config.execution_budget.is_none());
            let mut session = BrowserDataFusionSession::new(config, u64::MAX).unwrap();
            let request = QueryRequest::new(
                &descriptor.table_uri,
                "SELECT id FROM events WHERE id > 10 ORDER BY id",
                ExecutionTarget::BrowserWasm,
            )
            .with_options(QueryExecutionOptions {
                runtime_limits: Some(QueryRuntimeLimits {
                    max_scan_bytes: Some(high_size),
                    ..Default::default()
                }),
                ..Default::default()
            });
            session
                .open_delta_table("events", descriptor)
                .await
                .unwrap();
            let result = session
                .start_arrow_ipc_cursor(
                    "events",
                    &request,
                    IpcStreamLimits {
                        preview_rows: 3,
                        ..Default::default()
                    },
                )
                .await;
            if admitted {
                let mut cursor = result.expect("strong footer alone should admit the scan");
                let terminal = loop {
                    match cursor
                        .next()
                        .await
                        .unwrap()
                        .expect("query must emit a terminal item")
                    {
                        BrowserDataFusionIpcCursorItem::Chunk(_) => {}
                        BrowserDataFusionIpcCursorItem::Terminal(terminal) => break terminal,
                    }
                };
                assert_eq!(
                    terminal.status,
                    QueryTerminalStatus::Succeeded,
                    "{:?}",
                    terminal.error
                );
                assert!(!terminal.preview.truncated);
                assert_eq!(terminal.preview.columns, ["id"]);
                assert_eq!(
                    terminal
                        .preview
                        .rows
                        .iter()
                        .map(|row| {
                            assert_eq!(row.len(), 1);
                            row[0].as_str().unwrap()
                        })
                        .collect::<Vec<_>>(),
                    ["25", "30"]
                );

                let high_requests = high.recorded_requests();
                assert_eq!(
                    requested_payload_groups(&high_requests, high_size, &high_payload),
                    [1],
                    "{case}: high file payload requests: {high_requests:?}"
                );
                let mut matching_payload = payload_requests(&high_requests, high_size, high_payload[1]).peekable();
                assert!(matching_payload.peek().is_some(), "{case}: no matching-group payload GET");
                for request in matching_payload {
                    assert_eq!(
                        request.headers.get("if-range").map(String::as_str),
                        Some("\"high-v1\""),
                        "{case}: matching-group payload GET must use the strong If-Range validator: {request:?}"
                    );
                }
                let metrics = terminal.response.unwrap().metrics;
                assert_eq!(metrics.files_skipped, 1);
                assert_eq!(metrics.files_touched, 1);
                assert_eq!(metrics.row_groups_touched, 1);
                assert_eq!(metrics.row_groups_skipped, 1);
            } else {
                let error = result
                    .err()
                    .expect("both files must count toward admission");
                assert_eq!(error.code, QueryErrorCode::FallbackRequired, "{case}");
                assert!(
                    error.message.contains(&format!(
                        "max_scan_bytes budget during planned scan ({} > {high_size})",
                        low_size + high_size
                    )),
                    "{case}: {error:?}"
                );
                assert_eq!(
                    high.recorded_requests().len(),
                    2,
                    "{case}: trailer and footer"
                );
                assert!(
                    requested_payload_groups(&high.recorded_requests(), high_size, &high_payload).is_empty(),
                    "{case}: high file payload was requested before refusal"
                );
            }
            assert_eq!(
                low.recorded_requests().len(),
                2,
                "{case}: trailer and footer"
            );
            assert!(
                requested_payload_groups(&low.recorded_requests(), low_size, &low_payload).is_empty(),
                "{case}: low file payload was requested"
            );
        }
    });
}

#[test]
fn session_prunes_delta_integer_stats_before_footer_bootstrap() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let pruned_object = parquet_bytes_with_i64_columns(&[(1, 5), (2, 7)]);
        let matching_object = parquet_bytes_with_i64_columns(&[(3, 25), (4, 30)]);
        let pruned_server = RequestCapturingServer::new(pruned_object.clone());
        let matching_server = RequestCapturingServer::new(matching_object.clone());
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![
                BrowserHttpFileDescriptor {
                    path: "part-low.parquet".to_string(),
                    url: pruned_server.url(),
                    size_bytes: u64::try_from(pruned_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::new(),
                    stats: Some(delta_i64_stats_json("value", 1, 7)),
                    object_etag: None,
                },
                BrowserHttpFileDescriptor {
                    path: "part-high.parquet".to_string(),
                    url: matching_server.url(),
                    size_bytes: u64::try_from(matching_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::new(),
                    stats: Some(delta_i64_stats_json("value", 25, 30)),
                    object_etag: None,
                },
            ],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("dataset open should not eagerly bootstrap nonempty footers");

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("SQL should execute after prebootstrap Delta stats pruning");

        assert_eq!(result.runtime_result.row_count, 2);
        assert!(matching_server.recorded_requests().len() > 0);
        assert!(
            pruned_server.recorded_requests().is_empty(),
            "file outside Delta min/max should not be requested before registration"
        );
        assert_eq!(
            result.response.metrics.prebootstrap_candidate_files,
            Some(1)
        );
        assert_eq!(result.response.metrics.prebootstrap_files_pruned, Some(1));
        assert_eq!(result.response.metrics.footer_reads_avoided, Some(1));
        assert_eq!(result.response.metrics.footer_reads, Some(1));
        assert_eq!(result.response.metrics.files_skipped, 1);
    });
}

#[test]
fn session_fail_opens_zero_candidate_prebootstrap_pruning() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let first_object = parquet_bytes_with_i64_columns(&[(1, 5)]);
        let second_object = parquet_bytes_with_i64_columns(&[(2, 7)]);
        let first_server = RequestCapturingServer::new(first_object.clone());
        let second_server = RequestCapturingServer::new(second_object.clone());
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![
                BrowserHttpFileDescriptor {
                    path: "part-a.parquet".to_string(),
                    url: first_server.url(),
                    size_bytes: u64::try_from(first_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::new(),
                    stats: Some(delta_i64_stats_json("value", 5, 5)),
                    object_etag: None,
                },
                BrowserHttpFileDescriptor {
                    path: "part-b.parquet".to_string(),
                    url: second_server.url(),
                    size_bytes: u64::try_from(second_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::new(),
                    stats: Some(delta_i64_stats_json("value", 7, 7)),
                    object_etag: None,
                },
            ],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("dataset open should not eagerly bootstrap nonempty footers");

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value = 999 ORDER BY id",
            ExecutionTarget::BrowserWasm,
        );
        let result = session.sql("events", &request).await.expect(
            "zero-candidate prebootstrap pruning should fail open and preserve correctness",
        );

        assert_eq!(result.runtime_result.row_count, 0);
        assert!(!first_server.recorded_requests().is_empty());
        assert!(!second_server.recorded_requests().is_empty());
        assert_eq!(
            result.response.metrics.prebootstrap_candidate_files,
            Some(2)
        );
        assert_eq!(result.response.metrics.prebootstrap_files_pruned, Some(0));
        assert_eq!(result.response.metrics.footer_reads_avoided, Some(0));
        assert_eq!(
            result.response.metrics.prebootstrap_fail_open_count,
            Some(1)
        );
        assert_eq!(result.response.metrics.footer_reads, Some(2));
    });
}

#[test]
fn session_fail_opens_unsupported_prebootstrap_shape_to_all_active_files() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let matching_object = parquet_bytes_with_i64_columns(&[(1, 10)]);
        let nonmatching_object = parquet_bytes_with_i64_columns(&[(2, 20)]);
        let matching_server = RequestCapturingServer::new(matching_object.clone());
        let nonmatching_server = RequestCapturingServer::new(nonmatching_object.clone());
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::from([(
                "event_date".to_string(),
                PartitionColumnType::String,
            )]),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![
                BrowserHttpFileDescriptor {
                    path: "event_date=2026-06-25/part-ok.parquet".to_string(),
                    url: matching_server.url(),
                    size_bytes: u64::try_from(matching_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::from([(
                        "event_date".to_string(),
                        Some("2026-06-25".to_string()),
                    )]),
                    stats: None,
                    object_etag: None,
                },
                BrowserHttpFileDescriptor {
                    path: "event_date=2026-06-24/part-other.parquet".to_string(),
                    url: nonmatching_server.url(),
                    size_bytes: u64::try_from(nonmatching_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::from([(
                        "event_date".to_string(),
                        Some("2026-06-24".to_string()),
                    )]),
                    stats: None,
                    object_etag: None,
                },
            ],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("dataset open should not eagerly bootstrap nonempty footers");
        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT DISTINCT id FROM events WHERE event_date = '2026-06-25'",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("unsupported prebootstrap shape should fail open to DataFusion execution");

        assert_eq!(result.runtime_result.row_count, 1);
        assert!(!matching_server.recorded_requests().is_empty());
        assert!(
            !nonmatching_server.recorded_requests().is_empty(),
            "unsupported prebootstrap shapes should bootstrap all active files"
        );
        assert_eq!(
            result.response.metrics.prebootstrap_candidate_files,
            Some(2)
        );
        assert_eq!(result.response.metrics.prebootstrap_files_pruned, Some(0));
        assert_eq!(result.response.metrics.footer_reads_avoided, Some(0));
        assert_eq!(
            result.response.metrics.prebootstrap_fail_open_count,
            Some(0)
        );
        assert_eq!(result.response.metrics.footer_reads, Some(2));
    });
}

#[test]
fn session_does_not_prune_partitions_for_subqueries_inside_trim_operands() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    // Each subquery counts every row of the table (3), so TRIM only yields '' when the scalar
    // subquery saw the whole table rather than the partition the outer WHERE selects.
    for sql in [
        "SELECT id FROM events WHERE event_date = '2026-06-25' AND TRIM(BOTH (SELECT CAST(COUNT(*) AS VARCHAR) FROM events) FROM '3') = '' ORDER BY id",
        "SELECT id FROM events WHERE event_date = '2026-06-25' AND TRIM('3', (SELECT CAST(COUNT(*) AS VARCHAR) FROM events)) = '' ORDER BY id",
    ] {
        runtime().block_on(async {
            let matching_object = parquet_bytes_with_i64_columns(&[(1, 12), (2, 18)]);
            let other_object = parquet_bytes_with_i64_columns(&[(3, 30)]);
            let matching_server = RequestCapturingServer::new(matching_object.clone());
            let other_server = RequestCapturingServer::new(other_object.clone());
            let dataset = two_partition_dataset(
                (matching_server.url(), matching_object.len()),
                (other_server.url(), other_object.len()),
            );
            let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
                .expect("browser DataFusion session should construct");
            session
                .open_parquet_dataset("events", dataset)
                .await
                .expect("dataset open should not eagerly bootstrap nonempty footers");

            let request = QueryRequest::new(
                "https://example.invalid/datasets/events",
                sql,
                ExecutionTarget::BrowserWasm,
            );
            let result = session
                .sql("events", &request)
                .await
                .unwrap_or_else(|error| panic!("{sql} should execute: {error:?}"));

            assert_eq!(
                result.runtime_result.row_count, 2,
                "{sql}: the TRIM subquery must see every partition"
            );
            assert!(
                !other_server.recorded_requests().is_empty(),
                "{sql}: the partition outside the outer WHERE is still read by the subquery"
            );
            assert_eq!(
                result.response.metrics.prebootstrap_files_pruned,
                Some(0),
                "{sql}"
            );
        });
    }
}

#[test]
fn session_does_not_prune_delta_stats_through_table_alias_column_lists() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let low_id_object = parquet_bytes_with_i64_columns(&[(1, 10), (2, 20)]);
        let high_id_object = parquet_bytes_with_i64_columns(&[(9, 90), (10, 100)]);
        let low_id_server = RequestCapturingServer::new(low_id_object.clone());
        let high_id_server = RequestCapturingServer::new(high_id_object.clone());
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![
                BrowserHttpFileDescriptor {
                    path: "part-low-id.parquet".to_string(),
                    url: low_id_server.url(),
                    size_bytes: u64::try_from(low_id_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::new(),
                    stats: Some(delta_i64_id_value_stats_json((1, 2), (10, 20))),
                    object_etag: None,
                },
                BrowserHttpFileDescriptor {
                    path: "part-high-id.parquet".to_string(),
                    url: high_id_server.url(),
                    size_bytes: u64::try_from(high_id_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::new(),
                    stats: Some(delta_i64_id_value_stats_json((9, 10), (90, 100))),
                    object_etag: None,
                },
            ],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");
        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("dataset open should not eagerly bootstrap nonempty footers");

        // The alias list swaps the names: alias `id` is the physical `value` column, which is
        // above 8 on every row, so all four rows match.
        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT value FROM events AS e(value, id) WHERE id > 8 ORDER BY value",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("aliased SQL should execute against every active file");

        assert_eq!(result.runtime_result.row_count, 4);
        assert!(
            !low_id_server.recorded_requests().is_empty(),
            "physical id stats must not prune a file for the aliased id column"
        );
        assert_eq!(result.response.metrics.prebootstrap_files_pruned, Some(0));
    });
}

#[test]
fn session_fail_opens_missing_malformed_incomplete_or_incompatible_delta_stats() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    for (case_name, stats) in [
        ("missing", None),
        ("malformed", Some("not-json".to_string())),
        (
            "incomplete",
            Some(r#"{"minValues":{"value":1},"nullCount":{"value":0}}"#.to_string()),
        ),
        (
            "type-incompatible",
            Some(
                r#"{"minValues":{"value":"1"},"maxValues":{"value":"9"},"nullCount":{"value":0}}"#
                    .to_string(),
            ),
        ),
    ] {
        runtime().block_on(async {
            let uncertain_object = parquet_bytes_with_i64_columns(&[(1, 1)]);
            let matching_object = parquet_bytes_with_i64_columns(&[(2, 25)]);
            let uncertain_server = RequestCapturingServer::new(uncertain_object.clone());
            let matching_server = RequestCapturingServer::new(matching_object.clone());
            let dataset = BrowserHttpParquetDatasetDescriptor {
                table_uri: format!("https://example.invalid/datasets/events-{case_name}"),
                partition_column_types: BTreeMap::new(),
                browser_compatibility: CapabilityReport::default(),
                required_capabilities: CapabilityReport::default(),
                files: vec![
                    BrowserHttpFileDescriptor {
                        path: format!("part-uncertain-{case_name}.parquet"),
                        url: uncertain_server.url(),
                        size_bytes: u64::try_from(uncertain_object.len())
                            .expect("object size should fit in u64"),
                        partition_values: BTreeMap::new(),
                        stats,
                        object_etag: None,
                    },
                    BrowserHttpFileDescriptor {
                        path: format!("part-matching-{case_name}.parquet"),
                        url: matching_server.url(),
                        size_bytes: u64::try_from(matching_object.len())
                            .expect("object size should fit in u64"),
                        partition_values: BTreeMap::new(),
                        stats: Some(delta_i64_stats_json("value", 25, 25)),
                        object_etag: None,
                    },
                ],
            };
            let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
                .expect("browser DataFusion session should construct");

            session
                .open_parquet_dataset("events", dataset.clone())
                .await
                .expect("dataset open should not eagerly bootstrap nonempty footers");
            let request = QueryRequest::new(
                dataset.table_uri,
                "SELECT id FROM events WHERE value > 10 ORDER BY id",
                ExecutionTarget::BrowserWasm,
            );
            let result = session
                .sql("events", &request)
                .await
                .unwrap_or_else(|error| panic!("{case_name} stats should fail open: {error:?}"));

            assert_eq!(result.runtime_result.row_count, 1, "case {case_name}");
            assert!(
                !uncertain_server.recorded_requests().is_empty(),
                "case {case_name}: uncertain stats file should still be bootstrapped"
            );
            assert!(
                !matching_server.recorded_requests().is_empty(),
                "case {case_name}: matching file should be bootstrapped"
            );
            assert_eq!(
                result.response.metrics.prebootstrap_candidate_files,
                Some(2),
                "case {case_name}"
            );
            assert_eq!(
                result.response.metrics.prebootstrap_files_pruned,
                Some(0),
                "case {case_name}"
            );
            assert_eq!(
                result.response.metrics.footer_reads_avoided,
                Some(0),
                "case {case_name}"
            );
            assert_eq!(
                result.response.metrics.prebootstrap_fail_open_count,
                Some(0),
                "case {case_name}"
            );
        });
    }
}

#[test]
fn session_pruned_noncandidate_unsupported_compression_is_not_bootstrapped() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let matching_object = parquet_bytes_with_i64_columns(&[(1, 12)]);
        let pruned_zstd_object = parquet_bytes_with_i64_columns_and_compression(
            &[(2, 30)],
            Compression::ZSTD(Default::default()),
        );
        let matching_server = RequestCapturingServer::new(matching_object.clone());
        let pruned_zstd_server = RequestCapturingServer::new(pruned_zstd_object.clone());
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::from([(
                "event_date".to_string(),
                PartitionColumnType::String,
            )]),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![
                BrowserHttpFileDescriptor {
                    path: "event_date=2026-06-25/part-ok.parquet".to_string(),
                    url: matching_server.url(),
                    size_bytes: u64::try_from(matching_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::from([(
                        "event_date".to_string(),
                        Some("2026-06-25".to_string()),
                    )]),
                    stats: None,
                    object_etag: None,
                },
                BrowserHttpFileDescriptor {
                    path: "event_date=2026-06-24/part-zstd.parquet".to_string(),
                    url: pruned_zstd_server.url(),
                    size_bytes: u64::try_from(pruned_zstd_object.len())
                        .expect("object size should fit in u64"),
                    partition_values: BTreeMap::from([(
                        "event_date".to_string(),
                        Some("2026-06-24".to_string()),
                    )]),
                    stats: None,
                    object_etag: None,
                },
            ],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("open should not reject nonempty datasets before candidate bootstrap");
        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE event_date = '2026-06-25'",
            ExecutionTarget::BrowserWasm,
        );
        let result = session
            .sql("events", &request)
            .await
            .expect("pruned noncandidate ZSTD file should not force an early rejection");

        assert_eq!(result.runtime_result.row_count, 1);
        assert!(!matching_server.recorded_requests().is_empty());
        assert!(pruned_zstd_server.recorded_requests().is_empty());
        assert_eq!(result.response.metrics.prebootstrap_files_pruned, Some(1));
        assert_eq!(result.response.metrics.footer_reads_avoided, Some(1));
    });
}

#[test]
fn session_rejects_zstd_candidate_before_data_scanning() {
    let _guard = PARQUET_DATASET_TEST_LOCK
        .lock()
        .expect("Parquet dataset tests should serialize local HTTP servers");

    runtime().block_on(async {
        let object = parquet_bytes_with_i64_columns_and_compression(
            &[(3, 25), (1, 5), (2, 12)],
            Compression::ZSTD(Default::default()),
        );
        let object_size = u64::try_from(object.len()).expect("object size should fit in u64");
        let server = RequestCapturingServer::new(object);
        let dataset = BrowserHttpParquetDatasetDescriptor {
            table_uri: "https://example.invalid/datasets/events".to_string(),
            partition_column_types: BTreeMap::new(),
            browser_compatibility: CapabilityReport::default(),
            required_capabilities: CapabilityReport::default(),
            files: vec![BrowserHttpFileDescriptor {
                path: "region=ap-south/part-00000.zstd.parquet".to_string(),
                url: server.url(),
                size_bytes: object_size,
                partition_values: BTreeMap::new(),
                stats: None,
                object_etag: None,
            }],
        };
        let mut session = BrowserDataFusionSession::new(browser_safe_http_config(), u64::MAX)
            .expect("browser DataFusion session should construct");

        session
            .open_parquet_dataset("events", dataset)
            .await
            .expect("open should cache nonempty descriptors without eager footer bootstrap");

        let request = QueryRequest::new(
            "https://example.invalid/datasets/events",
            "SELECT id FROM events WHERE value > 10",
            ExecutionTarget::BrowserWasm,
        );
        let error = session
            .sql("events", &request)
            .await
            .expect_err("ZSTD candidate files should fail during pre-scan bootstrap");

        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert!(
            error.message.contains("ZSTD"),
            "error should identify the unsupported compression codec: {}",
            error.message
        );
        assert!(
            error
                .message
                .contains("region=ap-south/part-00000.zstd.parquet"),
            "error should identify the incompatible file: {}",
            error.message
        );
    });
}

fn browser_safe_http_config() -> BrowserRuntimeConfig {
    BrowserRuntimeConfig {
        object_access_mode: BrowserObjectAccessMode::BrowserSafeHttp,
        allow_cloud_credentials: false,
        ..BrowserRuntimeConfig::default()
    }
}

fn single_identity_dataset(
    table_uri: &str,
    url: String,
    object_size: u64,
    object_etag: &str,
) -> BrowserHttpParquetDatasetDescriptor {
    BrowserHttpParquetDatasetDescriptor {
        table_uri: table_uri.to_string(),
        partition_column_types: BTreeMap::new(),
        browser_compatibility: CapabilityReport::default(),
        required_capabilities: CapabilityReport::default(),
        files: vec![BrowserHttpFileDescriptor {
            path: "part-000.parquet".to_string(),
            url,
            size_bytes: object_size,
            partition_values: BTreeMap::new(),
            stats: None,
            object_etag: Some(object_etag.to_string()),
        }],
    }
}

fn parquet_bytes_with_i64_columns(rows: &[(i64, i64)]) -> Vec<u8> {
    parquet_bytes_with_i64_columns_and_compression(rows, Compression::UNCOMPRESSED)
}

fn row_group_payload_ranges(object: &[u8]) -> Vec<(u64, u64)> {
    let trailer = object.len() - 8;
    let footer_len = u32::from_le_bytes(object[trailer..trailer + 4].try_into().unwrap()) as usize;
    let metadata =
        ParquetMetaDataReader::decode_metadata(&object[trailer - footer_len..trailer]).unwrap();
    metadata
        .row_groups()
        .iter()
        .map(|group| {
            assert_eq!(group.num_columns(), 1, "fixture has one payload column");
            group.column(0).byte_range()
        })
        .collect()
}

fn payload_requests(
    requests: &[CapturedRequest],
    object_size: u64,
    (offset, length): (u64, u64),
) -> impl Iterator<Item = &CapturedRequest> {
    let size = object_size as usize;
    requests.iter().filter(move |request| {
        let (start, end) = request
            .headers
            .get("range")
            .map_or((0, size - 1), |range| support::resolve_range(range, size));
        (start as u64) < offset + length && offset <= end as u64
    })
}

fn requested_payload_groups(
    requests: &[CapturedRequest],
    object_size: u64,
    payload: &[(u64, u64)],
) -> Vec<usize> {
    payload
        .iter()
        .enumerate()
        .filter_map(|(index, &extent)| {
            payload_requests(requests, object_size, extent)
                .next()
                .is_some()
                .then_some(index)
        })
        .collect()
}

fn parquet_bytes_with_i64_row_groups(row_groups: &[&[i64]]) -> Vec<u8> {
    let schema = Arc::new(
        parse_message_type("message schema { REQUIRED INT64 id; }")
            .expect("parquet schema should parse"),
    );
    let mut bytes = Vec::new();
    let mut writer = SerializedFileWriter::new(
        &mut bytes,
        schema,
        Arc::new(WriterProperties::builder().build()),
    )
    .expect("parquet writer should construct");

    for values in row_groups {
        let mut row_group = writer
            .next_row_group()
            .expect("row-group writer should construct");
        if let Some(mut column) = row_group
            .next_column()
            .expect("column writer should be returned")
        {
            column
                .typed::<Int64Type>()
                .write_batch(values, None, None)
                .expect("test parquet rows should write");
            column.close().expect("column writer should close");
        }
        row_group.close().expect("row-group writer should close");
    }

    writer.close().expect("parquet writer should close");
    bytes
}

fn parquet_bytes_with_i64_columns_and_compression(
    rows: &[(i64, i64)],
    compression: Compression,
) -> Vec<u8> {
    let schema = Arc::new(
        parse_message_type("message schema { REQUIRED INT64 id; REQUIRED INT64 value; }")
            .expect("parquet schema should parse"),
    );
    let mut bytes = Vec::new();
    let mut writer = SerializedFileWriter::new(
        &mut bytes,
        schema,
        Arc::new(
            WriterProperties::builder()
                .set_compression(compression)
                .build(),
        ),
    )
    .expect("parquet writer should construct");
    let ids = rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let values = rows.iter().map(|(_, value)| *value).collect::<Vec<_>>();

    let mut row_group = writer
        .next_row_group()
        .expect("row-group writer should construct");
    if let Some(mut column) = row_group
        .next_column()
        .expect("id column writer should be returned")
    {
        column
            .typed::<Int64Type>()
            .write_batch(&ids, None, None)
            .expect("id values should write");
        column.close().expect("id column writer should close");
    }
    if let Some(mut column) = row_group
        .next_column()
        .expect("value column writer should be returned")
    {
        column
            .typed::<Int64Type>()
            .write_batch(&values, None, None)
            .expect("value values should write");
        column.close().expect("value column writer should close");
    }
    row_group.close().expect("row-group writer should close");
    writer.close().expect("file writer should close");
    bytes
}

fn delta_i64_stats_json(column: &str, min_value: i64, max_value: i64) -> String {
    format!(
        r#"{{"minValues":{{"{column}":{min_value}}},"maxValues":{{"{column}":{max_value}}},"nullCount":{{"{column}":0}}}}"#
    )
}

fn delta_i64_id_value_stats_json(id: (i64, i64), value: (i64, i64)) -> String {
    format!(
        r#"{{"minValues":{{"id":{},"value":{}}},"maxValues":{{"id":{},"value":{}}},"nullCount":{{"id":0,"value":0}}}}"#,
        id.0, value.0, id.1, value.1
    )
}

fn two_partition_dataset(
    matching: (String, usize),
    other: (String, usize),
) -> BrowserHttpParquetDatasetDescriptor {
    let file =
        |path: &str, (url, size): (String, usize), event_date: &str| BrowserHttpFileDescriptor {
            path: path.to_string(),
            url,
            size_bytes: u64::try_from(size).expect("object size should fit in u64"),
            partition_values: BTreeMap::from([(
                "event_date".to_string(),
                Some(event_date.to_string()),
            )]),
            stats: None,
            object_etag: None,
        };
    BrowserHttpParquetDatasetDescriptor {
        table_uri: "https://example.invalid/datasets/events".to_string(),
        partition_column_types: BTreeMap::from([(
            "event_date".to_string(),
            PartitionColumnType::String,
        )]),
        browser_compatibility: CapabilityReport::default(),
        required_capabilities: CapabilityReport::default(),
        files: vec![
            file(
                "event_date=2026-06-25/part-000.parquet",
                matching,
                "2026-06-25",
            ),
            file(
                "event_date=2026-06-24/part-000.parquet",
                other,
                "2026-06-24",
            ),
        ],
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().expect("tokio runtime should be created")
}
