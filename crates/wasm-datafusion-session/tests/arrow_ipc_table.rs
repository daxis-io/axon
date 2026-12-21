#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, Date32Array, Decimal128Array, DictionaryArray, Int64Array, RecordBatch, StringArray,
};
use arrow_ipc::{
    reader::StreamReader,
    writer::{IpcWriteOptions, StreamWriter},
    CompressionType,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use query_contract::{
    BrowserHttpParquetDatasetDescriptor, CapabilityReport, ExecutionTarget, QueryError,
    QueryErrorCode, QueryRequest,
};
use wasm_datafusion_session::{ArrowIpcTableLimits, BrowserDataFusionSession};
use wasm_query_runtime::{BrowserObjectAccessMode, BrowserRuntimeConfig};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().expect("tokio runtime should be created")
}

fn session() -> BrowserDataFusionSession {
    let config = BrowserRuntimeConfig {
        object_access_mode: BrowserObjectAccessMode::BrowserSafeHttp,
        allow_cloud_credentials: false,
        ..BrowserRuntimeConfig::default()
    };
    BrowserDataFusionSession::new(config, u64::MAX).expect("browser DataFusion session constructs")
}

/// Exact analytical types that Axon results carry: Decimal128 money and Date32 days.
fn analytics_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Decimal128(38, 2), false),
        Field::new("event_date", DataType::Date32, true),
        Field::new("label", DataType::Utf8, true),
    ]));
    let amount = Decimal128Array::from(vec![100_i128, 1234, 99_999])
        .with_precision_and_scale(38, 2)
        .expect("decimal precision and scale are valid");
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(amount),
            Arc::new(Date32Array::from(vec![Some(20_000), Some(20_001), None])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
        ],
    )
    .expect("analytics batch is well formed")
}

fn ipc_stream(batch: &RecordBatch) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut writer =
        StreamWriter::try_new(&mut bytes, &batch.schema()).expect("IPC stream writer constructs");
    writer.write(batch).expect("batch writes");
    writer.finish().expect("IPC stream finishes");
    drop(writer);
    bytes
}

async fn query(
    session: &mut BrowserDataFusionSession,
    name: &str,
    sql: &str,
) -> Result<(SchemaRef, Vec<RecordBatch>), QueryError> {
    let result = session
        .sql(
            name,
            &QueryRequest {
                table_uri: format!("axon-local:{name}"),
                snapshot_version: None,
                sql: sql.into(),
                preferred_target: ExecutionTarget::BrowserWasm,
                parameters: Vec::new(),
                options: Default::default(),
            },
        )
        .await?;
    assert_eq!(result.response.executed_on, ExecutionTarget::BrowserWasm);
    assert_eq!(result.response.metrics.bytes_fetched, 0);
    assert!(result.response.fallback_reason.is_none());
    let reader = StreamReader::try_new(result.runtime_result.ipc_bytes.as_ref(), None).unwrap();
    Ok((
        reader.schema(),
        reader.collect::<Result<Vec<_>, _>>().unwrap(),
    ))
}

fn default_limits() -> ArrowIpcTableLimits {
    ArrowIpcTableLimits::default()
}

fn empty_snapshot() -> BrowserHttpParquetDatasetDescriptor {
    BrowserHttpParquetDatasetDescriptor {
        table_uri: "https://example.invalid/datasets/other".to_string(),
        partition_column_types: BTreeMap::new(),
        browser_compatibility: CapabilityReport::default(),
        required_capabilities: CapabilityReport::default(),
        files: Vec::new(),
    }
}

#[test]
fn registered_ipc_table_serves_repeated_follow_up_queries_with_exact_types() {
    runtime().block_on(async {
        let mut session = session();
        let bytes = ipc_stream(&analytics_batch());

        let summary = session
            .register_arrow_ipc_table("events", &bytes, default_limits())
            .await
            .expect("IPC stream registers");
        assert_eq!(summary.row_count, 3);
        assert_eq!(summary.batch_count, 1);
        assert_eq!(summary.input_bytes, bytes.len() as u64);
        assert_eq!(session.arrow_ipc_table_count(), 1);
        assert!(!session.contains_table("events"));
        assert!(session.table("events").is_none());
        assert_eq!(session.arrow_ipc_table("events"), Some(&summary));

        let (_, count) = query(
            &mut session,
            "events",
            "SELECT COUNT(*) AS rows FROM events",
        )
        .await
        .expect("first follow-up query runs");
        let rows = count[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("COUNT(*) is Int64");
        assert_eq!(rows.value(0), 3);

        let (schema, detail) = query(
            &mut session,
            "events",
            "SELECT amount, event_date FROM EVENTS WHERE id = 2",
        )
        .await
        .expect("second follow-up query runs");
        assert_eq!(schema.field(0).data_type(), &DataType::Decimal128(38, 2));
        assert_eq!(schema.field(1).data_type(), &DataType::Date32);
        let amount = detail[0]
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("amount is Decimal128");
        let date = detail[0]
            .column(1)
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("event_date is Date32");
        assert_eq!(amount.value(0), 1234);
        assert_eq!(date.value(0), 20_001);

        // The same statement still runs after the second query: the table is reusable.
        let (_, again) = query(
            &mut session,
            "events",
            "SELECT COUNT(*) AS rows FROM events",
        )
        .await
        .expect("table remains queryable");
        let rows = again[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("COUNT(*) is Int64");
        assert_eq!(rows.value(0), 3);
    });
}

#[test]
fn malformed_oversized_and_duplicate_input_leave_no_partial_table_and_no_clobber() {
    runtime().block_on(async {
        let mut session = session();
        let good = ipc_stream(&analytics_batch());
        session
            .register_arrow_ipc_table("events", &good, default_limits())
            .await
            .expect("baseline table registers");

        // Duplicate of an IPC table: rejected, original still answers the same way.
        let duplicate = session
            .register_arrow_ipc_table("events", &good, default_limits())
            .await
            .expect_err("duplicate IPC name must fail");
        assert_eq!(duplicate.code, QueryErrorCode::InvalidRequest);
        let (_, count) = query(
            &mut session,
            "events",
            "SELECT COUNT(*) AS rows FROM events",
        )
        .await
        .expect("original table survives a rejected duplicate");
        assert_eq!(
            count[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("COUNT(*) is Int64")
                .value(0),
            3
        );
        assert_eq!(session.arrow_ipc_table_count(), 1);

        // Snapshot opens must not replace an IPC table either.
        let clobber = session
            .open_parquet_dataset("events", empty_snapshot())
            .await
            .expect_err("snapshot open must not clobber an IPC table");
        assert_eq!(clobber.code, QueryErrorCode::InvalidRequest);
        assert!(session.arrow_ipc_table("events").is_some());

        // Duplicate of a snapshot table: an IPC registration is rejected and the snapshot is kept.
        session
            .open_parquet_dataset("snapshot_table", empty_snapshot())
            .await
            .expect("snapshot table opens");
        for alias in ["EVENTS", "public.events", "datafusion.public.events"] {
            let error = session
                .open_parquet_dataset(alias, empty_snapshot())
                .await
                .expect_err("snapshot aliases must not clobber the local table");
            assert_eq!(error.code, QueryErrorCode::InvalidRequest);
            let checkpoint = session
                .open_canonical_checkpoint_table(
                    alias.to_owned(),
                    "https://example.invalid/checkpoint/".to_owned(),
                    None,
                    "[]",
                )
                .await
                .expect_err("checkpoint opens must refuse the occupied name before staging");
            assert_eq!(checkpoint.code, QueryErrorCode::InvalidRequest);
            assert!(checkpoint.message.contains("already has a table named"));
        }
        session
            .open_parquet_dataset("PUBLIC.alias", empty_snapshot())
            .await
            .unwrap();
        assert_eq!(
            session
                .register_arrow_ipc_table("alias", &good, default_limits())
                .await
                .unwrap_err()
                .code,
            QueryErrorCode::InvalidRequest,
        );

        let over_snapshot = session
            .register_arrow_ipc_table("snapshot_table", &good, default_limits())
            .await
            .expect_err("IPC name colliding with a snapshot must fail");
        assert_eq!(over_snapshot.code, QueryErrorCode::InvalidRequest);
        assert!(session.arrow_ipc_table("snapshot_table").is_none());
        assert!(session.table("snapshot_table").is_some());

        // Truncated input fails as malformed, without a table.
        let truncated = &good[..good.len() - 10];
        let error = session
            .register_arrow_ipc_table("truncated", truncated, default_limits())
            .await
            .expect_err("truncated stream must fail");
        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(session.arrow_ipc_table("truncated").is_none());
        assert!(!session.contains_table("truncated"));

        // Garbage with a small declared metadata length reaches the flatbuffer check and fails as
        // malformed, without a table.
        let garbage: &[u8] = &[5, 0, 0, 0, b'h', b'e', b'l', b'l', b'o'];
        let error = session
            .register_arrow_ipc_table("garbage", garbage, default_limits())
            .await
            .expect_err("garbage must fail");
        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(session.arrow_ipc_table("garbage").is_none());

        // Oversized input is refused before parsing.
        let oversized = ArrowIpcTableLimits {
            max_input_bytes: (good.len() - 1) as u64,
            ..default_limits()
        };
        let error = session
            .register_arrow_ipc_table("oversized", &good, oversized)
            .await
            .expect_err("oversized input must fail");
        assert_eq!(error.code, QueryErrorCode::ResourceExhausted);
        assert!(session.arrow_ipc_table("oversized").is_none());

        // Trailing bytes after the end-of-stream marker are rejected.
        let mut trailing = good.clone();
        trailing.extend_from_slice(&[0, 0, 0, 0]);
        let error = session
            .register_arrow_ipc_table("trailing", &trailing, default_limits())
            .await
            .expect_err("trailing bytes must fail");
        assert_eq!(error.code, QueryErrorCode::InvalidRequest);

        // The baseline is still exactly what it was after every rejected attempt.
        assert_eq!(session.arrow_ipc_table_count(), 1);
        assert_eq!(
            session
                .arrow_ipc_table("events")
                .expect("baseline still registered")
                .row_count,
            3
        );
    });
}

#[test]
fn dictionary_columns_and_invalid_names_are_rejected_with_explicit_codes() {
    runtime().block_on(async {
        let mut session = session();

        let tags: DictionaryArray<Int32Type> = vec!["a", "b", "a"].into_iter().collect();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "tag",
            tags.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(tags)]).unwrap();
        let error = session
            .register_arrow_ipc_table("tags", &ipc_stream(&batch), default_limits())
            .await
            .expect_err("dictionary input is unsupported");
        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert!(session.arrow_ipc_table("tags").is_none());

        for name in [
            "Events",
            "1events",
            "",
            "events-v2",
            "a".repeat(64).as_str(),
        ] {
            let error = session
                .register_arrow_ipc_table(name, &ipc_stream(&analytics_batch()), default_limits())
                .await
                .expect_err("invalid table name must fail");
            assert_eq!(error.code, QueryErrorCode::InvalidRequest, "name {name:?}");
        }
        assert_eq!(session.arrow_ipc_table_count(), 0);
    });
}

#[test]
fn aggregate_limit_refuses_a_second_table_and_keeps_the_first() {
    runtime().block_on(async {
        let mut session = session();
        let bytes = ipc_stream(&analytics_batch());
        let first = session
            .register_arrow_ipc_table("first", &bytes, default_limits())
            .await
            .expect("first table registers");
        let tight = ArrowIpcTableLimits {
            max_aggregate_retained_bytes: first.retained_bytes,
            max_retained_bytes: first.retained_bytes,
            ..default_limits()
        };
        let error = session
            .register_arrow_ipc_table("second", &bytes, tight)
            .await
            .expect_err("aggregate limit must refuse a second table");
        assert_eq!(error.code, QueryErrorCode::ResourceExhausted);
        assert!(session.arrow_ipc_table("second").is_none());
        assert!(session.arrow_ipc_table("first").is_some());
        assert_eq!(session.arrow_ipc_retained_bytes(), first.retained_bytes);
        assert!(session.dispose_arrow_ipc_table("first").unwrap());
        let second = session
            .register_arrow_ipc_table("second", &bytes, tight)
            .await
            .unwrap();
        assert_eq!(session.arrow_ipc_retained_bytes(), second.retained_bytes);
    });
}

#[test]
fn empty_tables_are_charged_and_share_the_session_count_limit() {
    runtime().block_on(async {
        let mut session = session();
        let empty = ipc_stream(&RecordBatch::new_empty(analytics_batch().schema()));
        for index in 0..32 {
            let summary = session
                .register_arrow_ipc_table(&format!("t{index}"), &empty, default_limits())
                .await
                .unwrap();
            assert_eq!(summary.row_count, 0);
            assert!(summary.retained_bytes > 0);
        }
        let error = session
            .register_arrow_ipc_table("overflow", &empty, default_limits())
            .await
            .unwrap_err();
        assert_eq!(error.code, QueryErrorCode::ResourceExhausted);
        assert!(session.dispose_arrow_ipc_table("t0").unwrap());
        session
            .register_arrow_ipc_table("overflow", &empty, default_limits())
            .await
            .unwrap();
    });
}

#[test]
fn follow_up_sql_is_scoped_to_the_named_table() {
    runtime().block_on(async {
        let mut session = session();
        session
            .register_arrow_ipc_table("events", &ipc_stream(&analytics_batch()), default_limits())
            .await
            .expect("table registers");
        session
            .open_parquet_dataset("snapshot_table", empty_snapshot())
            .await
            .expect("snapshot table opens");

        session
            .open_parquet_dataset(r#""EVENTS""#, empty_snapshot())
            .await
            .expect("the quoted uppercase snapshot name is distinct from the local table name");

        for sql in [
            "SELECT COUNT(*) FROM snapshot_table",
            "SELECT (SELECT COUNT(*) FROM UNNEST(ARRAY[1])) FROM events",
            "CREATE TABLE copy AS SELECT * FROM events",
            "SELECT * FROM events; SELECT * FROM events",
            "TABLE events",
            r#"SELECT * FROM "EVENTS""#,
            "SELECT * FROM public.events",
        ] {
            let error = query(&mut session, "events", sql).await.unwrap_err();
            assert_eq!(error.code, QueryErrorCode::InvalidRequest, "{sql}");
        }

        let error = query(&mut session, "missing", "SELECT 1 FROM missing")
            .await
            .expect_err("unknown IPC table must fail");
        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
    });
}

#[test]
fn failed_local_planning_does_not_change_next_query_budget() {
    runtime().block_on(async {
        let mut session = session();
        session
            .register_arrow_ipc_table("events", &ipc_stream(&analytics_batch()), default_limits())
            .await
            .unwrap();
        let mut request = QueryRequest::new(
            "axon-local:events",
            "SELECT unknown_column FROM events",
            ExecutionTarget::BrowserWasm,
        );
        request.options.runtime_limits = Some(query_contract::QueryRuntimeLimits {
            max_result_rows: Some(1),
            ..Default::default()
        });
        session.sql("events", &request).await.unwrap_err();
        let (_, batches) = query(&mut session, "events", "SELECT id FROM events")
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    });
}

#[test]
fn dispose_makes_the_table_inaccessible_and_allows_name_reuse() {
    runtime().block_on(async {
        let mut session = session();
        let bytes = ipc_stream(&analytics_batch());
        session
            .register_arrow_ipc_table("events", &bytes, default_limits())
            .await
            .expect("table registers");
        query(&mut session, "events", "SELECT COUNT(*) FROM events")
            .await
            .expect("table answers before disposal");

        assert!(session.dispose_arrow_ipc_table("events").unwrap());
        assert!(session.arrow_ipc_table("events").is_none());
        assert_eq!(session.arrow_ipc_retained_bytes(), 0);
        let error = query(&mut session, "events", "SELECT COUNT(*) FROM events")
            .await
            .expect_err("disposed table must be inaccessible");
        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(!session.dispose_arrow_ipc_table("events").unwrap());

        // The name is free again after disposal.
        session
            .register_arrow_ipc_table("events", &bytes, default_limits())
            .await
            .expect("disposed name can be registered again");
        assert!(session.dispose_table("events"));
        assert!(session.arrow_ipc_table("events").is_none());
    });
}

#[test]
fn limits_are_validated_before_any_parsing() {
    runtime().block_on(async {
        let mut session = session();
        let bytes = ipc_stream(&analytics_batch());
        let limits = default_limits();
        let oversize = limits
            .validate_input_bytes(limits.max_input_bytes + 1)
            .unwrap_err();
        assert_eq!(oversize.code, QueryErrorCode::ResourceExhausted);
        let details = oversize.resource_details.unwrap();
        assert_eq!(
            details.resource,
            query_contract::QueryResource::OperatorMemory
        );
        assert_eq!(
            details.reason,
            query_contract::QueryResourceReason::QuotaExceeded
        );

        let zero_rows = ArrowIpcTableLimits {
            max_rows: 0,
            ..default_limits()
        };
        let error = session
            .register_arrow_ipc_table("events", &bytes, zero_rows)
            .await
            .expect_err("zero row limit must fail");
        assert_eq!(error.code, QueryErrorCode::InvalidRequest);

        let row_cap = ArrowIpcTableLimits {
            max_rows: 2,
            ..default_limits()
        };
        let error = session
            .register_arrow_ipc_table("events", &bytes, row_cap)
            .await
            .expect_err("row limit must refuse a three-row table");
        assert_eq!(error.code, QueryErrorCode::ResourceExhausted);
        assert_eq!(session.arrow_ipc_table_count(), 0);
    });
}

#[test]
fn malformed_record_batch_buffer_cannot_reach_arrow_reader() {
    runtime().block_on(async {
        let mut session = session();
        let mut bytes = ipc_stream(&analytics_batch());
        let schema_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let start = 8 + schema_len;
        let batch_len =
            u32::from_le_bytes(bytes[start + 4..start + 8].try_into().unwrap()) as usize;
        let metadata = &bytes[start + 8..start + 8 + batch_len];
        let message = arrow_ipc::root_as_message(metadata).unwrap();
        let buffer = message
            .header_as_record_batch()
            .unwrap()
            .buffers()
            .unwrap()
            .get(0);
        let offset = buffer.0.as_ptr() as usize - bytes.as_ptr() as usize;
        bytes[offset..offset + 8].copy_from_slice(&i64::MAX.to_le_bytes());

        let error = session
            .register_arrow_ipc_table("events", &bytes, default_limits())
            .await
            .unwrap_err();
        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(session.arrow_ipc_retained_bytes(), 0);
    });
}

#[test]
fn compressed_input_is_refused_before_decode_and_name_remains_available() {
    runtime().block_on(async {
        let mut session = session();
        let batch = analytics_batch();
        let mut bytes = Vec::new();
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::ZSTD))
            .unwrap();
        let mut writer =
            StreamWriter::try_new_with_options(&mut bytes, &batch.schema(), options).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);

        let error = session
            .register_arrow_ipc_table("events", &bytes, default_limits())
            .await
            .unwrap_err();
        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert_eq!(session.arrow_ipc_retained_bytes(), 0);
        session
            .register_arrow_ipc_table("events", &ipc_stream(&batch), default_limits())
            .await
            .unwrap();
    });
}

#[test]
fn string_column_is_utf8_validated_at_registration() {
    // Bytes 0xFF are not valid UTF-8. Full validation has to reject them before DataFusion sees
    // the column, so the rejection is an error here rather than undefined string access later.
    runtime().block_on(async {
        let mut session = session();
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let strings = StringArray::from(vec!["ok"]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(strings)]).unwrap();
        let mut bytes = ipc_stream(&batch);
        // The value "ok" is the only payload bytes of the column, so corrupt them in place.
        let at = bytes
            .windows(2)
            .position(|window| window == b"ok")
            .expect("payload bytes are present");
        bytes[at] = 0xFF;
        let result = session
            .register_arrow_ipc_table("strings", &bytes, default_limits())
            .await;
        assert!(result.is_err(), "invalid UTF-8 must not register");
        assert!(session.arrow_ipc_table("strings").is_none());
    });
}
