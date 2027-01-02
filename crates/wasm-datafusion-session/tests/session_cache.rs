#![cfg(not(target_arch = "wasm32"))]

//! Table cache and request-limit behaviour of the shipped session.
//!
//! These cases come from `wasm-query-session/tests/session.rs`, which covers the same contract for
//! the handwritten engine.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use parquet::arrow::ArrowWriter;
use query_contract::{
    BrowserHttpFileDescriptor, BrowserHttpSnapshotDescriptor, CapabilityReport, ExecutionTarget,
    QueryErrorCode, QueryRequest, QueryResource, QueryRuntimeLimits,
};
use wasm_datafusion_session::BrowserDataFusionSession;
use wasm_query_runtime::BrowserRuntimeConfig;

#[allow(dead_code)]
#[path = "../../wasm-datafusion-poc/tests/support/mod.rs"]
mod support;
use support::RequestCapturingServer;

/// A one-file table holding ids 1, 2 and 3.
fn three_rows(name: &str) -> (BrowserHttpSnapshotDescriptor, RequestCapturingServer) {
    let batch = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
    )])
    .expect("batch should build");
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).expect("writer");
    writer.write(&batch).expect("batch should write");
    writer.close().expect("file should close");

    let size_bytes = bytes.len() as u64;
    let server = RequestCapturingServer::new_with_etag(bytes, Some("\"v1\"".to_owned()));
    let descriptor = BrowserHttpSnapshotDescriptor {
        table_uri: format!("https://example.invalid/{name}"),
        snapshot_version: 1,
        partition_column_types: BTreeMap::new(),
        browser_compatibility: CapabilityReport::default(),
        required_capabilities: CapabilityReport::default(),
        active_files: vec![BrowserHttpFileDescriptor {
            path: "part-0.parquet".to_owned(),
            url: server.url(),
            size_bytes,
            partition_values: BTreeMap::new(),
            stats: None,
            object_etag: Some("\"v1\"".to_owned()),
        }],
    };
    (descriptor, server)
}

fn select_ids(name: &str) -> QueryRequest {
    QueryRequest::new(
        format!("https://example.invalid/{name}"),
        format!("SELECT id FROM {name} ORDER BY id"),
        ExecutionTarget::BrowserWasm,
    )
}

fn session(max_cached_bytes: u64) -> BrowserDataFusionSession {
    BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), max_cached_bytes)
        .expect("session should construct")
}

#[tokio::test]
async fn memory_budget_evicts_the_least_recently_used_table() {
    let tables = ["a", "b", "c"].map(three_rows);
    let mut unlimited = session(u64::MAX);
    unlimited
        .open_delta_table("a", tables[0].0.clone())
        .await
        .expect("table should open");
    let unprepared_bytes = unlimited.cached_bytes();
    unlimited
        .sql("a", &select_ids("a"))
        .await
        .expect("query should run");
    let prepared_bytes = unlimited.cached_bytes();
    assert!(prepared_bytes > unprepared_bytes && unprepared_bytes > 0);

    // Room for one queried table and one unqueried table.
    let mut session = session(prepared_bytes + unprepared_bytes);
    for (name, (descriptor, _)) in ["a", "b"].into_iter().zip(&tables) {
        session
            .open_delta_table(name, descriptor.clone())
            .await
            .expect("table should open");
    }
    assert_eq!(session.table_count(), 2);
    // Querying `a` makes `b` the least recently used table, and the budget is now full.
    session
        .sql("a", &select_ids("a"))
        .await
        .expect("query should run");
    assert_eq!(session.table_count(), 2);

    session
        .open_delta_table("c", tables[2].0.clone())
        .await
        .expect("table should open");
    assert!(session.contains_table("a") && session.contains_table("c"));
    assert!(!session.contains_table("b"));
    assert!(session.cached_bytes() <= session.max_cached_bytes());
    session
        .sql("b", &select_ids("b"))
        .await
        .expect_err("an evicted table must not answer");
    // The table in use survives even when it alone fills the budget.
    let result = session
        .sql("c", &select_ids("c"))
        .await
        .expect("the newest table should answer");
    assert_eq!(result.runtime_result.row_count, 3);
}

#[tokio::test]
async fn disposing_a_table_releases_its_cached_bytes() {
    let (descriptor, _server) = three_rows("a");
    let mut session = session(u64::MAX);
    session
        .open_delta_table("a", descriptor)
        .await
        .expect("table should open");
    let result = session
        .sql("a", &select_ids("a"))
        .await
        .expect("query should run");
    assert!(
        result.response.explain.is_none(),
        "explain is off by default"
    );
    assert!(session.cached_bytes() > 0);

    assert!(session.dispose_table("a"));
    assert_eq!((session.cached_bytes(), session.table_count()), (0, 0));
    assert!(!session.dispose_table("a"));
    session
        .sql("a", &select_ids("a"))
        .await
        .expect_err("a disposed table must not answer");
}

#[tokio::test]
async fn request_row_limit_refuses_a_larger_result() {
    let (descriptor, _server) = three_rows("a");
    let mut session = session(u64::MAX);
    session
        .open_delta_table("a", descriptor)
        .await
        .expect("table should open");
    let mut request = select_ids("a");
    for (limit, allowed) in [(2, false), (3, true)] {
        request.options.runtime_limits = Some(QueryRuntimeLimits {
            max_result_rows: Some(limit),
            ..QueryRuntimeLimits::default()
        });
        match session.sql("a", &request).await {
            Ok(result) => {
                assert!(allowed, "3 rows passed a limit of {limit}");
                assert_eq!(result.runtime_result.row_count, 3);
            }
            Err(error) => {
                assert!(!allowed, "limit {limit}: {error:?}");
                // The legacy engine asked for a fallback here. The shipped contract reports the
                // exhausted resource and leaves the retry decision to the caller.
                assert_eq!(error.code, QueryErrorCode::ResourceExhausted);
                assert_eq!(
                    error.resource_details.map(|details| details.resource),
                    Some(QueryResource::ResultOutput)
                );
            }
        }
    }
}

#[tokio::test]
async fn plain_http_data_files_are_refused_when_the_table_opens() {
    let (mut descriptor, _server) = three_rows("a");
    descriptor.active_files[0].url = "http://storage.example.com/part-0.parquet".to_owned();
    let mut session = session(u64::MAX);
    let error = session
        .open_delta_table("a", descriptor)
        .await
        .expect_err("plain HTTP is allowed for loopback only");
    assert_eq!(error.code, QueryErrorCode::SecurityPolicyViolation);
    assert!(!session.contains_table("a"));
}
