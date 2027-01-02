#![cfg(not(target_arch = "wasm32"))]

//! File pruning by partition value and Delta statistics in the shipped session.
//!
//! These cases come from the `plan_query_*` tests in `wasm-query-runtime/tests/browser_runtime.rs`.
//! They reach the predicate rules through the handwritten planner, but the session uses the same
//! rules to choose files before it reads any footer. Each case states the rows that the files hold
//! and how many files the filter rules out. A wrong rule shows up as missing rows or as a different
//! file count.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{cast::AsArray, types::Int64Type, ArrayRef, Int64Array, RecordBatch};
use arrow_ipc::reader::StreamReader;
use parquet::arrow::ArrowWriter;
use query_contract::{
    BrowserHttpFileDescriptor, BrowserHttpParquetDatasetDescriptor, CapabilityReport,
    ExecutionTarget, PartitionColumnType, QueryError, QueryErrorCode, QueryRequest,
};
use wasm_datafusion_session::BrowserDataFusionSession;
use wasm_query_runtime::BrowserRuntimeConfig;

#[allow(dead_code)]
#[path = "../../wasm-datafusion-poc/tests/support/mod.rs"]
mod support;
use support::RequestCapturingServer;

const TABLE_URI: &str = "https://example.invalid/events";

type PartitionValues<'a> = &'a [(&'a str, Option<&'a str>)];

struct Table {
    session: BrowserDataFusionSession,
    _servers: Vec<RequestCapturingServer>,
}

impl Table {
    /// Opens a table with one file per entry. Each file holds `(id, value)` rows and true
    /// `value` statistics.
    async fn open(
        types: &[(&str, PartitionColumnType)],
        files: &[(PartitionValues<'_>, &[(i64, i64)])],
    ) -> Result<Self, QueryError> {
        let mut servers = Vec::new();
        let mut descriptors = Vec::new();
        for (index, (partition_values, rows)) in files.iter().enumerate() {
            let bytes = parquet(rows);
            let size_bytes = bytes.len() as u64;
            let server = RequestCapturingServer::new(bytes);
            let min = rows.iter().map(|row| row.1).min().expect("rows");
            let max = rows.iter().map(|row| row.1).max().expect("rows");
            descriptors.push(BrowserHttpFileDescriptor {
                path: format!("part-{index}.parquet"),
                url: server.url(),
                size_bytes,
                partition_values: partition_values
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), value.map(str::to_owned)))
                    .collect(),
                stats: Some(format!(
                    r#"{{"minValues":{{"value":{min}}},"maxValues":{{"value":{max}}},"nullCount":{{"value":0}}}}"#
                )),
                object_etag: None,
            });
            servers.push(server);
        }
        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)?;
        session
            .open_parquet_dataset(
                "events",
                BrowserHttpParquetDatasetDescriptor {
                    table_uri: TABLE_URI.to_owned(),
                    partition_column_types: types
                        .iter()
                        .map(|(name, kind)| ((*name).to_owned(), *kind))
                        .collect::<BTreeMap<_, _>>(),
                    browser_compatibility: CapabilityReport::default(),
                    required_capabilities: CapabilityReport::default(),
                    files: descriptors,
                },
            )
            .await?;
        Ok(Self {
            session,
            _servers: servers,
        })
    }

    /// Returns the sorted ids that match `filter` and the number of files ruled out by it.
    async fn select(&mut self, filter: &str) -> Result<(Vec<i64>, u64), QueryError> {
        self.run(&format!("SELECT id FROM events WHERE {filter} ORDER BY id"))
            .await
    }

    async fn run(&mut self, sql: &str) -> Result<(Vec<i64>, u64), QueryError> {
        let request = QueryRequest::new(TABLE_URI, sql, ExecutionTarget::BrowserWasm);
        let result = self.session.sql("events", &request).await?;
        let mut ids = Vec::new();
        for batch in StreamReader::try_new(result.runtime_result.ipc_bytes.as_ref(), None)
            .expect("result should be an Arrow IPC stream")
        {
            let batch = batch.expect("batch should decode");
            ids.extend_from_slice(batch.column(0).as_primitive::<Int64Type>().values());
        }
        let pruned = result.response.metrics.prebootstrap_files_pruned;
        Ok((ids, pruned.expect("pruning should be reported")))
    }

    async fn assert_cases(&mut self, cases: &[(&str, &[i64], u64)]) {
        for (filter, ids, pruned) in cases {
            let actual = self
                .select(filter)
                .await
                .unwrap_or_else(|error| panic!("{filter}: {error:?}"));
            assert_eq!(actual, (ids.to_vec(), *pruned), "{filter}");
        }
    }
}

fn parquet(rows: &[(i64, i64)]) -> Vec<u8> {
    let column = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([
        ("id", column(rows.iter().map(|row| row.0).collect())),
        ("value", column(rows.iter().map(|row| row.1).collect())),
    ])
    .expect("batch should build");
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).expect("writer");
    writer.write(&batch).expect("batch should write");
    writer.close().expect("file should close");
    bytes
}

async fn categories() -> Table {
    Table::open(
        &[("category", PartitionColumnType::String)],
        &[
            (&[("category", Some("A"))], &[(1, 10), (3, 30)]),
            (&[("category", Some("B"))], &[(2, 20), (4, 40), (5, 50)]),
            (&[("category", Some("C"))], &[(6, 60)]),
        ],
    )
    .await
    .expect("table should open")
}

#[tokio::test]
async fn filters_prune_only_the_files_they_rule_out() {
    categories()
        .await
        .assert_cases(&[
            ("category = 'C'", &[6], 2),
            ("'C' = category", &[6], 2),
            ("category IN ('A', 'B')", &[1, 2, 3, 4, 5], 1),
            ("category NOT IN ('A')", &[2, 4, 5, 6], 0),
            // OR is not lowered, so every file is read.
            ("category = 'A' OR category = 'C'", &[1, 3, 6], 0),
            // A predicate that cannot prune leaves its sibling's pruning in place.
            ("category = 'C' AND value <> 0", &[6], 2),
            ("value >= 40 AND category <> 'A'", &[4, 5, 6], 1),
            ("40 <= value", &[4, 5, 6], 1),
            // Partition values and statistics combine.
            ("category IN ('A', 'B') AND value >= 40", &[4, 5], 2),
            // A filter that rules out every file reads them all and returns no rows.
            ("category = 'A' AND category = 'B'", &[], 0),
            ("value > 1000", &[], 0),
        ])
        .await;
}

#[tokio::test]
async fn subquery_that_shadows_the_table_does_not_prune_by_its_columns() {
    let mut table = categories().await;
    let (ids, pruned) = table
        .run(
            "SELECT value FROM (SELECT id AS value, value AS id FROM events) AS events \
             WHERE id > 30 ORDER BY value",
        )
        .await
        .expect("query should run");
    assert_eq!((ids, pruned), (vec![4, 5, 6], 0));

    // The handwritten engine ran the same query as a CTE. The session refuses every WITH clause.
    let error = table
        .run(
            "WITH events AS (SELECT id AS value, value AS id FROM events) \
             SELECT value FROM events WHERE id > 30 ORDER BY value",
        )
        .await
        .expect_err("WITH is outside the session's SQL scope");
    assert_eq!(error.code, QueryErrorCode::InvalidRequest);
}

#[tokio::test]
async fn null_partition_values_match_only_null_tests() {
    Table::open(
        &[("region", PartitionColumnType::String)],
        &[
            (&[("region", None)], &[(1, 10), (2, 20)]),
            (&[("region", Some("us-east"))], &[(3, 30), (4, 40), (5, 50)]),
        ],
    )
    .await
    .expect("table should open")
    .assert_cases(&[
        ("region IS NULL", &[1, 2], 1),
        ("region IS NOT NULL", &[3, 4, 5], 1),
        ("region = 'us-east'", &[3, 4, 5], 1),
        ("region IS NULL OR region = 'us-east'", &[1, 2, 3, 4, 5], 0),
        ("region <> 'us-west'", &[3, 4, 5], 0),
    ])
    .await;
}

#[tokio::test]
async fn partition_literals_compare_by_the_declared_type() {
    Table::open(
        &[
            ("day", PartitionColumnType::Int64),
            ("enabled", PartitionColumnType::Boolean),
            ("region", PartitionColumnType::String),
        ],
        &[
            (
                &[
                    ("day", Some("7")),
                    ("enabled", Some("true")),
                    ("region", Some("US")),
                ],
                &[(1, 10), (2, 20)],
            ),
            (
                &[
                    ("day", Some("8")),
                    ("enabled", Some("false")),
                    ("region", Some("us")),
                ],
                &[(3, 30), (4, 40), (5, 50)],
            ),
            (
                &[
                    ("day", Some("-3")),
                    ("enabled", Some("true")),
                    ("region", Some("007")),
                ],
                &[(6, 60), (7, 70)],
            ),
        ],
    )
    .await
    .expect("table should open")
    .assert_cases(&[
        ("day = 7", &[1, 2], 2),
        ("day = -3", &[6, 7], 2),
        ("enabled = true", &[1, 2, 6, 7], 1),
        ("region = '007'", &[6, 7], 2),
        ("region = 'US'", &[1, 2], 2),
        // A string literal against a number is left to the query engine, which converts it.
        ("day = '7'", &[1, 2], 0),
    ])
    .await;
}

#[tokio::test]
async fn partition_values_that_cannot_be_compared_never_prune() {
    // "007" is not the canonical spelling of an integer, so comparing it as text with 7 would drop
    // its rows without a word. The session reads the file and refuses to guess the value.
    let mut table = Table::open(
        &[("day", PartitionColumnType::Int64)],
        &[
            (&[("day", Some("007"))], &[(1, 10)]),
            (&[("day", Some("8"))], &[(2, 20)]),
        ],
    )
    .await
    .expect("table should open");
    let error = table
        .select("day = 7")
        .await
        .expect_err("a value that cannot be typed must not be skipped silently");
    assert_eq!(error.code, QueryErrorCode::FallbackRequired);
    assert!(error.message.contains("'007'"), "{error:?}");
}
