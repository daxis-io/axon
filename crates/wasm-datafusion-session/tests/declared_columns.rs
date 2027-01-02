//! The declared table schema, not the Parquet files, decides the columns of a Delta table.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Int32Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMillisecondArray,
};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::ArrowWriter;
use query_contract::{
    BrowserHttpFileDescriptor, BrowserHttpSnapshotDescriptor, CapabilityReport, ExecutionTarget,
    PartitionColumnType, QueryError, QueryRequest,
};
use wasm_datafusion_session::BrowserDataFusionSession;
use wasm_query_runtime::{BrowserObjectAccessMode, BrowserRuntimeConfig};

#[path = "../../wasm-datafusion-poc/tests/support/mod.rs"]
#[allow(dead_code)]
mod support;

use support::RequestCapturingServer;

const STRONG_ETAG: Option<&str> = Some("\"v1\"");
const ID_NAME: &[(&str, &str, bool)] = &[("id", "long", true), ("name", "string", true)];

struct Table {
    session: BrowserDataFusionSession,
    _servers: Vec<RequestCapturingServer>,
}

struct Answer {
    schema: Schema,
    explain: String,
    rows: Vec<Vec<Option<String>>>,
}

impl Table {
    async fn open(
        declared: &[(&str, &str, bool)],
        files: Vec<RecordBatch>,
        etag: Option<&str>,
    ) -> Self {
        let partitions = vec![BTreeMap::new(); files.len()];
        Self::open_partitioned(declared, files, partitions, BTreeMap::new(), etag).await
    }

    async fn open_partitioned(
        declared: &[(&str, &str, bool)],
        files: Vec<RecordBatch>,
        partitions: Vec<BTreeMap<String, Option<String>>>,
        partition_column_types: BTreeMap<String, PartitionColumnType>,
        etag: Option<&str>,
    ) -> Self {
        let mut servers = Vec::new();
        let mut active_files = Vec::new();
        for (index, (batch, partition_values)) in files.iter().zip(partitions).enumerate() {
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
            writer.write(batch).unwrap();
            writer.close().unwrap();
            let size_bytes = bytes.len() as u64;
            let server = RequestCapturingServer::new_with_etag(bytes, etag.map(str::to_owned));
            active_files.push(BrowserHttpFileDescriptor {
                path: format!("part-{index}.parquet"),
                url: server.url(),
                size_bytes,
                partition_values,
                stats: None,
                object_etag: None,
            });
            servers.push(server);
        }
        let fields = declared
            .iter()
            .map(|(name, data_type, nullable)| {
                format!(
                    r#"{{"name":"{name}","type":"{data_type}","nullable":{nullable},"metadata":{{}}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let mut session = BrowserDataFusionSession::new(
            BrowserRuntimeConfig {
                object_access_mode: BrowserObjectAccessMode::BrowserSafeHttp,
                allow_cloud_credentials: false,
                ..BrowserRuntimeConfig::default()
            },
            u64::MAX,
        )
        .unwrap();
        session
            .open_delta_table_with_kernel_schema(
                "t".into(),
                BrowserHttpSnapshotDescriptor {
                    table_uri: "https://example.invalid/t".into(),
                    snapshot_version: 1,
                    partition_column_types,
                    browser_compatibility: CapabilityReport::default(),
                    required_capabilities: CapabilityReport::default(),
                    active_files,
                },
                Some(&format!(r#"{{"type":"struct","fields":[{fields}]}}"#)),
            )
            .await
            .unwrap();
        Self {
            session,
            _servers: servers,
        }
    }

    async fn query(&mut self, sql: &str) -> Result<Answer, QueryError> {
        let mut request = QueryRequest::new(
            "https://example.invalid/t",
            sql,
            ExecutionTarget::BrowserWasm,
        );
        request.options.include_explain = true;
        let result = self.session.sql("t", &request).await?;
        let reader = StreamReader::try_new(&result.runtime_result.ipc_bytes[..], None).unwrap();
        let schema = reader.schema().as_ref().clone();
        let mut rows = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            for row in 0..batch.num_rows() {
                rows.push(batch.columns().iter().map(|c| cell(c, row)).collect());
            }
        }
        rows.sort();
        Ok(Answer {
            schema,
            explain: result.response.explain.unwrap(),
            rows,
        })
    }

    async fn names_and_rows(&mut self, sql: &str) -> (Vec<String>, Vec<Vec<Option<String>>>) {
        let answer = self.query(sql).await.unwrap();
        let names = answer.schema.fields().iter().map(|f| f.name().clone());
        (names.collect(), answer.rows)
    }

    async fn refusal(&mut self, sql: &str) -> String {
        match self.query(sql).await {
            Ok(answer) => panic!("{sql} returned {:?}", answer.rows),
            Err(error) => error.message,
        }
    }

    async fn expect_no_column(&mut self, column: &str) {
        for sql in [
            format!("SELECT {column} FROM t"),
            format!("SELECT id FROM t WHERE {column} = 7"),
            format!("SELECT id FROM t WHERE {column} IS NULL"),
            format!("SELECT COUNT({column}) FROM t"),
            format!("SELECT SUM({column}) FROM t"),
            format!("SELECT COUNT(*) FROM t GROUP BY {column}"),
            format!("SELECT id FROM t ORDER BY {column}"),
        ] {
            let message = self.refusal(&sql).await;
            assert!(
                message.contains(&format!("No field named {column}")),
                "{sql}: {message}"
            );
        }
    }
}

fn cell(column: &ArrayRef, row: usize) -> Option<String> {
    if column.is_null(row) {
        return None;
    }
    Some(match column.data_type() {
        DataType::Int32 => column.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => column.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Utf8 => column.as_string::<i32>().value(row).to_string(),
        DataType::Binary => format!("{:?}", column.as_binary::<i32>().value(row)),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let values = column.as_primitive::<TimestampMillisecondType>();
            format!("{} ms", values.value(row))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let values = column.as_primitive::<TimestampMicrosecondType>();
            format!("{} us", values.value(row))
        }
        other => panic!("unexpected result type {other}"),
    })
}

fn longs(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

/// A file whose columns are all nullable, as Spark writes them.
fn file(columns: &[(&str, ArrayRef)]) -> RecordBatch {
    let columns = columns.iter().cloned().map(|(n, c)| (n, c, true));
    RecordBatch::try_from_iter_with_nullable(columns).unwrap()
}

fn rows(expected: &[&[Option<&str>]]) -> Vec<Vec<Option<String>>> {
    expected
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(str::to_owned)).collect())
        .collect()
}

#[tokio::test]
async fn an_undeclared_column_in_the_middle_of_a_file_does_not_exist() {
    for etag in [STRONG_ETAG, None] {
        let batch = file(&[
            ("id", longs(&[1, 2])),
            ("secret", longs(&[7, 8])),
            ("name", strings(&[Some("a"), None])),
        ]);
        let mut table = Table::open(ID_NAME, vec![batch], etag).await;
        let answer = table.query("SELECT * FROM t").await.unwrap();
        let names = answer.schema.fields().iter().map(|f| f.name().as_str());
        assert_eq!(names.collect::<Vec<_>>(), ["id", "name"]);
        assert_eq!(
            answer.rows,
            rows(&[&[Some("1"), Some("a")], &[Some("2"), None]])
        );
        assert!(!answer.explain.contains("secret"), "{}", answer.explain);
        table.expect_no_column("secret").await;
    }
}

#[tokio::test]
async fn an_undeclared_column_of_an_unsupported_type_does_not_block_the_table() {
    let nested = StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Int64, true)),
        longs(&[9]),
    )]);
    let batch = file(&[("extra", Arc::new(nested)), ("id", longs(&[1]))]);
    let mut table = Table::open(&[("id", "long", true)], vec![batch], STRONG_ETAG).await;
    let (names, actual) = table.names_and_rows("SELECT * FROM t").await;
    assert_eq!(names, ["id"]);
    assert_eq!(actual, rows(&[&[Some("1")]]));
}

#[tokio::test]
async fn columns_follow_the_declared_order() {
    let batch = file(&[("name", strings(&[Some("a")])), ("id", longs(&[1]))]);
    let mut table = Table::open(ID_NAME, vec![batch], STRONG_ETAG).await;
    let (names, actual) = table.names_and_rows("SELECT * FROM t").await;
    assert_eq!(names, ["id", "name"]);
    assert_eq!(actual, rows(&[&[Some("1"), Some("a")]]));
}

#[tokio::test]
async fn files_with_different_columns_are_read_by_name() {
    let files = vec![
        file(&[
            ("id", longs(&[1])),
            ("secret", longs(&[7])),
            ("name", strings(&[Some("a")])),
        ]),
        file(&[("name", strings(&[Some("b")])), ("id", longs(&[2]))]),
        // Lacks `name`, and holds an undeclared column where it would be.
        file(&[("id", longs(&[3])), ("secret", longs(&[7]))]),
    ];
    let mut table = Table::open(ID_NAME, files.clone(), STRONG_ETAG).await;
    let (names, actual) = table.names_and_rows("SELECT * FROM t").await;
    assert_eq!(names, ["id", "name"]);
    assert_eq!(
        actual,
        rows(&[
            &[Some("1"), Some("a")],
            &[Some("2"), Some("b")],
            &[Some("3"), None]
        ])
    );
    for (sql, expected) in [
        ("SELECT id FROM t WHERE name IS NULL", "3"),
        ("SELECT id FROM t WHERE name = 'b'", "2"),
        ("SELECT COUNT(name) FROM t", "2"),
        ("SELECT COUNT(*) FROM t", "3"),
    ] {
        assert_eq!(
            table.names_and_rows(sql).await.1,
            rows(&[&[Some(expected)]]),
            "{sql}"
        );
    }
    table.expect_no_column("secret").await;

    // The third file needs a strong identity before its missing column can be null.
    let mut table = Table::open(ID_NAME, files, None).await;
    let message = table.refusal("SELECT * FROM t").await;
    assert!(message.contains("requires a strong identity"), "{message}");
}

#[tokio::test]
async fn a_missing_declared_column_is_refused_unless_it_is_last_and_nullable() {
    let nested = StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Int64, true)),
        longs(&[9]),
    )]);
    for (declared, batch) in [
        (
            [
                ("id", "long", true),
                ("name", "string", true),
                ("end", "long", true),
            ],
            file(&[("id", longs(&[1])), ("end", longs(&[1]))]),
        ),
        (
            [
                ("id", "long", true),
                ("end", "long", true),
                ("name", "string", false),
            ],
            file(&[("id", longs(&[1])), ("end", longs(&[1]))]),
        ),
        // These files do hold the last column, under a name or shape the engine does not read.
        (
            [
                ("id", "long", true),
                ("end", "long", true),
                ("name", "string", true),
            ],
            file(&[
                ("id", longs(&[1])),
                ("end", longs(&[1])),
                ("Name", strings(&[Some("a")])),
            ]),
        ),
        (
            [
                ("id", "long", true),
                ("end", "long", true),
                ("name", "string", true),
            ],
            file(&[
                ("id", longs(&[1])),
                ("end", longs(&[1])),
                ("name", Arc::new(nested)),
            ]),
        ),
    ] {
        let mut table = Table::open(&declared, vec![batch], STRONG_ETAG).await;
        for sql in ["SELECT * FROM t", "SELECT id FROM t", "SELECT name FROM t"] {
            let message = table.refusal(sql).await;
            assert!(
                message.contains("does not match the selected Kernel schema")
                    && message.contains("'name'"),
                "{sql}: {message}"
            );
        }
    }
}

#[tokio::test]
async fn a_file_with_another_type_is_refused() {
    let batch = file(&[("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
    let mut table = Table::open(&[("id", "long", true)], vec![batch], STRONG_ETAG).await;
    let message = table.refusal("SELECT * FROM t").await;
    assert!(
        message.contains("does not match the selected Kernel schema"),
        "{message}"
    );
}

#[tokio::test]
async fn columns_have_the_declared_type_when_the_stored_type_converts_exactly() {
    let declared = &[("at", "timestamp", true), ("note", "string", true)];
    let batch = file(&[
        (
            "at",
            Arc::new(TimestampMillisecondArray::from(vec![1_500]).with_timezone("UTC")),
        ),
        ("note", Arc::new(BinaryArray::from_vec(vec![b"text"]))),
    ]);
    let mut table = Table::open(declared, vec![batch], STRONG_ETAG).await;
    for sql in [
        "SELECT * FROM t",
        "SELECT * FROM t WHERE note = 'text' AND at > TIMESTAMP '1970-01-01T00:00:01Z'",
    ] {
        let (_, actual) = table.names_and_rows(sql).await;
        assert_eq!(
            actual,
            rows(&[&[Some("1500000 us"), Some("text")]]),
            "{sql}"
        );
    }

    let invalid = file(&[
        (
            "at",
            Arc::new(TimestampMillisecondArray::from(vec![1]).with_timezone("UTC")),
        ),
        ("note", Arc::new(BinaryArray::from_vec(vec![b"\xff"]))),
    ]);
    let mut table = Table::open(declared, vec![invalid], STRONG_ETAG).await;
    table.refusal("SELECT note FROM t").await;
}

#[tokio::test]
async fn columns_have_the_declared_nullability() {
    let declared = &[("id", "long", false), ("name", "string", true)];
    let batch = file(&[("id", longs(&[1])), ("name", strings(&[None]))]);
    let mut table = Table::open(declared, vec![batch], STRONG_ETAG).await;
    let answer = table.query("SELECT * FROM t").await.unwrap();
    let nullable = answer.schema.fields().iter().map(|f| f.is_nullable());
    assert_eq!(nullable.collect::<Vec<_>>(), [false, true]);
    assert_eq!(answer.rows, rows(&[&[Some("1"), None]]));

    let null_id: ArrayRef = Arc::new(Int64Array::from(vec![None]));
    let batch = file(&[("id", null_id), ("name", strings(&[None]))]);
    let mut table = Table::open(declared, vec![batch], STRONG_ETAG).await;
    let message = table.refusal("SELECT * FROM t").await;
    assert!(message.contains("non-nullable"), "{message}");
}

#[tokio::test]
async fn partition_columns_keep_their_declared_place_and_logged_values() {
    let declared = &[
        ("region", "string", true),
        ("id", "long", true),
        ("name", "string", true),
    ];
    // The second file also holds a physical copy of the partition column, and lacks `name`.
    let files = vec![
        file(&[
            ("id", longs(&[1])),
            ("secret", longs(&[7])),
            ("name", strings(&[Some("a")])),
        ]),
        file(&[("region", strings(&[Some("stale")])), ("id", longs(&[2]))]),
    ];
    let region = |value: &str| BTreeMap::from([("region".to_owned(), Some(value.to_owned()))]);
    let mut table = Table::open_partitioned(
        declared,
        files,
        vec![region("eu"), region("us")],
        BTreeMap::from([("region".to_owned(), PartitionColumnType::String)]),
        STRONG_ETAG,
    )
    .await;
    let (names, actual) = table.names_and_rows("SELECT * FROM t").await;
    assert_eq!(names, ["region", "id", "name"]);
    assert_eq!(
        actual,
        rows(&[
            &[Some("eu"), Some("1"), Some("a")],
            &[Some("us"), Some("2"), None]
        ])
    );
    let sql = "SELECT * FROM t WHERE region = 'us'";
    assert_eq!(
        table.names_and_rows(sql).await.1,
        rows(&[&[Some("us"), Some("2"), None]])
    );
    table.expect_no_column("secret").await;
}

#[tokio::test]
async fn reopening_with_another_declared_schema_changes_the_columns() {
    let batch = file(&[("id", longs(&[1])), ("score", longs(&[10]))]);
    let server = {
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        (
            bytes.len() as u64,
            RequestCapturingServer::new_with_etag(bytes, STRONG_ETAG.map(str::to_owned)),
        )
    };
    let descriptor = BrowserHttpSnapshotDescriptor {
        table_uri: "https://example.invalid/t".into(),
        snapshot_version: 1,
        partition_column_types: BTreeMap::new(),
        browser_compatibility: CapabilityReport::default(),
        required_capabilities: CapabilityReport::default(),
        active_files: vec![BrowserHttpFileDescriptor {
            path: "part-0.parquet".into(),
            url: server.1.url(),
            size_bytes: server.0,
            partition_values: BTreeMap::new(),
            stats: None,
            object_etag: STRONG_ETAG.map(str::to_owned),
        }],
    };
    let mut table = Table::open(ID_NAME, Vec::new(), STRONG_ETAG).await;
    // Everything but the declared schema is equal, so only the schema can separate the two opens.
    for (schema, expected) in [
        (
            r#"{"name":"id","type":"long","nullable":true,"metadata":{}}"#,
            vec!["id"],
        ),
        (
            r#"{"name":"id","type":"long","nullable":true,"metadata":{}},{"name":"score","type":"long","nullable":true,"metadata":{}}"#,
            vec!["id", "score"],
        ),
    ] {
        table
            .session
            .open_delta_table_with_kernel_schema(
                "t".into(),
                descriptor.clone(),
                Some(&format!(r#"{{"type":"struct","fields":[{schema}]}}"#)),
            )
            .await
            .unwrap();
        assert_eq!(table.names_and_rows("SELECT * FROM t").await.0, expected);
    }
}
