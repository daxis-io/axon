//! The declared table schema, not the Parquet files, decides the columns of a Delta table.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimestampMicrosecondType, TimestampMillisecondType,
};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, BinaryViewArray, BooleanArray, Date32Array,
    Decimal128Array, Decimal256Array, Decimal32Array, Decimal64Array, DictionaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::arrow_writer::{ArrowWriter, ArrowWriterOptions};
use parquet::data_type::{ByteArrayType, Int64Type as ParquetInt64, Int96, Int96Type};
use parquet::file::writer::{SerializedColumnWriter, SerializedFileWriter};
use parquet::schema::parser::parse_message_type;
use query_contract::{
    BrowserHttpFileDescriptor, BrowserHttpSnapshotDescriptor, CapabilityReport, ExecutionTarget,
    PartitionColumnType, QueryError, QueryRequest,
};
use wasm_datafusion_session::BrowserDataFusionSession;
use wasm_query_runtime::{BrowserExecutionBudget, BrowserObjectAccessMode, BrowserRuntimeConfig};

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
    row_groups_skipped: u64,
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
        let files = files.iter().map(|batch| parquet(batch, true)).collect();
        Self::try_open(
            declared,
            files,
            partitions,
            partition_column_types,
            etag,
            None,
        )
        .await
        .unwrap()
    }

    async fn open_files(declared: &[(&str, &str, bool)], files: Vec<Vec<u8>>) -> Self {
        let partitions = vec![BTreeMap::new(); files.len()];
        Self::try_open(
            declared,
            files,
            partitions,
            BTreeMap::new(),
            STRONG_ETAG,
            None,
        )
        .await
        .unwrap()
    }

    async fn try_open(
        declared: &[(&str, &str, bool)],
        files: Vec<Vec<u8>>,
        partitions: Vec<BTreeMap<String, Option<String>>>,
        partition_column_types: BTreeMap<String, PartitionColumnType>,
        etag: Option<&str>,
        max_rows: Option<u64>,
    ) -> Result<Self, QueryError> {
        let mut servers = Vec::new();
        let mut active_files = Vec::new();
        for (index, (bytes, partition_values)) in files.into_iter().zip(partitions).enumerate() {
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
                // A nested type is given as JSON.
                let data_type = if data_type.starts_with('{') {
                    data_type.to_string()
                } else {
                    format!("\"{data_type}\"")
                };
                format!(
                    r#"{{"name":"{name}","type":{data_type},"nullable":{nullable},"metadata":{{}}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let mut session = BrowserDataFusionSession::new(
            BrowserRuntimeConfig {
                object_access_mode: BrowserObjectAccessMode::BrowserSafeHttp,
                allow_cloud_credentials: false,
                execution_budget: max_rows.map(|max_rows| BrowserExecutionBudget {
                    max_rows,
                    max_bytes: u64::MAX,
                }),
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
            .await?;
        Ok(Self {
            session,
            _servers: servers,
        })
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
            row_groups_skipped: result.response.metrics.row_groups_skipped,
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
        DataType::Int8 => column.as_primitive::<Int8Type>().value(row).to_string(),
        DataType::Int16 => column.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => column.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => column.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Utf8 => column.as_string::<i32>().value(row).to_string(),
        DataType::Boolean => column.as_boolean().value(row).to_string(),
        DataType::Float32 => column.as_primitive::<Float32Type>().value(row).to_string(),
        DataType::Float64 => column.as_primitive::<Float64Type>().value(row).to_string(),
        DataType::Date32 => format!("day {}", column.as_primitive::<Date32Type>().value(row)),
        DataType::Decimal128(..) => column.as_primitive::<Decimal128Type>().value_as_string(row),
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

/// `embed` also stores the Arrow schema, as delta-rs, Polars and pyarrow do. The decoder follows it.
fn parquet(batch: &RecordBatch, embed: bool) -> Vec<u8> {
    row_groups(std::slice::from_ref(batch), embed)
}

/// A file with one row group for each batch.
fn row_groups(batches: &[RecordBatch], embed: bool) -> Vec<u8> {
    let mut bytes = Vec::new();
    let options = ArrowWriterOptions::new().with_skip_arrow_metadata(!embed);
    let mut writer =
        ArrowWriter::try_new_with_options(&mut bytes, batches[0].schema(), options).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    bytes
}

/// A file of one row, for column types that the Arrow writer does not produce.
fn raw_parquet(schema: &str, write: impl Fn(usize, &mut SerializedColumnWriter<'_>)) -> Vec<u8> {
    let mut bytes = Vec::new();
    let schema = Arc::new(parse_message_type(schema).unwrap());
    let mut writer = SerializedFileWriter::new(&mut bytes, schema, Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut index = 0;
    while let Some(mut column) = group.next_column().unwrap() {
        write(index, &mut column);
        column.close().unwrap();
        index += 1;
    }
    group.close().unwrap();
    writer.close().unwrap();
    bytes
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
async fn a_file_with_another_logical_type_is_refused() {
    let double: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
    for (stored, declared) in [
        (double.clone(), "long"),
        (longs(&[1]), "double"),
        (longs(&[1]), "integer"),
        (longs(&[1]), "string"),
        (longs(&[1]), "timestamp"),
        (strings(&[Some("1")]), "long"),
        (strings(&[Some("1")]), "binary"),
    ] {
        let batch = file(&[("id", stored)]);
        let mut table = Table::open(&[("id", declared, true)], vec![batch], STRONG_ETAG).await;
        let message = table.refusal("SELECT * FROM t").await;
        assert!(
            message.contains("does not match the selected Kernel schema"),
            "{declared}: {message}"
        );
    }
}

#[tokio::test]
async fn converted_values_are_exact_at_the_limits_and_an_error_beyond_them() {
    let int = |value| Arc::new(Int32Array::from(vec![value])) as ArrayRef;
    let millis = |value| {
        Arc::new(TimestampMillisecondArray::from(vec![value]).with_timezone("UTC")) as ArrayRef
    };
    // The last milliseconds that a 64-bit count of microseconds can express.
    let (first, last) = (i64::MIN / 1_000, i64::MAX / 1_000);
    for (declared, stored, expected) in [
        ("byte", int(-128), Some("-128".to_string())),
        ("byte", int(127), Some("127".to_string())),
        ("byte", int(-129), None),
        ("byte", int(128), None),
        ("byte", int(i32::MIN), None),
        ("short", int(-32_768), Some("-32768".to_string())),
        ("short", int(32_767), Some("32767".to_string())),
        ("short", int(-32_769), None),
        ("short", int(32_768), None),
        ("long", int(i32::MIN), Some(i32::MIN.to_string())),
        ("long", int(i32::MAX), Some(i32::MAX.to_string())),
        (
            "timestamp",
            millis(first),
            Some(format!("{} us", first * 1_000)),
        ),
        (
            "timestamp",
            millis(last),
            Some(format!("{} us", last * 1_000)),
        ),
        ("timestamp", millis(first - 1), None),
        ("timestamp", millis(last + 1), None),
    ] {
        let batch = file(&[("c", stored.clone())]);
        let mut table = Table::open(&[("c", declared, true)], vec![batch], STRONG_ETAG).await;
        match (table.query("SELECT c FROM t").await, expected) {
            (Ok(answer), Some(expected)) => assert_eq!(answer.rows, [[Some(expected)]]),
            (Err(error), None) => assert!(
                error.message.contains("cast") || error.message.contains("verflow"),
                "{declared} {stored:?}: {}",
                error.message
            ),
            (outcome, expected) => panic!(
                "{declared} {stored:?}: expected {expected:?}, got {:?}",
                outcome
                    .map(|answer| answer.rows)
                    .map_err(|error| error.message)
            ),
        }
    }
}

#[tokio::test]
async fn a_stored_integer_outside_the_declared_type_is_an_error() {
    let batch = file(&[(
        "id",
        Arc::new(Int32Array::from(vec![5, 70_000])) as ArrayRef,
    )]);
    let mut table = Table::open(&[("id", "short", true)], vec![batch.clone()], STRONG_ETAG).await;
    table.refusal("SELECT * FROM t").await;
    let mut table = Table::open(&[("id", "long", true)], vec![batch], STRONG_ETAG).await;
    for (filter, expected) in [("id = 70000", 1), ("id > 5000000000", 0), ("id < 70000", 1)] {
        let sql = format!("SELECT id FROM t WHERE {filter}");
        assert_eq!(table.names_and_rows(&sql).await.1.len(), expected, "{sql}");
    }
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

#[tokio::test]
async fn hidden_statistics_change_neither_the_result_nor_the_error() {
    // Both files together exceed the row budget. Either one alone fits.
    let files = |score: [i64; 2]| {
        [(1, score[0]), (2, score[1])]
            .map(|(id, score)| {
                let batch = file(&[("id", longs(&[id, id + 10])), ("score", longs(&[score; 2]))]);
                parquet(&batch, true)
            })
            .to_vec()
    };
    let open = |declared, score| {
        let partitions = vec![BTreeMap::new(); 2];
        Table::try_open(
            declared,
            files(score),
            partitions,
            BTreeMap::new(),
            STRONG_ETAG,
            Some(3),
        )
    };
    let hidden: &[_] = &[("id", "long", true)];
    for filter in ["score > 10", "(score > 10)", "10 < score", "score = 5"] {
        let sql = format!("SELECT id FROM t WHERE {filter}");
        let mut errors = Vec::new();
        for score in [[5, 20], [20, 20], [5, 5]] {
            let mut table = open(hidden, score).await.unwrap();
            errors.push(table.refusal(&sql).await);
        }
        assert!(errors.iter().all(|e| *e == errors[0]), "{sql}: {errors:#?}");
    }

    // A declared column still narrows the same scan to fit the budget.
    let shown: &[_] = &[("id", "long", true), ("score", "long", true)];
    let mut table = open(shown, [5, 20]).await.unwrap();
    let (_, actual) = table
        .names_and_rows("SELECT id FROM t WHERE score > 10")
        .await;
    assert_eq!(actual, rows(&[&[Some("12")], &[Some("2")]]));
}

/// Every stored type that the engine read before it used the declared schema. Two files exceed the
/// row budget and the filter matches only the second, so a query succeeds only if the footer
/// statistics exclude the first. They bound plain integers only: dates, timestamps and decimals
/// were never narrowed, so no comparison is made in another unit.
#[tokio::test]
async fn footer_statistics_narrow_integers_read_as_the_declared_type() {
    fn pair<T>(low: T, high: T, array: impl Fn(Vec<T>) -> ArrayRef) -> [ArrayRef; 2]
    where
        T: Clone,
    {
        [low, high].map(|value| array(vec![value.clone(), value]))
    }
    let millis = |zone: &'static str| {
        pair(5, 5_000, move |v| {
            Arc::new(TimestampMillisecondArray::from(v).with_timezone(zone))
        })
    };
    let micros = |zone: &'static str| {
        pair(5_000, 5_000_000, move |v| {
            Arc::new(TimestampMicrosecondArray::from(v).with_timezone(zone))
        })
    };
    let decimal = |precision, scale| {
        pair(5, 100_000_000, move |v| {
            let values = Decimal128Array::from(v);
            Arc::new(values.with_precision_and_scale(precision, scale).unwrap())
        })
    };
    let decimal32 = pair(5, 100_000_000, |v| {
        let values = Decimal32Array::from(v);
        Arc::new(values.with_precision_and_scale(9, 3).unwrap())
    });
    let decimal64 = pair(5, 100_000_000, |v| {
        let values = Decimal64Array::from(v);
        Arc::new(values.with_precision_and_scale(18, 4).unwrap())
    });
    let int = || pair(5, 20, |v| Arc::new(Int32Array::from(v)));
    let long = || pair(5, 20, |v| Arc::new(Int64Array::from(v)));
    let after = "c > TIMESTAMP '1970-01-01T00:00:01Z'";
    let cases: Vec<(&str, [ArrayRef; 2], &str, bool)> = vec![
        ("integer", int(), "c > 10", true),
        ("long", long(), "c > 10", true),
        ("long", int(), "c > 10", true),
        ("long", int(), "10 < c", true),
        ("long", int(), "c = 20", true),
        ("long", int(), "c >= 20", true),
        ("short", int(), "c > 10", true),
        ("byte", int(), "c > 10", true),
        (
            "date",
            pair(5, 20, |v| Arc::new(Date32Array::from(v))),
            "c > DATE '1970-01-11'",
            false,
        ),
        ("timestamp", millis("UTC"), after, false),
        ("timestamp", millis("UTC"), "c > 1000", false),
        ("timestamp", micros("UTC"), after, false),
        ("timestamp", micros("UTC"), "c > 1000000", false),
        ("timestamp", micros("+05:00"), after, false),
        ("decimal(9,3)", decimal(9, 3), "c > 10", false),
        ("decimal(18,4)", decimal(18, 4), "c > 10", false),
        ("decimal(38,4)", decimal(38, 4), "c > 10", false),
        ("decimal(9,3)", decimal32, "c > 10", false),
        ("decimal(18,4)", decimal64, "c > 10", false),
        (
            "float",
            pair(5.0, 20.0, |v| Arc::new(Float32Array::from(v))),
            "c > 10",
            false,
        ),
        (
            "double",
            pair(5.0, 20.0, |v| Arc::new(Float64Array::from(v))),
            "c > 10",
            false,
        ),
        (
            "boolean",
            pair(false, true, |v| Arc::new(BooleanArray::from(v))),
            "c",
            false,
        ),
        (
            "string",
            pair("a", "b", |v| Arc::new(StringArray::from(v))),
            "c > 'a'",
            false,
        ),
        (
            "string",
            pair("a", "b", |v| Arc::new(LargeStringArray::from(v))),
            "c > 'a'",
            false,
        ),
        (
            "string",
            pair("a", "b", |v| Arc::new(StringViewArray::from(v))),
            "c > 'a'",
            false,
        ),
        (
            "binary",
            pair(b"a", b"b", |v| Arc::new(BinaryArray::from_iter_values(v))),
            "c > X'61'",
            false,
        ),
    ];
    let mut wrong = Vec::new();
    for (declared, files, filter, narrows) in cases {
        for embed in [true, false] {
            let stored = files[0].data_type().clone();
            let files = files
                .iter()
                .map(|c| parquet(&file(&[("c", c.clone())]), embed));
            let mut table = Table::try_open(
                &[("c", declared, true)],
                files.collect(),
                vec![BTreeMap::new(); 2],
                BTreeMap::new(),
                STRONG_ETAG,
                Some(3),
            )
            .await
            .unwrap();
            let outcome = table
                .query(&format!("SELECT c FROM t WHERE {filter}"))
                .await;
            let narrowed = match outcome {
                Ok(answer) => answer.rows.len() == 2,
                Err(error) => {
                    assert!(error.message.contains("row estimate"), "{}", error.message);
                    false
                }
            };
            println!("{stored} | {declared} | {filter} | {embed} | narrowed: {narrowed}");
            if narrowed != narrows {
                wrong.push(format!(
                    "{stored} as {declared}, {filter}, embedded {embed}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test]
async fn row_group_statistics_narrow_integers_read_as_the_declared_type() {
    let group = |values: [Option<i32>; 2]| {
        file(&[("c", Arc::new(Int32Array::from(values.to_vec())) as ArrayRef)])
    };
    let numbers = |values: [i32; 2]| group(values.map(Some));
    let found = [vec![Some("50".to_string())], vec![Some("60".to_string())]];
    for declared in ["integer", "long", "short", "byte"] {
        for groups in [
            vec![numbers([1, 2]), numbers([50, 60])],
            vec![numbers([1, 2]), group([None, None]), numbers([50, 60])],
        ] {
            let bytes = row_groups(&groups, true);
            let mut table = Table::open_files(&[("c", declared, true)], vec![bytes]).await;
            let answer = table.query("SELECT c FROM t WHERE c > 10").await.unwrap();
            assert_eq!(answer.rows, found, "{declared}");
            assert_eq!(answer.row_groups_skipped, 1, "{declared}");
        }
    }
}

/// Skipping data that holds a value outside the declared type would hide the error.
#[tokio::test]
async fn statistics_do_not_hide_a_value_outside_the_declared_type() {
    for (declared, outside) in [
        ("short", 70_000),
        ("short", -70_000),
        ("byte", 200),
        ("byte", -129),
    ] {
        let sql = format!(
            "SELECT c FROM t WHERE c {} 10",
            if outside > 0 { "<" } else { ">=" }
        );
        let groups = [[1, 20], [outside, outside]]
            .map(|values| file(&[("c", Arc::new(Int32Array::from(values.to_vec())) as ArrayRef)]));
        let fields = &[("c", declared, true)];

        let mut table = Table::open_files(fields, vec![row_groups(&groups, true)]).await;
        let message = table.refusal(&sql).await;
        assert!(message.contains("cast"), "{declared} {outside}: {message}");

        // The same values in two files, with and without room in the budget for both.
        for (max_rows, expected) in [(4, "cast"), (3, "row estimate")] {
            let mut table = Table::try_open(
                fields,
                groups.iter().map(|batch| parquet(batch, true)).collect(),
                vec![BTreeMap::new(); 2],
                BTreeMap::new(),
                STRONG_ETAG,
                Some(max_rows),
            )
            .await
            .unwrap();
            let message = table.refusal(&sql).await;
            assert!(
                message.contains(expected),
                "{declared} {outside}: {message}"
            );
        }
    }
}

#[tokio::test]
async fn aggregates_over_footer_statistics_see_only_declared_columns() {
    let files =
        [[1, 2], [3, 4]].map(|ids| file(&[("id", longs(&ids)), ("secret", longs(&[7, 70]))]));
    let mut table = Table::open(&[("id", "long", true)], files.to_vec(), STRONG_ETAG).await;
    let sql = "SELECT MIN(id), MAX(id), COUNT(id), COUNT(*) FROM t";
    assert_eq!(
        table.names_and_rows(sql).await.1,
        rows(&[&[Some("1"), Some("4"), Some("4"), Some("4")]])
    );
    for sql in [
        "SELECT MIN(secret) FROM t",
        "SELECT MAX(secret), MIN(id) FROM t",
    ] {
        let message = table.refusal(sql).await;
        assert!(
            message.contains("No field named secret"),
            "{sql}: {message}"
        );
    }
}

#[tokio::test]
async fn an_undeclared_byte_array_decimal_does_not_block_other_columns() {
    let bytes = raw_parquet(
        "message schema { REQUIRED INT64 id; REQUIRED BYTE_ARRAY amount (DECIMAL(10,2)); }",
        |index, column| {
            if index == 0 {
                column
                    .typed::<ParquetInt64>()
                    .write_batch(&[1], None, None)
                    .unwrap();
            } else {
                let value = vec![1_u8, 2].into();
                column
                    .typed::<ByteArrayType>()
                    .write_batch(&[value], None, None)
                    .unwrap();
            }
        },
    );
    let mut table = Table::open_files(&[("id", "long", true)], vec![bytes.clone()]).await;
    for sql in [
        "SELECT id FROM t",
        "SELECT * FROM t",
        "SELECT COUNT(*) FROM t",
    ] {
        assert_eq!(
            table.names_and_rows(sql).await.1,
            rows(&[&[Some("1")]]),
            "{sql}"
        );
    }
    table.expect_no_column("amount").await;

    let declared = &[("id", "long", true), ("amount", "decimal(10,2)", true)];
    let mut table = Table::open_files(declared, vec![bytes]).await;
    let message = table.refusal("SELECT amount FROM t").await;
    assert!(message.contains("BYTE_ARRAY DECIMAL"), "{message}");
}

#[tokio::test]
async fn names_that_differ_only_by_case_are_not_confused() {
    let batch = file(&[
        ("id", longs(&[1])),
        ("score", longs(&[10])),
        ("Score", longs(&[99])),
    ]);
    for (name, value) in [("score", "10"), ("Score", "99")] {
        let declared = &[("id", "long", true), (name, "long", true)];
        let mut table = Table::open(declared, vec![batch.clone()], STRONG_ETAG).await;
        let (names, actual) = table.names_and_rows("SELECT * FROM t").await;
        assert_eq!(names, ["id", name]);
        assert_eq!(actual, rows(&[&[Some("1"), Some(value)]]));
        for (filter, expected) in [(value, 1), ("55", 0)] {
            let sql = format!("SELECT id FROM t WHERE \"{name}\" = {filter}");
            assert_eq!(table.names_and_rows(&sql).await.1.len(), expected, "{sql}");
        }
        let other = if name == "score" { "Score" } else { "score" };
        table.refusal(&format!("SELECT \"{other}\" FROM t")).await;
    }
}

#[tokio::test]
async fn duplicate_declared_names_are_refused() {
    for name in ["id", "ID"] {
        let bytes = parquet(&file(&[("id", longs(&[1]))]), true);
        let opened = Table::try_open(
            &[("id", "long", true), (name, "long", true)],
            vec![bytes],
            vec![BTreeMap::new()],
            BTreeMap::new(),
            STRONG_ETAG,
            None,
        )
        .await;
        if let Ok(mut table) = opened {
            table.refusal("SELECT * FROM t").await;
        }
    }
}

#[tokio::test]
async fn a_dotted_name_is_not_taken_for_a_nested_field() {
    let dotted = file(&[("id", longs(&[1])), ("customer.secret", longs(&[7]))]);
    // A required struct, so that its leaf has the depth of a top-level column.
    let child = Arc::new(Field::new("secret", DataType::Int64, true));
    let customer = StructArray::from(vec![(child, longs(&[7]))]);
    let nested = RecordBatch::try_from_iter_with_nullable([
        ("id", longs(&[1]), true),
        ("customer", Arc::new(customer) as ArrayRef, false),
    ])
    .unwrap();
    let only_id = &[("id", "long", true)];
    for batch in [&dotted, &nested] {
        let mut table = Table::open(only_id, vec![batch.clone()], STRONG_ETAG).await;
        let (names, actual) = table.names_and_rows("SELECT * FROM t").await;
        assert_eq!(names, ["id"]);
        assert_eq!(actual, rows(&[&[Some("1")]]));
        table.refusal("SELECT \"customer.secret\" FROM t").await;
        table.refusal("SELECT customer FROM t").await;
    }

    let declared = &[("id", "long", true), ("customer.secret", "long", true)];
    let mut table = Table::open(declared, vec![dotted], STRONG_ETAG).await;
    let (names, actual) = table.names_and_rows("SELECT * FROM t").await;
    assert_eq!(names, ["id", "customer.secret"]);
    assert_eq!(actual, rows(&[&[Some("1"), Some("7")]]));
    let mut table = Table::open(declared, vec![nested], STRONG_ETAG).await;
    table.refusal("SELECT * FROM t").await;
}

#[tokio::test]
async fn a_dotted_column_does_not_stand_for_a_missing_one() {
    let declared = &[("id", "long", true), ("customer", "string", true)];
    let batch = file(&[("id", longs(&[1])), ("customer.secret", longs(&[7]))]);
    let mut table = Table::open(declared, vec![batch], STRONG_ETAG).await;
    let (names, actual) = table.names_and_rows("SELECT * FROM t").await;
    assert_eq!(names, ["id", "customer"]);
    assert_eq!(actual, rows(&[&[Some("1"), None]]));
}

#[tokio::test]
async fn a_struct_with_a_dotted_name_is_not_taken_for_a_missing_column() {
    let declared = &[("id", "long", true), ("customer.details", "string", true)];
    let child = Arc::new(Field::new("name", DataType::Utf8, true));
    let details = StructArray::from(vec![(child, strings(&[Some("a")]))]);
    for (name, nullable) in [
        ("customer.details", true),
        ("customer.details", false),
        ("Customer.Details", true),
    ] {
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("id", longs(&[1]), true),
            (name, Arc::new(details.clone()) as ArrayRef, nullable),
        ])
        .unwrap();
        let mut table = Table::open(declared, vec![batch], STRONG_ETAG).await;
        for sql in [
            "SELECT * FROM t",
            "SELECT COUNT(\"customer.details\") FROM t",
        ] {
            let message = table.refusal(sql).await;
            assert!(
                message.contains("'customer.details' has an unsupported name or shape"),
                "{name}: {message}"
            );
        }
    }
}

#[tokio::test]
async fn a_declared_struct_with_an_undeclared_child_is_refused() {
    let fields = ["name", "secret"].map(|n| Arc::new(Field::new(n, DataType::Int64, true)));
    let [name, secret] = fields;
    let customer = StructArray::from(vec![(name, longs(&[1])), (secret, longs(&[7]))]);
    let batch = file(&[("id", longs(&[1])), ("customer", Arc::new(customer))]);
    let declared = &[
        ("id", "long", true),
        (
            "customer",
            r#"{"type":"struct","fields":[{"name":"name","type":"long","nullable":true,"metadata":{}}]}"#,
            true,
        ),
    ];
    let mut table = Table::open(declared, vec![batch], STRONG_ETAG).await;
    for sql in [
        "SELECT * FROM t",
        "SELECT customer FROM t",
        "SELECT t.customer.secret FROM t",
    ] {
        table.refusal(sql).await;
    }
}

/// The encodings in which writers store each declared type, and what a query returns for them.
#[tokio::test]
async fn stored_types_that_hold_the_declared_logical_type_are_read() {
    type Wide = <Decimal256Type as ArrowPrimitiveType>::Native;
    fn of<A: Array + 'static>(array: A) -> ArrayRef {
        Arc::new(array)
    }
    let ms = || TimestampMillisecondArray::from(vec![1_500]);
    let us = || TimestampMicrosecondArray::from(vec![1_500_000]);
    let ns = TimestampNanosecondArray::from(vec![1_500_000_000]);
    let decimal = |precision, scale| {
        let array = Decimal128Array::from(vec![123_456]);
        of(array.with_precision_and_scale(precision, scale).unwrap())
    };
    let decimal32 = Decimal32Array::from(vec![123_456]);
    let decimal64 = Decimal64Array::from(vec![123_456]);
    let decimal256 = Decimal256Array::from(vec![Wide::from_i128(123_456)]);
    let dictionary = DictionaryArray::<Int32Type>::from_iter(["x"]);
    let cases: Vec<(&str, &str, ArrayRef)> = vec![
        ("Utf8", "string", strings(&[Some("x")])),
        ("LargeUtf8", "string", of(LargeStringArray::from(vec!["x"]))),
        ("Utf8View", "string", of(StringViewArray::from(vec!["x"]))),
        ("Dictionary(Int32, Utf8)", "string", of(dictionary)),
        ("Binary", "string", of(BinaryArray::from_vec(vec![b"x"]))),
        ("Binary", "binary", of(BinaryArray::from_vec(vec![b"x"]))),
        (
            "LargeBinary",
            "binary",
            of(LargeBinaryArray::from_vec(vec![b"x"])),
        ),
        (
            "BinaryView",
            "binary",
            of(BinaryViewArray::from(vec![b"x".as_slice()])),
        ),
        (
            "Timestamp(ms, UTC)",
            "timestamp",
            of(ms().with_timezone("UTC")),
        ),
        (
            "Timestamp(us, UTC)",
            "timestamp",
            of(us().with_timezone("UTC")),
        ),
        (
            "Timestamp(us, +00:00)",
            "timestamp",
            of(us().with_timezone("+00:00")),
        ),
        (
            "Timestamp(us, +05:00)",
            "timestamp",
            of(us().with_timezone("+05:00")),
        ),
        (
            "Timestamp(ns, UTC)",
            "timestamp",
            of(ns.with_timezone("UTC")),
        ),
        ("Timestamp(ms)", "timestamp", of(ms())),
        ("Timestamp(us)", "timestamp", of(us())),
        ("Timestamp(ms)", "timestamp_ntz", of(ms())),
        ("Timestamp(us)", "timestamp_ntz", of(us())),
        ("Decimal128(9,3) INT32", "decimal(9,3)", decimal(9, 3)),
        ("Decimal128(18,4) INT64", "decimal(18,4)", decimal(18, 4)),
        ("Decimal128(38,10) FIXED", "decimal(38,10)", decimal(38, 10)),
        (
            "Decimal32(9,3) INT32",
            "decimal(9,3)",
            of(decimal32.with_precision_and_scale(9, 3).unwrap()),
        ),
        (
            "Decimal64(18,4) INT64",
            "decimal(18,4)",
            of(decimal64.with_precision_and_scale(18, 4).unwrap()),
        ),
        (
            "Decimal256(38,10) FIXED",
            "decimal(38,10)",
            of(decimal256.with_precision_and_scale(38, 10).unwrap()),
        ),
        ("Int8", "byte", of(Int8Array::from(vec![5]))),
        ("Int16", "short", of(Int16Array::from(vec![5]))),
        ("Int32", "integer", of(Int32Array::from(vec![5]))),
        ("Int64", "long", longs(&[5])),
        ("Int32", "short", of(Int32Array::from(vec![5]))),
        ("Int32", "long", of(Int32Array::from(vec![5]))),
        ("Date32", "date", of(Date32Array::from(vec![5]))),
        ("Float32", "float", of(Float32Array::from(vec![5.5]))),
        ("Float64", "double", of(Float64Array::from(vec![5.5]))),
        ("Boolean", "boolean", of(BooleanArray::from(vec![true]))),
    ];
    let mut files = Vec::new();
    for (stored, declared, array) in &cases {
        for embed in [true, false] {
            let label = format!("{stored}{}", if embed { "" } else { ", no Arrow schema" });
            files.push((
                label,
                *declared,
                parquet(&file(&[("c", array.clone())]), embed),
            ));
        }
    }
    // 1970-01-01T00:00:01.5Z
    let int96 = raw_parquet("message schema { OPTIONAL INT96 c; }", |_, column| {
        let mut value = Int96::new();
        value.set_data(1_500_000_000, 0, 2_440_588);
        column
            .typed::<Int96Type>()
            .write_batch(&[value], Some(&[1]), None)
            .unwrap();
    });
    files.push(("INT96".into(), "timestamp", int96));

    let mut actual = String::new();
    for (stored, declared, bytes) in files {
        let mut table = Table::open_files(&[("c", declared, true)], vec![bytes]).await;
        let outcome = match table.query("SELECT * FROM t WHERE c IS NOT NULL").await {
            Ok(answer) => format!("{} {:?}", answer.schema.field(0).data_type(), answer.rows),
            Err(error) => format!("refused ({:?})", error.code),
        };
        actual += &format!("{stored} | {declared} | {outcome}\n");
    }
    println!("{actual}");
    assert_eq!(actual, include_str!("declared_columns_stored_types.txt"));
}
