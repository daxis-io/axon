//! Native engine reads of Delta tables whose columns change partway through their history.
//!
//! Path covered: `execute_query`, the public entry point of the native runtime, which opens the
//! table with delta-rs and scans it with DataFusion from a local directory. Bypassed: remote
//! object stores and the service that calls this runtime.
//!
//! The fixtures are described in `tests/conformance/delta-schema-changes/README.md`. This file
//! also holds their generator (`regenerate`).

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use deltalake::arrow::array::{Array, ArrayRef, Int32Array, Int64Array, StringArray};
use deltalake::arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::arrow::util::display::array_value_to_string;
use deltalake::kernel::{DataType, PrimitiveType, StructField};
use deltalake::parquet::arrow::arrow_writer::{ArrowWriter, ArrowWriterOptions};
use deltalake::parquet::file::properties::WriterProperties;
use deltalake::DeltaTable;
use native_query_runtime::{execute_query, NativeQueryResult};
use query_contract::{ExecutionTarget, QueryError, QueryErrorCode, QueryRequest};
use serde_json::{json, Value};
use tempfile::TempDir;

const TABLE_ID: &str = "5b1e3c52-7d1f-4a53-9c39-0f6f3a6f5d01";

fn fixture_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/conformance/delta-schema-changes")
}

fn expected() -> Value {
    serde_json::from_slice(&fs::read(fixture_root().join("expected.json")).unwrap()).unwrap()
}

/// A temporary copy of a fixture table, optionally with truthful file statistics in its log.
fn copy_table(name: &str, with_stats: bool) -> TempDir {
    let source = fixture_root().join(name);
    let target = tempfile::tempdir().unwrap();
    fs::create_dir(target.path().join("_delta_log")).unwrap();
    for directory in ["", "_delta_log"] {
        for entry in fs::read_dir(source.join(directory)).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                let to = target.path().join(directory).join(entry.file_name());
                fs::copy(entry.path(), to).unwrap();
            }
        }
    }
    if with_stats {
        let expected = expected();
        let mut rewritten = 0;
        for entry in fs::read_dir(target.path().join("_delta_log")).unwrap() {
            let path = entry.unwrap().path();
            let log = fs::read_to_string(&path).unwrap();
            let lines = log.lines().map(|line| {
                let mut action: Value = serde_json::from_str(line).unwrap();
                if let Some(add) = action.get_mut("add") {
                    let stats = &expected[name]["stats"][add["path"].as_str().unwrap()];
                    assert!(stats.is_object(), "{name}: no statistics for {add}");
                    add["stats"] = json!(stats.to_string());
                    rewritten += 1;
                }
                format!("{action}\n")
            });
            let log = lines.collect::<String>();
            fs::write(&path, log).unwrap();
        }
        assert_eq!(rewritten, 2);
    }
    target
}

fn query(table: &Path, version: Option<i64>, sql: &str) -> Result<NativeQueryResult, QueryError> {
    let uri = table.to_str().unwrap();
    let mut request = QueryRequest::new(uri, sql, ExecutionTarget::Native);
    request.snapshot_version = version;
    execute_query(request)
}

type Rows = Vec<Vec<Option<String>>>;

fn actual_rows(result: &NativeQueryResult) -> Rows {
    let mut rows = Vec::new();
    for batch in &result.batches {
        for row in 0..batch.num_rows() {
            let cell = |column: &ArrayRef| {
                (!column.is_null(row)).then(|| array_value_to_string(column, row).unwrap())
            };
            rows.push(batch.columns().iter().map(cell).collect());
        }
    }
    rows.sort();
    rows
}

fn json_rows(rows: &Value) -> Rows {
    let cell = |value: &Value| match value {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        other => Some(other.to_string()),
    };
    let row = |row: &Value| row.as_array().unwrap().iter().map(cell).collect();
    let mut rows: Rows = rows.as_array().unwrap().iter().map(row).collect();
    rows.sort();
    rows
}

#[track_caller]
fn assert_rows(table: &Path, version: Option<i64>, sql: &str, expected: &Value) {
    let result = query(table, version, sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    assert_eq!(
        actual_rows(&result),
        json_rows(expected),
        "{version:?}: {sql}"
    );
}

#[track_caller]
fn assert_score_is_not_declared(table: &Path, version: i64) {
    let error = query(table, Some(version), "SELECT score FROM axon_table").unwrap_err();
    assert!(
        error.message.contains("No field named score"),
        "version {version}: {error:?}"
    );
}

/// Every query shape over `score`, with the answers computed from the whole expected rows.
#[track_caller]
fn assert_score_queries(table: &Path, version: Option<i64>, rows: &Value) {
    let rows = rows.as_array().unwrap();
    let scores: Vec<&Value> = rows.iter().map(|row| &row[2]).collect();
    let ids = |keep: &dyn Fn(&Value) -> bool| {
        let kept = rows.iter().filter(|row| keep(&row[2]));
        Value::Array(kept.map(|row| json!([row[0]])).collect())
    };
    let only_score: Vec<Value> = scores.iter().map(|score| json!([score])).collect();
    let present: Vec<i64> = scores.iter().filter_map(|score| score.as_i64()).collect();
    let sum = (!present.is_empty()).then(|| present.iter().sum::<i64>());
    for (sql, expected) in [
        ("SELECT * FROM axon_table", json!(rows)),
        ("SELECT score FROM axon_table", json!(only_score)),
        (
            "SELECT id FROM axon_table WHERE score IS NULL",
            ids(&Value::is_null),
        ),
        (
            "SELECT id FROM axon_table WHERE score IS NOT NULL",
            ids(&|score| !score.is_null()),
        ),
        // 40 exists only in new data. 10 exists only in the old file of `hidden-column`.
        (
            "SELECT id FROM axon_table WHERE score = 40",
            ids(&|score| score == 40),
        ),
        (
            "SELECT id FROM axon_table WHERE score = 10",
            ids(&|score| score == 10),
        ),
        (
            "SELECT COUNT(*), COUNT(score), SUM(score) FROM axon_table",
            json!([[rows.len(), present.len(), sum]]),
        ),
    ] {
        assert_rows(table, version, sql, &expected);
    }
}

#[test]
fn native_engine_fills_an_added_column_with_nulls_for_old_rows() {
    let expected = expected();
    let versions = expected["added-column"]["versions"].as_array().unwrap();
    for with_stats in [false, true] {
        let table = copy_table("added-column", with_stats);
        let before = "SELECT * FROM axon_table";
        assert_rows(table.path(), Some(0), before, &versions[0]["rows"]);
        assert_score_is_not_declared(table.path(), 0);
        assert_score_queries(table.path(), Some(1), &versions[1]["rows"]);
        assert_score_queries(table.path(), Some(2), &versions[2]["rows"]);
        assert_score_queries(table.path(), None, &versions[2]["rows"]);
    }
}

/// The old file already holds a physical `score`. Delta resolves an unmapped column by name, so its
/// values are the correct result once the table declares `score`, and must stay hidden before that.
#[test]
fn native_engine_reads_existing_values_only_once_their_column_is_declared() {
    let expected = expected();
    let versions = expected["hidden-column"]["versions"].as_array().unwrap();
    for with_stats in [false, true] {
        let table = copy_table("hidden-column", with_stats);
        let before = "SELECT * FROM axon_table";
        assert_rows(table.path(), Some(0), before, &versions[0]["rows"]);
        assert_score_is_not_declared(table.path(), 0);
        assert_score_queries(table.path(), Some(1), &versions[1]["rows"]);
        assert_score_queries(table.path(), Some(2), &versions[2]["rows"]);
        assert_score_queries(table.path(), None, &versions[2]["rows"]);
    }
}

#[test]
fn native_engine_refuses_every_version_of_a_column_mapped_table() {
    for mode in ["name", "id"] {
        let table = copy_table(&format!("column-mapping-{mode}"), false);
        for version in (0..=6).map(Some).chain([None]) {
            let error = query(table.path(), version, "SELECT * FROM axon_table").unwrap_err();
            assert_eq!(
                error.code,
                QueryErrorCode::UnsupportedFeature,
                "{mode}: {error:?}"
            );
        }
    }
}

/// The fixture's log is assembled by `regenerate`. This compares it with a table that a real
/// writer, delta-rs, produces from the same operations.
#[test]
fn added_column_fixture_matches_a_table_written_by_delta_rs() {
    let written = tempfile::tempdir().unwrap();
    let uri = deltalake::ensure_table_uri(written.path().to_str().unwrap()).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let long = DataType::Primitive(PrimitiveType::Long);
        let string = DataType::Primitive(PrimitiveType::String);
        let integer = DataType::Primitive(PrimitiveType::Integer);
        let table = DeltaTable::try_from_url(uri).await.unwrap();
        // delta-rs creates the table at version 0 and writes the first data at version 1.
        let table = table
            .create()
            .with_columns([
                StructField::new("id", long, true),
                StructField::new("name", string, true),
            ])
            .await
            .unwrap();
        let table = table.write([batch(&OLD, false)]).await.unwrap();
        let table = table
            .add_columns()
            .with_fields([StructField::new("score", integer, true)])
            .await
            .unwrap();
        table.write([batch(&NEW, true)]).await.unwrap();
    });
    let committed = fixture_root().join("added-column");
    assert_eq!(protocols(written.path()), protocols(&committed));
    let schemas = schemas(written.path());
    assert_eq!(schemas.len(), 2);
    assert_eq!(schemas, self::schemas(&committed));
    let expected = expected();
    let versions = expected["added-column"]["versions"].as_array().unwrap();
    assert_rows(
        written.path(),
        Some(1),
        "SELECT * FROM axon_table",
        &versions[0]["rows"],
    );
    assert_score_queries(written.path(), Some(2), &versions[1]["rows"]);
    assert_score_queries(written.path(), Some(3), &versions[2]["rows"]);
}

fn actions(table: &Path, kind: &str) -> Vec<Value> {
    let mut logs: Vec<PathBuf> = fs::read_dir(table.join("_delta_log"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .collect();
    logs.sort();
    let mut found = Vec::new();
    for log in logs {
        for line in fs::read_to_string(log).unwrap().lines() {
            let action: Value = serde_json::from_str(line).unwrap();
            found.extend(action.get(kind).cloned());
        }
    }
    found
}

fn protocols(table: &Path) -> Vec<(Value, Value)> {
    let version = |action: &Value| {
        (
            action["minReaderVersion"].clone(),
            action["minWriterVersion"].clone(),
        )
    };
    actions(table, "protocol").iter().map(version).collect()
}

fn schemas(table: &Path) -> Vec<Value> {
    let metadata = actions(table, "metaData");
    assert!(metadata
        .windows(2)
        .all(|pair| pair[0]["id"] == pair[1]["id"]));
    let schema =
        |action: &Value| serde_json::from_str(action["schemaString"].as_str().unwrap()).unwrap();
    metadata.iter().map(schema).collect()
}

// ---- generator --------------------------------------------------------------------------------

type Row = (i64, Option<&'static str>, Option<i32>);

/// The scores are written only where the file holds a physical `score`.
const OLD: [Row; 3] = [
    (1, Some("a"), Some(10)),
    (2, Some("b"), Some(20)),
    (3, None, Some(30)),
];
const NEW: [Row; 3] = [
    (4, Some("d"), Some(40)),
    (5, Some("e"), None),
    (6, Some("f"), Some(60)),
];

/// A column's logical name, Delta type, column ID and physical name.
#[derive(Clone, Copy)]
struct Column(&'static str, &'static str, i32, &'static str);

const PLAIN: [Column; 3] = [
    Column("id", "long", 1, "id"),
    Column("name", "string", 2, "name"),
    Column("score", "integer", 3, "score"),
];

fn batch(rows: &[Row], with_score: bool) -> RecordBatch {
    let columns = if with_score { &PLAIN[..] } else { &PLAIN[..2] };
    physical_batch(rows, columns, false)
}

fn physical_batch(rows: &[Row], columns: &[Column], field_ids: bool) -> RecordBatch {
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for Column(_, kind, id, physical) in columns {
        let (data_type, array): (ArrowDataType, ArrayRef) = match *kind {
            "long" => (
                ArrowDataType::Int64,
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            ),
            "string" => (
                ArrowDataType::Utf8,
                Arc::new(StringArray::from_iter(rows.iter().map(|row| row.1))),
            ),
            "integer" => (
                ArrowDataType::Int32,
                Arc::new(Int32Array::from_iter(rows.iter().map(|row| row.2))),
            ),
            other => panic!("no fixture values for {other}"),
        };
        let mut field = Field::new(*physical, data_type, true);
        if field_ids {
            let key = "PARQUET:field_id".to_string();
            field = field.with_metadata(HashMap::from([(key, id.to_string())]));
        }
        fields.push(field);
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays).unwrap()
}

struct TableWriter {
    path: PathBuf,
    mode: Option<&'static str>,
    version: u64,
    max_column_id: i32,
}

impl TableWriter {
    fn new(name: &str, mode: Option<&'static str>) -> Self {
        let path = fixture_root().join(name);
        if path.exists() {
            fs::remove_dir_all(&path).unwrap();
        }
        fs::create_dir_all(path.join("_delta_log")).unwrap();
        Self {
            path,
            mode,
            version: 0,
            max_column_id: 0,
        }
    }

    fn metadata(&mut self, columns: &[Column]) -> Value {
        for column in columns {
            self.max_column_id = self.max_column_id.max(column.2);
        }
        let fields: Vec<Value> = columns
            .iter()
            .map(|Column(name, kind, id, physical)| {
                let metadata = match self.mode {
                    None => json!({}),
                    Some(_) => json!({
                        "delta.columnMapping.id": id,
                        "delta.columnMapping.physicalName": physical,
                    }),
                };
                json!({"name": name, "type": kind, "nullable": true, "metadata": metadata})
            })
            .collect();
        let configuration = match self.mode {
            None => json!({}),
            Some(mode) => json!({
                "delta.columnMapping.mode": mode,
                "delta.columnMapping.maxColumnId": self.max_column_id.to_string(),
            }),
        };
        json!({"metaData": {
            "id": TABLE_ID,
            "format": {"provider": "parquet", "options": {}},
            "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
            "partitionColumns": [],
            "configuration": configuration,
            "createdTime": 0,
        }})
    }

    fn add(&self, rows: &[Row], columns: &[Column]) -> Value {
        let batch = physical_batch(rows, columns, self.mode.is_some());
        let properties = WriterProperties::builder()
            .set_created_by("axon schema-change fixture".to_string())
            .build();
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(true);
        let mut writer =
            ArrowWriter::try_new_with_options(Vec::new(), batch.schema(), options).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let name = format!("part-v{}.parquet", self.version);
        let path = self.path.join(&name);
        fs::write(&path, &bytes).unwrap();
        json!({"add": {
            "path": name,
            "partitionValues": {},
            "size": bytes.len(),
            "modificationTime": 0,
            "dataChange": true,
            "tags": {"arco.content.sha256": sha256(&path)},
        }})
    }

    fn commit(&mut self, operation: &str, actions: Vec<Value>) {
        let mut log = json!({"commitInfo": {"operation": operation}}).to_string() + "\n";
        if self.version == 0 {
            let (reader, writer) = if self.mode.is_some() { (2, 5) } else { (1, 2) };
            let protocol = json!({"minReaderVersion": reader, "minWriterVersion": writer});
            log += &(json!({ "protocol": protocol }).to_string() + "\n");
        }
        for action in actions {
            log += &(action.to_string() + "\n");
        }
        let name = format!("_delta_log/{:020}.json", self.version);
        fs::write(self.path.join(name), log).unwrap();
        self.version += 1;
    }
}

/// Uses the system tool so that this crate needs no hashing dependency.
fn sha256(path: &Path) -> String {
    let output = std::process::Command::new("shasum")
        .args(["-a", "256"])
        .arg(path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    text.split_whitespace().next().unwrap().to_string()
}

#[test]
#[ignore = "rewrites the checked-in fixture tables and SHA256SUMS"]
fn regenerate() {
    for (name, old_file) in [("added-column", &PLAIN[..2]), ("hidden-column", &PLAIN[..])] {
        let mut table = TableWriter::new(name, None);
        let create = vec![table.metadata(&PLAIN[..2]), table.add(&OLD, old_file)];
        table.commit("WRITE", create);
        let add_column = vec![table.metadata(&PLAIN)];
        table.commit("ADD COLUMN", add_column);
        let append = vec![table.add(&NEW, &PLAIN)];
        table.commit("WRITE", append);
    }

    for (mode, [id, name, score, new_score]) in [
        ("name", ["id", "name", "score", "col-4d0c64f5"]),
        (
            "id",
            [
                "col-9a1f0b27",
                "col-52c7e6d8",
                "col-e03b71aa",
                "col-4d0c64f5",
            ],
        ),
    ] {
        let mut table = TableWriter::new(&format!("column-mapping-{mode}"), Some(mode));
        let id = Column("id", "long", 1, id);
        let old_name = Column("name", "string", 2, name);
        let full_name = Column("full_name", "string", 2, name);
        let old_score = Column("score", "integer", 3, score);
        let new_score = Column("score", "integer", 4, new_score);

        let created = [id, old_name, old_score];
        let create = vec![table.metadata(&created), table.add(&OLD, &created)];
        table.commit("WRITE", create);
        let renamed = [id, full_name, old_score];
        let rename = vec![table.metadata(&renamed)];
        table.commit("RENAME COLUMN", rename);
        let append = vec![table.add(&[(4, Some("d"), Some(40))], &renamed)];
        table.commit("WRITE", append);
        let dropped = [id, full_name];
        let drop = vec![table.metadata(&dropped)];
        table.commit("DROP COLUMNS", drop);
        let append = vec![table.add(&[(5, Some("e"), None)], &dropped)];
        table.commit("WRITE", append);
        let added = [id, full_name, new_score];
        let add = vec![table.metadata(&added)];
        table.commit("ADD COLUMNS", add);
        let rows = [(6, Some("f"), Some(60)), (7, Some("g"), None)];
        let append = vec![table.add(&rows, &added)];
        table.commit("WRITE", append);
    }

    let root = fixture_root();
    let mut files = vec!["README.md".to_string(), "expected.json".to_string()];
    for table in [
        "added-column",
        "hidden-column",
        "column-mapping-name",
        "column-mapping-id",
    ] {
        for directory in [table.to_string(), format!("{table}/_delta_log")] {
            for entry in fs::read_dir(root.join(&directory)).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_file() {
                    files.push(format!("{directory}/{}", entry.file_name().display()));
                }
            }
        }
    }
    files.sort();
    let sums = files
        .iter()
        .map(|file| format!("{}  {file}\n", sha256(&root.join(file))));
    fs::write(root.join("SHA256SUMS"), sums.collect::<String>()).unwrap();
}
