//! Distributed reads of Delta tables whose columns change partway through their history.
//!
//! Path covered: `run_query`, which plans with the real coordinator (Kernel log replay and file
//! skipping), runs every task in the real scan leaf, and reduces the results. Bypassed: the HTTP
//! placement of leaves, the front door, and its authorization.
//!
//! The fixtures are described in `tests/conformance/delta-schema-changes/README.md`.
mod kernel_diff;

use std::path::{Path, PathBuf};

use arrow_array::RecordBatch;
use axon_dist_harness::{run_query, HarnessError, HarnessOptions};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{AggFuncV1, AggSpecV1, PartialAggSpecV1};
use delta_kernel::expressions::{Expression, Scalar};
use delta_kernel::Predicate;
use kernel_diff::{request, scratch, uri};
use serde_json::{json, Value};

fn fixture_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../tests/conformance/delta-schema-changes")
}

fn expected() -> Value {
    serde_json::from_slice(&std::fs::read(fixture_root().join("expected.json")).unwrap()).unwrap()
}

/// A temporary copy of a fixture table, optionally with truthful file statistics in its log.
fn copy_table(name: &str, with_stats: bool) -> PathBuf {
    let target = scratch(name);
    let expected = expected();
    for directory in ["", "_delta_log"] {
        for entry in std::fs::read_dir(fixture_root().join(name).join(directory)).unwrap() {
            let entry = entry.unwrap();
            let to = target.join(directory).join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                continue;
            }
            if !with_stats || directory.is_empty() {
                std::fs::copy(entry.path(), to).unwrap();
                continue;
            }
            let log = std::fs::read_to_string(entry.path()).unwrap();
            let lines = log.lines().map(|line| {
                let mut action: Value = serde_json::from_str(line).unwrap();
                if let Some(add) = action.get_mut("add") {
                    let stats = &expected[name]["stats"][add["path"].as_str().unwrap()];
                    assert!(stats.is_object(), "{name}: no statistics for {add}");
                    add["stats"] = json!(stats.to_string());
                }
                format!("{action}\n")
            });
            std::fs::write(to, lines.collect::<String>()).unwrap();
        }
    }
    target
}

fn rows(batch: &RecordBatch) -> Vec<Vec<Option<String>>> {
    let mut rows: Vec<Vec<Option<String>>> = (0..batch.num_rows())
        .map(|row| {
            let cell = |column: &arrow_array::ArrayRef| {
                (!column.is_null(row)).then(|| {
                    arrow_cast::display::array_value_to_string(column.as_ref(), row).unwrap()
                })
            };
            batch.columns().iter().map(cell).collect()
        })
        .collect();
    rows.sort();
    rows
}

fn json_rows(rows: &Value) -> Vec<Vec<Option<String>>> {
    let cell = |value: &Value| match value {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        other => Some(other.to_string()),
    };
    let row = |row: &Value| row.as_array().unwrap().iter().map(cell).collect();
    let mut rows: Vec<Vec<Option<String>>> = rows.as_array().unwrap().iter().map(row).collect();
    rows.sort();
    rows
}

async fn run(
    table: &Path,
    version: Option<u64>,
    request: ScanRequest,
) -> Result<RecordBatch, HarnessError> {
    let request = ScanRequest {
        snapshot_version: version,
        ..request
    };
    let (batch, _) = run_query(&uri(table), request, HarnessOptions::default()).await?;
    Ok(batch)
}

/// Checks the schema and every row at `version`, then each query shape over `score` if the
/// version has that column. The answers are computed from the whole expected rows.
async fn assert_version(
    what: &str,
    table: &Path,
    version: Option<u64>,
    case: &Value,
    rows_key: &str,
) {
    let what = format!("{what} at {version:?}");
    let columns: Vec<&str> = case["schema"]
        .as_array()
        .unwrap()
        .iter()
        .map(|column| column[0].as_str().unwrap())
        .collect();
    let all = run(table, version, request(&what, &columns, None, u64::MAX))
        .await
        .unwrap_or_else(|error| panic!("{what}: {error}"));
    let names: Vec<String> = all
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(names, columns, "{what}");
    assert_eq!(rows(&all), json_rows(&case[rows_key]), "{what}");

    if columns.last() != Some(&"score") {
        run(table, version, request(&what, &["score"], None, u64::MAX))
            .await
            .expect_err("this version does not declare score");
        return;
    }
    let expected = case[rows_key].as_array().unwrap();
    let only_score: Vec<Value> = expected.iter().map(|row| json!([row[2]])).collect();
    let only = run(table, version, request(&what, &["score"], None, u64::MAX))
        .await
        .unwrap();
    assert_eq!(rows(&only), json_rows(&json!(only_score)), "{what}: score");

    let score = || Expression::column(["score"]);
    let equals = |value| Predicate::eq(score(), Expression::literal(Scalar::Integer(value)));
    type Keep = fn(&Value) -> bool;
    let filters: [(&str, Predicate, Keep); 4] = [
        ("IS NULL", Predicate::is_null(score()), Value::is_null),
        ("IS NOT NULL", Predicate::is_not_null(score()), |v| {
            !v.is_null()
        }),
        ("= 40", equals(40), |v| v == 40),
        // 10 exists only as an undeclared or dropped value.
        ("= 10", equals(10), |v| v == 10),
    ];
    for (name, predicate, keep) in filters {
        let kept = expected.iter().filter(|row| keep(&row[2]));
        let ids: Vec<Value> = kept.map(|row| json!([row[0]])).collect();
        let request = request(&what, &["id"], Some(predicate), u64::MAX);
        let actual = run(table, version, request).await.unwrap();
        assert_eq!(rows(&actual), json_rows(&json!(ids)), "{what}: {name}");
    }

    let aggregate = |func, column: Option<&str>, alias: &str| AggSpecV1 {
        func,
        column: column.map(str::to_string),
        alias: alias.into(),
    };
    let mut totals = request(&what, &["score"], None, u64::MAX);
    totals.aggregate = Some(
        PartialAggSpecV1 {
            group_by: vec![],
            aggs: vec![
                aggregate(AggFuncV1::CountStar, None, "n"),
                aggregate(AggFuncV1::Count, Some("score"), "c"),
                aggregate(AggFuncV1::Sum, Some("score"), "s"),
            ],
        }
        .into(),
    );
    let present: Vec<i64> = expected.iter().filter_map(|row| row[2].as_i64()).collect();
    let sum = (!present.is_empty()).then(|| present.iter().sum::<i64>());
    let actual = run(table, version, totals).await.unwrap();
    let totals = json!([[expected.len(), present.len(), sum]]);
    assert_eq!(rows(&actual), json_rows(&totals), "{what}: aggregate");
}

async fn assert_every_version(table: &str, versions: &Value, rows_key: &str) {
    let versions = versions.as_array().unwrap();
    for with_stats in [false, true] {
        let dir = copy_table(table, with_stats);
        let what = format!("{table} with_stats={with_stats}");
        for (version, case) in versions.iter().enumerate() {
            let key = if case[rows_key].is_null() {
                "rows"
            } else {
                rows_key
            };
            assert_version(&what, &dir, Some(version as u64), case, key).await;
        }
        let latest = versions.last().unwrap();
        assert_version(&what, &dir, None, latest, rows_key).await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn distributed_scan_fills_an_added_column_with_nulls_for_old_rows() {
    let versions = &expected()["added-column"]["versions"];
    assert_every_version("added-column", versions, "rows").await;
}

/// Version 6 is the important one: `score` was dropped and added again with a new column ID and
/// physical name, and the old files still hold the dropped values 10 to 40.
#[tokio::test]
async fn distributed_scan_follows_mapped_columns_through_rename_drop_and_re_add() {
    let versions = &expected()["column-mapping"]["versions"];
    for mode in ["name", "id"] {
        assert_every_version(&format!("column-mapping-{mode}"), versions, "rows").await;
    }
}

/// Delta matches columns by name when there is no column mapping, so this is a hazard of the
/// table, not of the engine: after the add, old undeclared values appear under the new column.
#[tokio::test]
async fn distributed_scan_shows_undeclared_old_values_after_a_column_with_that_name_is_added() {
    let mut versions = expected()["hidden-column"]["versions"].take();
    // Version 0 does not declare `score`, and the scan keeps it hidden.
    versions[0]
        .as_object_mut()
        .unwrap()
        .remove("rows_showing_hidden_values");
    assert_every_version("hidden-column", &versions, "rows_showing_hidden_values").await;
}
