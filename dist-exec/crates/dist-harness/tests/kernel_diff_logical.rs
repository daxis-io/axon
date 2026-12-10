//! Differential tests of logical reconstruction: the leaf's output rows (column mapping,
//! partition values, missing and added columns, schema evolution) against kernel's
//! `Scan::execute`, which applies `transform_to_logical` with kernel's own expression
//! evaluator, for the same snapshot and files. Rows are compared as typed values (`arrow-row`).
//!
//! Each case also runs every task with its kernel transform removed, so the leaf takes its own
//! fallback path (physical-name lookup plus `parse_partition_value` on the raw partition map);
//! that path must agree with kernel too.
mod kernel_diff;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema};
use kernel_diff::*;
use serde_json::{json, Value};

/// Plans `columns` (table order), runs every task with and without its kernel transform, and
/// compares both with kernel's rows. Kernel reads every column and the expected rows are then
/// projected by name: kernel 0.30.1's default engine cannot execute a projection of partition
/// columns only (it builds a field-less `StructArray`).
async fn assert_reconstruction(what: &str, dir: &std::path::Path, columns: &[&str]) {
    let expected = project(&kernel_rows(dir, None, None), columns);
    for target in [1, u64::MAX] {
        let (plan, results) = plan_and_run(
            dir,
            request(&format!("{what}-{target}"), columns, None, target),
        )
        .await;
        let rows: Vec<RecordBatch> = results.into_iter().flatten().collect();
        assert_same_typed_rows(&format!("{what} target {target}"), &rows, &expected);

        let mut fallback = Vec::new();
        for task in v1_tasks(&plan) {
            let mut task = task.clone();
            // Without a transform nothing is lost: the fallback parses NaN and infinity itself.
            task.files.iter_mut().for_each(|f| {
                f.transform = None;
                f.non_finite_partitions.clear();
            });
            match run_leaf(&task).await {
                Ok(rows) => fallback.extend(rows),
                Err(e) => panic!("{what} target {target} without transform: {e:?}"),
            }
        }
        assert_same_typed_rows(
            &format!("{what} target {target} without transform"),
            &fallback,
            &expected,
        );
    }
}

fn project(batches: &[RecordBatch], columns: &[&str]) -> Vec<RecordBatch> {
    batches
        .iter()
        .map(|b| {
            let indices: Vec<usize> = columns
                .iter()
                .map(|c| b.schema().index_of(c).unwrap())
                .collect();
            b.project(&indices).unwrap()
        })
        .collect()
}

fn table_columns(dir: &std::path::Path) -> Vec<String> {
    let (_, snapshot) = kernel_engine(dir);
    snapshot
        .schema()
        .fields()
        .map(|f| f.name().clone())
        .collect()
}

/// Spark- and kernel-written fixtures: every column, and a few projections.
#[tokio::test(flavor = "multi_thread")]
async fn written_fixtures_reconstruct_like_kernel() {
    for (krate, table) in [
        ("scan-coordinator", "basic_partitioned"),
        ("scan-coordinator", "table-with-columnmapping-mode-name"),
        ("scan-coordinator", "table-with-columnmapping-mode-id"),
        ("scan-coordinator", "dv-with-columnmapping"),
        ("scan-coordinator", "data-reader-timestamp_ntz"),
        ("scan-coordinator", "table-without-dv-small"),
        ("scan-coordinator", "v2-checkpoints-parquet-with-sidecars"),
        ("scan-coordinator", "parquet_row_group_skipping"),
    ] {
        let dir = fixture(krate, table);
        let all = table_columns(&dir);
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        assert_reconstruction(&format!("{table} all"), &dir, &all).await;
        // The last column alone and every other column.
        assert_reconstruction(&format!("{table} last"), &dir, &all[all.len() - 1..]).await;
        let alternate: Vec<&str> = all.iter().copied().step_by(2).collect();
        assert_reconstruction(&format!("{table} alternate"), &dir, &alternate).await;
    }
}

/// Kernel's transform is authoritative: the leaf must take partition values from it, not from
/// the raw partition map. Each task keeps kernel's transform but every raw partition value is
/// replaced by null. Honouring the transform still yields kernel's rows; the no-transform
/// fallback on the same tasks yields different rows, so a leaf that always took the fallback
/// (ignoring the transform) fails this test.
#[tokio::test(flavor = "multi_thread")]
async fn the_kernel_transform_wins_over_the_raw_partition_values() {
    for (krate, table) in [
        ("scan-coordinator", "basic_partitioned"),
        ("scan-coordinator", "dv-with-columnmapping"),
    ] {
        let dir = fixture(krate, table);
        let all = table_columns(&dir);
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        let expected = kernel_rows(&dir, None, None);
        let (plan, _) = plan_and_run(&dir, request(table, &all, None, 1)).await;
        let (mut honoured, mut fallback) = (Vec::new(), Vec::new());
        for task in v1_tasks(&plan) {
            let mut task = task.clone();
            for file in &mut task.files {
                assert!(
                    file.transform.is_some(),
                    "{table}: kernel ships a transform"
                );
                assert!(
                    !file.partition_values.is_empty(),
                    "{table}: a partitioned file"
                );
                file.partition_values.values_mut().for_each(|v| *v = None);
            }
            honoured.extend(run_leaf(&task).await.unwrap());
            task.files.iter_mut().for_each(|f| f.transform = None);
            fallback.extend(run_leaf(&task).await.unwrap());
        }
        assert_same_typed_rows(
            &format!("{table} honouring the transform"),
            &honoured,
            &expected,
        );
        assert!(
            same_typed_rows(&fallback, &expected).is_err(),
            "{table}: the fallback must differ here, or this case cannot tell the paths apart"
        );
    }
}

// ---- partition values of every primitive type -------------------------------------------------

/// `(logical name, Delta type)` of every partition column.
const PARTITION_COLUMNS: [(&str, &str); 14] = [
    ("p_byte", "byte"),
    ("p_short", "short"),
    ("p_int", "integer"),
    ("p_long", "long"),
    ("p_float", "float"),
    ("p_double", "double"),
    ("p_bool", "boolean"),
    ("p_string", "string"),
    ("p_binary", "binary"),
    ("p_date", "date"),
    ("p_ts", "timestamp"),
    ("p_ntz", "timestamp_ntz"),
    ("p_dec", "decimal(10,2)"),
    ("p_dec38", "decimal(38,18)"),
];

/// Raw `add.partitionValues` strings, one tuple per file (`None` = JSON null).
fn partition_tuples() -> Vec<[Option<&'static str>; 14]> {
    vec![
        [
            Some("1"),
            Some("2"),
            Some("3"),
            Some("4"),
            Some("1.5"),
            Some("2.25"),
            Some("true"),
            Some("hello"),
            Some("\u{1}\u{2}bin"),
            Some("2024-01-02"),
            Some("2024-01-02 03:04:05.123456"),
            Some("2024-01-02 03:04:05.123456"),
            Some("123.45"),
            Some("-12345678901234567890.123456789012345678"),
        ],
        [None; 14],
        // Empty strings: kernel keeps them for string and binary, null for every other type.
        [Some(""); 14],
        [
            Some("-128"),
            Some("-32768"),
            Some("-2147483648"),
            Some("-9223372036854775808"),
            Some("NaN"),
            Some("-0.0"),
            Some("FALSE"),
            Some("with space/and=equals%25 ünïcödé ✓"),
            Some(""),
            Some("1970-01-01"),
            Some("1970-01-01T00:00:00Z"),
            Some("1969-12-31 23:59:59.999999"),
            Some("-0.01"),
            Some("99999999999999999999.999999999999999999"),
        ],
        [
            Some("127"),
            Some("32767"),
            Some("2147483647"),
            Some("9223372036854775807"),
            Some("Infinity"),
            Some("-Infinity"),
            Some("True"),
            Some(" "),
            Some("abc"),
            Some("2000-02-29"),
            Some("2024-06-30T23:59:59.5+05:30"),
            Some("2024-06-30 23:59:59"),
            // Full scale: kernel's parser (which the leaf also uses) refuses "0" for decimal(10,2).
            Some("0.00"),
            Some("0.000000000000000001"),
        ],
    ]
}

fn mapping_metadata(mode: &str, id: i64, physical: &str) -> Value {
    if mode == "none" {
        json!({})
    } else {
        json!({"delta.columnMapping.id": id, "delta.columnMapping.physicalName": physical})
    }
}

fn mapping_config(mode: &str, max_id: i64) -> Value {
    if mode == "none" {
        json!({})
    } else {
        json!({"delta.columnMapping.mode": mode, "delta.columnMapping.maxColumnId": max_id.to_string()})
    }
}

fn mapping_features(mode: &str, extra: &[&'static str]) -> Vec<&'static str> {
    let mut features = extra.to_vec();
    if mode != "none" {
        features.push("columnMapping");
    }
    features
}

fn partitioned_table(mode: &str) -> std::path::PathBuf {
    let dir = scratch(&format!("partitions-{mode}"));
    let physical = |name: &str| {
        if mode == "none" {
            name.to_string()
        } else {
            format!("col-{name}-phys")
        }
    };
    let mut fields = vec![json!({"name": "id", "type": "long", "nullable": true,
        "metadata": mapping_metadata(mode, 1, &physical("id"))})];
    for (i, (name, ty)) in PARTITION_COLUMNS.iter().enumerate() {
        fields.push(json!({"name": name, "type": ty, "nullable": true,
            "metadata": mapping_metadata(mode, i as i64 + 2, &physical(name))}));
    }
    let schema = json!({"type": "struct", "fields": fields});
    let partition_names: Vec<&str> = PARTITION_COLUMNS.iter().map(|(n, _)| *n).collect();
    let mut actions = vec![
        commit_info(),
        protocol(&mapping_features(mode, &["timestampNtz"])),
        metadata(
            &format!("partitions-{mode}"),
            &schema,
            &partition_names,
            mapping_config(mode, PARTITION_COLUMNS.len() as i64 + 1),
        ),
    ];
    let mut id_field = Field::new(physical("id"), DataType::Int64, true);
    if mode != "none" {
        id_field = field_with_id(&physical("id"), DataType::Int64, 1);
    }
    let arrow = Arc::new(Schema::new(vec![id_field]));
    for (n, tuple) in partition_tuples().into_iter().enumerate() {
        let path = format!("part-{n}.parquet");
        let batch = RecordBatch::try_new(
            arrow.clone(),
            vec![Arc::new(arrow_array::Int64Array::from_iter_values(
                (0..3).map(|r| n as i64 * 10 + r),
            ))],
        )
        .unwrap();
        write_parquet(&dir.join(&path), &batch, 2);
        let values: serde_json::Map<String, Value> = PARTITION_COLUMNS
            .iter()
            .zip(tuple)
            .map(|((name, _), raw)| (physical(name), raw.map_or(Value::Null, Value::from)))
            .collect();
        actions.push(add(&dir, &path, Value::Object(values), Some(3), None));
    }
    commit(&dir, 0, &actions);
    dir
}

#[tokio::test(flavor = "multi_thread")]
async fn partition_values_of_every_primitive_type_match_kernel() {
    for mode in ["none", "name"] {
        let dir = partitioned_table(mode);
        let all = table_columns(&dir);
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        // The coordinator lists exactly the float/double partitions whose raw value is NaN or
        // infinite: p_float in the NaN tuple, both in the infinity tuple.
        let physical = |name: &str| {
            if mode == "none" {
                name.to_string()
            } else {
                format!("col-{name}-phys")
            }
        };
        let legacy = axon_scan_coordinator::ScanCoordinator::try_new(dir.to_str().unwrap())
            .unwrap()
            .plan_scan(request("legacy-listing", &all, None, u64::MAX))
            .await;
        assert!(
            matches!(legacy, Err(axon_scan_coordinator::PlanError::UnsupportedFeature { feature, .. })
            if feature == "extended_leaf_json")
        );
        let planned = plan(&dir, request("listing", &all, None, u64::MAX))
            .await
            .unwrap();
        let mut listed: Vec<Vec<String>> = v1_tasks(&planned)
            .iter()
            .flat_map(|t| t.files.iter().map(|f| f.non_finite_partitions.clone()))
            .filter(|l| !l.is_empty())
            .collect();
        listed.sort();
        let mut expected = vec![
            vec![physical("p_float")],
            vec![physical("p_double"), physical("p_float")],
        ];
        expected.iter_mut().for_each(|l| l.sort());
        expected.sort();
        assert_eq!(listed, expected, "{mode}");
        assert_reconstruction(&format!("partitions {mode}"), &dir, &all).await;
        // Partition columns next to the data column, one at a time.
        for (name, _) in PARTITION_COLUMNS {
            assert_reconstruction(&format!("partitions {mode} {name}"), &dir, &["id", name]).await;
        }
    }
}

// ---- column mapping, nested renames and schema evolution --------------------------------------

/// A column of the evolving test schema.
#[derive(Clone)]
struct Col {
    logical: &'static str,
    /// The logical name after the rename in version 1 (column mapping modes only).
    renamed: Option<&'static str>,
    physical: &'static str,
    id: i64,
    ty: Ty,
    /// Present from this table version on (0 or 1); `None` = dropped in version 1.
    since: Option<u8>,
}

#[derive(Clone)]
enum Ty {
    Prim(&'static str, DataType),
    Struct(Vec<Col>),
    Array(Box<Ty>),
    Map(Box<Ty>),
}

fn col(logical: &'static str, physical: &'static str, id: i64, ty: Ty) -> Col {
    Col {
        logical,
        renamed: None,
        physical,
        id,
        ty,
        since: Some(0),
    }
}

/// The evolving schema: `name` is renamed to `full_name`, nested fields and a top-level column
/// are added in version 1, and `dropped` is removed in version 1.
fn columns() -> Vec<Col> {
    let long = || Ty::Prim("long", DataType::Int64);
    let int = || Ty::Prim("integer", DataType::Int32);
    let string = || Ty::Prim("string", DataType::Utf8);
    let mut name = col("name", "col-a1", 2, string());
    name.renamed = Some("full_name");
    let mut y = col("y", "col-b2", 6, long());
    y.since = Some(1);
    let mut b = col("b", "col-c3", 7, string());
    b.since = Some(1);
    b.renamed = Some("bee");
    let mut f = col("f", "col-d4", 10, long());
    f.since = Some(1);
    let mut added = col(
        "added_col",
        "col-e5",
        14,
        Ty::Prim("double", DataType::Float64),
    );
    added.since = Some(1);
    let mut dropped = col("dropped", "col-f6", 15, string());
    dropped.since = None;
    vec![
        col("id", "col-g7", 1, long()),
        name,
        col(
            "s",
            "col-h8",
            3,
            Ty::Struct(vec![
                col("a", "col-i9", 4, int()),
                col(
                    "inner",
                    "col-j10",
                    5,
                    Ty::Struct(vec![col("x", "col-k11", 16, long()), y]),
                ),
                b,
            ]),
        ),
        col(
            "l",
            "col-l12",
            8,
            Ty::Array(Box::new(Ty::Struct(vec![col("e", "col-m13", 9, int()), f]))),
        ),
        col(
            "m",
            "col-n14",
            11,
            Ty::Map(Box::new(Ty::Struct(vec![
                col("v", "col-o15", 12, long()),
                col("w", "col-p16", 13, string()),
            ]))),
        ),
        added,
        dropped,
    ]
}

const MAX_ID: i64 = 16;

fn present(c: &Col, version: u8) -> bool {
    match c.since {
        Some(since) => since <= version,
        None => version == 0,
    }
}

fn logical_name(c: &Col, mode: &str, version: u8) -> &'static str {
    match (c.renamed, mode, version) {
        (Some(renamed), "name" | "id", 1) => renamed,
        _ => c.logical,
    }
}

fn delta_type(ty: &Ty, mode: &str, version: u8) -> Value {
    match ty {
        Ty::Prim(name, _) => json!(name),
        Ty::Struct(cols) => json!({"type": "struct",
            "fields": delta_fields(cols, mode, version)}),
        Ty::Array(element) => json!({"type": "array",
            "elementType": delta_type(element, mode, version), "containsNull": true}),
        Ty::Map(value) => json!({"type": "map", "keyType": "string",
            "valueType": delta_type(value, mode, version), "valueContainsNull": true}),
    }
}

fn delta_fields(cols: &[Col], mode: &str, version: u8) -> Vec<Value> {
    cols.iter()
        .filter(|c| present(c, version))
        .map(|c| {
            json!({"name": logical_name(c, mode, version),
                "type": delta_type(&c.ty, mode, version), "nullable": true,
                "metadata": mapping_metadata(mode, c.id, c.physical)})
        })
        .collect()
}

/// The Parquet (Arrow) type a file written at `version` uses: physical names (logical names in
/// mode `none`) and field ids (modes `name` and `id`).
fn arrow_type(ty: &Ty, mode: &str, version: u8) -> DataType {
    match ty {
        Ty::Prim(_, t) => t.clone(),
        Ty::Struct(cols) => DataType::Struct(arrow_fields(cols, mode, version)),
        Ty::Array(element) => DataType::List(Arc::new(Field::new(
            "element",
            arrow_type(element, mode, version),
            true,
        ))),
        Ty::Map(value) => DataType::Map(
            Arc::new(Field::new(
                "key_value",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", arrow_type(value, mode, version), true),
                ])),
                false,
            )),
            false,
        ),
    }
}

fn arrow_fields(cols: &[Col], mode: &str, version: u8) -> Fields {
    Fields::from(
        cols.iter()
            .filter(|c| present(c, version))
            .map(|c| {
                let t = arrow_type(&c.ty, mode, version);
                if mode == "none" {
                    Field::new(c.logical, t, true)
                } else {
                    field_with_id(c.physical, t, c.id)
                }
            })
            .collect::<Vec<_>>(),
    )
}

/// Rows of a file written at `version`, keyed by the file's own (physical) names.
fn rows_json(mode: &str, version: u8) -> Vec<Value> {
    let k = |c: &str, p: &str| {
        if mode == "none" {
            c.to_string()
        } else {
            p.to_string()
        }
    };
    let base = i64::from(version) * 100;
    let mut rows = Vec::new();
    for r in 0..4i64 {
        let id = base + r;
        let mut inner = json!({ k("x", "col-k11"): id * 10 });
        let mut s = json!({ k("a", "col-i9"): r, k("inner", "col-j10"): inner.clone() });
        let mut element = json!({ k("e", "col-m13"): r });
        if version == 1 {
            inner[k("y", "col-b2")] = json!(id * 100);
            s[k("inner", "col-j10")] = inner.clone();
            s[k("b", "col-c3")] = json!(format!("b{id}"));
            element[k("f", "col-d4")] = json!(id + 1);
        }
        let value = json!({ k("v", "col-o15"): id, k("w", "col-p16"): format!("w{id}") });
        let mut row = json!({
            k("id", "col-g7"): id,
            k("name", "col-a1"): format!("n{id}"),
            k("s", "col-h8"): s,
            k("l", "col-l12"): [element.clone(), Value::Null, element],
            k("m", "col-n14"): {"k1": value.clone(), "k2": Value::Null},
        });
        if version == 1 {
            row[k("added_col", "col-e5")] = json!(id as f64 + 0.5);
        } else {
            row[k("dropped", "col-f6")] = json!(format!("gone{id}"));
        }
        // Nulls at every level.
        match r {
            1 => row[k("s", "col-h8")] = Value::Null,
            2 => {
                row[k("s", "col-h8")][k("inner", "col-j10")] = Value::Null;
                row[k("l", "col-l12")] = json!([]);
                row[k("m", "col-n14")] = Value::Null;
                row[k("name", "col-a1")] = Value::Null;
            }
            3 => row[k("l", "col-l12")] = Value::Null,
            _ => {}
        }
        rows.push(row);
    }
    rows
}

fn write_json_parquet(path: &std::path::Path, schema: Arc<Schema>, rows: &[Value]) {
    let mut decoder = arrow_json::ReaderBuilder::new(schema)
        .build_decoder()
        .unwrap();
    decoder.serialize(rows).unwrap();
    let batch = decoder.flush().unwrap().unwrap();
    write_parquet(path, &batch, 2);
}

fn evolved_table(mode: &str) -> std::path::PathBuf {
    let dir = scratch(&format!("evolved-{mode}"));
    let cols = columns();
    for version in [0u8, 1] {
        let schema = Arc::new(Schema::new(arrow_fields(&cols, mode, version)));
        write_json_parquet(
            &dir.join(format!("v{version}.parquet")),
            schema,
            &rows_json(mode, version),
        );
    }
    let schema = |version| json!({"type": "struct", "fields": delta_fields(&cols, mode, version)});
    let features = mapping_features(mode, &[]);
    commit(
        &dir,
        0,
        &[
            commit_info(),
            protocol(&features),
            metadata("evolved", &schema(0), &[], mapping_config(mode, MAX_ID)),
            add(&dir, "v0.parquet", json!({}), Some(4), None),
        ],
    );
    commit(
        &dir,
        1,
        &[
            commit_info(),
            metadata("evolved", &schema(1), &[], mapping_config(mode, MAX_ID)),
            add(&dir, "v1.parquet", json!({}), Some(4), None),
        ],
    );
    dir
}

#[tokio::test(flavor = "multi_thread")]
async fn column_mapping_and_schema_evolution_match_kernel() {
    for mode in ["none", "name", "id"] {
        let dir = evolved_table(mode);
        let all = table_columns(&dir);
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        assert_eq!(all.len(), 6, "{mode}: {all:?}");
        assert_reconstruction(&format!("evolved {mode} all"), &dir, &all).await;
        for column in &all {
            assert_reconstruction(&format!("evolved {mode} {column}"), &dir, &[column]).await;
        }
    }
}
