//! Logical reconstruction: column mapping (name and id) and partition-value injection, checked
//! against the kernel's `Scan::execute` on delta-kernel-rs fixtures.
mod common;

use axon_scan_task::*;
use common::*;
use serde_json::json;

const PRIMITIVES: &[&str] = &[
    "ByteType",
    "ShortType",
    "IntegerType",
    "LongType",
    "FloatType",
    "DoubleType",
    "decimal",
    "BooleanType",
    "StringType",
    "BinaryType",
    "DateType",
    "TimestampType",
];

const NESTED: &[&str] = &[
    "nested_struct",
    "array_of_prims",
    "array_of_arrays",
    "array_of_structs",
    "map_of_prims",
    "map_of_rows",
    "map_of_arrays",
];

fn column_mapping(table: &str, mode: ColumnMappingModeV1) {
    let dir = table_dir(table);
    let all: Vec<&str> = PRIMITIVES.iter().chain(NESTED).copied().collect();
    let (task, kernel) = table_task(&dir, &all);
    assert_eq!(task.table.column_mapping_mode, mode);
    // The kernel's physical schema really is in physical names.
    assert!(task.physical_schema.to_string().contains("col-"));
    let reader = memory_reader(&dir);
    let result = run(&task, &reader);
    let leaf = ipc_batches(ok(&result));
    assert!(total_rows(&leaf) > 0);
    // Values, logical names and Arrow types all match the kernel.
    assert_same_rows(&leaf, &kernel.rows);
}

#[test]
fn column_mapping_name_mode() {
    column_mapping(
        "table-with-columnmapping-mode-name",
        ColumnMappingModeV1::Name,
    );
}

#[test]
fn column_mapping_id_mode() {
    column_mapping("table-with-columnmapping-mode-id", ColumnMappingModeV1::Id);
}

#[test]
fn column_mapping_projection_reads_only_needed_columns() {
    let dir = table_dir("table-with-columnmapping-mode-name");
    let (mut narrow, kernel) = table_task(&dir, &["LongType"]);
    let reader = memory_reader(&dir);
    let narrow_result = run(&narrow, &reader);
    assert_same_rows(&ipc_batches(ok(&narrow_result)), &kernel.rows);
    let (wide, _) = table_task(
        &dir,
        &PRIMITIVES.iter().chain(NESTED).copied().collect::<Vec<_>>(),
    );
    let wide_result = run(&wide, &memory_reader(&dir));
    assert!(narrow_result.metrics.bytes_fetched < wide_result.metrics.bytes_fetched);

    // Aggregates and filters address logical names.
    let (all_task, all_kernel) = table_task(&dir, &["LongType", "StringType"]);
    narrow.physical_schema = all_task.physical_schema.clone();
    narrow.logical_schema = all_task.logical_schema.clone();
    narrow.files = all_task.files.clone();
    narrow.projection = vec!["LongType".into()];
    narrow.residual_filter =
        Some(json!({"Not": {"Unary": {"op": "IsNull", "expr": col("StringType")}}}));
    narrow.aggregate = Some(agg(
        &[],
        &[
            (AggFuncV1::Sum, Some("LongType")),
            (AggFuncV1::CountStar, None),
        ],
    ));
    let expected: Vec<(Option<i64>, bool)> = rows(&all_kernel.rows)
        .iter()
        .map(|r| {
            let mut parts = r.split('|');
            let long = parts.next().unwrap();
            let s = parts.next().unwrap();
            (long.parse().ok(), !s.is_empty())
        })
        .collect();
    let kept: Vec<_> = expected.iter().filter(|(_, has)| *has).collect();
    let sum: i64 = kept.iter().filter_map(|(v, _)| *v).sum();
    let result = run(&narrow, &reader);
    let states = &groups(ok(&result))[0].states;
    assert_eq!(states[1], AggStateV1::Count(kept.len() as u64));
    assert_eq!(states[0], AggStateV1::Sum(Some(ScalarV1::Int64(sum))));
}

#[test]
fn partitioned_table_injects_partition_values() {
    let dir = table_dir("basic_partitioned");
    let (task, kernel) = table_task(&dir, &["letter", "number", "a_float"]);
    // The kernel encodes partition values as literals in a struct-patch transform.
    assert!(task.files.iter().all(|f| f.transform.is_some()));
    let reader = memory_reader(&dir);
    let leaf = ipc_batches(ok(&run(&task, &reader)));
    assert_same_rows(&leaf, &kernel.rows);
    assert_eq!(total_rows(&leaf), 6);
    assert_eq!(null_count(&leaf, "letter"), 1); // __HIVE_DEFAULT_PARTITION__ is null
}

#[test]
fn partition_values_without_transform_are_parsed_from_strings() {
    let dir = table_dir("basic_partitioned");
    let (mut task, kernel) = table_task(&dir, &["letter", "number"]);
    for f in &mut task.files {
        f.transform = None;
    }
    let leaf = ipc_batches(ok(&run(&task, &memory_reader(&dir))));
    assert_same_rows(&leaf, &kernel.rows);
}

#[test]
fn group_by_partition_column_with_null_group() {
    let dir = table_dir("basic_partitioned");
    let (mut task, kernel) = table_task(&dir, &["letter", "number"]);
    task.aggregate = Some(agg(
        &["letter"],
        &[
            (AggFuncV1::CountStar, None),
            (AggFuncV1::Sum, Some("number")),
            (AggFuncV1::Max, Some("number")),
        ],
    ));
    let result = run(&task, &memory_reader(&dir));
    let mut got: Vec<(ScalarV1, Vec<AggStateV1>)> = groups(ok(&result))
        .iter()
        .map(|g| (g.keys[0].clone(), g.states.clone()))
        .collect();
    got.sort_by_key(|(k, _)| format!("{k:?}"));

    // Hand-aggregate the kernel's rows.
    let mut expected: std::collections::BTreeMap<String, (u64, i64, i64)> = Default::default();
    for r in rows(&kernel.rows) {
        let (letter, number) = r.split_once('|').unwrap();
        let n: i64 = number.parse().unwrap();
        let e = expected
            .entry(letter.to_string())
            .or_insert((0, 0, i64::MIN));
        e.0 += 1;
        e.1 += n;
        e.2 = e.2.max(n);
    }
    assert_eq!(got.len(), expected.len());
    for (key, states) in got {
        let name = match &key {
            ScalarV1::Utf8(s) => s.clone(),
            ScalarV1::Null => String::new(),
            other => panic!("{other:?}"),
        };
        let (c, s, m) = expected[&name];
        assert_eq!(
            states,
            vec![
                AggStateV1::Count(c),
                AggStateV1::Sum(Some(ScalarV1::Int64(s))),
                AggStateV1::Max(Some(ScalarV1::Int64(m))),
            ],
            "group {name:?}"
        );
    }
}

#[test]
fn unsupported_transforms_and_features_fail_closed() {
    let dir = table_dir("basic_partitioned");
    let (task, _) = table_task(&dir, &["letter", "number"]);
    let reader = memory_reader(&dir);

    let mut t = task.clone();
    t.files[0].transform =
        Some(json!({"Binary": {"op": "Plus", "left": col("number"), "right": lit_long(1)}}));
    assert_eq!(
        err(&run(&t, &reader)).kind,
        LeafErrorKindV1::UnsupportedFeature
    );

    let mut t = task.clone();
    t.files[0].transform = Some(json!({"NotAnExpression": 1}));
    assert_eq!(err(&run(&t, &reader)).kind, LeafErrorKindV1::InvalidTask);

    let mut t = task.clone();
    t.table.reader_features.push("variantType".into());
    assert_eq!(
        err(&run(&t, &reader)).kind,
        LeafErrorKindV1::UnsupportedFeature
    );

    let mut t = task.clone();
    t.projection = vec!["nope".into()];
    assert_eq!(err(&run(&t, &reader)).kind, LeafErrorKindV1::InvalidTask);

    let mut t = task.clone();
    t.files[0].row_groups[0].num_rows += 1;
    assert_eq!(err(&run(&t, &reader)).kind, LeafErrorKindV1::InvalidTask);

    // Every rejection above happened before any I/O.
    let fresh = memory_reader(&dir);
    let mut t = task.clone();
    t.table.reader_features.push("variantType".into());
    run(&t, &fresh);
    assert!(fresh.requests().is_empty());
}

#[test]
fn transform_columns_cannot_change_value_types() {
    let dir = table_dir("basic_partitioned");
    let (task, _) = table_task(&dir, &["letter", "number"]);

    for keep_transform in [true, false] {
        let mut task = task.clone();
        let number = task.logical_schema["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|field| field["name"] == "number")
            .unwrap();
        assert_eq!(number["type"], "long");
        number["type"] = json!("timestamp_ntz");
        if !keep_transform {
            for file in &mut task.files {
                file.transform = None;
            }
        }
        let reader = memory_reader(&dir);
        let result = run(&task, &reader);
        assert_eq!(err(&result).kind, LeafErrorKindV1::InvalidTask);
        assert!(err(&result).message.contains("transform column number"));
        assert!(reader.requests().is_empty());
    }
}

#[test]
fn kernel_built_predicates_round_trip_into_the_leaf() {
    use delta_kernel::expressions::{column_expr, Expression};
    use delta_kernel::Predicate;
    let dir = table_dir("basic_partitioned");
    let (mut task, kernel) = table_task(&dir, &["letter", "number"]);
    // number > 2 AND letter IS NOT NULL, serialized by the kernel itself.
    let pred = Predicate::and(
        column_expr!("number").gt(Expression::literal(2i64)),
        Predicate::not(Predicate::is_null(column_expr!("letter"))),
    );
    task.residual_filter = Some(serde_json::to_value(&pred).unwrap());
    let result = run(&task, &memory_reader(&dir));
    let leaf = ipc_batches(ok(&result));
    let expected: Vec<String> = rows(&kernel.rows)
        .into_iter()
        .filter(|r| {
            let (letter, number) = r.split_once('|').unwrap();
            !letter.is_empty() && number.parse::<i64>().unwrap() > 2
        })
        .collect();
    assert_eq!(rows(&leaf), expected);
    assert_eq!(result.metrics.rows_after_filter, expected.len() as u64);
    assert_eq!(result.metrics.rows_after_dv, 6);
}

#[test]
fn count_star_and_partition_only_projections_read_no_data_columns() {
    let dir = table_dir("basic_partitioned");
    let reader = memory_reader(&dir);
    // The kernel's default engine itself crashes on a partition-only projection (empty physical
    // schema), so take the kernel's schemas/transforms from a wider scan and narrow the task.
    let (task, kernel) = table_task(&dir, &["letter", "number"]);
    let letters: Vec<String> = rows(&kernel.rows)
        .iter()
        .map(|r| r.split_once('|').unwrap().0.to_string())
        .collect();

    // COUNT(*) with an empty projection: no data columns, row counts still exact.
    let mut count = task.clone();
    count.projection.clear();
    count.aggregate = Some(agg(&[], &[(AggFuncV1::CountStar, None)]));
    let result = run(&count, &reader);
    assert_eq!(
        groups(ok(&result))[0].states,
        vec![AggStateV1::Count(letters.len() as u64)]
    );
    assert_eq!(result.metrics.rows_read, letters.len() as u64);

    // A partition-only projection returns the injected values per row.
    let mut only = task.clone();
    only.projection = vec!["letter".into()];
    let mut got = rows(&ipc_batches(ok(&run(&only, &reader))));
    got.sort();
    let mut expected = letters.clone();
    expected.sort();
    assert_eq!(got, expected);

    // COUNT over a nested column counts non-null values.
    let cm = table_dir("table-with-columnmapping-mode-name");
    let (mut task, kernel) = table_task(&cm, &["nested_struct"]);
    task.aggregate = Some(agg(&[], &[(AggFuncV1::Count, Some("nested_struct"))]));
    let non_null = total_rows(&kernel.rows) - null_count(&kernel.rows, "nested_struct");
    assert_eq!(
        groups(ok(&run(&task, &memory_reader(&cm))))[0].states,
        vec![AggStateV1::Count(non_null as u64)]
    );
}
