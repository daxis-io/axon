//! Differential tests of the residual filter: for every predicate of the leaf's supported subset
//! (comparisons, IS [NOT] NULL, IS DISTINCT FROM, literal-list IN, AND / OR / NOT, boolean
//! columns; integer, floating, decimal — including decimals wider than 64 bits — string, date,
//! timestamp and nested columns; partition columns; NULL literals), the leaf's rows equal
//! kernel's scan with that predicate (kernel file skipping) followed by an exact post-filter in
//! DataFusion SQL. Rows are compared as typed values (`arrow-row`).
mod kernel_diff;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use axon_scan_coordinator::PlanError;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use delta_kernel::expressions::{ArrayData, BinaryPredicateOp, Expression, Scalar};
use delta_kernel::schema::{ArrayType, DataType as KernelType};
use delta_kernel::Predicate;
use kernel_diff::*;
use serde_json::{json, Value};

/// 2024-01-01 in days and microseconds since the epoch.
const DAY0: i32 = 19_723;
const MICROS0: i64 = 1_704_067_200_000_000;
const HOUR: i64 = 3_600_000_000;
/// `big` is `BIG_BASE + id * 10^-18`: unscaled values far beyond 64 bits.
const BIG_BASE: &str = "123456789012";

fn row(id: i64) -> Value {
    let null_or = |cond: bool, v: Value| if cond { Value::Null } else { v };
    let dec = (id * 37 % 1000) - 500;
    json!({
        "id": id,
        "i": null_or(id % 7 == 0, json!((id % 13) - 6)),
        "l": id * 1000 - 50_000,
        "d": null_or(id % 11 == 0, json!(id as f64 * 0.5 - 7.25)),
        "f": id as f64 / 4.0,
        "s": match id % 5 { 0 => Value::Null, 1 => json!(""), _ => json!(format!("s{}", id % 9)) },
        "b": match id % 3 { 0 => Value::Null, 1 => json!(true), _ => json!(false) },
        "dec": format!("{}{}.{:02}", if dec < 0 { "-" } else { "" }, dec.abs() / 100, dec.abs() % 100),
        "big": format!("{BIG_BASE}.{id:018}"),
        "dt": DAY0 + id as i32,
        "ts": MICROS0 + id * HOUR,
        "ntz": MICROS0 + id * HOUR,
        "st": null_or(id % 4 == 0, json!({"x": id * 2, "y": null_or(id % 3 == 0, json!(format!("y{id}")))})),
    })
}

fn data_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("i", DataType::Int32, true),
        Field::new("l", DataType::Int64, true),
        Field::new("d", DataType::Float64, true),
        Field::new("f", DataType::Float32, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Boolean, true),
        Field::new("dec", DataType::Decimal128(10, 2), true),
        Field::new("big", DataType::Decimal128(38, 18), true),
        Field::new("dt", DataType::Date32, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new(
            "ntz",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new(
            "st",
            DataType::Struct(Fields::from(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("y", DataType::Utf8, true),
            ])),
            true,
        ),
    ]))
}

fn delta_schema() -> Value {
    let f =
        |name: &str, ty: Value| json!({"name": name, "type": ty, "nullable": true, "metadata": {}});
    json!({"type": "struct", "fields": [
        f("id", json!("long")), f("i", json!("integer")), f("l", json!("long")),
        f("d", json!("double")), f("f", json!("float")), f("s", json!("string")),
        f("b", json!("boolean")), f("dec", json!("decimal(10,2)")),
        f("big", json!("decimal(38,18)")), f("dt", json!("date")), f("ts", json!("timestamp")),
        f("ntz", json!("timestamp_ntz")),
        f("st", json!({"type": "struct", "fields": [f("x", json!("long")), f("y", json!("string"))]})),
        f("part", json!("string")), f("pday", json!("date")),
    ]})
}

/// Four partitions of 30 rows (three row groups each, with `id` min/max stats); one file
/// carries a deletion vector.
fn filter_table() -> std::path::PathBuf {
    let dir = scratch("filter");
    let mut actions = vec![
        commit_info(),
        protocol(&["deletionVectors", "timestampNtz"]),
        metadata("filter", &delta_schema(), &["part", "pday"], json!({})),
    ];
    let partitions = [
        (Some("a"), Some("2024-01-01")),
        (Some("b"), Some("2024-01-02")),
        (None, None),
        (Some(""), Some("2024-01-03")),
    ];
    for (n, (part, pday)) in partitions.into_iter().enumerate() {
        let ids: Vec<i64> = (n as i64 * 30..n as i64 * 30 + 30).collect();
        let rows: Vec<Value> = ids.iter().map(|id| row(*id)).collect();
        let mut decoder = arrow_json::ReaderBuilder::new(data_schema())
            .build_decoder()
            .unwrap();
        decoder.serialize(&rows).unwrap();
        let batch = decoder.flush().unwrap().unwrap();
        let path = format!("part-{n}.parquet");
        write_parquet(&dir.join(&path), &batch, 10);
        let dv = (n == 1).then(|| {
            let uuid = [9u8; 16];
            let written = write_dv_file(
                &dir.join(uuid_file(uuid)),
                vec![raw_dv(&[0, 9, 10, 11, 29], DvEncoding::Kernel)],
            );
            uuid_dv("", uuid, &written[0])
        });
        let mut add = add(
            &dir,
            &path,
            json!({"part": part, "pday": pday}),
            Some(30),
            dv,
        );
        add["add"]["stats"] = json!(json!({
            "numRecords": 30,
            "minValues": {"id": ids[0]},
            "maxValues": {"id": ids[29]},
            "nullCount": {"id": 0},
        })
        .to_string());
        actions.push(add);
    }
    commit(&dir, 0, &actions);
    dir
}

fn col(name: &str) -> Expression {
    Expression::column([name])
}

fn nested(path: &[&str]) -> Expression {
    Expression::column(path.iter().copied())
}

fn lit(s: Scalar) -> Expression {
    Expression::literal(s)
}

fn int_list(values: &[Option<i32>]) -> Expression {
    let elements: Vec<Scalar> = values
        .iter()
        .map(|v| v.map_or(Scalar::Null(KernelType::INTEGER), Scalar::Integer))
        .collect();
    lit(Scalar::Array(
        ArrayData::try_new(ArrayType::new(KernelType::INTEGER, true), elements).unwrap(),
    ))
}

fn string_list(values: &[&str]) -> Expression {
    let elements: Vec<Scalar> = values
        .iter()
        .map(|v| Scalar::String(v.to_string()))
        .collect();
    lit(Scalar::Array(
        ArrayData::try_new(ArrayType::new(KernelType::STRING, false), elements).unwrap(),
    ))
}

fn decimal(text: &str, precision: u8, scale: u8) -> Expression {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let negative = whole.starts_with('-');
    let digits = format!(
        "{}{fraction:0<width$}",
        whole.trim_start_matches('-'),
        width = scale as usize
    );
    let bits: i128 = digits.parse::<i128>().unwrap() * if negative { -1 } else { 1 };
    lit(Scalar::decimal(bits, precision, scale).unwrap())
}

/// `(name, kernel predicate, the same predicate in DataFusion SQL)`.
fn predicates() -> Vec<(&'static str, Predicate, &'static str)> {
    let in_list =
        |c: &str, list: Expression| Predicate::binary(BinaryPredicateOp::In, col(c), list);
    vec![
        (
            "eq",
            Predicate::eq(col("id"), lit(Scalar::Long(5))),
            "id = 5",
        ),
        (
            "lt",
            Predicate::lt(col("i"), lit(Scalar::Integer(0))),
            "i < 0",
        ),
        (
            "le",
            Predicate::le(col("i"), lit(Scalar::Integer(0))),
            "i <= 0",
        ),
        (
            "ne",
            Predicate::ne(col("i"), lit(Scalar::Integer(3))),
            "i <> 3",
        ),
        (
            "ge",
            Predicate::ge(col("l"), lit(Scalar::Long(0))),
            "l >= 0",
        ),
        (
            "double",
            Predicate::gt(col("d"), lit(Scalar::Double(10.0))),
            "d > 10.0",
        ),
        (
            "float",
            Predicate::lt(col("f"), lit(Scalar::Float(5.0))),
            "f < CAST(5.0 AS FLOAT)",
        ),
        (
            "empty-string",
            Predicate::eq(col("s"), lit(Scalar::String(String::new()))),
            "s = ''",
        ),
        (
            "string-lt",
            Predicate::lt(col("s"), lit(Scalar::String("s4".into()))),
            "s < 's4'",
        ),
        ("is-null", Predicate::is_null(col("s")), "s IS NULL"),
        (
            "is-not-null",
            Predicate::is_not_null(col("d")),
            "d IS NOT NULL",
        ),
        ("bool-column", Predicate::from_expr(col("b")), "b"),
        (
            "not-bool",
            Predicate::not(Predicate::from_expr(col("b"))),
            "NOT b",
        ),
        (
            "decimal",
            Predicate::gt(col("dec"), decimal("1.00", 10, 2)),
            "dec > CAST('1.00' AS DECIMAL(10,2))",
        ),
        (
            "wide-decimal",
            Predicate::gt(
                col("big"),
                decimal("123456789012.000000000000000050", 38, 18),
            ),
            "big > CAST('123456789012.000000000000000050' AS DECIMAL(38,18))",
        ),
        (
            "wide-decimal-eq",
            Predicate::eq(
                col("big"),
                decimal("123456789012.000000000000000077", 38, 18),
            ),
            "big = CAST('123456789012.000000000000000077' AS DECIMAL(38,18))",
        ),
        (
            "date",
            Predicate::ge(col("dt"), lit(Scalar::Date(DAY0 + 15))),
            "dt >= DATE '2024-01-16'",
        ),
        (
            "timestamp",
            Predicate::lt(col("ts"), lit(Scalar::Timestamp(MICROS0 + 40 * HOUR))),
            "CAST(ts AS BIGINT) < 1704211200000000",
        ),
        (
            "timestamp-ntz",
            Predicate::gt(col("ntz"), lit(Scalar::TimestampNtz(MICROS0 + 100 * HOUR))),
            "CAST(ntz AS BIGINT) > 1704427200000000",
        ),
        (
            "nested",
            Predicate::gt(nested(&["st", "x"]), lit(Scalar::Long(40))),
            "get_field(st, 'x') > 40",
        ),
        (
            "nested-null",
            Predicate::is_null(nested(&["st", "y"])),
            "get_field(st, 'y') IS NULL",
        ),
        (
            "partition",
            Predicate::eq(col("part"), lit(Scalar::String("a".into()))),
            "part = 'a'",
        ),
        (
            "partition-empty",
            Predicate::eq(col("part"), lit(Scalar::String(String::new()))),
            "part = ''",
        ),
        (
            "partition-null",
            Predicate::is_null(col("part")),
            "part IS NULL",
        ),
        (
            "partition-date",
            Predicate::eq(col("pday"), lit(Scalar::Date(DAY0 + 1))),
            "pday = DATE '2024-01-02'",
        ),
        (
            "and-or",
            Predicate::or(
                Predicate::and(
                    Predicate::gt(col("i"), lit(Scalar::Integer(0))),
                    Predicate::is_not_null(col("s")),
                ),
                Predicate::eq(col("part"), lit(Scalar::String("b".into()))),
            ),
            "(i > 0 AND s IS NOT NULL) OR part = 'b'",
        ),
        (
            "not-or",
            Predicate::not(Predicate::or(
                Predicate::lt(col("i"), lit(Scalar::Integer(0))),
                Predicate::from_expr(col("b")),
            )),
            "NOT (i < 0 OR b)",
        ),
        (
            "in",
            in_list("i", int_list(&[Some(1), Some(2), Some(3)])),
            "i IN (1, 2, 3)",
        ),
        (
            "in-null",
            in_list("i", int_list(&[Some(1), None])),
            "i IN (1, NULL)",
        ),
        (
            "not-in-null",
            Predicate::not(in_list("i", int_list(&[Some(1), None]))),
            "i NOT IN (1, NULL)",
        ),
        (
            "in-strings",
            in_list("s", string_list(&["s1", "s2", ""])),
            "s IN ('s1', 's2', '')",
        ),
        (
            "distinct",
            Predicate::distinct(col("i"), lit(Scalar::Integer(3))),
            "i IS DISTINCT FROM 3",
        ),
        (
            "distinct-null",
            Predicate::distinct(col("i"), lit(Scalar::Null(KernelType::INTEGER))),
            "i IS DISTINCT FROM NULL",
        ),
        (
            "column-vs-column",
            Predicate::gt(col("l"), col("id")),
            "l > id",
        ),
        (
            "eq-null-literal",
            Predicate::eq(col("i"), lit(Scalar::Null(KernelType::INTEGER))),
            "i = NULL",
        ),
    ]
}

/// Comparisons whose operand types differ. Kernel refuses them in its own scan (file skipping
/// compares Arrow arrays of the two types), so the coordinator, which builds the same kernel
/// scan, must refuse them too; the leaf's wider coercions are never reached through planning.
fn mixed_type_predicates() -> Vec<(&'static str, Predicate, &'static str)> {
    vec![
        (
            "int-vs-double",
            Predicate::gt(col("i"), lit(Scalar::Double(1.5))),
            "Int32 > Float64",
        ),
        (
            "long-vs-int",
            Predicate::lt(col("l"), lit(Scalar::Integer(-20_000))),
            "Int64 < Int32",
        ),
        (
            "decimal-scales",
            Predicate::lt(col("dec"), decimal("-1.5", 5, 1)),
            "Decimal128(10, 2) < Decimal128(5, 1)",
        ),
    ]
}

const COLUMNS: [&str; 15] = [
    "id", "i", "l", "d", "f", "s", "b", "dec", "big", "dt", "ts", "ntz", "st", "part", "pday",
];

/// `SELECT * FROM t WHERE sql` over kernel's batches (`schema` when kernel skipped every file).
async fn datafusion_filter(
    schema: arrow_schema::SchemaRef,
    kernel: Vec<RecordBatch>,
    sql: &str,
) -> Vec<RecordBatch> {
    let context = SessionContext::new();
    context
        .register_table(
            "t",
            Arc::new(MemTable::try_new(schema, vec![kernel]).unwrap()),
        )
        .unwrap();
    context
        .sql(&format!("SELECT * FROM t WHERE {sql}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn residual_filters_match_kernel_scan_and_exact_post_filter() {
    let dir = filter_table();
    let schema = kernel_rows(&dir, None, None)[0].schema();
    let mut nonempty = 0;
    for (name, predicate, sql) in predicates() {
        let kernel = kernel_rows(&dir, None, Some(predicate.clone()));
        let expected = datafusion_filter(schema.clone(), kernel, sql).await;
        nonempty += usize::from(expected.iter().any(|b| b.num_rows() > 0));
        for target in [1, u64::MAX] {
            let (_, results) = plan_and_run(
                &dir,
                request(
                    &format!("{name}-{target}"),
                    &COLUMNS,
                    Some(predicate.clone()),
                    target,
                ),
            )
            .await;
            let rows: Vec<RecordBatch> = results.into_iter().flatten().collect();
            assert_same_typed_rows(&format!("{name} ({sql}) target {target}"), &rows, &expected);
        }
    }
    // The cases are informative: most select some rows.
    assert!(nonempty >= 28, "{nonempty} predicates selected rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn mixed_type_comparisons_are_refused_like_kernel() {
    let dir = filter_table();
    for (name, predicate, operands) in mixed_type_predicates() {
        // Both refuse for the operand types, with Arrow's comparison error, not for any reason.
        let expected = format!("Invalid comparison operation: {operands}");
        match try_kernel_rows(&dir, None, Some(predicate.clone())) {
            Err(e) => assert!(e.to_string().contains(&expected), "{name}: kernel: {e}"),
            Ok(rows) => panic!("{name}: kernel read {} batches", rows.len()),
        }
        match plan(&dir, request(name, &COLUMNS, Some(predicate), 1)).await {
            Err(PlanError::Kernel(e)) => {
                assert!(
                    e.to_string().contains(&expected),
                    "{name}: coordinator: {e}"
                )
            }
            Err(other) => panic!("{name}: coordinator refused for another reason: {other}"),
            Ok(plan) => panic!("{name}: coordinator planned {} tasks", plan.tasks.len()),
        }
    }
}

/// Kernel's predicate JSON writes NaN and infinity as `null`, so no leaf could read such a
/// residual filter: planning refuses it before any footer read.
#[tokio::test(flavor = "multi_thread")]
async fn non_finite_predicate_literals_are_refused_at_planning() {
    let dir = filter_table();
    for (name, value) in [
        ("nan", f64::NAN),
        ("inf", f64::INFINITY),
        ("-inf", f64::NEG_INFINITY),
    ] {
        let predicate = Predicate::gt(col("d"), lit(Scalar::Double(value)));
        match plan(&dir, request(name, &COLUMNS, Some(predicate), 1)).await {
            Err(axon_scan_coordinator::PlanError::UnsupportedFeature { feature, .. }) => {
                assert_eq!(feature, "non-finite float literal", "{name}")
            }
            other => panic!("{name}: {:?}", other.map(|p| p.tasks.len())),
        }
    }
}
