//! A generated table with three row groups and a deletion vector spanning row-group boundaries,
//! split into tasks by row group; plus limits, deadline and overflow.
mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_scan_leaf::ManualClock;
use axon_scan_task::*;
use common::*;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::json;

const ROWS: i64 = 300;
const ROW_GROUP: usize = 100;
/// Deleted file positions, straddling the 0|1 and 1|2 row-group boundaries.
const DELETED: &[u64] = &[0, 5, 98, 99, 100, 101, 150, 199, 200, 201, 299];
const PARQUET: &str = "part-00000.parquet";
const UUID: [u8; 16] = [
    0x61, 0xd1, 0x6c, 0x75, 0x69, 0x94, 0x46, 0xb7, 0xa1, 0x5b, 0x8b, 0x53, 0x88, 0x52, 0xe5, 0x0e,
];

#[derive(Clone, Copy, Debug)]
enum DvKind {
    None,
    Uuid,
    Inline,
    Absolute,
}

fn delta_schema() -> serde_json::Value {
    json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "grp", "type": "string", "nullable": true, "metadata": {}},
        {"name": "val", "type": "long", "nullable": true, "metadata": {}},
        {"name": "amt", "type": "decimal(10,2)", "nullable": true, "metadata": {}},
        {"name": "f", "type": "double", "nullable": true, "metadata": {}},
    ]})
}

/// Writes a parquet file of three 100-row groups: id = i, grp = a/b/c (null every 7th),
/// val = 10 i, amt = 1.25 i, f = i / 2 (NaN at 77).
fn write_parquet(path: &Path, val: impl Fn(i64) -> i64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("grp", DataType::Utf8, true),
        Field::new("val", DataType::Int64, true),
        Field::new("amt", DataType::Decimal128(10, 2), true),
        Field::new("f", DataType::Float64, true),
    ]));
    let ids: Vec<i64> = (0..ROWS).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|i| (i % 7 != 3).then(|| ["a", "b", "c"][(*i % 3) as usize]))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                ids.iter().map(|i| val(*i)).collect::<Vec<_>>(),
            )),
            Arc::new(
                Decimal128Array::from(ids.iter().map(|i| i128::from(*i) * 125).collect::<Vec<_>>())
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Arc::new(Float64Array::from(
                ids.iter()
                    .map(|i| if *i == 77 { f64::NAN } else { *i as f64 / 2.0 })
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROW_GROUP))
        .build();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// Builds a one-file Delta table whose DV is stored per `kind`.
fn make_table(name: &str, kind: DvKind) -> std::path::PathBuf {
    let dir = scratch_dir(name);
    write_parquet(&dir.join(PARQUET), |i| i * 10);
    let dv = match kind {
        DvKind::None => serde_json::Value::Null,
        DvKind::Uuid => {
            let (path, offset, size) = write_dv_file(&dir, UUID, DELETED);
            json!({"storageType": "u", "pathOrInlineDv": path, "offset": offset,
                   "sizeInBytes": size, "cardinality": DELETED.len()})
        }
        DvKind::Absolute => {
            let (_, offset, size) = write_dv_file(&dir, UUID, DELETED);
            let abs = format!(
                "{}deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin",
                table_uri(&dir)
            );
            json!({"storageType": "p", "pathOrInlineDv": abs, "offset": offset,
                   "sizeInBytes": size, "cardinality": DELETED.len()})
        }
        DvKind::Inline => {
            let (text, size) = inline_dv(DELETED);
            json!({"storageType": "i", "pathOrInlineDv": text,
                   "sizeInBytes": size, "cardinality": DELETED.len()})
        }
    };
    let size = fs::metadata(dir.join(PARQUET)).unwrap().len();
    let mut add = json!({"path": PARQUET, "partitionValues": {}, "size": size,
        "modificationTime": 0, "dataChange": true, "stats": json!({"numRecords": ROWS}).to_string()});
    if !dv.is_null() {
        add["deletionVector"] = dv;
    }
    write_log(&dir, &delta_schema(), &[add]);
    dir
}

const COLUMNS: &[&str] = &["id", "grp", "val", "amt", "f"];

fn split(task: &ScanTaskV1, parts: &[&[u32]]) -> Vec<ScanTaskV1> {
    parts
        .iter()
        .enumerate()
        .map(|(i, rgs)| {
            let mut t = task.clone();
            t.task_id = format!("t{i}");
            t.files[0].row_groups.retain(|r| rgs.contains(&r.index));
            t
        })
        .collect()
}

fn grouped(task: &mut ScanTaskV1) {
    task.aggregate = Some(agg(
        &["grp"],
        &[
            (AggFuncV1::CountStar, None),
            (AggFuncV1::Count, Some("grp")),
            (AggFuncV1::Sum, Some("val")),
            (AggFuncV1::Min, Some("id")),
            (AggFuncV1::Max, Some("id")),
            (AggFuncV1::Avg, Some("val")),
            (AggFuncV1::Sum, Some("amt")),
            (AggFuncV1::Max, Some("f")),
        ],
    ));
}

fn key(k: &[ScalarV1]) -> String {
    format!("{k:?}")
}

fn int(s: &Option<ScalarV1>) -> Option<i64> {
    s.as_ref().map(|v| match v {
        ScalarV1::Int64(i) => *i,
        other => panic!("{other:?}"),
    })
}

fn dec(s: &Option<ScalarV1>) -> Option<i128> {
    s.as_ref().map(|v| match v {
        ScalarV1::Decimal128 { value, .. } => value.parse().unwrap(),
        other => panic!("{other:?}"),
    })
}

/// A test-local reducer for the states this file uses (independent of the leaf).
fn merge(results: &[LeafResultV1]) -> BTreeMap<String, Vec<AggStateV1>> {
    let mut out: BTreeMap<String, Vec<AggStateV1>> = BTreeMap::new();
    for r in results {
        for g in groups(ok(r)) {
            let Some(acc) = out.get_mut(&key(&g.keys)) else {
                out.insert(key(&g.keys), g.states.clone());
                continue;
            };
            for (a, b) in acc.iter_mut().zip(&g.states) {
                *a = match (a.clone(), b) {
                    (AggStateV1::Count(x), AggStateV1::Count(y)) => AggStateV1::Count(x + y),
                    (
                        AggStateV1::Sum(x @ Some(ScalarV1::Decimal128 { .. })),
                        AggStateV1::Sum(y),
                    )
                    | (
                        AggStateV1::Sum(x @ None),
                        AggStateV1::Sum(y @ Some(ScalarV1::Decimal128 { .. })),
                    ) => {
                        let (p, s) = match x.as_ref().or(y.as_ref()).unwrap() {
                            ScalarV1::Decimal128 {
                                precision, scale, ..
                            } => (*precision, *scale),
                            _ => unreachable!(),
                        };
                        let v = dec(&x).unwrap_or(0) + dec(y).unwrap_or(0);
                        AggStateV1::Sum(Some(ScalarV1::Decimal128 {
                            value: v.to_string(),
                            precision: p,
                            scale: s,
                        }))
                    }
                    (AggStateV1::Sum(x), AggStateV1::Sum(y)) => {
                        AggStateV1::Sum(match (int(&x), int(y)) {
                            (None, None) => None,
                            (a, b) => Some(ScalarV1::Int64(a.unwrap_or(0) + b.unwrap_or(0))),
                        })
                    }
                    (AggStateV1::Min(x), AggStateV1::Min(y)) => AggStateV1::Min(
                        [int(&x), int(y)]
                            .into_iter()
                            .flatten()
                            .min()
                            .map(ScalarV1::Int64),
                    ),
                    (
                        AggStateV1::Max(Some(ScalarV1::Float64(x))),
                        AggStateV1::Max(Some(ScalarV1::Float64(y))),
                    ) => {
                        let canon = |v: f64| if v.is_nan() { f64::NAN } else { v };
                        AggStateV1::Max(Some(ScalarV1::Float64(
                            if canon(x).total_cmp(&canon(*y)).is_ge() {
                                x
                            } else {
                                *y
                            },
                        )))
                    }
                    (AggStateV1::Max(x), AggStateV1::Max(y)) => AggStateV1::Max(
                        [int(&x), int(y)]
                            .into_iter()
                            .flatten()
                            .max()
                            .map(ScalarV1::Int64),
                    ),
                    (
                        AggStateV1::Avg { sum: xs, count: xc },
                        AggStateV1::Avg { sum: ys, count: yc },
                    ) => AggStateV1::Avg {
                        sum: match (int(&xs), int(ys)) {
                            (None, None) => None,
                            (a, b) => Some(ScalarV1::Int64(a.unwrap_or(0) + b.unwrap_or(0))),
                        },
                        count: xc + yc,
                    },
                    (a, b) => panic!("cannot merge {a:?} with {b:?}"),
                };
            }
        }
    }
    out
}

fn normalize(m: BTreeMap<String, Vec<AggStateV1>>) -> String {
    // NaN != NaN, so compare via the wire format.
    serde_json::to_string(&m.into_iter().collect::<Vec<_>>()).unwrap()
}

#[test]
fn generated_table_matches_kernel_for_every_dv_storage_type() {
    for kind in [DvKind::None, DvKind::Uuid, DvKind::Inline, DvKind::Absolute] {
        let dir = make_table(&format!("kinds-{kind:?}"), kind);
        let (task, kernel) = table_task(&dir, COLUMNS);
        assert_eq!(task.files[0].row_groups.len(), 3, "{kind:?}");
        let result = run(&task, &memory_reader(&dir));
        let leaf = ipc_batches(ok(&result));
        assert_same_rows(&leaf, &kernel.rows);
        let expected = if matches!(kind, DvKind::None) {
            300
        } else {
            300 - DELETED.len()
        };
        assert_eq!(total_rows(&leaf), expected, "{kind:?}");
        assert_eq!(result.metrics.rows_read, 300);
        assert_eq!(result.metrics.row_groups_read, 3);
        // Hand check: the deleted ids are exactly the DV positions.
        if !matches!(kind, DvKind::None) {
            let ids: Vec<u64> = rows(&leaf)
                .iter()
                .map(|r| r.split('|').next().unwrap().parse().unwrap())
                .collect();
            assert!(DELETED.iter().all(|d| !ids.contains(d)));
        }
    }
}

#[test]
fn row_group_splits_union_to_the_single_task_result() {
    let dir = make_table("splits", DvKind::Uuid);
    let (mut task, kernel) = table_task(&dir, COLUMNS);
    let reader = memory_reader(&dir);

    // Rows: the union of split outputs equals the single task and the kernel.
    let single = run(&task, &reader);
    let single_rows = ipc_batches(ok(&single));
    assert_same_rows(&single_rows, &kernel.rows);
    for parts in [
        &[&[0u32][..], &[1, 2]][..],
        &[&[0], &[1], &[2]],
        &[&[0, 2], &[1]],
    ] {
        let results: Vec<_> = split(&task, parts)
            .iter()
            .map(|t| run(t, &reader))
            .collect();
        let union: Vec<RecordBatch> = results.iter().flat_map(|r| ipc_batches(ok(r))).collect();
        assert_eq!(rows(&union), rows(&single_rows), "{parts:?}");
        let sum = |f: fn(&LeafMetricsV1) -> u64| results.iter().map(|r| f(&r.metrics)).sum::<u64>();
        assert_eq!(sum(|m| m.rows_read), single.metrics.rows_read);
        assert_eq!(sum(|m| m.rows_after_dv), single.metrics.rows_after_dv);
        assert_eq!(sum(|m| m.row_groups_read), 3);
    }

    // Partial aggregates: merging the splits equals aggregating once.
    grouped(&mut task);
    let single = run(&task, &reader);
    for parts in [&[&[0u32][..], &[1, 2]][..], &[&[0], &[1], &[2]]] {
        let results: Vec<_> = split(&task, parts)
            .iter()
            .map(|t| run(t, &reader))
            .collect();
        assert_eq!(
            normalize(merge(&results)),
            normalize(merge(std::slice::from_ref(&single))),
            "{parts:?}"
        );
    }

    // And the single aggregate matches values hand-computed from the kernel's rows.
    let mut expected: BTreeMap<String, (u64, i64, i64, i64, i128)> = BTreeMap::new();
    for r in rows(&kernel.rows) {
        let cols: Vec<&str> = r.split('|').collect();
        let id: i64 = cols[0].parse().unwrap();
        let e = expected
            .entry(cols[1].to_string())
            .or_insert((0, 0, i64::MAX, i64::MIN, 0));
        e.0 += 1;
        e.1 += cols[2].parse::<i64>().unwrap();
        e.2 = e.2.min(id);
        e.3 = e.3.max(id);
        e.4 += i128::from(id) * 125;
    }
    let got = groups(ok(&single));
    assert_eq!(got.len(), expected.len());
    for g in got {
        let name = match &g.keys[0] {
            ScalarV1::Utf8(s) => s.clone(),
            ScalarV1::Null => String::new(),
            other => panic!("{other:?}"),
        };
        let (count, sum, min, max, amt) = expected[&name];
        assert_eq!(g.states[0], AggStateV1::Count(count));
        assert_eq!(
            g.states[1],
            AggStateV1::Count(if name.is_empty() { 0 } else { count })
        );
        assert_eq!(g.states[2], AggStateV1::Sum(Some(ScalarV1::Int64(sum))));
        assert_eq!(g.states[3], AggStateV1::Min(Some(ScalarV1::Int64(min))));
        assert_eq!(g.states[4], AggStateV1::Max(Some(ScalarV1::Int64(max))));
        assert_eq!(
            g.states[5],
            AggStateV1::Avg {
                sum: Some(ScalarV1::Int64(sum)),
                count
            }
        );
        assert_eq!(
            g.states[6],
            AggStateV1::Sum(Some(ScalarV1::Decimal128 {
                value: amt.to_string(),
                precision: 20,
                scale: 2
            }))
        );
    }
    // Id 77 (NaN) is in group "c" (77 % 3 == 2) and survives the DV: NaN is the greatest float.
    let c = got
        .iter()
        .find(|g| g.keys[0] == ScalarV1::Utf8("c".into()))
        .unwrap();
    assert!(matches!(c.states[7], AggStateV1::Max(Some(ScalarV1::Float64(v))) if v.is_nan()));
}

#[test]
fn split_task_checks_row_group_positions_against_the_footer() {
    let dir = make_table("positions", DvKind::Uuid);
    let (task, _) = table_task(&dir, COLUMNS);
    let reader = memory_reader(&dir);
    let mut wrong = split(&task, &[&[1]]).remove(0);
    wrong.files[0].row_groups[0].first_row_index = 0; // file-relative start is 100
    let e = err(&run(&wrong, &reader)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::InvalidTask, "{}", e.message);
}

#[test]
fn residual_filter_runs_after_the_dv() {
    let dir = make_table("filter", DvKind::Uuid);
    let (mut task, kernel) = table_task(&dir, &["id", "grp"]);
    // id < 102 AND grp = 'b'  (ids 98..=101 straddle the boundary and 98, 99, 100, 101 are deleted)
    task.residual_filter = Some(json!({"Junction": {"op": "And", "preds": [
        bin("LessThan", col("id"), lit_long(102)),
        bin("Equal", col("grp"), json!({"Literal": {"String": "b"}})),
    ]}}));
    task.projection = vec!["id".into()];
    let result = run(&task, &memory_reader(&dir));
    let got = rows(&ipc_batches(ok(&result)));
    let expected: Vec<String> = rows(&kernel.rows)
        .into_iter()
        .filter_map(|r| {
            let (id, grp) = r.split_once('|').unwrap();
            (id.parse::<i64>().unwrap() < 102 && grp == "b").then(|| id.to_string())
        })
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut got_sorted = got.clone();
    got_sorted.sort();
    let mut expected_sorted = expected.clone();
    expected_sorted.sort();
    assert_eq!(got_sorted, expected_sorted);
    assert_eq!(result.metrics.rows_after_dv, 300 - DELETED.len() as u64);
    assert_eq!(result.metrics.rows_after_filter, expected.len() as u64);
}

#[test]
fn limits_fail_with_limit_exceeded() {
    let dir = make_table("limits", DvKind::Uuid);
    let (task, _) = table_task(&dir, COLUMNS);
    let reader = memory_reader(&dir);
    let ok_result = run(&task, &reader);
    let peak = ok_result.metrics.peak_buffered_bytes;
    assert!(peak > 0);

    // Buffered bytes: exactly the observed peak is enough. (The footer prefetch shrinks to fit
    // the budget, so the peak can move; what must fail is a budget below the projected column
    // chunks of one row group, which the decoder needs at once.)
    let mut t = task.clone();
    t.limits.max_buffered_bytes = peak;
    ok(&run(&t, &reader));
    t.limits.max_buffered_bytes = 1_024;
    let tiny = memory_reader(&dir);
    let e = err(&run(&t, &tiny)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{}", e.message);
    assert!(e.message.contains("max_buffered_bytes"));
    // Refused before fetching: no single read exceeded the budget.
    assert!(tiny
        .requests()
        .iter()
        .all(|(_, r)| r.end - r.start <= 1_024));

    // Groups.
    let mut t = task.clone();
    grouped(&mut t);
    t.limits.max_groups = 3; // a, b, c and null
    let e = err(&run(&t, &reader)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
    assert!(e.message.contains("max_groups"));
    t.limits.max_groups = 4;
    ok(&run(&t, &reader));

    // Output bytes (Arrow IPC, measured as base64).
    let mut t = task.clone();
    t.limits.max_output_bytes = 2_000;
    let e = err(&run(&t, &reader)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
    assert!(e.message.contains("max_output_bytes"));
    // ...and partial aggregates (measured as JSON).
    let mut t = task.clone();
    grouped(&mut t);
    t.limits.max_output_bytes = 100;
    assert_eq!(err(&run(&t, &reader)).kind, LeafErrorKindV1::LimitExceeded);

    // Deadline: a clock advancing 5 ms per reading against a 20 ms budget.
    let mut t = task.clone();
    t.limits.deadline_ms = 20;
    let e = err(&run_with_clock(
        &t,
        &reader,
        &ManualClock::ticking(1_000, 5),
    ))
    .clone();
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
    assert!(e.message.contains("deadline"));
    let frozen = ManualClock::new(1_000);
    ok(&run_with_clock(&t, &reader, &frozen));
}

#[test]
fn int64_sum_overflow_is_an_error() {
    let dir = scratch_dir("overflow");
    write_parquet(&dir.join(PARQUET), |i| if i == 0 { i64::MAX } else { 1 });
    let size = fs::metadata(dir.join(PARQUET)).unwrap().len();
    write_log(
        &dir,
        &delta_schema(),
        &[
            json!({"path": PARQUET, "partitionValues": {}, "size": size, "modificationTime": 0,
                 "dataChange": true, "stats": json!({"numRecords": ROWS}).to_string()}),
        ],
    );
    let (mut task, _) = table_task(&dir, &["val", "id"]);
    task.aggregate = Some(agg(&[], &[(AggFuncV1::Sum, Some("val"))]));
    let e = err(&run(&task, &memory_reader(&dir))).clone();
    assert_eq!(e.kind, LeafErrorKindV1::ArithmeticOverflow, "{}", e.message);
    // Splitting so that one task sees only i64::MAX still succeeds for that task.
    let mut first = task.clone();
    first.files[0].row_groups.truncate(1);
    first.files[0].row_groups[0].num_rows = 100;
    let mut only_max = first.clone();
    only_max.residual_filter = Some(bin("Equal", col("id"), lit_long(0)));
    let result = run(&only_max, &memory_reader(&dir));
    assert_eq!(
        groups(ok(&result))[0].states,
        vec![AggStateV1::Sum(Some(ScalarV1::Int64(i64::MAX)))]
    );
}
