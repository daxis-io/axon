use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, Int64Array, RecordBatch, StringArray};
use axon_scan_leaf::{GroupError, LeafError, ManualClock, MemoryRangeReader, SharedScanGroup};
use axon_scan_task::*;
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::json;

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grow(n: usize) {
    let live = LIVE.fetch_add(n, Ordering::SeqCst) + n;
    PEAK.fetch_max(live, Ordering::SeqCst);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            grow(layout.size());
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            grow(layout.size());
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            // The old and new blocks may coexist during a move: count the larger transiently.
            grow(new_size);
            LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        }
        p
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The heap `f` allocated above what was live when it started, at its peak.
fn high_water<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let base = LIVE.load(Ordering::SeqCst);
    PEAK.store(base, Ordering::SeqCst);
    let r = f();
    let peak = PEAK.load(Ordering::SeqCst);
    (r, peak.saturating_sub(base) as u64)
}

#[test]
fn resident_batches_filter_and_aggregates_share_one_budget() {
    const ROWS: usize = 32768;
    const GROUP: usize = 2048;
    let batch = RecordBatch::try_from_iter([
        (
            "key",
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("{i:0128}")),
            )) as ArrayRef,
        ),
        ("id", Arc::new(Int64Array::from_iter_values(0..ROWS as i64))),
    ])
    .unwrap();
    let schema = json!({"type":"struct","fields":[
        {"name":"key","type":"string","nullable":true,"metadata":{}},
        {"name":"id","type":"long","nullable":true,"metadata":{}}
    ]});
    for budget in [3 << 20, 10 << 20, 48 << 20] {
        let (task, io) = fixture(&batch, schema.clone(), GROUP, budget);
        let spec = PartialAggSpecV2 {
            group_by: vec!["key".into()],
            aggs: vec![AggSpecV2 {
                func: AggFuncV2::CountStar,
                column: None,
                alias: "n".into(),
            }],
        };
        let mut g = SharedScanGroup::new(task).unwrap();
        g.set_branch("all", spec.clone(), None).unwrap();
        g.set_branch(
            "half",
            spec.clone(),
            Some(json!({"Binary":{"op":"LessThan",
            "left":{"Column":{"path":["id"]}},"right":{"Literal":{"Long":ROWS/2}}}})),
        )
        .unwrap();
        let clock = ManualClock::default();
        let (result, peak) = high_water(|| futures::executor::block_on(g.collect(&io, &clock)));
        eprintln!(
            "budget={budget} heap={peak} resident={} result={result:?}",
            g.memory().bytes()
        );
        assert!(peak <= 2 * budget + (8 << 20));
        assert!(g.memory().bytes() <= budget);
        if budget == 48 << 20 {
            result.unwrap();
            assert_eq!(g.result("all").unwrap().len(), ROWS);
            assert_eq!(g.result("half").unwrap().len(), ROWS / 2);
            // Expanding this literal to a full batch alone would exceed the budget.
            let large = json!({"Binary": {
                "op":"Equal", "left":{"Column":{"path":["key"]}},
                "right":{"Literal":{"String":"x".repeat(65536)}}
            }});
            g.set_branch("half", spec, Some(large)).unwrap();
            let (result, peak) = high_water(|| futures::executor::block_on(g.collect(&io, &clock)));
            assert!(matches!(
                result,
                Err(GroupError::Leaf(LeafError {
                    kind: LeafErrorKindV1::LimitExceeded,
                    ..
                }))
            ));
            assert!(peak <= 2 * budget + (8 << 20));
            assert!(g.result("half").is_none());
            assert_eq!(g.runs("all"), 1);
        } else {
            assert!(matches!(
                result,
                Err(GroupError::Leaf(LeafError {
                    kind: LeafErrorKindV1::LimitExceeded,
                    ..
                }))
            ));
            assert_eq!(
                g.metrics().rows_after_filter == ROWS as u64,
                budget == 10 << 20
            );
            assert!(g.result("all").is_none() && g.result("half").is_none());
        }
        let memory = g.memory();
        drop(g);
        assert_eq!(memory.bytes(), 0);
    }
    // Keep both workloads in this single test so no other test allocates during measurement.
    converted_scalar_storage();
    many_distinct_values_in_few_groups();
    wide_decimal_results();
}

fn fixture(
    batch: &RecordBatch,
    schema: serde_json::Value,
    group: usize,
    budget: u64,
) -> (ScanTaskV2, MemoryRangeReader) {
    let rows = batch.num_rows();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(batch).unwrap();
    let bytes = writer.into_inner().unwrap();
    let size = bytes.len() as u64;
    let mut io = MemoryRangeReader::new();
    io.insert("s3://orders/data", bytes);
    let task = ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "q".into(),
        task_id: "t".into(),
        attempt: 1,
        table: TableRefV1 {
            root_uri: "s3://orders/".into(),
            snapshot_version: 42,
            column_mapping_mode: ColumnMappingModeV1::None,
            reader_features: vec![],
        },
        physical_schema: schema.clone(),
        logical_schema: schema,
        physical_predicate: None,
        files: vec![FileTaskV1 {
            path: "data".into(),
            size,
            modification_time: 0,
            num_records: Some(rows as u64),
            partition_values: Default::default(),
            deletion_vector: None,
            transform: None,
            non_finite_partitions: vec![],
            row_groups: (0..rows / group)
                .map(|i| RowGroupRefV1 {
                    index: i as u32,
                    first_row_index: (i * group) as u64,
                    num_rows: group as u64,
                })
                .collect(),
        }],
        projection: batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect(),
        residual_filter: None,
        aggregate: None,
        output_partitioning: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: budget,
            max_groups: rows as u64,
            max_output_bytes: budget,
            deadline_ms: 1000,
            max_distinct_values: 1,
        },
    };
    (task, io)
}

fn wide_decimal_results() {
    const ROWS: usize = 2048;
    const AGGS: usize = 64;
    const BRANCHES: usize = 12;
    let price = Decimal128Array::from_value(1 - 10i128.pow(38), ROWS)
        .with_precision_and_scale(38, 0)
        .unwrap();
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..ROWS as i64)) as ArrayRef,
        ),
        ("price", Arc::new(price)),
    ])
    .unwrap();
    let schema = json!({"type":"struct","fields":[
        {"name":"id","type":"long","nullable":true,"metadata":{}},
        {"name":"price","type":"decimal(38,0)","nullable":true,"metadata":{}}
    ]});
    let spec = PartialAggSpecV2 {
        group_by: vec!["id".into()],
        aggs: (0..AGGS)
            .map(|i| AggSpecV2 {
                func: if i % 2 == 0 {
                    AggFuncV2::Sum
                } else {
                    AggFuncV2::Avg
                },
                column: Some("price".into()),
                alias: i.to_string(),
            })
            .collect(),
    };
    let keys = PartialAggSpecV2 {
        group_by: std::iter::once("id".to_owned())
            .chain(std::iter::repeat_n("price".to_owned(), AGGS))
            .collect(),
        aggs: vec![AggSpecV2 {
            func: AggFuncV2::CountStar,
            column: None,
            alias: "n".into(),
        }],
    };
    // The original table-only charge admitted all 12 branches at 54.5 MiB.
    for (spec, budget) in [
        (&keys, 58_392_576),
        (&keys, 160 << 20),
        (&spec, 57_147_392),
        (&spec, 136 << 20),
        (&spec, 160 << 20),
    ] {
        let (task, io) = fixture(&batch, schema.clone(), ROWS, budget);
        let mut g = SharedScanGroup::new(task).unwrap();
        for i in 0..BRANCHES {
            g.set_branch(&i.to_string(), spec.clone(), None).unwrap();
        }
        let clock = ManualClock::default();
        let (result, peak) = high_water(|| futures::executor::block_on(g.collect(&io, &clock)));
        let bound = 2 * budget + (8 << 20);
        eprintln!(
            "decimal keys={} budget={budget} heap={peak} bound={bound} retained={} result={result:?}",
            spec.group_by.len(), g.memory().bytes()
        );
        assert!(peak <= bound);
        if budget == 160 << 20 {
            result.unwrap();
            for i in 0..BRANCHES {
                assert_eq!(g.result(&i.to_string()).unwrap().len(), ROWS);
            }
            let slot = if spec.group_by.len() == 1 {
                size_of::<AggStateV2>()
            } else {
                size_of::<ScalarV1>()
            };
            let output = ROWS * AGGS * BRANCHES * (slot + 39);
            assert!(g.memory().bytes() >= output as u64);
            assert!(g.memory().bytes() <= budget);
            assert_cached_charge(&mut g, "0");
        } else {
            assert!(matches!(
                result,
                Err(GroupError::Leaf(LeafError {
                    kind: LeafErrorKindV1::LimitExceeded,
                    ..
                }))
            ));
            assert!(g.result("0").is_none());
        }
    }
}

fn many_distinct_values_in_few_groups() {
    const ROWS: usize = 200_000;
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(
                (0..ROWS as i64).map(|i| i % 10),
            )) as ArrayRef,
        ),
        (
            "price",
            Arc::new(
                Decimal128Array::from_value(1, ROWS)
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ),
        ),
        (
            "item",
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("{i:020}")),
            )),
        ),
    ])
    .unwrap();
    let schema = json!({"type":"struct","fields":[
        {"name":"id","type":"long","nullable":true,"metadata":{}},
        {"name":"price","type":"decimal(38,0)","nullable":true,"metadata":{}},
        {"name":"item","type":"string","nullable":true,"metadata":{}}
    ]});
    let budget = 40 << 20;
    let (mut task, io) = fixture(&batch, schema, 10_000, budget);
    task.limits.max_distinct_values = ROWS as u64;
    let mut g = SharedScanGroup::new(task).unwrap();
    let spec = PartialAggSpecV2 {
        group_by: vec!["id".into()],
        aggs: vec![
            AggSpecV2 {
                func: AggFuncV2::Avg,
                column: Some("price".into()),
                alias: "avg".into(),
            },
            AggSpecV2 {
                func: AggFuncV2::CountDistinct,
                column: Some("item".into()),
                alias: "items".into(),
            },
        ],
    };
    g.set_branch("items", spec, None).unwrap();
    let (result, peak) =
        high_water(|| futures::executor::block_on(g.collect(&io, &ManualClock::default())));
    eprintln!(
        "distinct budget={budget} heap={peak} retained={} result={result:?}",
        g.memory().bytes()
    );
    result.unwrap();
    assert!(peak <= 2 * budget + (8 << 20));
    let groups = g.result("items").unwrap();
    assert_eq!(groups.len(), 10);
    if let AggStateV2::CountDistinct { values } = &groups[0].states[1] {
        eprintln!(
            "distinct values={} capacity={} pair_bytes={}",
            values.len(),
            values.capacity(),
            size_of::<(Vec<u8>, ScalarV1)>()
        );
    }
    for group in groups.iter() {
        assert!(matches!(
            &group.states[..],
            [AggStateV2::Avg {count:20_000,..},AggStateV2::CountDistinct { values }] if values.len()==20_000
        ));
    }
    drop(groups);
    assert_cached_charge(&mut g, "items");
}

fn converted_scalar_storage() {
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Float64Array, TimestampMicrosecondArray,
    };
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("flag", Arc::new(BooleanArray::from(vec![true, false]))),
        ("ratio", Arc::new(Float64Array::from(vec![1.0, 2.0]))),
        (
            "price",
            Arc::new(
                Decimal128Array::from_value(1 - 10i128.pow(38), 2)
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ),
        ),
        (
            "label",
            Arc::new(StringArray::from(vec![Some("abc"), None])),
        ),
        (
            "bytes",
            Arc::new(BinaryArray::from(vec![&[0u8][..], &[1; 64][..]])),
        ),
        ("day", Arc::new(Date32Array::from(vec![1, 2]))),
        (
            "time",
            Arc::new(TimestampMicrosecondArray::from(vec![1, 2]).with_timezone("UTC")),
        ),
        (
            "local",
            Arc::new(TimestampMicrosecondArray::from(vec![1, 2])),
        ),
    ])
    .unwrap();
    let types = [
        "long",
        "boolean",
        "double",
        "decimal(38,0)",
        "string",
        "binary",
        "date",
        "timestamp",
        "timestamp_ntz",
    ];
    let mut spec = PartialAggSpecV2 {
        group_by: vec![],
        aggs: vec![],
    };
    let mut fields = vec![];
    for (field, ty) in batch.schema().fields().iter().zip(types) {
        let name = field.name();
        fields.push(json!({"name":name,"type":ty,"nullable":true,"metadata":{}}));
        spec.group_by.push(name.clone());
        for func in [
            AggFuncV2::Min,
            AggFuncV2::Max,
            AggFuncV2::CountDistinct,
            AggFuncV2::Count,
            AggFuncV2::Sum,
            AggFuncV2::Avg,
        ] {
            if matches!(func, AggFuncV2::Sum | AggFuncV2::Avg)
                && !matches!(name.as_str(), "id" | "ratio" | "price")
            {
                continue;
            }
            spec.aggs.push(AggSpecV2 {
                func,
                column: Some(name.clone()),
                alias: format!("{name}_{func:?}"),
            });
        }
    }
    let (mut task, io) = fixture(&batch, json!({"type":"struct","fields":fields}), 2, 4 << 20);
    task.limits.max_distinct_values = 20;
    let mut g = SharedScanGroup::new(task).unwrap();
    g.set_branch("all", spec, None).unwrap();
    futures::executor::block_on(g.collect(&io, &ManualClock::default())).unwrap();
    assert_cached_charge(&mut g, "all");
}

fn assert_cached_charge(g: &mut SharedScanGroup, name: &str) {
    let result = g.result(name).unwrap();
    let total = g.memory().bytes();
    g.set_branch(
        name,
        PartialAggSpecV2 {
            group_by: vec![],
            aggs: vec![],
        },
        None,
    )
    .unwrap();
    let charge = total - g.memory().bytes();
    // The last Arc releases only the answer, including its nested vectors and strings.
    let before = LIVE.load(Ordering::SeqCst);
    drop(result);
    let released = before - LIVE.load(Ordering::SeqCst);
    eprintln!(
        "{name} charge={charge} released={released} group={} scalar={} state={} sum={}",
        size_of::<GroupStateV2>(),
        size_of::<ScalarV1>(),
        size_of::<AggStateV2>(),
        size_of::<SumValueV2>()
    );
    assert_eq!(charge, released as u64);
}
