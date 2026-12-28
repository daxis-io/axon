//! Contract version 2 execution: partition routing, exact COUNT(DISTINCT), the distinct-value
//! cap and its memory accounting, and version dispatch.
mod common;

use axon_scan_leaf::{
    execute, execute_task_v2, Clock, ManualClock, TaskRejected, DISTINCT_VALUE_BYTES, GROUP_BYTES,
    GROUP_SLOT_BYTES,
};
use axon_scan_task::*;
use common::*;

fn v2(
    task: &ScanTaskV1,
    aggregate: Option<PartialAggSpecV2>,
    partitions: Option<u32>,
    max_distinct_values: u64,
) -> ScanTaskV2 {
    ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: task.query_id.clone(),
        task_id: task.task_id.clone(),
        attempt: task.attempt,
        table: task.table.clone(),
        physical_schema: task.physical_schema.clone(),
        logical_schema: task.logical_schema.clone(),
        physical_predicate: task.physical_predicate.clone(),
        files: task.files.clone(),
        projection: task.projection.clone(),
        residual_filter: task.residual_filter.clone(),
        aggregate,
        output_partitioning: partitions.map(|num_partitions| OutputPartitioningV2 {
            num_partitions,
            hash: KeyHashV2::AxonKeyHashV1,
        }),
        limits: TaskLimitsV2::from_v1(&task.limits, max_distinct_values),
    }
}

fn spec(group_by: &[&str], aggs: &[(AggFuncV2, Option<&str>)]) -> PartialAggSpecV2 {
    PartialAggSpecV2 {
        group_by: group_by.iter().map(|s| s.to_string()).collect(),
        aggs: aggs
            .iter()
            .enumerate()
            .map(|(i, (func, column))| AggSpecV2 {
                func: *func,
                column: column.map(str::to_string),
                alias: format!("a{i}"),
            })
            .collect(),
    }
}

fn run_v2(task: &ScanTaskV2, io: &dyn axon_scan_leaf::RangeReader) -> LeafResultV2 {
    let result = futures::executor::block_on(execute_task_v2(task, io, &ManualClock::new(0)))
        .expect("identity accepted");
    result.validate().expect("every Ok result validates");
    result
}

/// `table-with-dv-small`: `value` 0..=9, the DV deletes 0 and 9.
fn dv_small() -> (ScanTaskV1, axon_scan_leaf::MemoryRangeReader) {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    (task, memory_reader(&dir))
}

#[test]
fn partitioned_groups_route_by_key_hash_and_union_to_the_unpartitioned_result() {
    let (task, io) = dv_small();
    let aggregate = spec(
        &["value"],
        &[
            (AggFuncV2::CountStar, None),
            (AggFuncV2::CountDistinct, Some("value")),
            (AggFuncV2::Sum, Some("value")),
        ],
    );
    let flat = run_v2(&v2(&task, Some(aggregate.clone()), None, 100), &io);
    let Ok(LeafPayloadV2::PartialAggregates { groups: flat }) = flat.outcome else {
        panic!("{:?}", flat.outcome)
    };
    assert_eq!(flat.len(), 8);
    for n in [1, 3, 8, 64, 4096] {
        let result = run_v2(&v2(&task, Some(aggregate.clone()), Some(n), 100), &io);
        let Ok(LeafPayloadV2::PartitionedAggregates {
            num_partitions,
            partitions,
        }) = &result.outcome
        else {
            panic!("{:?}", result.outcome)
        };
        assert_eq!(*num_partitions, n);
        let mut union = Vec::new();
        for p in partitions {
            for g in &p.groups {
                assert_eq!(partition_of(&g.keys, n), p.partition);
                union.push(g.clone());
            }
        }
        let key = |g: &GroupStateV2| format!("{:?}", g.keys);
        union.sort_by_key(key);
        let mut expected = flat.clone();
        expected.sort_by_key(key);
        assert_eq!(union, expected, "n={n}");
        if n == 1 {
            assert_eq!(partitions.len(), 1);
        }
        // A retried task reproduces the same payload byte for byte.
        let again = run_v2(&v2(&task, Some(aggregate.clone()), Some(n), 100), &io);
        assert_eq!(
            serde_json::to_string(&again.outcome).unwrap(),
            serde_json::to_string(&result.outcome).unwrap()
        );
    }
    for g in &flat {
        let ScalarV1::Int64(v) = g.keys[0] else {
            panic!()
        };
        assert!((1..=8).contains(&v), "DV rows are excluded");
        assert_eq!(
            g.states[1],
            AggStateV2::CountDistinct {
                values: vec![ScalarV1::Int64(v)]
            }
        );
    }
}

#[test]
fn global_count_distinct_matches_v1_states_and_charges_memory() {
    let (task, io) = dv_small();
    let aggregate = spec(
        &[],
        &[
            (AggFuncV2::CountStar, None),
            (AggFuncV2::CountDistinct, Some("value")),
        ],
    );
    let result = run_v2(&v2(&task, Some(aggregate.clone()), None, 8), &io);
    let Ok(LeafPayloadV2::PartialAggregates { groups }) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].states[0], AggStateV2::Count(8));
    let AggStateV2::CountDistinct { values } = &groups[0].states[1] else {
        panic!()
    };
    assert_eq!(values.len(), 8);
    validate_distinct_values(values).unwrap();
    // The distinct set is charged against max_buffered_bytes and shows in the peak.
    assert!(result.metrics.peak_buffered_bytes >= 8 * DISTINCT_VALUE_BYTES);

    // One fewer distinct value than the data holds: LimitExceeded, never a wrong count.
    let result = run_v2(&v2(&task, Some(aggregate.clone()), None, 7), &io);
    let Err(error) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    assert_eq!(error.kind, LeafErrorKindV1::LimitExceeded);
    assert!(error.message.contains("max_distinct_values"), "{error:?}");
}

/// 3 row groups x 1000 rows of distinct 24-byte strings: the distinct set (3000 values, about
/// 216 KB charged) outgrows every fetch, and must be held while later row groups are fetched.
fn distinct_heavy_table() -> std::path::PathBuf {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;
    let dir = scratch_dir("v2-distinct-heavy");
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let values: Vec<String> = (0..3000).map(|i| format!("value-{i:018}")).collect();
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(values))]).unwrap();
    let path = dir.join("part.parquet");
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1000))
        .build();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let size = std::fs::metadata(&path).unwrap().len();
    let add = serde_json::json!({"path": "part.parquet", "partitionValues": {}, "size": size,
        "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": 3000}).to_string()});
    let schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "s", "type": "string", "nullable": true, "metadata": {}}]});
    write_log(&dir, &schema, &[add]);
    dir
}

#[test]
fn distinct_sets_are_charged_against_the_buffer_budget() {
    let dir = distinct_heavy_table();
    let (task, _) = table_task(&dir, &["s"]);
    let io = memory_reader(&dir);
    let file_size = task.files[0].size;
    let counting = spec(&[], &[(AggFuncV2::CountStar, None)]);
    let distinct = spec(&[], &[(AggFuncV2::CountDistinct, Some("s"))]);
    let without = run_v2(&v2(&task, Some(counting), None, 3000), &io);
    let with = run_v2(&v2(&task, Some(distinct.clone()), None, 3000), &io);
    let charged = 3000 * (DISTINCT_VALUE_BYTES + 24);
    // The decoder now reserves page and Arrow memory beyond the encoded input.
    assert!(without.outcome.is_ok());
    assert!(without.metrics.peak_buffered_bytes > file_size.max(64 * 1024));
    assert!(without.metrics.peak_buffered_bytes < charged);
    assert!(
        with.metrics.peak_buffered_bytes >= charged,
        "{:?}",
        with.metrics
    );
    let Ok(LeafPayloadV2::PartialAggregates { groups }) = &with.outcome else {
        panic!("{:?}", with.outcome)
    };
    let AggStateV2::CountDistinct { values } = &groups[0].states[0] else {
        panic!()
    };
    assert_eq!(values.len(), 3000);
    // Fits the decoder easily, not the distinct set: LimitExceeded once the state outgrows it.
    let mut tight = v2(&task, Some(distinct.clone()), None, 3000);
    tight.limits.max_buffered_bytes = (without.metrics.peak_buffered_bytes + charged) / 2;
    assert!(tight.limits.max_buffered_bytes > without.metrics.peak_buffered_bytes);
    let r = run_v2(&tight, &io);
    let error = r.outcome.unwrap_err();
    assert_eq!(error.kind, LeafErrorKindV1::LimitExceeded, "{error:?}");
    assert!(
        r.metrics.rows_read < 3000,
        "fails before reading every row group"
    );
    // With exactly the reported peak it succeeds.
    let mut exact = v2(&task, Some(distinct), None, 3000);
    exact.limits.max_buffered_bytes = with.metrics.peak_buffered_bytes;
    assert!(run_v2(&exact, &io).outcome.is_ok());
}

#[test]
fn v2_without_new_features_matches_v1_payloads() {
    let (mut task, io) = dv_small();
    task.aggregate = Some(agg(
        &["value"],
        &[
            (AggFuncV1::CountStar, None),
            (AggFuncV1::Sum, Some("value")),
            (AggFuncV1::Min, Some("value")),
            (AggFuncV1::Avg, Some("value")),
        ],
    ));
    let v1 = run(&task, &io);
    let upgraded = run_v2(
        &v2(&task, task.aggregate.clone().map(Into::into), None, 1),
        &io,
    );
    let Ok(LeafPayloadV1::PartialAggregates { groups }) = &v1.outcome else {
        panic!()
    };
    let Ok(payload) = upgraded.outcome.clone() else {
        panic!()
    };
    assert_eq!(
        LeafPayloadV1::try_from(payload).unwrap(),
        LeafPayloadV1::PartialAggregates {
            groups: groups.clone()
        }
    );
    // Version 2 also charges its 8 groups against the buffer budget; nothing else differs.
    let mut v1_metrics = v1.metrics.clone();
    v1_metrics.peak_buffered_bytes = upgraded.metrics.peak_buffered_bytes;
    assert_eq!(v1_metrics, upgraded.metrics);
    assert!(upgraded.metrics.peak_buffered_bytes > v1.metrics.peak_buffered_bytes);
    // Row mode is identical too.
    task.aggregate = None;
    let v1 = run(&task, &io);
    let rows = run_v2(&v2(&task, None, None, 1), &io);
    assert_eq!(
        serde_json::to_value(&v1.outcome).unwrap(),
        serde_json::to_value(&rows.outcome).unwrap()
    );
}

#[test]
fn dispatch_and_identity_rejection() {
    let (task, io) = dv_small();
    let clock = ManualClock::new(0);
    let r = futures::executor::block_on(execute(&ScanTask::V1(task.clone()), &io, &clock)).unwrap();
    assert!(matches!(r, LeafResult::V1(_)));
    let t2 = v2(
        &task,
        Some(spec(&[], &[(AggFuncV2::CountStar, None)])),
        Some(2),
        1,
    );
    let r = futures::executor::block_on(execute(&ScanTask::V2(t2.clone()), &io, &clock)).unwrap();
    assert!(matches!(&r, LeafResult::V2(_)));
    r.validate().unwrap();
    let mut bad = t2.clone();
    bad.contract_version = 1;
    assert_eq!(
        futures::executor::block_on(execute_task_v2(&bad, &io, &clock)).unwrap_err(),
        TaskRejected::UnsupportedVersion(1)
    );
    let mut bad = t2.clone();
    bad.task_id.clear();
    assert_eq!(
        futures::executor::block_on(execute_task_v2(&bad, &io, &clock)).unwrap_err(),
        TaskRejected::EmptyTaskId
    );
    // An invalid V2 task (partitioning without an aggregate) is InvalidTask before any I/O.
    let mut bad = t2;
    bad.aggregate = None;
    let r = run_v2(&bad, &io);
    assert_eq!(r.outcome.unwrap_err().kind, LeafErrorKindV1::InvalidTask);
    assert_eq!(r.metrics.bytes_fetched, 0);
}

/// One file, one 1000-row row group of unique 1 KiB strings `s` and keys `k` (2000 distinct).
fn wide_values_table(name: &str) -> std::path::PathBuf {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("k", DataType::Int64, true),
    ]));
    let values: Vec<String> = (0..1000)
        .map(|i| format!("{i:04}{}", "x".repeat(1020)))
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(values)),
            Arc::new(Int64Array::from_iter_values(0..1000)),
        ],
    )
    .unwrap();
    let path = dir.join("part.parquet");
    // Snappy keeps the fetched pages far smaller than the decoded strings.
    let props = parquet::file::properties::WriterProperties::builder()
        .set_compression(parquet::basic::Compression::SNAPPY)
        .build();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let size = std::fs::metadata(&path).unwrap().len();
    let add = serde_json::json!({"path": "part.parquet", "partitionValues": {}, "size": size,
        "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": 1000}).to_string()});
    let schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "s", "type": "string", "nullable": true, "metadata": {}},
        {"name": "k", "type": "long", "nullable": true, "metadata": {}}]});
    write_log(&dir, &schema, &[add]);
    dir
}

#[test]
fn a_batch_crossing_the_budget_fails_before_the_crossing_value_is_held() {
    let dir = wide_values_table("v2-wide-values");
    let (task, _) = table_task(&dir, &["s", "k"]);
    let io = memory_reader(&dir);
    let distinct = spec(&[], &[(AggFuncV2::CountDistinct, Some("s"))]);
    // Everything fits: the decoder's peak and the whole distinct set.
    let ok = run_v2(&v2(&task, Some(distinct.clone()), None, 10_000), &io);
    assert!(ok.outcome.is_ok(), "{:?}", ok.outcome);
    let per_value = DISTINCT_VALUE_BYTES + 1024;
    let global = GROUP_BYTES + GROUP_SLOT_BYTES;
    // Allow the decoder to hold its pages and reconstructed range, with
    // additional space for only part of the distinct set. Batch boundaries
    // now depend on the budget, including for unfiltered aggregates.
    let counting = spec(&[], &[(AggFuncV2::CountStar, None)]);
    let mut baseline = v2(&task, Some(counting), None, 10_000);
    baseline.limits.max_buffered_bytes = 3 << 20;
    let counted = run_v2(&baseline, &io);
    assert!(counted.outcome.is_ok(), "{:?}", counted.outcome);
    let decoder_peak = counted.metrics.peak_buffered_bytes;
    let limit = decoder_peak + global + 300 * per_value + per_value / 2;
    assert!(decoder_peak < limit, "decoder peak {decoder_peak}");
    let mut tight = v2(&task, Some(distinct), None, 10_000);
    tight.limits.max_buffered_bytes = limit;
    let r = run_v2(&tight, &io);
    let error = r.outcome.as_ref().unwrap_err();
    assert_eq!(error.kind, LeafErrorKindV1::LimitExceeded, "{error:?}");
    assert!(error.message.contains("new distinct value"), "{error:?}");
    assert!((1..1000).contains(&r.metrics.rows_read), "{:?}", r.metrics);
    assert!(
        r.metrics.peak_buffered_bytes <= limit,
        "peak {} over limit {limit}",
        r.metrics.peak_buffered_bytes
    );
    // The same holds for new groups: 1000 groups of 1 KiB keys against room for about 300.
    let grouped = spec(&["s"], &[(AggFuncV2::CountStar, None)]);
    let per_group = GROUP_BYTES + 2 * GROUP_SLOT_BYTES + 2 * 1024;
    let mut tight = v2(&task, Some(grouped), None, 10_000);
    tight.limits.max_buffered_bytes = decoder_peak + 300 * per_group + per_group / 2;
    assert!(decoder_peak < tight.limits.max_buffered_bytes);
    let r = run_v2(&tight, &io);
    let error = r.outcome.as_ref().unwrap_err();
    assert!(error.message.contains("new group"), "{error:?}");
    assert!(r.metrics.peak_buffered_bytes <= tight.limits.max_buffered_bytes);
}

#[test]
fn the_deadline_holds_through_finalization() {
    // 1000 groups with distinct sets, 8 partitions: finalization converts, routes and serializes.
    let dir = wide_values_table("v2-deadline-finalization");
    let (task, _) = table_task(&dir, &["s", "k"]);
    let io = memory_reader(&dir);
    let aggregate = spec(
        &["k"],
        &[
            (AggFuncV2::CountStar, None),
            (AggFuncV2::CountDistinct, Some("s")),
        ],
    );
    let task = v2(&task, Some(aggregate), Some(8), 10_000);
    let run_at = |deadline_ms: u64| {
        let mut t = task.clone();
        t.limits.deadline_ms = deadline_ms;
        // Each clock reading advances 1 ms: every deadline check costs one tick.
        let clock = ManualClock::ticking(0, 1);
        let r = futures::executor::block_on(execute_task_v2(&t, &io, &clock)).unwrap();
        (r, clock.now_ms())
    };
    // With ample time the task succeeds; `readings` is how many clock readings it took, so a
    // budget of exactly `readings` ms is the least that succeeds.
    let (ok, readings) = run_at(1_000_000);
    assert!(ok.outcome.is_ok(), "{:?}", ok.outcome);
    assert!(run_at(readings).0.outcome.is_ok());
    // The last five readings are version 2 finalization: converting groups (one check per 1024
    // groups), routing them, before and after serialization, and the final check after the
    // result is validated. A deadline expiring at any of them fails the task although every row
    // was read and every earlier check passed.
    for missing in 1..=5u64 {
        let (r, _) = run_at(readings - missing);
        let error = r.outcome.as_ref().unwrap_err();
        assert_eq!(error.kind, LeafErrorKindV1::LimitExceeded);
        assert!(error.message.contains("deadline exceeded"), "{error:?}");
        assert_eq!(
            r.metrics.rows_read, 1000,
            "the scan completed; finalization expired"
        );
        assert_eq!(r.metrics.row_groups_read, 1);
    }
}
