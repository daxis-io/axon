//! Version 1 output is frozen: the coordinator's version 1 tasks (JSON and ids) and the leaf's
//! version 1 results (payloads and metrics) for a fixed set of requests must hash exactly as
//! they did on the pre-v2 base. The digests in `golden/v1-tasks-and-results.txt` were computed
//! from that base's output by an independent script.
use axon_scan_coordinator::ScanRequest;
use axon_scan_leaf::{execute_task, ObjectStoreRangeReader, SystemClock};
use axon_scan_task::{AggFuncV1, AggSpecV1, PartialAggSpecV1, TaskLimitsV2};

const GOLDEN: &str = include_str!("golden/v1-tasks-and-results.txt");

fn fnv64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[tokio::test]
async fn version_1_tasks_and_results_are_unchanged() {
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../scan-coordinator/tests/data");
    let mut lines = Vec::new();
    let mut json = Vec::new();
    for (table, col, group) in [
        ("table-with-dv-small", "value", "value"),
        ("multi-rg-dv", "id", "id"),
        ("table-with-columnmapping-mode-name", "decimal", "ByteType"),
        ("basic_partitioned", "number", "letter"),
    ] {
        let dir = root.join(table).canonicalize().unwrap();
        let uri = format!("file://{}/", dir.display());
        for (agg, size) in [(true, 1u64), (true, u64::MAX), (false, 1)] {
            let projection: Vec<String> = if col == group {
                vec![col.into()]
            } else {
                vec![col.into(), group.into()]
            };
            let aggregate = agg.then(|| PartialAggSpecV1 {
                group_by: vec![group.into()],
                aggs: [
                    AggFuncV1::CountStar,
                    AggFuncV1::Count,
                    AggFuncV1::Sum,
                    AggFuncV1::Min,
                    AggFuncV1::Max,
                    AggFuncV1::Avg,
                ]
                .into_iter()
                .enumerate()
                .map(|(i, func)| AggSpecV1 {
                    func,
                    column: (func != AggFuncV1::CountStar).then(|| col.to_string()),
                    alias: format!("a{i}"),
                })
                .collect(),
            });
            let request = ScanRequest {
                query_id: format!("snap-{table}-{agg}-{size}"),
                snapshot_version: None,
                projection,
                predicate: None,
                aggregate: aggregate.map(Into::into),
                // Not part of a version 1 task: any value must give the same tasks.
                limits: TaskLimitsV2 {
                    max_buffered_bytes: 64 << 20,
                    max_groups: 1000,
                    max_output_bytes: 64 << 20,
                    deadline_ms: 60_000,
                    max_distinct_values: 7,
                },
                output_partitions: None,
                target_task_bytes: size,
            };
            let plan = axon_scan_coordinator::plan_scan(&uri, request)
                .await
                .unwrap();
            assert_eq!(plan.contract_version, 1);
            for t in &plan.tasks {
                let task = t.task.as_v1().expect("version 1 task");
                let text = serde_json::to_string(task)
                    .unwrap()
                    .replace(&uri, "<ROOT>/");
                lines.push(format!(
                    "TASK {} {} {:016x}",
                    task.query_id,
                    task.task_id,
                    fnv64(text.as_bytes())
                ));
                json.push(text);
                let result = execute_task(
                    task,
                    &ObjectStoreRangeReader::local(),
                    &SystemClock::default(),
                )
                .await
                .unwrap();
                let text = serde_json::to_string(&result).unwrap();
                lines.push(format!(
                    "RESULT {} {} {:016x}",
                    result.query_id,
                    result.task_id,
                    fnv64(text.as_bytes())
                ));
                json.push(text);
            }
        }
    }
    let golden: Vec<&str> = GOLDEN.lines().filter(|l| !l.starts_with('#')).collect();
    assert_eq!(lines.len(), golden.len());
    for ((actual, expected), text) in lines.iter().zip(&golden).zip(&json) {
        assert_eq!(actual, expected, "version 1 output changed:\n{text}");
    }
}
