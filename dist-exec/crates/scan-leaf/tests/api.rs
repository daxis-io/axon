//! Public API properties: native futures are `Send`, and bad tasks fail before any I/O.
mod common;

use axon_scan_leaf::{execute_task, ManualClock, MemoryRangeReader, RangeReader, SystemClock};
use axon_scan_task::*;
use common::*;

#[test]
fn execute_future_is_send_on_native() {
    fn assert_send<T: Send>(_: &T) {}
    let dir = table_dir("table-without-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let reader = memory_reader(&dir);
    let io: &dyn RangeReader = &reader;
    let clock = SystemClock::default();
    let fut = execute_task(&task, io, &clock);
    assert_send(&fut);
    drop(fut);
    // The native clock works end to end on a multi-threaded runtime.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let result = rt.block_on(async move {
        tokio::spawn(async move {
            let reader = memory_reader(&table_dir("table-without-dv-small"));
            execute_task(&task, &reader, &SystemClock::default()).await
        })
        .await
    });
    ok(&result.unwrap().unwrap());
}

#[test]
fn invalid_tasks_fail_before_io() {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let cases: Vec<(ScanTaskV1, LeafErrorKindV1)> = vec![
        (
            {
                let mut t = task.clone();
                t.files.clear();
                t
            },
            LeafErrorKindV1::InvalidTask,
        ),
        (
            {
                let mut t = task.clone();
                t.limits.max_groups = 0;
                t
            },
            LeafErrorKindV1::InvalidTask,
        ),
        (
            {
                let mut t = task.clone();
                t.logical_schema = serde_json::json!({});
                t
            },
            LeafErrorKindV1::InvalidTask,
        ),
        (
            {
                let mut t = task.clone();
                t.files[0].path = "../escape.parquet".into();
                t
            },
            LeafErrorKindV1::InvalidTask,
        ),
        (
            {
                let mut t = task.clone();
                t.residual_filter = Some(serde_json::json!({"Unknown": "f(x)"}));
                t
            },
            LeafErrorKindV1::UnsupportedFeature,
        ),
        (
            {
                let mut t = task.clone();
                t.aggregate = Some(agg(&[], &[(AggFuncV1::Sum, Some("value"))]));
                t.projection.clear();
                t
            },
            LeafErrorKindV1::InvalidTask,
        ),
    ];
    for (t, kind) in cases {
        let reader = memory_reader(&dir);
        let result =
            futures::executor::block_on(execute_task(&t, &reader, &ManualClock::new(0))).unwrap();
        result.validate().unwrap();
        assert_eq!(err(&result).kind, kind, "{:?}", result.outcome);
        assert!(
            reader.requests().is_empty(),
            "I/O before rejecting: {:?}",
            reader.requests()
        );
        assert_eq!(result.metrics.bytes_fetched, 0);
    }
}

#[test]
fn results_carry_identity_and_validate() {
    let dir = table_dir("table-without-dv-small");
    let (mut task, _) = table_task(&dir, &["value"]);
    task.query_id = "query-7".into();
    task.task_id = "task-3".into();
    task.attempt = 2;
    let result = run(&task, &memory_reader(&dir));
    assert_eq!(
        (
            result.query_id.as_str(),
            result.task_id.as_str(),
            result.attempt
        ),
        ("query-7", "task-3", 2)
    );
    result.validate().unwrap();
    // An I/O failure still reports identity and partial metrics.
    let empty = MemoryRangeReader::new();
    let failed = run(&task, &empty);
    assert_eq!(err(&failed).kind, LeafErrorKindV1::Io);
    assert_eq!(failed.task_id, "task-3");
    failed.validate().unwrap();
}
