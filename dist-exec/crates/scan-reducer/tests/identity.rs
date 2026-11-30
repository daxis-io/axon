use axon_scan_reducer::{ReduceError, Reducer};
use axon_scan_task::{LeafMetricsV1, LeafPayloadV1, LeafResultV1, CONTRACT_VERSION};

fn result(task: &str, attempt: u32, payload: &str) -> LeafResultV1 {
    LeafResultV1 {
        contract_version: CONTRACT_VERSION,
        query_id: "q".into(),
        task_id: task.into(),
        attempt,
        outcome: Ok(LeafPayloadV1::ArrowIpc {
            base64: payload.into(),
        }),
        metrics: LeafMetricsV1 {
            rows_read: 0,
            rows_after_dv: 0,
            rows_after_filter: 0,
            bytes_fetched: 0,
            row_groups_read: 0,
            peak_buffered_bytes: 0,
        },
    }
}

#[test]
fn rejects_missing_unplanned_and_conflicting_results() {
    let mut reducer = Reducer::new("q", ["a", "b"]);
    reducer.add(result("a", 0, "YQ==")).unwrap();
    reducer.add(result("a", 1, "YQ==")).unwrap();
    assert!(matches!(
        reducer.add(result("a", 2, "Yg==")),
        Err(ReduceError::ConflictingAttempt(_))
    ));
    assert!(matches!(
        reducer.add(result("c", 0, "YQ==")),
        Err(ReduceError::UnexpectedTask(_))
    ));
    assert!(matches!(
        reducer.finish(),
        Err(ReduceError::PreviousFailure)
    ));
}

#[test]
fn merges_partial_reducers_without_counting_duplicate_tasks_twice() {
    let mut left = Reducer::new("q", ["a", "b"]);
    let mut right = Reducer::new("q", ["a", "b"]);
    left.add(result("a", 0, "YQ==")).unwrap();
    right.add(result("a", 1, "YQ==")).unwrap();
    right.add(result("b", 0, "Yg==")).unwrap();
    left.merge(right).unwrap();
    assert_eq!(left.finish().unwrap().len(), 2);
}

#[test]
fn failed_delivery_cannot_be_ignored_by_caller() {
    use axon_scan_task::{LeafErrorKindV1, LeafErrorV1};
    let mut reducer = Reducer::new("q", ["a"]);
    let mut failed = result("a", 0, "YQ==");
    failed.outcome = Err(LeafErrorV1 {
        kind: LeafErrorKindV1::Io,
        message: "failure".into(),
    });
    assert!(reducer.add(failed).is_err());
    reducer.add(result("a", 1, "YQ==")).unwrap();
    assert!(reducer.finish().is_err());
}

#[test]
fn released_payloads_are_accounted_for_and_late_duplicates_fail_closed() {
    let mut reducer = Reducer::new("q", ["a"]);
    reducer.add(result("a", 0, "YQ==")).unwrap();
    assert!(reducer.take_payload("a").is_some());
    assert!(reducer.finish().unwrap().is_empty());
    let mut reducer = Reducer::new("q", ["a"]);
    reducer.add(result("a", 0, "YQ==")).unwrap();
    reducer.take_payload("a");
    assert!(matches!(
        reducer.add(result("a", 1, "YQ==")),
        Err(ReduceError::ConflictingAttempt(_))
    ));
    assert!(reducer.finish().is_err());
}
