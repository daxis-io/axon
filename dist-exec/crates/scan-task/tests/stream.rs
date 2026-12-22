use axon_scan_task::stream::{Failure, FailureCode, Metrics, Success};
use serde_json::{json, Value};

fn identity() -> Value {
    json!({
        "job": "test", "stage": 2, "stage_attempt": 1, "task": 26,
        "task_attempt": 0, "scan": 500, "slice": 3
    })
}

fn metrics() -> Value {
    json!({"table_gets": 7, "bytes_fetched": 8192, "scan_ms": 45})
}

#[test]
fn terminal_frames_require_exact_scan_metrics() {
    let success = json!({"identity": identity(), "rows": 21, "batches": 3, "metrics": metrics()});
    let failure =
        json!({"identity": identity(), "code": "storage_unavailable", "metrics": metrics()});
    let encoded = serde_json::from_value::<Success>(success.clone()).unwrap();
    assert_eq!(
        encoded.metrics,
        Metrics {
            table_gets: 7,
            bytes_fetched: 8192,
            scan_ms: 45
        }
    );
    assert_eq!(serde_json::to_value(encoded).unwrap(), success);
    let encoded = serde_json::from_value::<Failure>(failure.clone()).unwrap();
    assert_eq!(encoded.code, FailureCode::StorageUnavailable);
    assert_eq!(serde_json::to_value(encoded).unwrap(), failure);

    let mut old = success.clone();
    old.as_object_mut().unwrap().remove("metrics");
    assert!(serde_json::from_value::<Success>(old).is_err());
    let mut unknown = failure.clone();
    unknown["metrics"]["extra"] = json!(0);
    assert!(serde_json::from_value::<Failure>(unknown).is_err());
    let mut missing = failure;
    missing["metrics"]
        .as_object_mut()
        .unwrap()
        .remove("scan_ms");
    assert!(serde_json::from_value::<Failure>(missing).is_err());
}
