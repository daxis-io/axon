use axon_scan_reducer::{GroupReducer, ReduceError};
use axon_scan_task::{AggStateV1, GroupStateV1, ScalarV1};

fn group(key: f64, count: u64, min: f64) -> GroupStateV1 {
    GroupStateV1 {
        keys: vec![ScalarV1::Float64(key)],
        states: vec![
            AggStateV1::Count(count),
            AggStateV1::Min(Some(ScalarV1::Float64(min))),
        ],
    }
}

#[test]
fn merges_canonical_keys_and_preserves_total_order_for_min() {
    let mut left = GroupReducer::new(2);
    let mut right = GroupReducer::new(2);
    left.add(group(-0.0, 2, 0.0)).unwrap();
    right.add(group(0.0, 3, -0.0)).unwrap();
    left.merge(right).unwrap();
    let groups = left.into_groups();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].states[0], AggStateV1::Count(5));
    let AggStateV1::Min(Some(ScalarV1::Float64(value))) = &groups[0].states[1] else {
        panic!("wrong state")
    };
    assert_eq!(value.to_bits(), (-0.0f64).to_bits());
}

#[test]
fn rejects_overflow_and_excess_groups() {
    let mut reducer = GroupReducer::new(1);
    reducer.add(group(1.0, u64::MAX, 1.0)).unwrap();
    assert!(matches!(
        reducer.add(group(1.0, 1, 1.0)),
        Err(ReduceError::ArithmeticOverflow)
    ));
    assert!(matches!(
        reducer.add(group(2.0, 1, 1.0)),
        Err(ReduceError::GroupLimit)
    ));
}

#[test]
fn merges_nan_keys_and_rejects_invalid_average() {
    let mut reducer = GroupReducer::new(2);
    reducer.add(group(f64::NAN, 1, 1.0)).unwrap();
    reducer.add(group(-f64::NAN, 2, 2.0)).unwrap();
    assert_eq!(reducer.into_groups().len(), 1);
    let mut reducer = GroupReducer::new(1);
    let invalid = GroupStateV1 {
        keys: vec![],
        states: vec![AggStateV1::Avg {
            sum: None,
            count: 1,
        }],
    };
    assert!(reducer.add(invalid).is_err());
}
