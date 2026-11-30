use axon_scan_task::*;
use serde_json::{json, Value};

const PLAIN: &str = include_str!("fixtures/plain.json");
fn task() -> ScanTaskV1 {
    ScanTaskV1::from_json(PLAIN).unwrap()
}

#[test]
fn task_fixtures_round_trip() {
    for fixture in [PLAIN, include_str!("fixtures/dv-split.json")] {
        let task = ScanTaskV1::from_json(fixture).unwrap();
        task.validate().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(fixture).unwrap(),
            serde_json::to_value(&task).unwrap()
        );
        assert_eq!(
            task,
            ScanTaskV1::from_json(&serde_json::to_string(&task).unwrap()).unwrap()
        );
    }
}
#[test]
fn result_fixtures_round_trip() {
    for fixture in [
        include_str!("fixtures/partial-result.json"),
        include_str!("fixtures/error-result.json"),
    ] {
        let result = LeafResultV1::from_json(fixture).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(fixture).unwrap(),
            serde_json::to_value(&result).unwrap()
        );
        assert_eq!(
            result,
            LeafResultV1::from_json(&serde_json::to_string(&result).unwrap()).unwrap()
        );
    }
}
#[test]
fn versions_and_unknown_fields_fail_closed() {
    for fixture in [PLAIN, include_str!("fixtures/error-result.json")] {
        let mut value: Value = serde_json::from_str(fixture).unwrap();
        value["contract_version"] = json!(2);
        let text = value.to_string();
        if fixture == PLAIN {
            assert!(matches!(
                ScanTaskV1::from_json(&text),
                Err(DecodeError::UnsupportedVersion(2))
            ));
            assert!(serde_json::from_str::<ScanTaskV1>(&text).is_err());
        } else {
            assert!(matches!(
                LeafResultV1::from_json(&text),
                Err(DecodeError::UnsupportedVersion(2))
            ));
            assert!(serde_json::from_str::<LeafResultV1>(&text).is_err());
        }
    }
    let mut value: Value = serde_json::from_str(PLAIN).unwrap();
    value["files"][0]["unexpected"] = json!(true);
    assert!(matches!(
        ScanTaskV1::from_json(&value.to_string()),
        Err(DecodeError::InvalidJson(_))
    ));
    value["files"][0]
        .as_object_mut()
        .unwrap()
        .remove("unexpected");
    value["unexpected"] = json!(true);
    assert!(ScanTaskV1::from_json(&value.to_string()).is_err());
}
#[test]
fn nonfinite_float_round_trip() {
    for n in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let json = serde_json::to_string(&ScalarV1::Float64(n)).unwrap();
        let ScalarV1::Float64(decoded) = serde_json::from_str(&json).unwrap() else {
            panic!()
        };
        assert!(n == decoded || (n.is_nan() && decoded.is_nan()));
    }
}
#[test]
fn validation_rejects_each_invalid_rule() {
    let mut t = task();
    t.files.clear();
    assert_eq!(t.validate(), Err(ValidationError::EmptyFiles));
    let mut t = task();
    t.files[0].row_groups.clear();
    assert!(matches!(
        t.validate(),
        Err(ValidationError::EmptyRowGroups(_))
    ));
    let mut t = task();
    let r = t.files[0].row_groups[0].clone();
    t.files[0].row_groups.push(r);
    assert!(matches!(
        t.validate(),
        Err(ValidationError::InvalidRowGroups(_))
    ));
    let mut t = task();
    t.files[0].row_groups.push(RowGroupRefV1 {
        index: 1,
        first_row_index: 9,
        num_rows: 1,
    });
    assert!(matches!(
        t.validate(),
        Err(ValidationError::InvalidRowGroups(_))
    ));
    let mut t = task();
    t.files[0].row_groups[0].first_row_index = u64::MAX;
    assert!(matches!(
        t.validate(),
        Err(ValidationError::InvalidRowGroups(_))
    ));
    for field in 0..4 {
        let mut t = task();
        match field {
            0 => t.limits.max_buffered_bytes = 0,
            1 => t.limits.max_groups = 0,
            2 => t.limits.max_output_bytes = 0,
            _ => t.limits.deadline_ms = 0,
        };
        assert_eq!(t.validate(), Err(ValidationError::InvalidLimits));
    }
    let mut t = task();
    t.aggregate = Some(PartialAggSpecV1 {
        group_by: vec!["missing".into()],
        aggs: vec![],
    });
    assert!(matches!(
        t.validate(),
        Err(ValidationError::ColumnNotProjected(_))
    ));
    let mut t = task();
    t.aggregate = Some(PartialAggSpecV1 {
        group_by: vec![],
        aggs: vec![AggSpecV1 {
            func: AggFuncV1::Count,
            column: Some("missing".into()),
            alias: "n".into(),
        }],
    });
    assert!(matches!(
        t.validate(),
        Err(ValidationError::ColumnNotProjected(_))
    ));
    for func in [
        AggFuncV1::Count,
        AggFuncV1::Sum,
        AggFuncV1::Min,
        AggFuncV1::Max,
        AggFuncV1::Avg,
        AggFuncV1::CountStar,
    ] {
        let mut t = task();
        let column = if func == AggFuncV1::CountStar {
            Some("x".into())
        } else {
            None
        };
        t.aggregate = Some(PartialAggSpecV1 {
            group_by: vec![],
            aggs: vec![AggSpecV1 {
                func,
                column,
                alias: "n".into(),
            }],
        });
        assert!(matches!(
            t.validate(),
            Err(ValidationError::InvalidAggregateColumn(_))
        ));
    }
    let mut t = task();
    let a = AggSpecV1 {
        func: AggFuncV1::CountStar,
        column: None,
        alias: "n".into(),
    };
    t.aggregate = Some(PartialAggSpecV1 {
        group_by: vec![],
        aggs: vec![a.clone(), a],
    });
    assert!(matches!(
        t.validate(),
        Err(ValidationError::DuplicateAlias(_))
    ));
}
