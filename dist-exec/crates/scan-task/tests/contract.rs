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
        Err(ValidationError::RowGroupOrdering(_))
    ));
    let mut t = task();
    t.files[0].row_groups.push(RowGroupRefV1 {
        index: 1,
        first_row_index: 9,
        num_rows: 1,
    });
    assert!(matches!(
        t.validate(),
        Err(ValidationError::RowGroupOverlap(_))
    ));
    let mut t = task();
    t.files[0].row_groups[0].first_row_index = u64::MAX;
    assert!(matches!(
        t.validate(),
        Err(ValidationError::RowGroupOverflow(_))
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

#[test]
fn finite_float_bits_round_trip() {
    let mut bits = 0x1234_5678_9abc_def0_u64;
    let mut samples = vec![
        0.0_f64.to_bits(),
        (-0.0_f64).to_bits(),
        1,
        0x8000_0000_0000_0001,
        f64::MAX.to_bits(),
        f64::MIN.to_bits(),
        1.0715660391465826e-75_f64.to_bits(),
    ];
    for _ in 0..10000 {
        bits ^= bits << 13;
        bits ^= bits >> 7;
        bits ^= bits << 17;
        samples.push(bits);
    }
    for bits in samples {
        let n = f64::from_bits(bits);
        if !n.is_finite() {
            continue;
        }
        let json = serde_json::to_string(&ScalarV1::Float64(n)).unwrap();
        let ScalarV1::Float64(got) = serde_json::from_str(&json).unwrap() else {
            panic!()
        };
        assert_eq!(got.to_bits(), bits, "{json}");
    }
}

#[test]
fn duplicate_and_missing_fields_are_rejected() {
    let duplicate = PLAIN.replacen(
        "\"contract_version\":1",
        "\"contract_version\":2,\"contract_version\":1",
        1,
    );
    assert!(ScanTaskV1::from_json(&duplicate).is_err());
    let mut value: Value = serde_json::from_str(PLAIN).unwrap();
    value["files"][0]
        .as_object_mut()
        .unwrap()
        .remove("deletion_vector");
    assert!(ScanTaskV1::from_json(&value.to_string()).is_err());
}

#[test]
fn row_group_rules_report_the_specific_error() {
    let row = |index, first_row_index, num_rows| RowGroupRefV1 {
        index,
        first_row_index,
        num_rows,
    };
    for (rows, expected) in [
        (
            vec![row(1, 0, 10), row(0, 10, 10)],
            ValidationError::RowGroupOrdering("part.parquet".into()),
        ),
        (
            vec![row(0, 10, 0), row(1, 10, 5)],
            ValidationError::RowGroupStart("part.parquet".into()),
        ),
        (
            vec![row(0, 0, 11), row(1, 10, 5)],
            ValidationError::RowGroupOverlap("part.parquet".into()),
        ),
        (
            vec![row(0, u64::MAX, 1)],
            ValidationError::RowGroupOverflow("part.parquet".into()),
        ),
    ] {
        let mut t = task();
        t.files[0].row_groups = rows;
        assert_eq!(t.validate(), Err(expected));
    }
}

#[test]
fn nullable_fields_must_be_present() {
    let base: Value = serde_json::from_str(PLAIN).unwrap();
    for field in ["physical_predicate", "residual_filter", "aggregate"] {
        let mut v = base.clone();
        v.as_object_mut().unwrap().remove(field);
        assert!(ScanTaskV1::from_json(&v.to_string()).is_err(), "{field}");
    }
    for field in ["num_records", "deletion_vector", "transform"] {
        let mut v = base.clone();
        v["files"][0].as_object_mut().unwrap().remove(field);
        assert!(ScanTaskV1::from_json(&v.to_string()).is_err(), "{field}");
    }
    let mut v: Value = serde_json::from_str(include_str!("fixtures/dv-split.json")).unwrap();
    v["files"][0]["deletion_vector"]
        .as_object_mut()
        .unwrap()
        .remove("offset");
    assert!(ScanTaskV1::from_json(&v.to_string()).is_ok());
    let mut v = base;
    v["aggregate"] = json!({"group_by":[],"aggs":[{"func":"CountStar","alias":"n"}]});
    assert!(ScanTaskV1::from_json(&v.to_string()).is_err());
    assert!(serde_json::from_value::<ScalarV1>(json!({"TimestampMicros":{"value":1}})).is_err());
    assert!(serde_json::from_value::<AggStateV1>(json!({"Avg":{"count":0}})).is_err());
}

#[test]
fn nested_unknown_fields_are_rejected() {
    let mut v: Value = serde_json::from_str(include_str!("fixtures/dv-split.json")).unwrap();
    v["files"][0]["deletion_vector"]["extra"] = json!(1);
    assert!(ScanTaskV1::from_json(&v.to_string()).is_err());
    assert!(serde_json::from_value::<ScalarV1>(
        json!({"Decimal128":{"value":"1","precision":1,"scale":0,"extra":0}})
    )
    .is_err());
    let mut v: Value = serde_json::from_str(include_str!("fixtures/error-result.json")).unwrap();
    v["outcome"]["Err"]["extra"] = json!(1);
    assert!(LeafResultV1::from_json(&v.to_string()).is_err());
}

#[test]
fn validates_identity_and_decimal() {
    let mut t = task();
    t.contract_version = 2;
    assert_eq!(t.validate(), Err(ValidationError::UnsupportedVersion(2)));
    let mut result = LeafResultV1::from_json(include_str!("fixtures/partial-result.json")).unwrap();
    result.contract_version = 2;
    assert_eq!(
        result.validate(),
        Err(ValidationError::UnsupportedVersion(2))
    );
    result.contract_version = 1;
    result.task_id.clear();
    assert_eq!(result.validate(), Err(ValidationError::EmptyId));
    let decimal = |value: &str, precision, scale| ScalarV1::Decimal128 {
        value: value.into(),
        precision,
        scale,
    };
    for valid in [
        decimal("-123", 3, 2),
        decimal("0", 1, 0),
        decimal("99999999999999999999999999999999999999", 38, 38),
    ] {
        assert_eq!(valid.validate(), Ok(()));
    }
    for invalid in [
        decimal("x", 3, 0),
        decimal("1234", 3, 0),
        decimal("0001", 3, 0),
        decimal("1", 0, 0),
        decimal("1", 39, 0),
        decimal("1", 3, -1),
        decimal("1", 3, 4),
        decimal("170141183460469231731687303715884105728", 38, 0),
    ] {
        assert_eq!(invalid.validate(), Err(ValidationError::InvalidDecimal));
    }
}

#[test]
fn validates_payload_base64_and_null_aggregate_states() {
    let mut result = LeafResultV1::from_json(include_str!("fixtures/partial-result.json")).unwrap();
    assert_eq!(result.validate(), Ok(()));
    for bad in ["?", "YQ", "YQ=", "YQ===", "-_=="] {
        result.outcome = Ok(LeafPayloadV1::ArrowIpc { base64: bad.into() });
        assert_eq!(result.validate(), Err(ValidationError::InvalidBase64));
        assert_eq!(
            ScalarV1::Binary(bad.into()).validate(),
            Err(ValidationError::InvalidBase64)
        );
    }
    assert_eq!(ScalarV1::Binary("YQ==".into()).validate(), Ok(()));
    result.outcome = Ok(LeafPayloadV1::ArrowIpc {
        base64: "YQ==".into(),
    });
    assert_eq!(result.validate(), Ok(()));
    for state in [
        AggStateV1::Sum(Some(ScalarV1::Null)),
        AggStateV1::Min(Some(ScalarV1::Null)),
        AggStateV1::Max(Some(ScalarV1::Null)),
        AggStateV1::Avg {
            sum: Some(ScalarV1::Null),
            count: 1,
        },
    ] {
        result.outcome = Ok(LeafPayloadV1::PartialAggregates {
            groups: vec![GroupStateV1 {
                keys: vec![],
                states: vec![state],
            }],
        });
        assert_eq!(result.validate(), Err(ValidationError::NullAggregateState));
    }
    result.outcome = Ok(LeafPayloadV1::PartialAggregates {
        groups: vec![GroupStateV1 {
            keys: vec![ScalarV1::Binary("!".into())],
            states: vec![],
        }],
    });
    assert_eq!(result.validate(), Err(ValidationError::InvalidBase64));
}

#[test]
fn inline_deletion_vector_accepts_missing_offset() {
    let descriptor =
        r#"{"storageType":"i","pathOrInlineDv":"abcde","sizeInBytes":4,"cardinality":1}"#;
    let dv: DeletionVectorDescriptorV1 = serde_json::from_str(descriptor).unwrap();
    assert_eq!(dv.offset, None);
    assert_eq!(serde_json::to_value(dv).unwrap()["offset"], Value::Null);
}

#[test]
fn rejects_noncanonical_decimal_and_duplicate_partitions() {
    for value in ["+1", "001", "-0", "+0"] {
        let scalar = ScalarV1::Decimal128 {
            value: value.into(),
            precision: 3,
            scale: 0,
        };
        assert_eq!(
            scalar.validate(),
            Err(ValidationError::InvalidDecimal),
            "{value}"
        );
    }
    let duplicate = PLAIN.replace(
        "\"partition_values\":{}",
        "\"partition_values\":{\"region\":\"a\",\"region\":\"b\"}",
    );
    assert!(ScanTaskV1::from_json(&duplicate).is_err());
}

#[test]
fn result_validates_query_id_and_all_aggregate_values() {
    let mut result = LeafResultV1::from_json(include_str!("fixtures/partial-result.json")).unwrap();
    result.query_id.clear();
    assert_eq!(result.validate(), Err(ValidationError::EmptyId));
    result.query_id = "q".into();
    for (value, expected) in [
        (ScalarV1::Binary("?".into()), ValidationError::InvalidBase64),
        (
            ScalarV1::Decimal128 {
                value: "123".into(),
                precision: 2,
                scale: 0,
            },
            ValidationError::InvalidDecimal,
        ),
    ] {
        for state in [
            AggStateV1::Sum(Some(value.clone())),
            AggStateV1::Min(Some(value.clone())),
            AggStateV1::Max(Some(value.clone())),
            AggStateV1::Avg {
                sum: Some(value.clone()),
                count: 1,
            },
        ] {
            result.outcome = Ok(LeafPayloadV1::PartialAggregates {
                groups: vec![GroupStateV1 {
                    keys: vec![],
                    states: vec![state],
                }],
            });
            assert_eq!(result.validate(), Err(expected.clone()));
        }
    }
}

#[test]
fn average_sum_and_count_must_agree() {
    let mut result = LeafResultV1::from_json(include_str!("fixtures/partial-result.json")).unwrap();
    for (sum, count, valid) in [
        (None, 0, true),
        (Some(ScalarV1::Int64(2)), 1, true),
        (None, 1, false),
        (Some(ScalarV1::Int64(2)), 0, false),
    ] {
        result.outcome = Ok(LeafPayloadV1::PartialAggregates {
            groups: vec![GroupStateV1 {
                keys: vec![],
                states: vec![AggStateV1::Avg { sum, count }],
            }],
        });
        if valid {
            assert_eq!(result.validate(), Ok(()));
        } else {
            assert_eq!(result.validate(), Err(ValidationError::InvalidAverageState));
        }
    }
}

#[test]
fn task_validation_rejects_unsafe_locations() {
    for root in [
        "s3://bucket/t/../u",
        "s3://bucket/t%2F",
        "s3://bucket/t%3F",
        "s3://bucket/t%23",
        "s3://bucket/t//",
    ] {
        let mut t = task();
        t.table.root_uri = root.into();
        assert!(t.validate().is_err(), "{root}");
    }
    for path in ["../x", "x%3F", "x%23", "s3://other/table/x"] {
        let mut t = task();
        t.files[0].path = path.into();
        assert!(t.validate().is_err(), "{path}");
    }
    let mut t = task();
    t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
        storage_type: DvStorageTypeV1::AbsolutePath,
        path_or_inline_dv: "dv.bin".into(),
        offset: None,
        size_in_bytes: 1,
        cardinality: 1,
    });
    assert!(t.validate().is_err());
}

#[test]
fn task_validation_checks_each_file_and_deletion_vector_with_typed_errors() {
    use axon_scan_task::location::LocationError;
    let mut t = task();
    t.table.root_uri = "s3://bucket/t%2F".into();
    assert!(matches!(
        t.validate(),
        Err(ValidationError::InvalidTableRoot(LocationError::Invalid(_)))
    ));
    let mut t = task();
    let mut second = t.files[0].clone();
    second.path = "s3://other/table/file".into();
    t.files.push(second);
    assert_eq!(
        t.validate(),
        Err(ValidationError::InvalidFileLocation(
            "s3://other/table/file".into(),
            LocationError::CrossStore
        ))
    );
    let mut t = task();
    let mut second = t.files[0].clone();
    second.deletion_vector = Some(DeletionVectorDescriptorV1 {
        storage_type: DvStorageTypeV1::Uuid,
        path_or_inline_dv: "a%3FvBn[lx{q8@P<9BNH/isA".into(),
        offset: None,
        size_in_bytes: 1,
        cardinality: 1,
    });
    second.path = "second.parquet".into();
    t.files.push(second);
    let error = t.validate().unwrap_err();
    assert!(matches!(
        &error,
        ValidationError::InvalidDeletionVectorLocation {
            file,
            dv,
            error: LocationError::Invalid(_),
        } if file == "second.parquet" && dv == "a%3FvBn[lx{q8@P<9BNH/isA"
    ));
    // The message names both the vector and the data file it belongs to.
    let message = error.to_string();
    assert!(
        message.contains("a%3FvBn[lx{q8@P<9BNH/isA") && message.contains("second.parquet"),
        "{message}"
    );
}

#[test]
fn task_validation_accepts_single_slash_file_uris() {
    let mut t = task();
    t.table.root_uri = "file:///tmp/t/".into();
    t.files[0].path = "file:/tmp/t/x.parquet".into();
    t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
        storage_type: DvStorageTypeV1::AbsolutePath,
        path_or_inline_dv: "file:/tmp/t/dv.bin".into(),
        offset: None,
        size_in_bytes: 1,
        cardinality: 1,
    });
    assert_eq!(t.validate(), Ok(()));
    t.files[0].path = "file:/other/x".into();
    assert_eq!(
        t.validate(),
        Err(ValidationError::InvalidFileLocation(
            "file:/other/x".into(),
            axon_scan_task::location::LocationError::OutsideRoot
        ))
    );
}

/// `non_finite_partitions` is omitted when empty, so a task without non-finite partition values
/// serializes byte for byte as before the field existed (the fixture predates it).
#[test]
fn tasks_without_non_finite_partitions_are_byte_identical() {
    let task = task();
    assert!(task.files[0].non_finite_partitions.is_empty());
    assert_eq!(serde_json::to_string(&task).unwrap(), PLAIN.trim_end());
    assert!(!PLAIN.contains("non_finite_partitions"));
}

#[test]
fn non_finite_partitions_round_trip_and_are_validated() {
    let mut task = task();
    task.files[0].partition_values = [
        ("p".to_string(), Some("NaN".to_string())),
        ("q".to_string(), Some("-Infinity".to_string())),
        ("r".to_string(), None),
    ]
    .into();
    task.files[0].non_finite_partitions = vec!["p".into(), "q".into()];
    task.validate().unwrap();
    let json = serde_json::to_string(&task).unwrap();
    assert!(
        json.contains(r#""non_finite_partitions":["p","q"]"#),
        "{json}"
    );
    assert_eq!(ScanTaskV1::from_json(&json).unwrap(), task);
    // Sorted, unique, and each a partition column with a raw value.
    for listed in [&["q", "p"][..], &["p", "p"], &["x"], &["r"]] {
        let mut bad = task.clone();
        bad.files[0].non_finite_partitions = listed.iter().map(|s| s.to_string()).collect();
        assert!(
            matches!(
                bad.validate(),
                Err(ValidationError::InvalidNonFinitePartition { .. })
            ),
            "{listed:?}"
        );
    }
}
