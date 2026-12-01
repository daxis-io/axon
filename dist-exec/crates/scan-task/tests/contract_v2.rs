use axon_scan_task::*;
use serde_json::{json, Value};

const TASK: &str = include_str!("fixtures/v2-partitioned.json");
const RESULT: &str = include_str!("fixtures/v2-partitioned-result.json");
const PLAIN_V1: &str = include_str!("fixtures/plain.json");

fn task() -> ScanTaskV2 {
    ScanTaskV2::from_json(TASK).unwrap()
}
fn result() -> LeafResultV2 {
    LeafResultV2::from_json(RESULT).unwrap()
}

#[test]
fn v2_fixtures_round_trip_and_validate() {
    let t = task();
    t.validate().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(TASK).unwrap(),
        serde_json::to_value(&t).unwrap()
    );
    assert_eq!(
        t.output_partitioning,
        Some(OutputPartitioningV2 {
            num_partitions: 8,
            hash: KeyHashV2::AxonKeyHashV1
        })
    );
    assert_eq!(KeyHashV2::AxonKeyHashV1.name(), KEY_HASH_V1);
    let r = result();
    r.validate().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(RESULT).unwrap(),
        serde_json::to_value(&r).unwrap()
    );
    assert_eq!(
        r,
        LeafResultV2::from_json(&serde_json::to_string(&r).unwrap()).unwrap()
    );
}

#[test]
fn version_dispatch_keeps_v1_frozen() {
    // The version-agnostic readers dispatch; each typed reader accepts exactly its version.
    assert!(matches!(ScanTask::from_json(PLAIN_V1), Ok(ScanTask::V1(_))));
    assert!(matches!(ScanTask::from_json(TASK), Ok(ScanTask::V2(_))));
    assert!(matches!(
        ScanTaskV1::from_json(TASK),
        Err(DecodeError::UnsupportedVersion(2))
    ));
    assert!(matches!(
        ScanTaskV2::from_json(PLAIN_V1),
        Err(DecodeError::UnsupportedVersion(1))
    ));
    assert!(matches!(
        LeafResult::from_json(RESULT),
        Ok(LeafResult::V2(_))
    ));
    assert!(matches!(
        LeafResultV1::from_json(RESULT),
        Err(DecodeError::UnsupportedVersion(2))
    ));
    for version in [0, 3, 99] {
        let mut v: Value = serde_json::from_str(TASK).unwrap();
        v["contract_version"] = json!(version);
        assert!(matches!(
            ScanTask::from_json(&v.to_string()),
            Err(DecodeError::UnsupportedVersion(n)) if n == version
        ));
    }
    // A version 1 document carrying a version 2 field is still rejected by the V1 reader.
    let mut v: Value = serde_json::from_str(PLAIN_V1).unwrap();
    v["output_partitioning"] = json!(null);
    assert!(ScanTaskV1::from_json(&v.to_string()).is_err());
    assert!(ScanTask::from_json(&v.to_string()).is_err());
    let mut v: Value = serde_json::from_str(PLAIN_V1).unwrap();
    v["aggregate"] =
        json!({"group_by":[],"aggs":[{"func":"CountDistinct","column":"x","alias":"d"}]});
    assert!(ScanTaskV1::from_json(&v.to_string()).is_err());
    // Serializing through the wrapper yields the inner JSON.
    let wrapped = ScanTask::V2(task());
    assert_eq!(
        serde_json::to_value(&wrapped).unwrap(),
        serde_json::from_str::<Value>(TASK).unwrap()
    );
    assert_eq!(wrapped.contract_version(), 2);
    assert_eq!(wrapped.task_id(), "t");
    assert_eq!(wrapped.output_partitioning().unwrap().num_partitions, 8);
}

#[test]
fn v2_unknown_missing_and_hash_fields_fail_closed() {
    let base: Value = serde_json::from_str(TASK).unwrap();
    let mut v = base.clone();
    v["output_partitioning"]["hash"] = json!("murmur3");
    assert!(ScanTaskV2::from_json(&v.to_string()).is_err());
    let mut v = base.clone();
    v["output_partitioning"]["extra"] = json!(1);
    assert!(ScanTaskV2::from_json(&v.to_string()).is_err());
    let mut v = base.clone();
    v.as_object_mut().unwrap().remove("output_partitioning");
    assert!(ScanTaskV2::from_json(&v.to_string()).is_err());
    let mut v = base.clone();
    v["limits"]
        .as_object_mut()
        .unwrap()
        .remove("max_distinct_values");
    assert!(ScanTaskV2::from_json(&v.to_string()).is_err());
    let mut v = base.clone();
    v["aggregate"]["aggs"][1]
        .as_object_mut()
        .unwrap()
        .remove("column");
    assert!(ScanTaskV2::from_json(&v.to_string()).is_err());
    let mut v = base;
    v["output_partitioning"] = json!(null);
    assert!(ScanTaskV2::from_json(&v.to_string())
        .unwrap()
        .validate()
        .is_ok());
    let mut r: Value = serde_json::from_str(RESULT).unwrap();
    r["outcome"]["Ok"]["PartitionedAggregates"]["partitions"][0]["extra"] = json!(1);
    assert!(LeafResultV2::from_json(&r.to_string()).is_err());
}

#[test]
fn v2_task_validation_rules() {
    let mut t = task();
    t.limits.max_distinct_values = 0;
    assert_eq!(t.validate(), Err(ValidationError::InvalidLimits));
    for n in [0, 4097, u32::MAX] {
        let mut t = task();
        t.output_partitioning.as_mut().unwrap().num_partitions = n;
        assert_eq!(t.validate(), Err(ValidationError::InvalidPartitionCount(n)));
    }
    for n in [1, 4096] {
        let mut t = task();
        t.output_partitioning.as_mut().unwrap().num_partitions = n;
        assert_eq!(t.validate(), Ok(()));
    }
    let mut t = task();
    t.aggregate = None;
    assert_eq!(
        t.validate(),
        Err(ValidationError::PartitioningWithoutAggregate)
    );
    let mut t = task();
    t.aggregate.as_mut().unwrap().aggs[1].column = None;
    assert_eq!(
        t.validate(),
        Err(ValidationError::InvalidAggregateColumn("d".into()))
    );
    let mut t = task();
    t.aggregate.as_mut().unwrap().aggs[1].column = Some("missing".into());
    assert_eq!(
        t.validate(),
        Err(ValidationError::ColumnNotProjected("missing".into()))
    );
    let mut t = task();
    t.contract_version = 1;
    assert_eq!(t.validate(), Err(ValidationError::UnsupportedVersion(1)));
    let mut t = task();
    t.files.clear();
    assert_eq!(t.validate(), Err(ValidationError::EmptyFiles));
    let mut t = task();
    t.files[0].path = "s3://other/x".into();
    assert!(matches!(
        t.validate(),
        Err(ValidationError::InvalidFileLocation(..))
    ));
}

fn partitioned(groups: Vec<(u32, Vec<GroupStateV2>)>, n: u32) -> LeafResultV2 {
    let mut r = result();
    r.outcome = Ok(LeafPayloadV2::PartitionedAggregates {
        num_partitions: n,
        partitions: groups
            .into_iter()
            .map(|(partition, groups)| PartitionV2 { partition, groups })
            .collect(),
    });
    r
}

fn group(key: &str, states: Vec<AggStateV2>) -> GroupStateV2 {
    GroupStateV2 {
        keys: vec![ScalarV1::Utf8(key.into())],
        states,
    }
}

#[test]
fn partitioned_payload_rules() {
    // "a" hashes to partition 1 of 8 (see the golden vectors).
    let a = || group("a", vec![AggStateV2::Count(1)]);
    assert!(partitioned(vec![(1, vec![a()])], 8).validate().is_ok());
    assert_eq!(
        partitioned(vec![(2, vec![a()])], 8).validate(),
        Err(ValidationError::GroupInWrongPartition {
            partition: 2,
            expected: 1
        })
    );
    assert_eq!(
        partitioned(vec![(8, vec![a()])], 8).validate(),
        Err(ValidationError::InvalidPartition(8))
    );
    assert_eq!(
        partitioned(vec![(1, vec![a()]), (1, vec![a()])], 8).validate(),
        Err(ValidationError::InvalidPartition(1))
    );
    assert_eq!(
        partitioned(vec![(1, vec![])], 8).validate(),
        Err(ValidationError::EmptyPartition(1))
    );
    assert_eq!(
        partitioned(vec![], 0).validate(),
        Err(ValidationError::InvalidPartitionCount(0))
    );
    assert_eq!(
        partitioned(vec![], 4097).validate(),
        Err(ValidationError::InvalidPartitionCount(4097))
    );
    assert!(partitioned(vec![], 1).validate().is_ok());
}

fn distinct(values: Vec<ScalarV1>) -> Result<(), ValidationError> {
    let mut r = result();
    r.outcome = Ok(LeafPayloadV2::PartialAggregates {
        groups: vec![GroupStateV2 {
            keys: vec![],
            states: vec![AggStateV2::CountDistinct { values }],
        }],
    });
    r.validate()
}

#[test]
fn distinct_sets_are_canonical_sorted_and_typed() {
    use ScalarV1::*;
    assert_eq!(distinct(vec![]), Ok(()));
    // Int64 encodes little-endian, so 256 (00 01) sorts before 1 (01 00).
    assert_eq!(distinct(vec![Int64(256), Int64(1)]), Ok(()));
    assert!(distinct(vec![Int64(1), Int64(256)]).is_err());
    assert!(distinct(vec![Int64(1), Int64(1)]).is_err());
    assert!(distinct(vec![Null]).is_err());
    assert!(distinct(vec![Float64(-0.0)]).is_err());
    assert!(distinct(vec![Float64(f64::from_bits(0xFFF8_0000_0000_0000))]).is_err());
    assert_eq!(distinct(vec![Float64(0.0), Float64(f64::NAN)]), Ok(()));
    assert!(distinct(vec![Int64(1), Utf8("x".into())]).is_err());
    let d = |p| Decimal128 {
        value: "1".into(),
        precision: p,
        scale: 0,
    };
    assert!(distinct(vec![d(10), d(11)]).is_err());
    assert_eq!(distinct(vec![Utf8("a".into()), Utf8("b".into())]), Ok(()));
    assert!(distinct(vec![Binary("?".into())]).is_err());
    assert!(distinct(vec![Decimal128 {
        value: "001".into(),
        precision: 3,
        scale: 0
    }])
    .is_err());
    let t = |tz: Option<&str>| TimestampMicros {
        value: 1,
        tz: tz.map(Into::into),
    };
    assert!(distinct(vec![t(None), t(Some("UTC"))]).is_err());
}

#[test]
fn decimal256_sums_validate_digits_and_shape() {
    let sum = |value: &str, precision, scale| SumValueV2::Decimal256 {
        value: value.into(),
        precision,
        scale,
    };
    let max76 = "9".repeat(76);
    let neg76 = format!("-{max76}");
    for valid in [
        sum("0", 76, 0),
        sum(&max76, 76, 2),
        sum(&neg76, 76, 76),
        sum("-5", 1, 0),
    ] {
        assert_eq!(valid.validate(), Ok(()), "{valid:?}");
    }
    for invalid in [
        sum(&"9".repeat(77), 76, 0),
        sum("1", 77, 0),
        sum("1", 0, 0),
        sum("1", 5, -1),
        sum("1", 5, 6),
        sum("-0", 5, 0),
        sum("+1", 5, 0),
        sum("01", 5, 0),
        sum("", 5, 0),
        sum("-", 5, 0),
        sum("1e3", 5, 0),
        sum("123456", 5, 0),
    ] {
        assert_eq!(
            invalid.validate(),
            Err(ValidationError::InvalidDecimal),
            "{invalid:?}"
        );
    }
    let mut r = result();
    r.outcome = Ok(LeafPayloadV2::PartialAggregates {
        groups: vec![GroupStateV2 {
            keys: vec![],
            states: vec![AggStateV2::Avg {
                sum: Some(sum("1", 76, 0)),
                count: 0,
            }],
        }],
    });
    assert_eq!(r.validate(), Err(ValidationError::InvalidAverageState));
    r.outcome = Ok(LeafPayloadV2::PartialAggregates {
        groups: vec![GroupStateV2 {
            keys: vec![],
            states: vec![AggStateV2::Min(Some(ScalarV1::Null))],
        }],
    });
    assert_eq!(r.validate(), Err(ValidationError::NullAggregateState));
}

#[test]
fn conversions_between_versions() {
    let v1 = PartialAggSpecV1 {
        group_by: vec!["g".into()],
        aggs: vec![AggSpecV1 {
            func: AggFuncV1::Avg,
            column: Some("x".into()),
            alias: "a".into(),
        }],
    };
    let v2 = PartialAggSpecV2::from(v1.clone());
    assert!(!v2.requires_v2());
    // The shared spec shape serializes identically, so V1 identities stay stable.
    assert_eq!(
        serde_json::to_string(&v1).unwrap(),
        serde_json::to_string(&v2).unwrap()
    );
    assert_eq!(PartialAggSpecV1::try_from(v2.clone()).unwrap(), v1);
    let mut distinct = v2;
    distinct.aggs.push(AggSpecV2 {
        func: AggFuncV2::CountDistinct,
        column: Some("x".into()),
        alias: "d".into(),
    });
    assert!(distinct.requires_v2());
    assert!(PartialAggSpecV1::try_from(distinct).is_err());
    let group = GroupStateV1 {
        keys: vec![ScalarV1::Int64(1)],
        states: vec![
            AggStateV1::Count(2),
            AggStateV1::Sum(Some(ScalarV1::Int64(3))),
            AggStateV1::Avg {
                sum: None,
                count: 0,
            },
        ],
    };
    let up = GroupStateV2::try_from(group.clone()).unwrap();
    assert_eq!(GroupStateV1::try_from(up).unwrap(), group);
    assert!(GroupStateV2::try_from(GroupStateV1 {
        keys: vec![],
        states: vec![AggStateV1::Sum(Some(ScalarV1::Utf8("x".into())))],
    })
    .is_err());
    assert!(AggStateV1::try_from(AggStateV2::CountDistinct { values: vec![] }).is_err());
    assert!(
        AggStateV1::try_from(AggStateV2::Sum(Some(SumValueV2::Decimal256 {
            value: "1".into(),
            precision: 76,
            scale: 0
        })))
        .is_err()
    );
    let limits = TaskLimitsV2::from_v1(
        &TaskLimitsV1 {
            max_buffered_bytes: 1,
            max_groups: 2,
            max_output_bytes: 3,
            deadline_ms: 4,
        },
        5,
    );
    assert_eq!(limits.max_distinct_values, 5);
    assert_eq!(limits.to_v1().deadline_ms, 4);
    assert!(LeafPayloadV1::try_from(result().outcome.unwrap()).is_err());
}
