//! Contract version 3 additions for remote partitioned reducers: the aggregate-state exchange
//! sink, the `axon-agg-state-v1` codec and the `FinalAggregate` operator.
//!
//! The fixtures in `tests/fixtures/v3/` are canonical: decoding gives the built value and
//! encoding reproduces the fixture byte for byte. Regenerate deliberately with
//! `BLESS_V3_GOLDENS=1 cargo test -p axon-scan-task --test contract_v3_reduce` and review the
//! diff. The version 1, version 2 and earlier version 3 fixtures are untouched (their own tests
//! still compare them byte for byte).
use axon_scan_task::key_hash::cmp_canonical_keys;
use axon_scan_task::v3::agg_state::{
    encode_part, inspect_part, AggStatePartDecoder, MAX_AGG_INPUT_FIELDS_V3,
};
use axon_scan_task::v3::keys::*;
use axon_scan_task::v3::*;
use axon_scan_task::*;
use serde::Serialize;

const PLAN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const OUT_SCHEMA: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
const V2_TASK: &str = include_str!("fixtures/v2-partitioned.json");
/// The pinned fingerprint of [`state_spec`]: a change to the canonical text breaks it.
const STATE_FINGERPRINT: &str = "18b2aa639d42ca9ef5bb71df0b81207817ef70255b75569297e605295859b02b";

fn root() -> OutputRootV3 {
    OutputRootV3::parse("r2://exchange/axon/").unwrap()
}

fn identity(stage: &str, task: &str) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: "exec-1".into(),
        plan_digest: PLAN.into(),
        stage_id: stage.into(),
        task_id: task.into(),
        fence: 1,
        invocation_id: "inv-a".into(),
    }
}

fn hash8() -> PartitioningSpecV3 {
    PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["g".into()],
            num_partitions: 8,
        },
    }
}

/// The aggregate of `fixtures/v2-partitioned.json` (`GROUP BY g`: `COUNT(*)`,
/// `COUNT(DISTINCT x)`, `AVG(x)`) over `g bigint`, `x decimal(30, 2)`.
fn state_spec() -> AggStateSpecV3 {
    let scan = ScanTaskV2::from_json(V2_TASK).unwrap();
    AggStateSpecV3 {
        aggregate: scan.aggregate.unwrap(),
        input_fields: vec![
            AggInputFieldV3 {
                name: "g".into(),
                nullable: true,
                data_type: AggInputTypeV3::Int64,
            },
            AggInputFieldV3 {
                name: "x".into(),
                nullable: true,
                data_type: AggInputTypeV3::Decimal128 {
                    precision: 30,
                    scale: 2,
                },
            },
        ],
    }
}

fn sink(output: OutputKindV3, fingerprint: &str) -> SinkSpecV3 {
    SinkSpecV3 {
        output,
        output_root: "r2://exchange/axon/".into(),
        partitioning: hash8(),
        schema_fingerprint: fingerprint.into(),
        part_target_bytes: 4 << 20,
        limits: SinkLimitsV3 {
            max_parts: 1000,
            max_open_partitions: 1,
            max_bytes: 1 << 30,
        },
    }
}

fn state_scan_task() -> TaskEnvelopeV3 {
    let mut scan = ScanTaskV2::from_json(V2_TASK).unwrap();
    scan.query_id = "exec-1".into();
    scan.task_id = "t".into();
    scan.attempt = 1;
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("partial", "t"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink: sink(
                OutputKindV3::AggregateStateExchange,
                &state_spec().fingerprint(),
            ),
        },
    }
}

fn final_aggregate_task() -> TaskEnvelopeV3 {
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("final", "reduce-00003"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::RunPartition {
            operator: OperatorSpecV3::FinalAggregate {
                spec: state_spec(),
                partition: 3,
                limits: FinalAggregateLimitsV3 {
                    max_groups: 1 << 20,
                    max_distinct_values: 1 << 22,
                    max_part_bytes: 64 << 20,
                    max_buffered_bytes: 256 << 20,
                },
            },
            inputs: vec![SealedInputRefV3 {
                port: 0,
                input_root: "r2://exchange/axon/".into(),
                stage_id: "partial".into(),
                partition: 3,
                schema_fingerprint: state_spec().fingerprint(),
                seal: ObjectRefV3 {
                    key: root().stage_seal("exec-1", "partial").unwrap().object_key,
                    bytes: 512,
                    checksum: ChecksumV3::sha256("c".repeat(64)),
                },
            }],
            output_partition: Some(3),
            sink: sink(OutputKindV3::ParquetExport, OUT_SCHEMA),
        },
    }
}

fn golden<T, E>(
    name: &str,
    value: &T,
    decode: fn(&str) -> Result<T, DecodeError>,
    validate: fn(&T) -> Result<(), E>,
) where
    T: Serialize + PartialEq + std::fmt::Debug,
    E: std::fmt::Debug,
{
    let path = format!(
        "{}/tests/fixtures/v3/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let encoded = serde_json::to_string(value).unwrap();
    if std::env::var_os("BLESS_V3_GOLDENS").is_some() {
        std::fs::write(&path, format!("{encoded}\n")).unwrap();
    }
    let fixture = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let fixture = fixture.strip_suffix('\n').unwrap_or(&fixture);
    assert_eq!(fixture, encoded, "{name}: encoding changed");
    let decoded = decode(fixture).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(&decoded, value, "{name}: decoding changed");
    validate(&decoded).unwrap_or_else(|e| panic!("{name}: {e:?}"));
}

/// Groups of [`state_spec`] whose keys hash to `partition` of `num_partitions`, sorted by
/// canonical key: a NULL key when it lands there, then integer keys.
fn groups(partition: u32, num_partitions: u32, n: usize) -> Vec<GroupStateV2> {
    let mut keys: Vec<ScalarV1> = std::iter::once(ScalarV1::Null)
        .chain((0..).map(ScalarV1::Int64))
        .filter(|k| partition_of(std::slice::from_ref(k), num_partitions) == partition)
        .take(n)
        .collect();
    keys.sort_by(|a, b| cmp_canonical_keys(std::slice::from_ref(a), std::slice::from_ref(b)));
    keys.into_iter()
        .enumerate()
        .map(|(i, key)| GroupStateV2 {
            keys: vec![key],
            states: vec![
                AggStateV2::Count(3 + i as u64),
                AggStateV2::CountDistinct {
                    values: {
                        let mut v = vec![
                            ScalarV1::Decimal128 {
                                value: "-12345678901234567890123456.78".replace('.', ""),
                                precision: 30,
                                scale: 2,
                            },
                            ScalarV1::Decimal128 {
                                value: format!("{}", 100 + i),
                                precision: 30,
                                scale: 2,
                            },
                        ];
                        v.sort_by(|a, b| axon_scan_task::key_hash::cmp_canonical_values(a, b));
                        v
                    },
                },
                AggStateV2::Avg {
                    sum: Some(SumValueV2::Decimal256 {
                        value: format!("-1234567890123456789012345678901234567890{i}"),
                        precision: 76,
                        scale: 2,
                    }),
                    count: 2,
                },
            ],
        })
        .collect()
}

#[test]
fn goldens_round_trip_byte_for_byte_and_validate() {
    golden(
        "task-scan-to-objects-agg-state",
        &state_scan_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "task-run-partition-final-aggregate",
        &final_aggregate_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    // The canonical fingerprint text is pinned.
    assert_eq!(state_spec().fingerprint(), STATE_FINGERPRINT);
}

#[test]
fn agg_state_part_golden_is_canonical() {
    let path = format!(
        "{}/tests/fixtures/v3/agg-state-part.aggstate",
        env!("CARGO_MANIFEST_DIR")
    );
    let header = AggStatePartHeaderV1::new(&state_spec().fingerprint(), 2, 4);
    let groups = groups(2, 4, 3);
    let encoded = encode_part(&header, &groups).unwrap();
    if std::env::var_os("BLESS_V3_GOLDENS").is_some() {
        std::fs::write(&path, &encoded).unwrap();
    }
    let fixture = std::fs::read(&path).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&fixture),
        String::from_utf8_lossy(&encoded),
        "encoding changed"
    );
    let spec = state_spec();
    let mut decoder = AggStatePartDecoder::new(&fixture, &spec, 2, 4).unwrap();
    assert_eq!(decoder.header(), &header);
    assert_eq!(decoder.groups(), 3);
    let mut decoded = Vec::new();
    while let Some(group) = decoder.next_group().unwrap() {
        decoded.push(group);
    }
    assert_eq!(decoded, groups);
    assert_eq!(inspect_part(&fixture).unwrap(), (header, 3));
}

#[test]
fn agg_state_parts_have_exactly_one_valid_encoding() {
    let spec = state_spec();
    let fp = spec.fingerprint();
    let header = AggStatePartHeaderV1::new(&fp, 2, 4);
    let good = encode_part(&header, &groups(2, 4, 3)).unwrap();
    let decode = |bytes: &[u8]| -> Result<Vec<GroupStateV2>, AggStateError> {
        let mut d = AggStatePartDecoder::new(bytes, &spec, 2, 4)?;
        let mut out = Vec::new();
        while let Some(g) = d.next_group()? {
            out.push(g);
        }
        Ok(out)
    };
    assert_eq!(decode(&good).unwrap().len(), 3);
    let text = String::from_utf8(good.clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    let join = |lines: &[&str]| format!("{}\n", lines.join("\n")).into_bytes();
    // Non-canonical whitespace in a group line.
    let spaced = lines[1].replacen(':', ": ", 1);
    assert!(matches!(
        decode(&join(&[lines[0], &spaced, lines[2], lines[3], lines[4]])),
        Err(AggStateError::NotCanonical { line: 2 })
    ));
    // Out of order (and so possibly duplicated) groups.
    assert!(matches!(
        decode(&join(&[lines[0], lines[2], lines[1], lines[3], lines[4]])),
        Err(AggStateError::Order { .. })
    ));
    assert!(matches!(
        decode(&join(&[lines[0], lines[1], lines[1], lines[3], lines[4]])),
        Err(AggStateError::Order { .. })
    ));
    // The trailer's count must be the group lines'.
    assert!(matches!(
        decode(&join(&[lines[0], lines[1], lines[2], lines[4]])),
        Err(AggStateError::Count {
            declared: 3,
            actual: 2
        })
    ));
    // Truncated, empty and headerless parts.
    assert!(decode(&good[..good.len() - 1]).is_err());
    assert!(decode(b"").is_err());
    assert!(decode(&join(&[lines[0], lines[4]])).is_err());
    assert!(matches!(
        decode(&join(&[
            lines[0], lines[1], "", lines[2], lines[3], lines[4]
        ])),
        Err(AggStateError::Malformed(_))
    ));
    // A group of another partition, or another shape, or invalid state.
    let other = encode_part(&AggStatePartHeaderV1::new(&fp, 2, 4), &groups(1, 4, 1)).unwrap();
    assert!(matches!(
        decode(&other),
        Err(AggStateError::WrongPartition {
            partition: 2,
            expected: 1,
            ..
        })
    ));
    let mut short = groups(2, 4, 1);
    short[0].states.pop();
    assert!(matches!(
        decode(&encode_part(&header, &short).unwrap()),
        Err(AggStateError::Shape { .. })
    ));
    let mut kind = groups(2, 4, 1);
    kind[0].states[0] = AggStateV2::Sum(None);
    assert!(matches!(
        decode(&encode_part(&header, &kind).unwrap()),
        Err(AggStateError::Shape { .. })
    ));
    let mut unsorted = groups(2, 4, 1);
    if let AggStateV2::CountDistinct { values } = &mut unsorted[0].states[1] {
        values.reverse();
    }
    assert!(matches!(
        decode(&encode_part(&header, &unsorted).unwrap()),
        Err(AggStateError::Shape { .. })
    ));
    // Another fingerprint, partition or codec.
    let foreign = encode_part(
        &AggStatePartHeaderV1::new(&"0".repeat(64), 2, 4),
        &groups(2, 4, 1),
    )
    .unwrap();
    assert!(matches!(
        decode(&foreign),
        Err(AggStateError::Mismatch {
            what: "schema fingerprint",
            ..
        })
    ));
    assert!(matches!(
        AggStatePartDecoder::new(&good, &spec, 2, 8).err(),
        Some(AggStateError::Mismatch {
            what: "partition",
            ..
        })
    ));
    let mut codec = header.clone();
    codec.codec = "axon-agg-state-v2".into();
    assert!(matches!(
        inspect_part(&encode_part(&codec, &groups(2, 4, 1)).unwrap()),
        Err(AggStateError::Mismatch { what: "codec", .. })
    ));
    let mut beyond = header.clone();
    beyond.partition = 4;
    assert!(inspect_part(&encode_part(&beyond, &groups(2, 4, 1)).unwrap()).is_err());
}

#[test]
fn agg_state_specs_validate() {
    state_spec().validate().unwrap();
    let with = |f: fn(&mut AggStateSpecV3)| {
        let mut s = state_spec();
        f(&mut s);
        s.validate()
    };
    // Input fields are exactly the aggregate's input columns, in canonical order.
    assert!(with(|s| s.input_fields.reverse()).is_err());
    assert!(with(|s| {
        s.input_fields.pop();
    })
    .is_err());
    assert!(with(|s| s.input_fields[0].name = "h".into()).is_err());
    assert!(with(|s| {
        s.input_fields[1].data_type = AggInputTypeV3::Decimal128 {
            precision: 39,
            scale: 2,
        }
    })
    .is_err());
    assert!(with(|s| {
        s.input_fields[1].data_type = AggInputTypeV3::Decimal128 {
            precision: 10,
            scale: 11,
        }
    })
    .is_err());
    assert!(with(|s| {
        s.input_fields[0].data_type = AggInputTypeV3::TimestampMicros {
            tz: Some(String::new()),
        }
    })
    .is_err());
    assert!(with(|s| s.aggregate.aggs[1].alias = "n".into()).is_err());
    assert!(with(|s| s.aggregate.aggs[0].column = Some("x".into())).is_err());
    assert!(with(|s| s.aggregate.group_by.push("g".into())).is_err());
    assert!(with(|s| {
        s.aggregate.group_by.clear();
        s.aggregate.aggs.clear();
        s.input_fields.clear();
    })
    .is_err());
    assert_eq!(
        AggStateSpecV3::input_columns(&state_spec().aggregate),
        vec!["g".to_string(), "x".to_string()]
    );
    assert!(MAX_AGG_INPUT_FIELDS_V3 >= 64);
    // Any change to the aggregate or an input type changes the fingerprint.
    let base = state_spec().fingerprint();
    let mut s = state_spec();
    s.input_fields[0].nullable = false;
    assert_ne!(s.fingerprint(), base);
    let mut s = state_spec();
    s.aggregate.aggs[2].alias = "avg".into();
    assert_ne!(s.fingerprint(), base);
}

#[test]
fn aggregate_state_sinks_need_an_aggregate_and_its_partitioning() {
    state_scan_task().validate().unwrap();
    fn scan(t: &mut TaskEnvelopeV3) -> (&mut ScanTaskV2, &mut SinkSpecV3) {
        match &mut t.task {
            TaskKindV3::ScanToObjects { scan, sink } => (scan, sink),
            _ => unreachable!(),
        }
    }
    let with = |f: fn(&mut TaskEnvelopeV3)| {
        let mut t = state_scan_task();
        f(&mut t);
        t.validate()
    };
    assert!(matches!(
        with(|t| {
            let (scan, _) = scan(t);
            scan.aggregate = None;
            scan.output_partitioning = None;
        }),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    // Unpartitioned aggregate: a single-partition sink only.
    assert!(matches!(
        with(|t| scan(t).0.output_partitioning = None),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    with(|t| {
        let (scan, sink) = scan(t);
        scan.output_partitioning = None;
        sink.partitioning = PartitioningSpecV3::single();
    })
    .unwrap();
    // Partitioned aggregate: the same hash partitioning in the sink.
    assert!(matches!(
        with(|t| scan(t).1.partitioning = PartitioningSpecV3::single()),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    // Codec and key derivation.
    assert_eq!(
        OutputKindV3::AggregateStateExchange.codec(),
        PartCodecV3::AggStateV1
    );
    let key = root()
        .part(&identity("partial", "t"), 5, 7, PartCodecV3::AggStateV1)
        .unwrap()
        .object_key;
    assert!(
        key.ends_with("/0000000005/00000000000000000007.aggstate"),
        "{key}"
    );
    let object = root()
        .classify("exec-1", "partial", &key)
        .expect("a canonical part key");
    assert!(matches!(
        object,
        StageObjectV3::Attempt {
            object: AttemptObjectV3::Part {
                partition: 5,
                sequence: 7,
                codec: PartCodecV3::AggStateV1
            },
            ..
        }
    ));
}

#[test]
fn final_aggregate_operator_rules() {
    final_aggregate_task().validate().unwrap();
    type Parts<'a> = (
        &'a mut OperatorSpecV3,
        &'a mut Vec<SealedInputRefV3>,
        &'a mut Option<u32>,
        &'a mut SinkSpecV3,
    );
    fn parts(t: &mut TaskEnvelopeV3) -> Parts<'_> {
        match &mut t.task {
            TaskKindV3::RunPartition {
                operator,
                inputs,
                output_partition,
                sink,
            } => (operator, inputs, output_partition, sink),
            _ => unreachable!(),
        }
    }
    fn op(t: &mut TaskEnvelopeV3) -> (&mut AggStateSpecV3, &mut u32, &mut FinalAggregateLimitsV3) {
        match parts(t).0 {
            OperatorSpecV3::FinalAggregate {
                spec,
                partition,
                limits,
            } => (spec, partition, limits),
            OperatorSpecV3::Noop => unreachable!(),
        }
    }
    let with = |f: fn(&mut TaskEnvelopeV3)| {
        let mut t = final_aggregate_task();
        f(&mut t);
        t.validate()
    };
    let operator = |r: Result<(), ValidationErrorV3>| {
        assert!(
            matches!(r, Err(ValidationErrorV3::InvalidOperator(_))),
            "{r:?}"
        )
    };
    // Inputs: port 0, the reducer's partition, the spec's fingerprint.
    operator(with(|t| parts(t).1[0].partition = 4));
    operator(with(|t| parts(t).1[0].port = 1));
    operator(with(|t| parts(t).1[0].schema_fingerprint = "a".repeat(64)));
    // The output partition is the reducer's.
    operator(with(|t| *parts(t).2 = Some(4)));
    operator(with(|t| *op(t).1 = 4));
    // Parquet output, hash-partitioned by the group keys.
    operator(with(|t| parts(t).3.output = OutputKindV3::ArrowIpcExchange));
    operator(with(|t| {
        if let PartitionSchemeV3::Hash { columns, .. } = &mut parts(t).3.partitioning.scheme {
            columns[0] = "x".into();
        }
    }));
    // (A single output partition is partition 0, so the generic rules refuse it first.)
    assert!(with(|t| parts(t).3.partitioning = PartitioningSpecV3::single()).is_err());
    operator(with(|t| op(t).2.max_groups = 0));
    operator(with(|t| op(t).2.max_part_bytes = 0));
    assert!(matches!(
        with(|t| op(t).0.input_fields.reverse()),
        Err(ValidationErrorV3::InvalidAggStateSpec(_))
    ));
    // A global aggregate writes a single partition.
    let mut global = final_aggregate_task();
    let spec = {
        let (spec, partition, _) = op(&mut global);
        spec.aggregate.group_by.clear();
        spec.input_fields.remove(0);
        *partition = 0;
        spec.clone()
    };
    let (_, inputs, output, sink) = parts(&mut global);
    inputs[0].partition = 0;
    inputs[0].schema_fingerprint = spec.fingerprint();
    *output = Some(0);
    sink.partitioning = PartitioningSpecV3::single();
    global.validate().unwrap();
    // The Noop placeholder keeps its rules (and its golden).
    let mut noop = final_aggregate_task();
    *parts(&mut noop).0 = OperatorSpecV3::Noop;
    noop.validate().unwrap();
    // Unknown operator fields are refused.
    let json = serde_json::to_string(&final_aggregate_task())
        .unwrap()
        .replace(
            "\"partition\":3,\"limits\"",
            "\"partition\":3,\"extra\":1,\"limits\"",
        );
    assert!(TaskEnvelopeV3::from_json(&json).is_err());
}
