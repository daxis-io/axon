//! Contract version 3 additions for remote partitioned reducers: the aggregate-state exchange
//! sink, the `axon-agg-state-v1` codec and the `FinalAggregate` operator.
//!
//! The fixtures in `tests/fixtures/v3/` are canonical: decoding gives the built value and
//! encoding reproduces the fixture byte for byte. Regenerate deliberately with
//! `BLESS_V3_GOLDENS=1 cargo test -p axon-scan-task --test contract_v3_reduce` and review the
//! diff. The version 1, version 2 and earlier version 3 fixtures are untouched (their own tests
//! still compare them byte for byte).
use axon_scan_task::key_hash::cmp_canonical_keys;
use axon_scan_task::v3::agg_state::{encode_part, inspect_part, AggStatePartDecoder};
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
                        v.sort_by(axon_scan_task::key_hash::cmp_canonical_values);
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

/// A one-column spec: `GROUP BY k` with `COUNT(DISTINCT v)`, `MIN(v)` and `SUM(v)` over a
/// column `v` of type `t` (MIN and SUM only when `t` is numeric).
fn typed_spec(key: AggInputTypeV3, t: AggInputTypeV3, numeric: bool) -> AggStateSpecV3 {
    let mut aggs = vec![AggSpecV2 {
        func: AggFuncV2::CountDistinct,
        column: Some("v".into()),
        alias: "d".into(),
    }];
    if numeric {
        aggs.push(AggSpecV2 {
            func: AggFuncV2::Min,
            column: Some("v".into()),
            alias: "m".into(),
        });
        aggs.push(AggSpecV2 {
            func: AggFuncV2::Sum,
            column: Some("v".into()),
            alias: "s".into(),
        });
    }
    AggStateSpecV3 {
        aggregate: PartialAggSpecV2 {
            group_by: vec!["k".into()],
            aggs,
        },
        input_fields: vec![
            AggInputFieldV3 {
                name: "k".into(),
                nullable: true,
                data_type: key,
            },
            AggInputFieldV3 {
                name: "v".into(),
                nullable: true,
                data_type: t,
            },
        ],
    }
}

/// Decodes one group of `spec` in partition `partition_of(keys, 1)` = 0 of 1.
fn decode_one(spec: &AggStateSpecV3, group: GroupStateV2) -> Result<GroupStateV2, AggStateError> {
    let bytes = encode_part(
        &AggStatePartHeaderV1::new(&spec.fingerprint(), 0, 1),
        std::slice::from_ref(&group),
    )
    .unwrap();
    let mut decoder = AggStatePartDecoder::new(&bytes, spec, 0, 1)?;
    let decoded = decoder.next_group()?.expect("one group");
    assert!(decoder.next_group()?.is_none());
    Ok(decoded)
}

fn sorted(mut values: Vec<ScalarV1>) -> Vec<ScalarV1> {
    values.sort_by(axon_scan_task::key_hash::cmp_canonical_values);
    values
}

#[test]
fn every_distinct_member_fits_the_fingerprinted_input_type() {
    let int = AggInputTypeV3::Int64;
    let distinct = |values: Vec<ScalarV1>| AggStateV2::CountDistinct {
        values: sorted(values),
    };
    // Int8: the 256 values of the type decode; a 257th member out of range is corrupt, wherever
    // it sorts.
    let spec = typed_spec(int.clone(), AggInputTypeV3::Int8, false);
    let in_range: Vec<ScalarV1> = (-128..=127).map(ScalarV1::Int64).collect();
    let group = |values| GroupStateV2 {
        keys: vec![ScalarV1::Int64(1)],
        states: vec![distinct(values)],
    };
    decode_one(&spec, group(in_range.clone())).unwrap();
    for bad in [128i64, -129, 256, 257] {
        let mut values = in_range.clone();
        values.push(ScalarV1::Int64(bad));
        assert!(
            matches!(
                decode_one(&spec, group(values)),
                Err(AggStateError::Shape { .. })
            ),
            "Int8 member {bad}"
        );
    }
    // Every other type: one in-range member decodes, one out-of-type member is corrupt.
    let dec = |value: &str, precision: u8, scale: i8| ScalarV1::Decimal128 {
        value: value.into(),
        precision,
        scale,
    };
    let ts = |tz: Option<&str>| ScalarV1::TimestampMicros {
        value: 1,
        tz: tz.map(str::to_string),
    };
    let cases: Vec<(AggInputTypeV3, ScalarV1, ScalarV1)> = vec![
        (
            AggInputTypeV3::Int16,
            ScalarV1::Int64(-32_768),
            ScalarV1::Int64(32_768),
        ),
        (
            AggInputTypeV3::Int32,
            ScalarV1::Int64(i32::MAX.into()),
            ScalarV1::Int64(1 << 31),
        ),
        (
            AggInputTypeV3::Int64,
            ScalarV1::Int64(i64::MIN),
            ScalarV1::Float64(1.0),
        ),
        (
            AggInputTypeV3::Float32,
            ScalarV1::Float64(0.5),
            ScalarV1::Float64(0.1),
        ),
        (
            AggInputTypeV3::Float64,
            ScalarV1::Float64(0.1),
            ScalarV1::Int64(1),
        ),
        (
            AggInputTypeV3::Boolean,
            ScalarV1::Boolean(true),
            ScalarV1::Int64(1),
        ),
        (
            AggInputTypeV3::Date32,
            ScalarV1::Date32(3),
            ScalarV1::Int64(3),
        ),
        (
            AggInputTypeV3::Utf8,
            ScalarV1::Utf8("a".into()),
            ScalarV1::Binary("YQ==".into()),
        ),
        (
            AggInputTypeV3::Binary,
            ScalarV1::Binary("YQ==".into()),
            ScalarV1::Utf8("a".into()),
        ),
        (
            AggInputTypeV3::Decimal128 {
                precision: 10,
                scale: 2,
            },
            dec("123", 10, 2),
            dec("123", 10, 3),
        ),
        (
            AggInputTypeV3::Decimal128 {
                precision: 10,
                scale: 2,
            },
            dec("123", 10, 2),
            dec("123", 11, 2),
        ),
        (
            AggInputTypeV3::TimestampMicros {
                tz: Some("UTC".into()),
            },
            ts(Some("UTC")),
            ts(None),
        ),
    ];
    for (t, good, bad) in cases {
        let spec = typed_spec(int.clone(), t.clone(), false);
        decode_one(&spec, group(vec![good.clone()])).unwrap_or_else(|e| panic!("{t:?}: {e}"));
        assert!(
            matches!(
                decode_one(&spec, group(vec![good, bad.clone()])),
                Err(AggStateError::Shape { .. })
            ),
            "{t:?} member {bad:?}"
        );
    }
    // Keys, MIN/MAX values and sums fit too.
    let spec = typed_spec(AggInputTypeV3::Int8, AggInputTypeV3::Int16, true);
    let numeric = |key: i64, min: i64, sum: SumValueV2| GroupStateV2 {
        keys: vec![ScalarV1::Int64(key)],
        states: vec![
            distinct(vec![ScalarV1::Int64(min)]),
            AggStateV2::Min(Some(ScalarV1::Int64(min))),
            AggStateV2::Sum(Some(sum)),
        ],
    };
    decode_one(&spec, numeric(127, 5, SumValueV2::Int64(1 << 40))).unwrap();
    for bad in [
        numeric(128, 5, SumValueV2::Int64(5)),
        numeric(1, 40_000, SumValueV2::Int64(5)),
        numeric(1, 5, SumValueV2::Float64(5.0)),
    ] {
        assert!(matches!(
            decode_one(&spec, bad),
            Err(AggStateError::Shape { .. })
        ));
    }
    let spec = typed_spec(
        int.clone(),
        AggInputTypeV3::Decimal128 {
            precision: 30,
            scale: 2,
        },
        true,
    );
    let decimal_sum = |precision| GroupStateV2 {
        keys: vec![ScalarV1::Int64(1)],
        states: vec![
            distinct(vec![dec("1", 30, 2)]),
            AggStateV2::Min(Some(dec("1", 30, 2))),
            AggStateV2::Sum(Some(SumValueV2::Decimal128 {
                value: "1".into(),
                precision,
                scale: 2,
            })),
        ],
    };
    decode_one(&spec, decimal_sum(38)).unwrap();
    assert!(decode_one(&spec, decimal_sum(30)).is_err());
}

#[test]
fn float_keys_have_exactly_one_accepted_encoding() {
    let spec = typed_spec(AggInputTypeV3::Float64, AggInputTypeV3::Int64, false);
    let group = |key: f64| GroupStateV2 {
        keys: vec![ScalarV1::Float64(key)],
        states: vec![AggStateV2::CountDistinct {
            values: vec![ScalarV1::Int64(1)],
        }],
    };
    decode_one(&spec, group(0.0)).unwrap();
    decode_one(&spec, group(f64::NAN)).unwrap();
    // `-0.0` is the same group as `0.0`: only the canonical spelling is accepted.
    let err = decode_one(&spec, group(-0.0)).unwrap_err();
    assert!(matches!(err, AggStateError::Shape { .. }), "{err}");
    // A NaN has one spelling ("NaN"), whatever its payload.
    let negative_nan = f64::from_bits(0xFFF8_0000_0000_0001);
    let decoded = decode_one(&spec, group(negative_nan)).unwrap();
    assert!(matches!(decoded.keys[0], ScalarV1::Float64(v) if v.is_nan()));
    // Float32 keys too.
    let spec = typed_spec(AggInputTypeV3::Float32, AggInputTypeV3::Int64, false);
    decode_one(&spec, group(0.5)).unwrap();
    assert!(decode_one(&spec, group(-0.0)).is_err());
    assert!(
        decode_one(&spec, group(0.1)).is_err(),
        "not a Float32 value"
    );
}

#[test]
fn aggregate_state_sinks_are_refused_outside_an_aggregate_scan() {
    // A RunPartition (Noop, or any operator) never writes aggregate states.
    let mut noop = final_aggregate_task();
    if let TaskKindV3::RunPartition { operator, sink, .. } = &mut noop.task {
        *operator = OperatorSpecV3::Noop;
        sink.output = OutputKindV3::AggregateStateExchange;
    }
    assert!(matches!(
        noop.validate(),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    let mut reducer = final_aggregate_task();
    if let TaskKindV3::RunPartition { sink, .. } = &mut reducer.task {
        sink.output = OutputKindV3::AggregateStateExchange;
    }
    assert!(reducer.validate().is_err());
    // A row scan (no aggregate) with a state sink.
    let mut rows = state_scan_task();
    if let TaskKindV3::ScanToObjects { scan, .. } = &mut rows.task {
        scan.aggregate = None;
        scan.output_partitioning = None;
    }
    assert!(matches!(
        rows.validate(),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
}

#[test]
fn count_only_columns_are_fingerprinted_and_read_only_by_count() {
    let digest = |c: char| c.to_string().repeat(64);
    let list = AggInputTypeV3::CountOnly {
        canonical_type_sha256: digest('a'),
    };
    let spec = |func: AggFuncV2, group_by: Vec<String>| AggStateSpecV3 {
        aggregate: PartialAggSpecV2 {
            group_by,
            aggs: vec![AggSpecV2 {
                func,
                column: Some("l".into()),
                alias: "c".into(),
            }],
        },
        input_fields: vec![AggInputFieldV3 {
            name: "l".into(),
            nullable: true,
            data_type: list.clone(),
        }],
    };
    spec(AggFuncV2::Count, vec![]).validate().unwrap();
    for func in [AggFuncV2::Min, AggFuncV2::CountDistinct, AggFuncV2::Sum] {
        assert!(spec(func, vec![]).validate().is_err(), "{func:?}");
    }
    assert!(spec(AggFuncV2::Count, vec!["l".into()]).validate().is_err());
    // The type is carried as a fixed-size SHA-256, whatever its width; anything else is invalid.
    for bad in [
        String::new(),
        "A".repeat(64),
        "a".repeat(63),
        "a".repeat(5000),
    ] {
        let mut s = spec(AggFuncV2::Count, vec![]);
        s.input_fields[0].data_type = AggInputTypeV3::CountOnly {
            canonical_type_sha256: bad,
        };
        assert!(s.validate().is_err());
    }
    // The type's digest is fingerprinted.
    let mut other = spec(AggFuncV2::Count, vec![]);
    other.input_fields[0].data_type = AggInputTypeV3::CountOnly {
        canonical_type_sha256: digest('b'),
    };
    assert_ne!(
        other.fingerprint(),
        spec(AggFuncV2::Count, vec![]).fingerprint()
    );
    // A COUNT state decodes; nothing else references the column's values.
    let s = spec(AggFuncV2::Count, vec![]);
    decode_one(
        &s,
        GroupStateV2 {
            keys: vec![],
            states: vec![AggStateV2::Count(2)],
        },
    )
    .unwrap();
}

#[test]
fn a_null_key_needs_a_nullable_key_column() {
    for nullable in [true, false] {
        let mut spec = typed_spec(AggInputTypeV3::Int8, AggInputTypeV3::Int64, false);
        spec.input_fields[0].nullable = nullable;
        let group = |key: ScalarV1| GroupStateV2 {
            keys: vec![key],
            states: vec![AggStateV2::CountDistinct {
                values: vec![ScalarV1::Int64(1)],
            }],
        };
        decode_one(&spec, group(ScalarV1::Int64(-128))).unwrap();
        let null = decode_one(&spec, group(ScalarV1::Null));
        if nullable {
            null.unwrap();
        } else {
            // An INT8 NOT NULL key column never yields a NULL group: corrupt at decode.
            assert!(
                matches!(null, Err(AggStateError::Shape { ref reason, .. }) if reason.contains("NOT NULL")),
                "{null:?}"
            );
        }
    }
}
