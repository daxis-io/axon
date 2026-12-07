//! Contract version 3 additions for the hash exchange and the partitioned inner equijoin: the
//! row exchange sink, the `axon-row-exchange-v1` spec, header and fingerprint, and the
//! `HashJoin` operator.
//!
//! The fixtures in `tests/fixtures/v3/` are canonical: decoding gives the built value and
//! encoding reproduces the fixture byte for byte. Regenerate deliberately with
//! `BLESS_V3_GOLDENS=1 cargo test -p axon-scan-task --test contract_v3_join` and review the
//! diff. The exchange part itself (Arrow IPC bytes) is pinned by
//! `crates/scan-leaf/tests/row_exchange.rs` (`row-exchange-part.rows`), which has Arrow. The
//! version 1, version 2 and earlier version 3 fixtures are untouched.
use axon_scan_task::v3::*;
use axon_scan_task::*;
use serde::Serialize;

const PLAN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const OUT_SCHEMA: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
/// The pinned fingerprints of [`left_spec`] and [`right_spec`]: a change to the canonical text
/// breaks them.
const LEFT_FINGERPRINT: &str = "bb8c03202a227cfc5b4d3ec7e1efc052cc816001f59ab4081379e0eff670baaa";
const RIGHT_FINGERPRINT: &str = "f1f55675ff15bff6ddfad2871930f23cbfba34982a8c1b14eae3f89f4faadc98";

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

fn field(name: &str, data_type: RowTypeV3) -> RowFieldV3 {
    RowFieldV3 {
        name: name.into(),
        nullable: true,
        data_type,
    }
}

fn routing(key_types: Vec<JoinKeyTypeV3>) -> RowRoutingV3 {
    RowRoutingV3 {
        version: ROW_ROUTING_VERSION_V1,
        hash: KeyHashV2::AxonKeyHashV1,
        key_types,
        num_partitions: 8,
    }
}

/// `orders(customer bigint, region string, amount decimal(12,2))` keyed on
/// `(customer, region)`.
fn left_spec() -> RowExchangeSpecV3 {
    RowExchangeSpecV3 {
        fields: vec![
            field("customer", RowTypeV3::Int64),
            field("region", RowTypeV3::Utf8),
            field(
                "amount",
                RowTypeV3::Decimal128 {
                    precision: 12,
                    scale: 2,
                },
            ),
        ],
        key_columns: vec!["customer".into(), "region".into()],
        routing: routing(vec![JoinKeyTypeV3::Int64, JoinKeyTypeV3::Utf8]),
    }
}

/// `customers(id int, region string, name string)` keyed on `(id, region)`: an `int` key meets
/// the left `bigint` key (both coerce to `Int64`).
fn right_spec() -> RowExchangeSpecV3 {
    RowExchangeSpecV3 {
        fields: vec![
            field("id", RowTypeV3::Int32),
            field("region", RowTypeV3::Utf8),
            field("name", RowTypeV3::Utf8),
        ],
        key_columns: vec!["id".into(), "region".into()],
        routing: routing(vec![JoinKeyTypeV3::Int64, JoinKeyTypeV3::Utf8]),
    }
}

fn join_spec() -> HashJoinSpecV3 {
    HashJoinSpecV3 {
        join_type: JoinTypeV3::Inner,
        left: left_spec(),
        right: right_spec(),
        build_side: JoinSideV3::Right,
        output_names: ["customer", "region", "amount", "id", "c_region", "name"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
    }
}

fn limits() -> HashJoinLimitsV3 {
    HashJoinLimitsV3 {
        max_part_bytes: 64 << 20,
        max_build_bytes: 192 << 20,
        max_pool_bytes: 512 << 20,
        batch_rows: 8192,
        max_output_rows: 1 << 32,
        max_output_bytes: 64 << 30,
        max_buffered_bytes: 256 << 20,
    }
}

fn exchange_sink(spec: &RowExchangeSpecV3) -> SinkSpecV3 {
    SinkSpecV3 {
        output: OutputKindV3::RowExchange,
        output_root: "r2://exchange/axon/".into(),
        partitioning: spec.partitioning(),
        schema_fingerprint: spec.fingerprint(),
        part_target_bytes: 4 << 20,
        limits: SinkLimitsV3 {
            max_parts: 1000,
            max_open_partitions: 64,
            max_bytes: 1 << 30,
        },
    }
}

fn exchange_task() -> TaskEnvelopeV3 {
    let scan = ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "exec-1".into(),
        task_id: "t".into(),
        attempt: 1,
        table: TableRefV1 {
            root_uri: "s3://bucket/orders".into(),
            snapshot_version: 4,
            column_mapping_mode: ColumnMappingModeV1::None,
            reader_features: vec![],
        },
        physical_schema: serde_json::json!({}),
        logical_schema: serde_json::json!({}),
        physical_predicate: None,
        files: vec![FileTaskV1 {
            path: "part.parquet".into(),
            size: 100,
            modification_time: 1,
            num_records: Some(10),
            partition_values: Default::default(),
            deletion_vector: None,
            transform: None,
            row_groups: vec![RowGroupRefV1 {
                index: 0,
                first_row_index: 0,
                num_rows: 10,
            }],
            non_finite_partitions: Vec::new(),
        }],
        projection: vec!["customer".into(), "region".into(), "amount".into()],
        residual_filter: None,
        aggregate: None,
        output_partitioning: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 16 << 20,
            max_groups: 1,
            max_output_bytes: 1024,
            deadline_ms: 1000,
            max_distinct_values: 1,
        },
    };
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("left", "t"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink: exchange_sink(&left_spec()),
        },
    }
}

fn seal(stage: &str) -> ObjectRefV3 {
    ObjectRefV3 {
        key: root().stage_seal("exec-1", stage).unwrap().object_key,
        bytes: 512,
        checksum: ChecksumV3::sha256("c".repeat(64)),
    }
}

fn hash_join_task() -> TaskEnvelopeV3 {
    let spec = join_spec();
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("join", "join-00003"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::RunPartition {
            inputs: vec![
                SealedInputRefV3 {
                    port: 0,
                    input_root: "r2://exchange/axon/".into(),
                    stage_id: "left".into(),
                    partition: 3,
                    schema_fingerprint: spec.left.fingerprint(),
                    seal: seal("left"),
                },
                SealedInputRefV3 {
                    port: 1,
                    input_root: "r2://exchange/axon/".into(),
                    stage_id: "right".into(),
                    partition: 3,
                    schema_fingerprint: spec.right.fingerprint(),
                    seal: seal("right"),
                },
            ],
            output_partition: Some(3),
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: "r2://exchange/axon/".into(),
                partitioning: PartitioningSpecV3 {
                    version: PARTITIONING_VERSION_V3,
                    scheme: PartitionSchemeV3::Hash {
                        hash: KeyHashV2::AxonKeyHashV1,
                        columns: spec.output_key_columns(),
                        num_partitions: 8,
                    },
                },
                schema_fingerprint: OUT_SCHEMA.into(),
                part_target_bytes: 32 << 20,
                limits: SinkLimitsV3 {
                    max_parts: 1000,
                    max_open_partitions: 1,
                    max_bytes: 1 << 30,
                },
            },
            operator: OperatorSpecV3::HashJoin {
                spec: Box::new(spec),
                partition: 3,
                limits: limits(),
            },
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

#[test]
fn goldens_round_trip_byte_for_byte_and_validate() {
    golden(
        "task-scan-to-objects-row-exchange",
        &exchange_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "task-run-partition-hash-join",
        &hash_join_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    // The header of partition 3 of the left exchange, as a part's schema metadata holds it.
    let path = format!(
        "{}/tests/fixtures/v3/row-exchange-header.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let header = RowExchangeHeaderV1::new(&left_spec(), 3).to_json();
    if std::env::var_os("BLESS_V3_GOLDENS").is_some() {
        std::fs::write(&path, format!("{header}\n")).unwrap();
    }
    let fixture = std::fs::read_to_string(&path).unwrap();
    assert_eq!(fixture.strip_suffix('\n').unwrap(), header);
    assert_eq!(
        RowExchangeHeaderV1::from_json(&header).unwrap(),
        RowExchangeHeaderV1::new(&left_spec(), 3)
    );
    // The canonical fingerprint texts are pinned.
    assert_eq!(left_spec().fingerprint(), LEFT_FINGERPRINT);
    assert_eq!(right_spec().fingerprint(), RIGHT_FINGERPRINT);
}

#[test]
fn row_exchange_specs_validate_and_fingerprint_everything() {
    left_spec().validate().unwrap();
    right_spec().validate().unwrap();
    let with = |f: fn(&mut RowExchangeSpecV3)| {
        let mut s = left_spec();
        f(&mut s);
        s.validate()
    };
    let bad = |r: Result<(), ValidationErrorV3>| {
        assert!(
            matches!(
                r,
                Err(ValidationErrorV3::InvalidRowExchangeSpec(_)
                    | ValidationErrorV3::InvalidPartitionCount(_)
                    | ValidationErrorV3::InvalidAggStateSpec(_))
            ),
            "{r:?}"
        )
    };
    // Keys: each a field, one key type each, each type the coercion of its column's.
    bad(with(|s| s.key_columns[0] = "nope".into()));
    bad(with(|s| s.key_columns.push("amount".into())));
    bad(with(|s| s.routing.key_types.reverse()));
    bad(with(|s| {
        s.key_columns = vec!["amount".into()];
        s.routing.key_types = vec![JoinKeyTypeV3::Int64];
    }));
    bad(with(|s| {
        s.key_columns = vec!["region".into(), "region".into()]
    }));
    bad(with(|s| s.key_columns.clear()));
    // Fields: unique names, valid types, 1..=256 of them.
    bad(with(|s| s.fields[2].name = "customer".into()));
    bad(with(|s| s.fields[2].name = String::new()));
    bad(with(|s| {
        s.fields[2].data_type = RowTypeV3::Decimal128 {
            precision: 39,
            scale: 0,
        }
    }));
    // Routing: version 1, 1..=4096 partitions.
    bad(with(|s| s.routing.version = 2));
    bad(with(|s| s.routing.num_partitions = 0));
    bad(with(|s| s.routing.num_partitions = 4097));
    // Explicit key coercion: integers of every width are Int64, strings Utf8, nothing else.
    for (t, key) in [
        (RowTypeV3::Int8, Some(JoinKeyTypeV3::Int64)),
        (RowTypeV3::Int16, Some(JoinKeyTypeV3::Int64)),
        (RowTypeV3::Int32, Some(JoinKeyTypeV3::Int64)),
        (RowTypeV3::Int64, Some(JoinKeyTypeV3::Int64)),
        (RowTypeV3::Utf8, Some(JoinKeyTypeV3::Utf8)),
        (RowTypeV3::Float64, None),
        (RowTypeV3::Float32, None),
        (RowTypeV3::Boolean, None),
        (RowTypeV3::Date32, None),
        (RowTypeV3::Binary, None),
        (
            RowTypeV3::Decimal128 {
                precision: 10,
                scale: 2,
            },
            None,
        ),
        (RowTypeV3::TimestampMicros { tz: None }, None),
    ] {
        assert_eq!(JoinKeyTypeV3::coerce(&t), key, "{t:?}");
    }
    // Any change to a field, key or the routing changes the fingerprint.
    let base = left_spec().fingerprint();
    for f in [
        (|s: &mut RowExchangeSpecV3| s.fields[0].nullable = false) as fn(&mut RowExchangeSpecV3),
        |s| s.fields[2].name = "amt".into(),
        |s| s.routing.num_partitions = 16,
        |s| {
            s.key_columns.pop();
            s.routing.key_types.pop();
        },
    ] {
        let mut s = left_spec();
        f(&mut s);
        assert_ne!(s.fingerprint(), base);
    }
    // The partitioning is axon-key-hash-v1 over the key columns.
    assert_eq!(
        left_spec().partitioning().scheme,
        PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["customer".into(), "region".into()],
            num_partitions: 8,
        }
    );
}

#[test]
fn row_exchange_headers_are_canonical_and_checked() {
    let header = RowExchangeHeaderV1::new(&left_spec(), 3);
    let text = header.to_json();
    assert_eq!(RowExchangeHeaderV1::from_json(&text).unwrap(), header);
    // Not canonical (whitespace), another codec, a foreign fingerprint, a partition beyond P.
    assert!(RowExchangeHeaderV1::from_json(&text.replacen(':', ": ", 1)).is_err());
    let mut other = header.clone();
    other.codec = "axon-row-exchange-v2".into();
    assert!(RowExchangeHeaderV1::from_json(&other.to_json()).is_err());
    let mut other = header.clone();
    other.schema_fingerprint = "0".repeat(64);
    assert!(RowExchangeHeaderV1::from_json(&other.to_json()).is_err());
    let mut other = header.clone();
    other.partition = 8;
    assert!(RowExchangeHeaderV1::from_json(&other.to_json()).is_err());
    let mut other = header;
    other.spec.routing.version = 2;
    assert!(RowExchangeHeaderV1::from_json(&other.to_json()).is_err());
    // Unknown fields are refused.
    assert!(RowExchangeHeaderV1::from_json(&text.replacen('{', "{\"extra\":1,", 1)).is_err());
}

#[test]
fn row_exchange_sinks_need_rows_and_hash_partitioning() {
    exchange_task().validate().unwrap();
    fn parts(t: &mut TaskEnvelopeV3) -> (&mut ScanTaskV2, &mut SinkSpecV3) {
        match &mut t.task {
            TaskKindV3::ScanToObjects { scan, sink } => (scan, sink),
            _ => unreachable!(),
        }
    }
    let with = |f: fn(&mut TaskEnvelopeV3)| {
        let mut t = exchange_task();
        f(&mut t);
        t.validate()
    };
    assert!(matches!(
        with(|t| parts(t).1.partitioning = PartitioningSpecV3::single()),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    assert!(matches!(
        with(|t| {
            parts(t).0.aggregate = Some(PartialAggSpecV2 {
                group_by: vec!["customer".into(), "region".into()],
                aggs: vec![AggSpecV2 {
                    func: AggFuncV2::CountStar,
                    column: None,
                    alias: "n".into(),
                }],
            })
        }),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    // Key columns must be projected.
    assert!(matches!(
        with(|t| parts(t).0.projection.retain(|c| c != "region")),
        Err(ValidationErrorV3::ColumnNotProjected(_))
    ));
    // Codec and key derivation.
    assert_eq!(
        OutputKindV3::RowExchange.codec(),
        PartCodecV3::RowExchangeV1
    );
    let key = root()
        .part(&identity("left", "t"), 5, 7, PartCodecV3::RowExchangeV1)
        .unwrap()
        .object_key;
    assert!(
        key.ends_with("/0000000005/00000000000000000007.rows"),
        "{key}"
    );
    assert!(matches!(
        root().classify("exec-1", "left", &key),
        Some(StageObjectV3::Attempt {
            object: AttemptObjectV3::Part {
                partition: 5,
                sequence: 7,
                codec: PartCodecV3::RowExchangeV1
            },
            ..
        })
    ));
}

#[test]
fn hash_join_operator_rules() {
    hash_join_task().validate().unwrap();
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
    fn op(t: &mut TaskEnvelopeV3) -> (&mut HashJoinSpecV3, &mut u32, &mut HashJoinLimitsV3) {
        match parts(t).0 {
            OperatorSpecV3::HashJoin {
                spec,
                partition,
                limits,
            } => (spec, partition, limits),
            _ => unreachable!(),
        }
    }
    let with = |f: fn(&mut TaskEnvelopeV3)| {
        let mut t = hash_join_task();
        f(&mut t);
        t.validate()
    };
    let refused = |r: Result<(), ValidationErrorV3>| {
        assert!(
            matches!(r, Err(ValidationErrorV3::InvalidJoinOperator(_))),
            "{r:?}"
        )
    };
    // Inputs: exactly one left (port 0) and one right (port 1), the join's partition, each with
    // its side's fingerprint.
    refused(with(|t| {
        parts(t).1.pop();
    }));
    refused(with(|t| parts(t).1[1].port = 0));
    refused(with(|t| parts(t).1[1].port = 2));
    refused(with(|t| parts(t).1[0].partition = 4));
    refused(with(|t| {
        let fp = parts(t).1[1].schema_fingerprint.clone();
        parts(t).1[0].schema_fingerprint = fp;
    }));
    // The output partition is the join's; the partition is within the routing.
    refused(with(|t| *parts(t).2 = Some(4)));
    refused(with(|t| *op(t).1 = 4));
    assert!(with(|t| {
        *op(t).1 = 9;
        *parts(t).2 = Some(9);
    })
    .is_err());
    // Parquet output, hash-partitioned by the left keys' output names with the inputs' P.
    refused(with(|t| parts(t).3.output = OutputKindV3::RowExchange));
    refused(with(|t| {
        if let PartitionSchemeV3::Hash { columns, .. } = &mut parts(t).3.partitioning.scheme {
            columns.reverse();
        }
    }));
    refused(with(|t| {
        if let PartitionSchemeV3::Hash { num_partitions, .. } = &mut parts(t).3.partitioning.scheme
        {
            *num_partitions = 16;
        }
    }));
    // Both sides route identically (key types and partition count): a valid right spec keyed
    // on two strings does not meet a left spec keyed on a bigint and a string.
    refused(with(|t| {
        let right = &mut op(t).0.right;
        right.key_columns = vec!["name".into(), "region".into()];
        right.routing.key_types = vec![JoinKeyTypeV3::Utf8, JoinKeyTypeV3::Utf8];
    }));
    // An invalid side spec is refused as such.
    assert!(matches!(
        with(|t| op(t).0.right.routing.key_types[1] = JoinKeyTypeV3::Int64),
        Err(ValidationErrorV3::InvalidRowExchangeSpec(_))
    ));
    refused(with(|t| op(t).0.right.routing.num_partitions = 16));
    // Output names: one per left and right field, unique.
    refused(with(|t| {
        op(t).0.output_names.pop();
    }));
    refused(with(|t| op(t).0.output_names[4] = "region".into()));
    // Limits: positive, batch rows 1..=65536.
    refused(with(|t| op(t).2.max_pool_bytes = 0));
    refused(with(|t| op(t).2.max_output_rows = 0));
    refused(with(|t| op(t).2.batch_rows = 0));
    refused(with(|t| op(t).2.batch_rows = 1 << 17));
    // The Noop and FinalAggregate rules are unchanged; unknown operator fields are refused.
    let mut noop = hash_join_task();
    *parts(&mut noop).0 = OperatorSpecV3::Noop;
    noop.validate().unwrap();
    let json = serde_json::to_string(&hash_join_task()).unwrap().replace(
        "\"build_side\":\"Right\"",
        "\"build_side\":\"Right\",\"extra\":1",
    );
    assert!(TaskEnvelopeV3::from_json(&json).is_err());
    let json = serde_json::to_string(&hash_join_task())
        .unwrap()
        .replace("\"Inner\"", "\"LeftOuter\"");
    assert!(TaskEnvelopeV3::from_json(&json).is_err());
    // The output key columns are the left keys' output names.
    assert_eq!(
        join_spec().output_key_columns(),
        vec!["customer".to_string(), "region".to_string()]
    );
}
