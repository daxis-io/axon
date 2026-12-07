//! Contract version 3 additions for broadcast joins and skew controls (Milestone 3 PR 5): the
//! `BroadcastExchange` sink (the row exchange codec with single routing), the `BroadcastJoin`
//! operator (a broadcast build joined with one fused probe scan) and the `HashJoinProbeSplit`
//! operator (one probe share of a hot hash partition).
//!
//! The fixtures in `tests/fixtures/v3/` are canonical: decoding gives the built value and
//! encoding reproduces the fixture byte for byte. Regenerate deliberately with
//! `BLESS_V3_GOLDENS=1 cargo test -p axon-scan-task --test contract_v3_broadcast` and review the
//! diff. Every earlier fixture is untouched (their own tests round-trip them byte for byte).
use axon_scan_task::v3::*;
use axon_scan_task::*;
use serde::Serialize;

const PLAN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const OUT_SCHEMA: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
const ROOT: &str = "r2://exchange/axon/";
/// The pinned fingerprint of [`dimension_spec`] (single routing): a change to the canonical
/// text breaks it.
const DIMENSION_FINGERPRINT: &str =
    "1ccd6e7cba12364b342f01c8ac4dd05bcf424db9c98a7bfe5326c32e318e1f5b";

fn root() -> OutputRootV3 {
    OutputRootV3::parse(ROOT).unwrap()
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

fn routing(num_partitions: u32) -> RowRoutingV3 {
    RowRoutingV3 {
        version: ROW_ROUTING_VERSION_V1,
        hash: KeyHashV2::AxonKeyHashV1,
        key_types: vec![JoinKeyTypeV3::Int64],
        num_partitions,
    }
}

/// The fact side: `orders(customer bigint, amount decimal(12,2))` keyed on `customer`.
fn fact_spec(num_partitions: u32) -> RowExchangeSpecV3 {
    RowExchangeSpecV3 {
        fields: vec![
            field("customer", RowTypeV3::Int64),
            field(
                "amount",
                RowTypeV3::Decimal128 {
                    precision: 12,
                    scale: 2,
                },
            ),
        ],
        key_columns: vec!["customer".into()],
        routing: routing(num_partitions),
    }
}

/// The dimension: `customers(id int, name string)` keyed on `id`.
fn dimension_spec(num_partitions: u32) -> RowExchangeSpecV3 {
    RowExchangeSpecV3 {
        fields: vec![
            field("id", RowTypeV3::Int32),
            field("name", RowTypeV3::Utf8),
        ],
        key_columns: vec!["id".into()],
        routing: routing(num_partitions),
    }
}

fn join_spec(num_partitions: u32) -> HashJoinSpecV3 {
    HashJoinSpecV3 {
        join_type: JoinTypeV3::Inner,
        left: fact_spec(num_partitions),
        right: dimension_spec(num_partitions),
        build_side: JoinSideV3::Right,
        output_names: ["customer", "amount", "id", "name"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
    }
}

fn scan(table: &str, task: &str, projection: &[&str]) -> ScanTaskV2 {
    ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: "exec-1".into(),
        task_id: task.into(),
        attempt: 1,
        table: TableRefV1 {
            root_uri: format!("s3://bucket/{table}"),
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
        projection: projection.iter().map(|s| s.to_string()).collect(),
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
    }
}

/// A dimension scan task writing the broadcast build.
fn broadcast_exchange_task() -> TaskEnvelopeV3 {
    let spec = dimension_spec(1);
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("broadcast", "d-0"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan("customers", "d-0", &["id", "name"])),
            sink: SinkSpecV3 {
                output: OutputKindV3::BroadcastExchange,
                output_root: ROOT.into(),
                partitioning: spec.partitioning(),
                schema_fingerprint: spec.fingerprint(),
                part_target_bytes: 4 << 20,
                limits: SinkLimitsV3 {
                    max_parts: 1000,
                    max_open_partitions: 64,
                    max_bytes: 1 << 30,
                },
            },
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

fn broadcast_limits() -> BroadcastJoinLimitsV3 {
    BroadcastJoinLimitsV3 {
        max_part_bytes: 64 << 20,
        max_build_bytes: 64 << 20,
        max_pool_bytes: 512 << 20,
        batch_rows: 8192,
        max_output_rows: 1 << 32,
        max_output_bytes: 64 << 30,
        max_buffered_bytes: 256 << 20,
    }
}

/// One fused probe scan of the fact table joined with the whole broadcast build.
fn broadcast_join_task() -> TaskEnvelopeV3 {
    let spec = join_spec(1);
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("join", "o-7"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::RunPartition {
            inputs: vec![SealedInputRefV3 {
                port: 1,
                input_root: ROOT.into(),
                stage_id: "broadcast".into(),
                partition: 0,
                schema_fingerprint: spec.right.fingerprint(),
                seal: seal("broadcast"),
            }],
            output_partition: None,
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: ROOT.into(),
                partitioning: PartitioningSpecV3::single(),
                schema_fingerprint: OUT_SCHEMA.into(),
                part_target_bytes: 32 << 20,
                limits: SinkLimitsV3 {
                    max_parts: 1000,
                    max_open_partitions: 1,
                    max_bytes: 1 << 30,
                },
            },
            operator: OperatorSpecV3::BroadcastJoin {
                spec: Box::new(spec),
                probe: Box::new(scan("orders", "o-7", &["customer", "amount"])),
                limits: broadcast_limits(),
            },
        },
    }
}

fn hash_limits() -> HashJoinLimitsV3 {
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

/// Sub-task 2 of 4 of hot partition 3 of an 8-partition hash join.
fn probe_split_task() -> TaskEnvelopeV3 {
    let spec = join_spec(8);
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("join", "join-00003-s02"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::RunPartition {
            inputs: vec![
                SealedInputRefV3 {
                    port: 0,
                    input_root: ROOT.into(),
                    stage_id: "left".into(),
                    partition: 3,
                    schema_fingerprint: spec.left.fingerprint(),
                    seal: seal("left"),
                },
                SealedInputRefV3 {
                    port: 1,
                    input_root: ROOT.into(),
                    stage_id: "right".into(),
                    partition: 3,
                    schema_fingerprint: spec.right.fingerprint(),
                    seal: seal("right"),
                },
            ],
            output_partition: Some(3),
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: ROOT.into(),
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
            operator: OperatorSpecV3::HashJoinProbeSplit {
                spec: Box::new(spec),
                partition: 3,
                split: ProbeSplitV3 { index: 2, count: 4 },
                limits: hash_limits(),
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
        "task-scan-to-objects-broadcast-exchange",
        &broadcast_exchange_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "task-run-partition-broadcast-join",
        &broadcast_join_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "task-run-partition-hash-join-probe-split",
        &probe_split_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    assert_eq!(dimension_spec(1).fingerprint(), DIMENSION_FINGERPRINT);
    // The broadcast exchange writes the unchanged row-exchange codec.
    assert_eq!(
        OutputKindV3::BroadcastExchange.codec(),
        PartCodecV3::RowExchangeV1
    );
}

fn with(task: &TaskEnvelopeV3, f: impl FnOnce(&mut TaskEnvelopeV3)) -> TaskEnvelopeV3 {
    let mut task = task.clone();
    f(&mut task);
    task
}

fn sink_of(task: &mut TaskEnvelopeV3) -> &mut SinkSpecV3 {
    match &mut task.task {
        TaskKindV3::ScanToObjects { sink, .. } | TaskKindV3::RunPartition { sink, .. } => sink,
    }
}

#[test]
fn broadcast_exchange_sinks_have_single_routing_and_rows() {
    let task = broadcast_exchange_task();
    task.validate().unwrap();
    // Hash-partitioned into exactly one partition; never Single, Columns or P > 1.
    for scheme in [
        PartitionSchemeV3::Single,
        PartitionSchemeV3::Columns {
            columns: vec!["id".into()],
        },
        dimension_spec(2).partitioning().scheme,
    ] {
        let bad = with(&task, |t| sink_of(t).partitioning.scheme = scheme.clone());
        assert!(
            matches!(bad.validate(), Err(ValidationErrorV3::InvalidSink(_))),
            "{scheme:?}"
        );
    }
    // Rows only.
    let bad = with(&task, |t| {
        if let TaskKindV3::ScanToObjects { scan, .. } = &mut t.task {
            scan.aggregate = Some(PartialAggSpecV2 {
                group_by: vec!["id".into()],
                aggs: vec![],
            });
        }
    });
    assert!(bad.validate().is_err());
    // A key column must be projected.
    let bad = with(&task, |t| {
        if let TaskKindV3::ScanToObjects { scan, .. } = &mut t.task {
            scan.projection = vec!["name".into()];
        }
    });
    assert!(matches!(
        bad.validate(),
        Err(ValidationErrorV3::ColumnNotProjected(_))
    ));
    // A RunPartition never writes a broadcast build.
    let bad = with(&broadcast_join_task(), |t| {
        let sink = sink_of(t);
        sink.output = OutputKindV3::BroadcastExchange;
    });
    assert!(matches!(
        bad.validate(),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
}

fn operator(task: &mut TaskEnvelopeV3) -> &mut OperatorSpecV3 {
    match &mut task.task {
        TaskKindV3::RunPartition { operator, .. } => operator,
        _ => unreachable!(),
    }
}

fn inputs(task: &mut TaskEnvelopeV3) -> &mut Vec<SealedInputRefV3> {
    match &mut task.task {
        TaskKindV3::RunPartition { inputs, .. } => inputs,
        _ => unreachable!(),
    }
}

fn probe(task: &mut TaskEnvelopeV3) -> &mut ScanTaskV2 {
    match operator(task) {
        OperatorSpecV3::BroadcastJoin { probe, .. } => probe,
        _ => unreachable!(),
    }
}

#[test]
fn broadcast_join_operator_rules() {
    let task = broadcast_join_task();
    task.validate().unwrap();
    let refused = |bad: TaskEnvelopeV3| {
        let result = bad.validate();
        assert!(result.is_err(), "{:?}", bad.task);
        result.unwrap_err()
    };
    // The specs route to one partition.
    refused(with(&task, |t| {
        if let OperatorSpecV3::BroadcastJoin { spec, .. } = operator(t) {
            **spec = join_spec(8);
        }
    }));
    // Exactly one input: the broadcast build on the build side's port, partition 0, with the
    // build side's fingerprint.
    refused(with(&task, |t| inputs(t)[0].port = 0));
    refused(with(&task, |t| inputs(t)[0].partition = 1));
    refused(with(&task, |t| {
        inputs(t)[0].schema_fingerprint = fact_spec(1).fingerprint()
    }));
    refused(with(&task, |t| {
        let mut second = inputs(t)[0].clone();
        second.port = 0;
        second.stage_id = "other".into();
        second.seal = seal("other");
        inputs(t).push(second);
    }));
    // The probe scan is bound to the task's identity.
    assert!(matches!(
        refused(with(&task, |t| probe(t).task_id = "o-8".into())),
        ValidationErrorV3::IdentityMismatch(_)
    ));
    assert!(matches!(
        refused(with(&task, |t| probe(t).attempt = 2)),
        ValidationErrorV3::IdentityMismatch(_)
    ));
    assert!(matches!(
        refused(with(&task, |t| probe(t).query_id = "exec-2".into())),
        ValidationErrorV3::IdentityMismatch(_)
    ));
    // A row scan that projects its key, of a table the output does not overlap.
    refused(with(&task, |t| {
        probe(t).aggregate = Some(PartialAggSpecV2 {
            group_by: vec![],
            aggs: vec![],
        })
    }));
    assert!(matches!(
        refused(with(&task, |t| probe(t).projection = vec!["amount".into()])),
        ValidationErrorV3::ColumnNotProjected(_)
    ));
    assert!(matches!(
        refused(with(&task, |t| {
            probe(t).table.root_uri = "r2://exchange/axon/orders".into()
        })),
        ValidationErrorV3::OutputRootOverlapsTable { .. }
    ));
    refused(with(&task, |t| probe(t).files[0].row_groups.clear()));
    // No fixed output partition; Parquet with single partitioning.
    refused(with(&task, |t| {
        if let TaskKindV3::RunPartition {
            output_partition, ..
        } = &mut t.task
        {
            *output_partition = Some(0);
        }
    }));
    refused(with(&task, |t| {
        sink_of(t).partitioning = join_spec(1).left.partitioning()
    }));
    refused(with(&task, |t| {
        sink_of(t).output = OutputKindV3::RowExchange
    }));
    // Every limit positive, batch rows in range.
    refused(with(&task, |t| {
        if let OperatorSpecV3::BroadcastJoin { limits, .. } = operator(t) {
            limits.max_build_bytes = 0;
        }
    }));
    refused(with(&task, |t| {
        if let OperatorSpecV3::BroadcastJoin { limits, .. } = operator(t) {
            limits.batch_rows = 1 << 17;
        }
    }));
}

#[test]
fn probe_split_operator_rules() {
    let task = probe_split_task();
    task.validate().unwrap();
    let split = |index, count| {
        with(&task, |t| {
            if let OperatorSpecV3::HashJoinProbeSplit { split, .. } = operator(t) {
                *split = ProbeSplitV3 { index, count };
            }
        })
    };
    split(0, 2).validate().unwrap();
    split(15, 16).validate().unwrap();
    assert_eq!(MAX_PROBE_SPLITS_V3, 16);
    // More than 16 sub-tasks of one partition is invalid, whatever the index.
    for (index, count) in [(0, 0), (0, 1), (2, 2), (0, 17), (16, 17), (63, 64)] {
        assert!(split(index, count).validate().is_err(), "{index}/{count}");
    }
    // Otherwise the `HashJoin` rules: both inputs of the partition, the output partition.
    assert!(with(&task, |t| inputs(t)[1].partition = 4)
        .validate()
        .is_err());
    assert!(with(&task, |t| {
        if let TaskKindV3::RunPartition {
            output_partition, ..
        } = &mut t.task
        {
            *output_partition = Some(4);
        }
    })
    .validate()
    .is_err());
    // Ownership: every probe part number belongs to exactly one sub-task.
    for ordinal in 0..100u64 {
        let owners = (0..4)
            .filter(|i| {
                ProbeSplitV3 {
                    index: *i,
                    count: 4,
                }
                .owns(ordinal)
            })
            .count();
        assert_eq!(owners, 1);
    }
}
