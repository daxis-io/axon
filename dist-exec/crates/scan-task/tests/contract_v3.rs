//! Contract version 3: golden fixtures, version dispatch, validation and key derivation.
//!
//! The fixtures in `tests/fixtures/v3/` are the canonical JSON of the documents built below.
//! Decoding a fixture must give the built value and encoding the value must reproduce the
//! fixture byte for byte. Regenerate deliberately with `BLESS_V3_GOLDENS=1 cargo test -p
//! axon-scan-task --test contract_v3` and review the diff.
use axon_scan_task::v3::keys::*;
use axon_scan_task::v3::*;
use axon_scan_task::*;
use serde::Serialize;
use serde_json::{json, Value};

const PLAN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const SCHEMA: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
const V2_TASK: &str = include_str!("fixtures/v2-partitioned.json");
const PLAIN_V1: &str = include_str!("fixtures/plain.json");

fn sum(byte: char) -> ChecksumV3 {
    ChecksumV3::sha256(byte.to_string().repeat(64))
}

fn identity() -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: "exec-1".into(),
        plan_digest: PLAN.into(),
        stage_id: "scan".into(),
        task_id: "t".into(),
        fence: 1,
        invocation_id: "inv-a".into(),
    }
}

fn root() -> OutputRootV3 {
    OutputRootV3::parse("r2://exchange/axon/").unwrap()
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

fn sink(output: OutputKindV3, partitioning: PartitioningSpecV3) -> SinkSpecV3 {
    SinkSpecV3 {
        output,
        output_root: "r2://exchange/axon/".into(),
        partitioning,
        schema_fingerprint: SCHEMA.into(),
        part_target_bytes: 4 << 20,
        limits: SinkLimitsV3 {
            max_parts: 1000,
            max_open_partitions: 16,
            max_bytes: 1 << 30,
        },
    }
}

fn scan_task() -> TaskEnvelopeV3 {
    let mut scan = ScanTaskV2::from_json(V2_TASK).unwrap();
    scan.query_id = "exec-1".into();
    scan.attempt = 1;
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity(),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink: sink(OutputKindV3::ArrowIpcExchange, hash8()),
        },
    }
}

fn seal_ref(stage: &str) -> ObjectRefV3 {
    ObjectRefV3 {
        key: root().stage_seal("exec-1", stage).unwrap().object_key,
        bytes: 512,
        checksum: sum('c'),
    }
}

fn run_partition_task() -> TaskEnvelopeV3 {
    let mut identity = identity();
    identity.stage_id = "reduce".into();
    identity.task_id = "p3".into();
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity,
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::RunPartition {
            operator: OperatorSpecV3::Noop,
            inputs: vec![SealedInputRefV3 {
                port: 0,
                input_root: "r2://exchange/axon/".into(),
                stage_id: "scan".into(),
                partition: 3,
                schema_fingerprint: SCHEMA.into(),
                seal: seal_ref("scan"),
            }],
            output_partition: Some(3),
            sink: sink(OutputKindV3::ParquetExport, hash8()),
        },
    }
}

fn entry(partition: u32, sequence: u64) -> PartEntryV3 {
    PartEntryV3 {
        key: root()
            .part(
                &identity(),
                partition,
                sequence,
                PartCodecV3::ArrowIpcStream,
            )
            .unwrap()
            .object_key,
        partition,
        partition_values: None,
        sequence,
        codec: PartCodecV3::ArrowIpcStream,
        rows: 10,
        bytes: 100,
        checksum: sum('d'),
    }
}

fn receipt_ref() -> CompletionReceiptRefV3 {
    CompletionReceiptRefV3 {
        receipt: ObjectRefV3 {
            key: root().receipt(&identity()).unwrap().object_key,
            bytes: 700,
            checksum: sum('b'),
        },
        totals: ManifestTotalsV3 {
            parts: 2,
            rows: 20,
            bytes: 200,
            pages: 1,
        },
    }
}

fn result_ok() -> TaskResultV3 {
    TaskResultV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity(),
        outcome: Ok(TaskOutputV3::ObjectsWritten {
            receipt: receipt_ref(),
        }),
    }
}

fn result_err() -> TaskResultV3 {
    TaskResultV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity(),
        outcome: Err(LeafErrorV1 {
            kind: LeafErrorKindV1::LimitExceeded,
            message: "max_parts".into(),
        }),
    }
}

fn page() -> ManifestPageV3 {
    ManifestPageV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity(),
        page: 0,
        entries: vec![entry(3, 0), entry(5, 1)],
        next: None,
    }
}

fn receipt() -> CompletionReceiptV3 {
    CompletionReceiptV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity(),
        output: OutputKindV3::ArrowIpcExchange,
        schema_fingerprint: SCHEMA.into(),
        partitioning: hash8(),
        output_partition: None,
        totals: receipt_ref().totals,
        first_page: Some(ObjectRefV3 {
            key: root().manifest_page(&identity(), 0).unwrap().object_key,
            bytes: 640,
            checksum: sum('e'),
        }),
    }
}

fn stage_plan() -> StagePlanV3 {
    StagePlanV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: "exec-1".into(),
        plan_digest: PLAN.into(),
        stage_id: "scan".into(),
        output_root: "r2://exchange/axon/".into(),
        output: OutputKindV3::ArrowIpcExchange,
        schema_fingerprint: SCHEMA.into(),
        partitioning: hash8(),
        limits: SinkLimitsV3 {
            max_parts: 1000,
            max_open_partitions: 16,
            max_bytes: 1 << 30,
        },
        tasks: vec![planned("t", None), planned("empty", Some(5))],
    }
}

fn planned(task_id: &str, output_partition: Option<u32>) -> PlannedTaskV3 {
    PlannedTaskV3 {
        task_id: task_id.into(),
        output_partition,
    }
}

fn winner() -> StageWinnerV3 {
    StageWinnerV3 {
        task_id: "t".into(),
        fence: 1,
        invocation_id: "inv-a".into(),
        receipt: receipt_ref(),
    }
}

fn fence_record() -> TaskFenceRecordV3 {
    TaskFenceRecordV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: "exec-1".into(),
        plan_digest: PLAN.into(),
        stage_id: "scan".into(),
        task_id: "t".into(),
        deadline_at_ms: 1_800_000_000_000,
        fence: 1,
        grant_id: Some("coordinator-a:1700000000000:7".into()),
        lease_expires_at_ms: 1_700_000_060_000,
        max_lease_expires_at_ms: 1_700_000_060_000,
        winner: Some(winner()),
        closed: None,
    }
}

fn seal() -> StageSealV3 {
    let empty = {
        let mut id = identity();
        id.task_id = "empty".into();
        id.invocation_id = "inv-z".into();
        StageWinnerV3 {
            task_id: "empty".into(),
            fence: 1,
            invocation_id: "inv-z".into(),
            receipt: CompletionReceiptRefV3 {
                receipt: ObjectRefV3 {
                    key: root().receipt(&id).unwrap().object_key,
                    bytes: 400,
                    checksum: sum('f'),
                },
                totals: ManifestTotalsV3 {
                    parts: 0,
                    rows: 0,
                    bytes: 0,
                    pages: 0,
                },
            },
        }
    };
    StageSealV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: "exec-1".into(),
        plan_digest: PLAN.into(),
        stage_id: "scan".into(),
        output_root: "r2://exchange/axon/".into(),
        output: OutputKindV3::ArrowIpcExchange,
        schema_fingerprint: SCHEMA.into(),
        partitioning: hash8(),
        winners: vec![winner(), empty],
        totals: SealTotalsV3 {
            tasks: 2,
            parts: 2,
            rows: 20,
            bytes: 200,
        },
    }
}

fn execution(state: ExecutionStateV3) -> ExecutionRecordV3 {
    ExecutionRecordV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: "exec-1".into(),
        plan_digest: PLAN.into(),
        deadline_at_ms: 1_800_000_000_000,
        stages: vec!["scan".into()],
        state,
    }
}

fn stage_closed() -> StageClosedV3 {
    StageClosedV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: "exec-1".into(),
        plan_digest: PLAN.into(),
        stage_id: "reduce".into(),
        closure: ClosureV3::Cancelled,
    }
}

fn published() -> ExecutionRecordV3 {
    execution(ExecutionStateV3::Published {
        stage_id: "scan".into(),
        seal: seal_ref("scan"),
        at_ms: 1_700_000_100_000,
    })
}

/// Checks `value` against `tests/fixtures/v3/<name>.json` byte for byte, decodes the fixture
/// with `decode` and validates it.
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
        "task-scan-to-objects",
        &scan_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "task-run-partition",
        &run_partition_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "result-objects-written",
        &result_ok(),
        TaskResultV3::from_json,
        TaskResultV3::validate,
    );
    golden(
        "result-error",
        &result_err(),
        TaskResultV3::from_json,
        TaskResultV3::validate,
    );
    golden(
        "receipt",
        &receipt(),
        CompletionReceiptV3::from_json,
        CompletionReceiptV3::validate,
    );
    golden(
        "manifest-page",
        &page(),
        ManifestPageV3::from_json,
        ManifestPageV3::validate,
    );
    golden(
        "stage-plan",
        &stage_plan(),
        StagePlanV3::from_json,
        StagePlanV3::validate,
    );
    golden(
        "task-fence",
        &fence_record(),
        TaskFenceRecordV3::from_json,
        TaskFenceRecordV3::validate,
    );
    golden(
        "stage-seal",
        &seal(),
        StageSealV3::from_json,
        StageSealV3::validate,
    );
    golden(
        "stage-closed",
        &stage_closed(),
        StageClosedV3::from_json,
        StageClosedV3::validate,
    );
    golden(
        "execution-running",
        &execution(ExecutionStateV3::Running),
        ExecutionRecordV3::from_json,
        ExecutionRecordV3::validate,
    );
    golden(
        "execution-published",
        &published(),
        ExecutionRecordV3::from_json,
        ExecutionRecordV3::validate,
    );
    golden(
        "execution-cancelled",
        &execution(ExecutionStateV3::Cancelled {
            reason: "user".into(),
            at_ms: 1_700_000_100_000,
            fenced: true,
        }),
        ExecutionRecordV3::from_json,
        ExecutionRecordV3::validate,
    );
    // Cross-document checks the goldens are built to satisfy.
    result_ok().validate_for(&scan_task()).unwrap();
    receipt().validate_keys(&root()).unwrap();
    page().validate_against(&receipt(), &root()).unwrap();
}

#[test]
fn slash_scan_keeps_versions_1_and_2_only() {
    // `/scan` readers never accept version 3; the typed v3 readers accept nothing else.
    let task = serde_json::to_string(&scan_task()).unwrap();
    assert!(matches!(
        ScanTask::from_json(&task),
        Err(DecodeError::UnsupportedVersion(3))
    ));
    let result = serde_json::to_string(&result_ok()).unwrap();
    assert!(matches!(
        LeafResult::from_json(&result),
        Err(DecodeError::UnsupportedVersion(3))
    ));
    assert!(matches!(
        TaskEnvelopeV3::from_json(V2_TASK),
        Err(DecodeError::UnsupportedVersion(2))
    ));
    assert!(matches!(
        TaskEnvelopeV3::from_json(PLAIN_V1),
        Err(DecodeError::UnsupportedVersion(1))
    ));
    assert!(matches!(
        ScanTaskV2::from_json(V2_TASK),
        Ok(ScanTaskV2 {
            contract_version: 2,
            ..
        })
    ));
    let mut v: Value = serde_json::from_str(&task).unwrap();
    v["contract_version"] = json!(2);
    assert!(TaskEnvelopeV3::from_json(&v.to_string()).is_err());
}

#[test]
fn unknown_and_missing_fields_are_rejected() {
    let task = serde_json::to_value(scan_task()).unwrap();
    let mut extra = task.clone();
    extra["identity"]["attempt"] = json!(1);
    assert!(TaskEnvelopeV3::from_json(&extra.to_string()).is_err());
    let mut extra = task.clone();
    extra["task"]["ScanToObjects"]["sink"]["bucket"] = json!("other");
    assert!(TaskEnvelopeV3::from_json(&extra.to_string()).is_err());
    // A nullable field must be present.
    let mut page = serde_json::to_value(page()).unwrap();
    page.as_object_mut().unwrap().remove("next");
    assert!(ManifestPageV3::from_json(&page.to_string()).is_err());
    let mut receipt = serde_json::to_value(receipt()).unwrap();
    receipt.as_object_mut().unwrap().remove("first_page");
    assert!(CompletionReceiptV3::from_json(&receipt.to_string()).is_err());
    // Unknown checksum algorithms and partitioning hashes fail to decode.
    let mut r = serde_json::to_value(result_ok()).unwrap();
    r["outcome"]["Ok"]["ObjectsWritten"]["receipt"]["receipt"]["checksum"]["algorithm"] =
        json!("md5");
    assert!(TaskResultV3::from_json(&r.to_string()).is_err());
    let mut t = serde_json::to_value(scan_task()).unwrap();
    t["task"]["ScanToObjects"]["sink"]["partitioning"]["scheme"]["Hash"]["hash"] = json!("murmur3");
    assert!(TaskEnvelopeV3::from_json(&t.to_string()).is_err());
}

#[test]
fn identities_are_validated() {
    for (bad, field) in [
        ("", "execution_id"),
        ("a/b", "execution_id"),
        ("..", "execution_id"),
        (".", "execution_id"),
        ("_reserved", "execution_id"),
        ("a\u{7}b", "execution_id"),
        ("a?b", "execution_id"),
        ("a#b", "execution_id"),
        ("a\\b", "execution_id"),
    ] {
        let mut id = identity();
        id.execution_id = bad.into();
        assert!(
            matches!(id.validate(), Err(ValidationErrorV3::InvalidId { field: f, .. }) if f == field),
            "{bad:?}"
        );
    }
    let mut id = identity();
    id.task_id = "x".repeat(MAX_ID_BYTES_V3 + 1);
    assert!(id.validate().is_err());
    id.task_id = "x".repeat(MAX_ID_BYTES_V3);
    id.validate().unwrap();
    let mut id = identity();
    id.fence = 0;
    assert_eq!(id.validate(), Err(ValidationErrorV3::InvalidFence));
    let mut id = identity();
    id.plan_digest = PLAN.to_uppercase();
    assert_eq!(
        id.validate(),
        Err(ValidationErrorV3::InvalidDigest("plan_digest"))
    );
    // Spaces, percent signs, colons and unicode are valid identifiers (they are encoded).
    let mut id = identity();
    id.invocation_id = "re send:2 %41 é".into();
    id.validate().unwrap();
}

#[test]
fn scan_to_objects_rules() {
    let with = |f: fn(&mut TaskEnvelopeV3)| {
        let mut t = scan_task();
        f(&mut t);
        t.validate()
    };
    fn scan(t: &mut TaskEnvelopeV3) -> (&mut ScanTaskV2, &mut SinkSpecV3) {
        match &mut t.task {
            TaskKindV3::ScanToObjects { scan, sink } => (scan, sink),
            _ => unreachable!(),
        }
    }
    assert!(matches!(
        with(|t| scan(t).0.task_id = "other".into()),
        Err(ValidationErrorV3::IdentityMismatch(_))
    ));
    assert!(matches!(
        with(|t| scan(t).0.query_id = "other".into()),
        Err(ValidationErrorV3::IdentityMismatch(_))
    ));
    assert!(matches!(
        with(|t| t.identity.fence = 2),
        Err(ValidationErrorV3::IdentityMismatch(_))
    ));
    assert!(matches!(
        with(|t| scan(t).0.limits.max_groups = 0),
        Err(ValidationErrorV3::Scan(ValidationError::InvalidLimits))
    ));
    // The output root may not overlap the table root in either direction.
    assert!(matches!(
        with(|t| scan(t).1.output_root = "s3://bucket/table/out/".into()),
        Err(ValidationErrorV3::OutputRootOverlapsTable { .. })
    ));
    assert!(matches!(
        with(|t| scan(t).1.output_root = "s3://bucket/".into()),
        Err(ValidationErrorV3::OutputRootOverlapsTable { .. })
    ));
    with(|t| scan(t).1.output_root = "s3://bucket/table-out/".into()).unwrap();
    assert!(matches!(
        with(|t| scan(t).1.output_root = "r2://exchange/a/../b/".into()),
        Err(ValidationErrorV3::InvalidOutputRoot(_))
    ));
    assert!(matches!(
        with(|t| scan(t).1.output_root = "exchange/axon".into()),
        Err(ValidationErrorV3::InvalidOutputRoot(_))
    ));
    // A partitioned aggregate needs the same hash partitioning in its sink.
    assert!(matches!(
        with(|t| scan(t).1.partitioning = PartitioningSpecV3::single()),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    assert!(matches!(
        with(|t| {
            if let PartitionSchemeV3::Hash { num_partitions, .. } =
                &mut scan(t).1.partitioning.scheme
            {
                *num_partitions = 4;
            }
        }),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    assert!(matches!(
        with(|t| scan(t).1.output = OutputKindV3::ParquetExport),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    assert!(matches!(
        with(|t| {
            scan(t).0.output_partitioning = None;
            scan(t).1.partitioning.scheme = PartitionSchemeV3::Columns {
                columns: vec!["x".into()],
            };
        }),
        Err(ValidationErrorV3::ColumnNotProjected(c)) if c == "x"
    ));
    assert!(matches!(
        with(|t| scan(t).1.partitioning.version = 2),
        Err(ValidationErrorV3::UnsupportedPartitioningVersion(2))
    ));
    assert!(matches!(
        with(|t| scan(t).1.part_target_bytes = 0),
        Err(ValidationErrorV3::InvalidSinkLimits)
    ));
    assert!(matches!(
        with(|t| scan(t).1.part_target_bytes = (1 << 30) + 1),
        Err(ValidationErrorV3::InvalidSinkLimits)
    ));
    assert!(matches!(
        with(|t| scan(t).1.limits.max_open_partitions = 0),
        Err(ValidationErrorV3::InvalidSinkLimits)
    ));
    assert!(matches!(
        with(|t| t.deadline_at_ms = 0),
        Err(ValidationErrorV3::InvalidDeadline)
    ));
    // A row export with column partitioning over projected columns is valid.
    with(|t| {
        let (scan, sink) = scan(t);
        scan.aggregate = None;
        scan.output_partitioning = None;
        sink.output = OutputKindV3::ParquetExport;
        sink.partitioning.scheme = PartitionSchemeV3::Columns {
            columns: vec!["g".into()],
        };
    })
    .unwrap();
}

#[test]
fn run_partition_rules() {
    let with = |f: fn(&mut TaskEnvelopeV3)| {
        let mut t = run_partition_task();
        f(&mut t);
        t.validate()
    };
    fn parts(
        t: &mut TaskEnvelopeV3,
    ) -> (
        &mut Vec<SealedInputRefV3>,
        &mut Option<u32>,
        &mut SinkSpecV3,
    ) {
        match &mut t.task {
            TaskKindV3::RunPartition {
                inputs,
                output_partition,
                sink,
                ..
            } => (inputs, output_partition, sink),
            _ => unreachable!(),
        }
    }
    assert!(matches!(
        with(|t| parts(t).0.clear()),
        Err(ValidationErrorV3::InvalidInputCount(0))
    ));
    assert!(matches!(
        with(|t| {
            let input = parts(t).0[0].clone();
            parts(t).0.push(input);
        }),
        Err(ValidationErrorV3::DuplicateInput { .. })
    ));
    with(|t| {
        let mut input = parts(t).0[0].clone();
        input.port = 1;
        parts(t).0.push(input);
    })
    .unwrap();
    assert!(matches!(
        with(|t| t.identity.stage_id = "scan".into()),
        Err(ValidationErrorV3::SelfInput(_))
    ));
    // The seal key must be the derived seal key of the input stage, under the input root.
    assert!(matches!(
        with(|t| parts(t).0[0].seal.key = "axon/exec-1/other/_seal.json".into()),
        Err(ValidationErrorV3::KeyMismatch { what: "seal", .. })
    ));
    assert!(matches!(
        with(|t| parts(t).0[0].input_root = "r2://exchange/elsewhere/".into()),
        Err(ValidationErrorV3::KeyMismatch { what: "seal", .. })
    ));
    assert!(matches!(
        with(|t| *parts(t).1 = Some(8)),
        Err(ValidationErrorV3::InvalidPartition { partition: 8, .. })
    ));
    assert!(matches!(
        with(|t| {
            parts(t).2.partitioning.scheme = PartitionSchemeV3::Columns {
                columns: vec!["g".into()],
            }
        }),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
    with(|t| {
        *parts(t).1 = None;
        parts(t).2.partitioning = PartitioningSpecV3::single();
    })
    .unwrap();
}

#[test]
fn sink_roots_are_authorized_and_contained() {
    let task = scan_task();
    let sink = task.sink();
    sink.authorize(&OutputRootV3::parse("r2://exchange/").unwrap())
        .unwrap();
    sink.authorize(&OutputRootV3::parse("r2://exchange/axon").unwrap())
        .unwrap();
    for authorized in [
        "r2://exchange/axon/sub/",
        "r2://other/",
        "s3://exchange/",
        "r2://exchange/ax/",
    ] {
        assert!(
            matches!(
                sink.authorize(&OutputRootV3::parse(authorized).unwrap()),
                Err(ValidationErrorV3::OutputRootNotAuthorized { .. })
            ),
            "{authorized}"
        );
    }
}

#[test]
fn results_manifests_and_records_validate() {
    // A result's receipt must be at the derived key for its task.
    let mut r = result_ok();
    if let Ok(TaskOutputV3::ObjectsWritten { receipt }) = &mut r.outcome {
        receipt.receipt.key = "axon/exec-1/scan/t/elsewhere/_receipt.json".into();
    }
    assert!(matches!(
        r.validate_for(&scan_task()),
        Err(ValidationErrorV3::KeyMismatch {
            what: "receipt",
            ..
        })
    ));
    let mut r = result_ok();
    r.identity.invocation_id = "inv-b".into();
    assert!(matches!(
        r.validate_for(&scan_task()),
        Err(ValidationErrorV3::IdentityMismatch(_))
    ));
    // Totals: pages are zero exactly when parts are, hold 1..=1024 entries, parts have bytes.
    for (parts, rows, bytes, pages) in [
        (0, 0, 0, 1),
        (1, 1, 1, 0),
        (0, 5, 0, 0),
        (2048, 0, 4096, 1),
        (2, 0, 1, 1),
    ] {
        let t = ManifestTotalsV3 {
            parts,
            rows,
            bytes,
            pages,
        };
        assert!(t.validate().is_err(), "{t:?}");
    }
    ManifestTotalsV3 {
        parts: 2048,
        rows: 0,
        bytes: 2048,
        pages: 2,
    }
    .validate()
    .unwrap();
    // Pages: consecutive sequences, next exactly when page > 0, entries at derived keys.
    let mut p = page();
    p.entries[1].sequence = 3;
    assert!(matches!(
        p.validate(),
        Err(ValidationErrorV3::InvalidPage(_))
    ));
    let mut p = page();
    p.page = 1;
    assert!(matches!(
        p.validate(),
        Err(ValidationErrorV3::InvalidPage(_))
    ));
    let mut p = page();
    p.entries.clear();
    assert!(matches!(
        p.validate(),
        Err(ValidationErrorV3::InvalidPage(_))
    ));
    let mut p = page();
    p.entries[0].key = root()
        .part(&identity(), 4, 0, PartCodecV3::ArrowIpcStream)
        .unwrap()
        .object_key;
    assert!(matches!(
        p.validate_against(&receipt(), &root()),
        Err(ValidationErrorV3::KeyMismatch { what: "part", .. })
    ));
    let mut p = page();
    p.entries[0].partition = 9;
    assert!(matches!(
        p.validate_against(&receipt(), &root()),
        Err(ValidationErrorV3::InvalidPartition { partition: 9, .. })
    ));
    let mut p = page();
    p.entries[0].codec = PartCodecV3::Parquet;
    assert!(matches!(
        p.validate_against(&receipt(), &root()),
        Err(ValidationErrorV3::InvalidPart { .. })
    ));
    let mut p = page();
    p.identity.fence = 2;
    assert!(matches!(
        p.validate_against(&receipt(), &root()),
        Err(ValidationErrorV3::IdentityMismatch(_))
    ));
    let mut p = page();
    p.entries[0].bytes = 0;
    assert!(matches!(
        p.validate(),
        Err(ValidationErrorV3::InvalidPart { .. })
    ));
    let mut p = page();
    p.entries[0].checksum.value = "AA".repeat(32);
    assert!(matches!(
        p.validate(),
        Err(ValidationErrorV3::InvalidChecksum(_))
    ));
    // Receipts: first_page exactly when there are pages, at the derived key of the last page.
    let mut r = receipt();
    r.first_page = None;
    assert!(r.validate().is_err());
    let mut r = receipt();
    r.first_page.as_mut().unwrap().key = root().manifest_page(&identity(), 1).unwrap().object_key;
    assert!(matches!(
        r.validate_keys(&root()),
        Err(ValidationErrorV3::KeyMismatch {
            what: "manifest page",
            ..
        })
    ));
    // Plans: unique valid tasks.
    let mut plan = stage_plan();
    plan.tasks.push(planned("t", None));
    assert_eq!(
        plan.validate(),
        Err(ValidationErrorV3::DuplicateTask("t".into()))
    );
    let mut plan = stage_plan();
    plan.tasks.clear();
    assert_eq!(plan.validate(), Err(ValidationErrorV3::InvalidTaskCount(0)));
    // Fence records: the winner is this task's invocation at the current fence.
    let mut record = fence_record();
    record.fence = 2;
    assert!(matches!(
        record.validate(),
        Err(ValidationErrorV3::InvalidFenceRecord(_))
    ));
    let mut record = fence_record();
    record.fence = 0;
    assert!(matches!(
        record.validate(),
        Err(ValidationErrorV3::InvalidFenceRecord(_))
    ));
    // Seals: totals are the winners' sums, task ids unique.
    let mut s = seal();
    s.totals.rows += 1;
    assert!(matches!(
        s.validate(),
        Err(ValidationErrorV3::InvalidSeal(_))
    ));
    let mut s = seal();
    s.winners[1].task_id = "t".into();
    assert!(matches!(
        s.validate(),
        Err(ValidationErrorV3::DuplicateTask(_))
    ));
    // Execution records.
    let mut e = execution(ExecutionStateV3::Cancelled {
        reason: "x".repeat(MAX_REASON_BYTES_V3 + 1),
        at_ms: 1,
        fenced: false,
    });
    assert!(e.validate().is_err());
    e.state = ExecutionStateV3::DeadlineExceeded {
        at_ms: 1,
        fenced: false,
    };
    e.validate().unwrap();
    assert_eq!(e.state.closure(), Some(ClosureV3::DeadlineExceeded));
    // Closing is observable: fenced false is closing, fenced true is closed.
    assert!(e.state.is_closing() && !e.state.is_closed());
    e.state = ExecutionStateV3::Cancelled {
        reason: "user".into(),
        at_ms: 1,
        fenced: true,
    };
    assert!(e.state.is_closed() && !e.state.is_closing());
    assert_eq!(
        published().state.closure(),
        Some(ClosureV3::ExecutionPublished)
    );
    assert!(!published().state.is_closing() && !published().state.is_closed());
    assert_eq!(ExecutionStateV3::Running.closure(), None);
    let mut e = published();
    e.stages.clear();
    assert!(matches!(
        e.validate(),
        Err(ValidationErrorV3::InvalidExecution(_))
    ));
    let mut e = published();
    e.stages.push("scan".into());
    assert!(matches!(
        e.validate(),
        Err(ValidationErrorV3::InvalidExecution(_))
    ));
    let mut e = published();
    e.stages = (0..=MAX_STAGES_V3).map(|i| format!("s{i}")).collect();
    assert!(matches!(
        e.validate(),
        Err(ValidationErrorV3::InvalidExecution(_))
    ));
    assert!(e.state.is_terminal());
    assert!(!ExecutionStateV3::Running.is_terminal());
}

#[test]
fn partition_checks_follow_the_scheme() {
    let single = PartitioningSpecV3::single();
    single.check_partition(0, None).unwrap();
    assert!(single.check_partition(1, None).is_err());
    let hash = hash8();
    hash.check_partition(7, None).unwrap();
    assert!(hash.check_partition(8, None).is_err());
    assert!(hash
        .check_partition(0, Some(&[ScalarV1::Int64(1)]))
        .is_err());
    let columns = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["a".into(), "b".into()],
        },
    };
    columns
        .check_partition(42, Some(&[ScalarV1::Int64(1), ScalarV1::Null]))
        .unwrap();
    assert!(columns.check_partition(0, None).is_err());
    assert!(columns
        .check_partition(0, Some(&[ScalarV1::Int64(1)]))
        .is_err());
    assert!(columns
        .check_partition(0, Some(&[ScalarV1::Binary("x".into()), ScalarV1::Null]))
        .is_err());
    for scheme in [
        PartitionSchemeV3::Columns { columns: vec![] },
        PartitionSchemeV3::Columns {
            columns: vec!["a".into(), "a".into()],
        },
        PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["a".into()],
            num_partitions: 0,
        },
        PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["a".into()],
            num_partitions: MAX_OUTPUT_PARTITIONS + 1,
        },
    ] {
        let spec = PartitioningSpecV3 {
            version: PARTITIONING_VERSION_V3,
            scheme,
        };
        assert!(spec.validate().is_err(), "{spec:?}");
    }
}

#[test]
fn keys_are_derived_stable_and_contained() {
    let id = identity();
    let root = root();
    let cases = [
        (
            root.execution_record("exec-1").unwrap(),
            "axon/_control/exec-1/_execution.json",
        ),
        (
            root.stage_plan("exec-1", "scan").unwrap(),
            "axon/_control/exec-1/scan/_stage.json",
        ),
        (
            root.stage_seal("exec-1", "scan").unwrap(),
            "axon/_control/exec-1/scan/_seal.json",
        ),
        (
            root.task_fence("exec-1", "scan", "t").unwrap(),
            "axon/_control/exec-1/scan/t/_fence.json",
        ),
        (
            root.receipt(&id).unwrap(),
            "axon/exec-1/scan/t/00000000000000000001/inv-a/_receipt.json",
        ),
        (
            root.manifest_page(&id, 7).unwrap(),
            "axon/exec-1/scan/t/00000000000000000001/inv-a/_manifest/0000000007.json",
        ),
        (
            root.part(&id, 3, 12, PartCodecV3::ArrowIpcStream).unwrap(),
            "axon/exec-1/scan/t/00000000000000000001/inv-a/0000000003/00000000000000000012.arrows",
        ),
        (
            root.part(&id, 0, 0, PartCodecV3::Parquet).unwrap(),
            "axon/exec-1/scan/t/00000000000000000001/inv-a/0000000000/00000000000000000000.parquet",
        ),
    ];
    for (resolved, key) in &cases {
        assert_eq!(&resolved.object_key, key);
        assert_eq!(resolved.url, format!("r2://exchange/{key}"));
    }
    assert_eq!(
        root.attempt_prefix(&id).unwrap(),
        "axon/exec-1/scan/t/00000000000000000001/inv-a/"
    );
    assert_eq!(
        root.stage_prefix("exec-1", "scan").unwrap(),
        "axon/exec-1/scan/"
    );
    assert_eq!(root.execution_prefix("exec-1").unwrap(), "axon/exec-1/");
    assert_eq!(root.object_prefix(), "axon/");
    // Encoded identifiers: the URL is percent-encoded with the shared rules and the object key
    // is the once-decoded text. Equal inputs give equal keys.
    let mut odd = id.clone();
    odd.execution_id = "q 1:%2F".into();
    odd.task_id = "é".into();
    odd.invocation_id = "inv+1".into();
    odd.fence = u64::MAX;
    let part = root
        .part(&odd, u32::MAX, u64::MAX, PartCodecV3::Parquet)
        .unwrap();
    assert_eq!(
        part.object_key,
        "axon/q 1:%2F/scan/é/18446744073709551615/inv+1/4294967295/18446744073709551615.parquet"
    );
    assert_eq!(
        part.url,
        "r2://exchange/axon/q%201:%252F/scan/%C3%A9/18446744073709551615/inv+1/4294967295/18446744073709551615.parquet"
    );
    assert_eq!(
        part,
        root.part(&odd, u32::MAX, u64::MAX, PartCodecV3::Parquet)
            .unwrap()
    );
    // Every derived key is strictly below the root, and invalid identifiers derive nothing.
    for resolved in cases.iter().map(|(r, _)| r).chain([&part]) {
        assert!(resolved.object_key.starts_with(&root.object_prefix()));
        assert!(resolved.url.starts_with(&root.url()));
    }
    for bad in ["..", "a/b", "", "_x", "a#b"] {
        let mut b = id.clone();
        b.task_id = bad.into();
        assert!(root.receipt(&b).is_err(), "{bad:?}");
        assert!(root.task_fence("exec-1", "scan", bad).is_err(), "{bad:?}");
        assert!(root.stage_seal(bad, "scan").is_err(), "{bad:?}");
    }
    // Keys beyond 1024 bytes are refused.
    let long = OutputRootV3::parse(&format!("r2://exchange/{}/", "r".repeat(960))).unwrap();
    assert!(matches!(
        long.part(&id, 0, 0, PartCodecV3::Parquet),
        Err(ValidationErrorV3::InvalidKey { .. })
    ));
    // A bucket root has an empty object prefix.
    let bucket = OutputRootV3::parse("r2://exchange/").unwrap();
    assert_eq!(
        bucket.stage_seal("e", "s").unwrap().object_key,
        "_control/e/s/_seal.json"
    );
    assert_eq!(bucket.control_prefix().unwrap(), "_control/");
}

#[test]
fn stage_objects_classify_back_to_their_identity() {
    let id = identity();
    let root = root();
    let classify = |key: &str| root.classify("exec-1", "scan", key);
    let attempt = |object| StageObjectV3::Attempt {
        task_id: "t".into(),
        fence: 1,
        invocation_id: "inv-a".into(),
        object,
    };
    assert_eq!(
        classify(&root.receipt(&id).unwrap().object_key),
        Some(attempt(AttemptObjectV3::Receipt))
    );
    assert_eq!(
        classify(&root.manifest_page(&id, 4).unwrap().object_key),
        Some(attempt(AttemptObjectV3::ManifestPage(4)))
    );
    assert_eq!(
        classify(
            &root
                .part(&id, 2, 9, PartCodecV3::Parquet)
                .unwrap()
                .object_key
        ),
        Some(attempt(AttemptObjectV3::Part {
            partition: 2,
            sequence: 9,
            codec: PartCodecV3::Parquet
        }))
    );
    // Only exact canonical keys are attempt objects; everything else is unknown.
    for key in [
        "axon/exec-1/scan/t/00000000000000000001/inv-a/stray",
        "axon/exec-1/scan/t/1/inv-a/_receipt.json",
        "axon/exec-1/scan/t/00000000000000000001/inv-a/0000000002/00000000000000000009.csv",
        "axon/exec-1/scan/t/00000000000000000001/inv-a/2/00000000000000000009.parquet",
        "axon/exec-1/scan/t/00000000000000000001/inv-a/_manifest/4.json",
        "axon/exec-1/scan/stray",
        "axon/exec-1/scan/_t/00000000000000000001/inv-a/_receipt.json",
        // A nested root's records and data under a planned or unplanned task prefix.
        "axon/exec-1/scan/ghost/_control/00000000000000000001/s/_seal.json",
        "axon/exec-1/scan/ghost/00000000000000000001/s/t/00000000000000000001/i/_receipt.json",
        "axon/exec-1/scan/t/00000000000000000001/s/t/_fence.json",
    ] {
        assert_eq!(classify(key), Some(StageObjectV3::Unknown), "{key}");
    }
    // Records live under _control/, outside every stage's data prefix.
    for key in [
        root.stage_plan("exec-1", "scan").unwrap().object_key,
        root.stage_seal("exec-1", "scan").unwrap().object_key,
        root.task_fence("exec-1", "scan", "t").unwrap().object_key,
        root.execution_record("exec-1").unwrap().object_key,
    ] {
        assert_eq!(classify(&key), None, "{key}");
    }
    assert_eq!(
        classify("axon/exec-10/scan/t/00000000000000000001/inv-a/_receipt.json"),
        None
    );
}

#[test]
fn identifiers_that_look_like_url_schemes_derive_keys() {
    // `job:1` validates, so it must derive keys; V1/V2 location rules are unchanged.
    let root = OutputRootV3::parse("r2://exchange/").unwrap();
    let mut id = identity();
    id.execution_id = "job:1".into();
    id.stage_id = "s3:x".into();
    id.task_id = "file:t".into();
    id.validate().unwrap();
    assert_eq!(
        root.receipt(&id).unwrap().object_key,
        "job:1/s3:x/file:t/00000000000000000001/inv-a/_receipt.json"
    );
    assert_eq!(
        root.execution_record("job:1").unwrap().url,
        "r2://exchange/_control/job:1/_execution.json"
    );
    assert_eq!(
        root.classify("job:1", "s3:x", &root.receipt(&id).unwrap().object_key),
        Some(StageObjectV3::Attempt {
            task_id: "file:t".into(),
            fence: 1,
            invocation_id: "inv-a".into(),
            object: AttemptObjectV3::Receipt
        })
    );
    let table = axon_scan_task::location::TableRoot::parse("s3://bucket/table").unwrap();
    assert!(
        table.resolve_file("job:1/x.parquet").is_err(),
        "V1/V2 rules are unchanged"
    );
}

#[test]
fn public_validators_never_underflow() {
    // Unvalidated documents reach validate_keys / validate_against without panicking.
    let mut r = receipt();
    r.totals.pages = 0;
    assert!(r.validate_keys(&root()).is_err());
    let mut p = page();
    p.next = Some(ObjectRefV3 {
        key: "k".into(),
        bytes: 1,
        checksum: sum('a'),
    });
    assert!(p.validate_against(&receipt(), &root()).is_err());
}

#[test]
fn assignments_bounds_and_records_are_validated() {
    // A fixed output partition binds every entry of the receipt.
    let mut r = receipt();
    r.output_partition = Some(3);
    r.validate().unwrap();
    assert!(matches!(
        page().validate_against(&r, &root()),
        Err(ValidationErrorV3::InvalidPartition { partition: 5, .. })
    ));
    r.output_partition = Some(8);
    assert!(r.validate().is_err());
    // Plans: assignments fit the partitioning; caps are positive.
    let mut plan = stage_plan();
    plan.tasks[1].output_partition = Some(8);
    assert!(plan.validate().is_err());
    let mut plan = stage_plan();
    plan.limits.max_parts = 0;
    assert_eq!(plan.validate(), Err(ValidationErrorV3::InvalidSinkLimits));
    assert_eq!(
        stage_plan().task("empty").unwrap().output_partition,
        Some(5)
    );
    // Partition values and columns are bounded.
    let mut e = entry(0, 0);
    e.partition_values = Some(vec![ScalarV1::Utf8(
        "v".repeat(MAX_PARTITION_VALUES_BYTES_V3),
    )]);
    assert!(matches!(
        e.validate(),
        Err(ValidationErrorV3::InvalidPart { .. })
    ));
    let wide = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: (0..=MAX_PARTITION_COLUMNS_V3)
                .map(|i| format!("c{i}"))
                .collect(),
        },
    };
    assert!(wide.validate().is_err());
    let long = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["c".repeat(MAX_COLUMN_NAME_BYTES_V3 + 1)],
        },
    };
    assert!(long.validate().is_err());
    // Fence records: grants carry an id, and a task is won or closed, never both.
    let mut f = fence_record();
    f.grant_id = None;
    assert!(f.validate().is_err());
    let mut f = fence_record();
    f.closed = Some(ClosureV3::Cancelled);
    assert!(f.validate().is_err());
    let mut f = fence_record();
    f.max_lease_expires_at_ms = 0;
    assert!(f.validate().is_err());
    let mut f = fence_record();
    f.winner = None;
    f.closed = Some(ClosureV3::DeadlineExceeded);
    f.validate().unwrap();
    assert!(f.is_for("exec-1", PLAN, "scan", "t"));
    assert!(!f.is_for("exec-1", PLAN, "scan", "u"));
}
