//! Contract version 3 additions for distributed `ORDER BY`, top-k and `ROW_NUMBER()`: the
//! sorted-run sink and codec (`axon-sorted-run-v1` spec, header and fingerprint), the ordered
//! result's fingerprint, and the `SortRun`, `MergeRuns` and `RowNumber` operators.
//!
//! The fixtures in `tests/fixtures/v3/` are canonical: decoding gives the built value and
//! encoding reproduces the fixture byte for byte. Regenerate deliberately with
//! `BLESS_V3_GOLDENS=1 cargo test -p axon-scan-task --test contract_v3_sort` and review the
//! diff. The sorted-run part itself (Arrow IPC bytes) is pinned by
//! `crates/scan-leaf/tests/sorted_run.rs` (`sorted-run-part.run`), which has Arrow. Every
//! earlier fixture is untouched.
use axon_scan_task::v3::*;
use axon_scan_task::*;
use serde::Serialize;

const PLAN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
/// The export fingerprint of the ordered result's rows (any 64 hex digits for the contract).
const EXPORT_FINGERPRINT: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
/// The pinned fingerprints: a change to the canonical texts breaks them.
const RUN_FINGERPRINT: &str = "6c1943fa771da5d58cf2bb359d282987ff764ad677c4592987cae5d31f500fb5";
const ORDERED_FINGERPRINT: &str =
    "8ebf614344ad86247bad2300f63a36d75afe6acf183ef7a9bdb7755c47650a47";

const ROOT: &str = "r2://exchange/axon/";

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

fn key(column: &str, descending: bool, nulls_first: bool) -> SortKeyV3 {
    SortKeyV3 {
        column: column.into(),
        descending,
        nulls_first,
    }
}

/// `events(id bigint, region string, amount decimal(12,2), at timestamp, score double)`.
fn fields() -> Vec<RowFieldV3> {
    vec![
        field("id", RowTypeV3::Int64),
        field("region", RowTypeV3::Utf8),
        field(
            "amount",
            RowTypeV3::Decimal128 {
                precision: 12,
                scale: 2,
            },
        ),
        field(
            "at",
            RowTypeV3::TimestampMicros {
                tz: Some("UTC".into()),
            },
        ),
        field("score", RowTypeV3::Float64),
    ]
}

/// The exchange of an ORDER BY: one partition, routed by `id`.
fn exchange(partitions: u32, keys: &[&str]) -> RowExchangeSpecV3 {
    RowExchangeSpecV3 {
        fields: fields(),
        key_columns: keys.iter().map(|k| k.to_string()).collect(),
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types: keys
                .iter()
                .map(|k| {
                    if *k == "region" {
                        JoinKeyTypeV3::Utf8
                    } else {
                        JoinKeyTypeV3::Int64
                    }
                })
                .collect(),
            num_partitions: partitions,
        },
    }
}

/// `ORDER BY score DESC NULLS FIRST, at ASC NULLS LAST, id ASC NULLS LAST`.
fn run_spec() -> SortedRunSpecV3 {
    SortedRunSpecV3 {
        fields: fields(),
        order: vec![
            key("score", true, true),
            key("at", false, false),
            key("id", false, false),
        ],
    }
}

fn limits() -> SortLimitsV3 {
    SortLimitsV3 {
        max_part_bytes: 64 << 20,
        max_pool_bytes: 256 << 20,
        max_scratch_bytes: 16 << 30,
        batch_rows: 8192,
        max_buffered_bytes: 256 << 20,
    }
}

fn seal(stage: &str) -> ObjectRefV3 {
    ObjectRefV3 {
        key: root().stage_seal("exec-1", stage).unwrap().object_key,
        bytes: 512,
        checksum: ChecksumV3::sha256("c".repeat(64)),
    }
}

fn sink(output: OutputKindV3, partitioning: PartitioningSpecV3, fingerprint: &str) -> SinkSpecV3 {
    SinkSpecV3 {
        output,
        output_root: ROOT.into(),
        partitioning,
        schema_fingerprint: fingerprint.into(),
        part_target_bytes: 4 << 20,
        limits: SinkLimitsV3 {
            max_parts: 1000,
            max_open_partitions: 1,
            max_bytes: 1 << 30,
        },
    }
}

fn input(stage: &str, partition: u32, fingerprint: String) -> SealedInputRefV3 {
    SealedInputRefV3 {
        port: 0,
        input_root: ROOT.into(),
        stage_id: stage.into(),
        partition,
        schema_fingerprint: fingerprint,
        seal: seal(stage),
    }
}

fn sort_run_task() -> TaskEnvelopeV3 {
    let input_spec = exchange(1, &["id"]);
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("sort", "sort-00002"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::RunPartition {
            inputs: vec![input("scan", 0, input_spec.fingerprint())],
            output_partition: Some(0),
            sink: sink(
                OutputKindV3::SortedRunExchange,
                PartitioningSpecV3::single(),
                &run_spec().fingerprint(),
            ),
            operator: OperatorSpecV3::SortRun {
                spec: Box::new(SortRunSpecV3 {
                    input: input_spec,
                    input_tasks: vec!["q-t00004".into(), "q-t00005".into()],
                    run: run_spec(),
                    fetch: Some(110),
                }),
                limits: limits(),
            },
        },
    }
}

fn merge_runs_task(final_merge: bool) -> TaskEnvelopeV3 {
    let (stage, task, output, fingerprint, offset, fetch) = if final_merge {
        (
            "result",
            "result-00000",
            OutputKindV3::ParquetExport,
            ordered_parquet_fingerprint(EXPORT_FINGERPRINT, &run_spec().order),
            10,
            Some(100),
        )
    } else {
        (
            "merge-1",
            "merge-1-00001",
            OutputKindV3::SortedRunExchange,
            run_spec().fingerprint(),
            0,
            Some(110),
        )
    };
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity(stage, task),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::RunPartition {
            inputs: vec![input(
                if final_merge { "merge-1" } else { "sort" },
                0,
                run_spec().fingerprint(),
            )],
            output_partition: Some(0),
            sink: sink(output, PartitioningSpecV3::single(), &fingerprint),
            operator: OperatorSpecV3::MergeRuns {
                spec: Box::new(MergeRunsSpecV3 {
                    run: run_spec(),
                    runs: if final_merge {
                        vec!["merge-1-00000".into(), "merge-1-00001".into()]
                    } else {
                        vec!["sort-00002".into(), "sort-00003".into()]
                    },
                    offset,
                    fetch,
                }),
                limits: limits(),
            },
        },
    }
}

fn row_number_spec() -> RowNumberSpecV3 {
    RowNumberSpecV3 {
        input: exchange(8, &["region"]),
        order: vec![key("at", true, false)],
        ties: vec![key("id", false, false)],
        output_name: "rn".into(),
    }
}

fn row_number_task() -> TaskEnvelopeV3 {
    let spec = row_number_spec();
    TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity("window", "window-00005"),
        deadline_at_ms: 1_800_000_000_000,
        task: TaskKindV3::RunPartition {
            inputs: vec![input("scan", 5, spec.input.fingerprint())],
            output_partition: Some(5),
            sink: sink(
                OutputKindV3::ParquetExport,
                spec.input.partitioning(),
                EXPORT_FINGERPRINT,
            ),
            operator: OperatorSpecV3::RowNumber {
                spec: Box::new(spec),
                partition: 5,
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
        "task-run-partition-sort-run",
        &sort_run_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "task-run-partition-merge-runs",
        &merge_runs_task(false),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "task-run-partition-merge-runs-final",
        &merge_runs_task(true),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    golden(
        "task-run-partition-row-number",
        &row_number_task(),
        TaskEnvelopeV3::from_json,
        TaskEnvelopeV3::validate,
    );
    // A run part's header, as its schema metadata holds it.
    let path = format!(
        "{}/tests/fixtures/v3/sorted-run-header.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let header = SortedRunHeaderV1::new(&run_spec(), 0).to_json();
    if std::env::var_os("BLESS_V3_GOLDENS").is_some() {
        std::fs::write(&path, format!("{header}\n")).unwrap();
    }
    let fixture = std::fs::read_to_string(&path).unwrap();
    assert_eq!(fixture.strip_suffix('\n').unwrap(), header);
    assert_eq!(
        SortedRunHeaderV1::from_json(&header).unwrap(),
        SortedRunHeaderV1::new(&run_spec(), 0)
    );
    // The canonical fingerprint texts are pinned.
    assert_eq!(run_spec().fingerprint(), RUN_FINGERPRINT);
    assert_eq!(
        ordered_parquet_fingerprint(EXPORT_FINGERPRINT, &run_spec().order),
        ORDERED_FINGERPRINT
    );
    // The new codec and output kind.
    assert_eq!(
        OutputKindV3::SortedRunExchange.codec(),
        PartCodecV3::SortedRunV1
    );
    assert_eq!(PartCodecV3::SortedRunV1.extension(), "run");
}

#[test]
fn run_specs_validate_and_fingerprint_the_order() {
    run_spec().validate().unwrap();
    let mut spec = run_spec();
    spec.order[0].descending = false;
    assert_ne!(
        spec.fingerprint(),
        RUN_FINGERPRINT,
        "direction is fingerprinted"
    );
    let mut spec = run_spec();
    spec.order[0].nulls_first = false;
    assert_ne!(
        spec.fingerprint(),
        RUN_FINGERPRINT,
        "NULL order is fingerprinted"
    );
    assert_ne!(
        ordered_parquet_fingerprint(EXPORT_FINGERPRINT, &spec.order),
        ORDERED_FINGERPRINT,
        "the ordered result's fingerprint covers the order"
    );
    let bad = |mutate: &dyn Fn(&mut SortedRunSpecV3)| {
        let mut spec = run_spec();
        mutate(&mut spec);
        assert!(
            matches!(
                spec.validate(),
                Err(ValidationErrorV3::InvalidSortOperator(_))
            ),
            "{spec:?}"
        );
    };
    bad(&|s| s.order.clear());
    bad(&|s| s.order.push(key("missing", false, false)));
    bad(&|s| s.order.push(key("id", true, false)));
    bad(&|s| s.fields.push(field("id", RowTypeV3::Int32)));
    bad(&|s| s.fields.clear());
    bad(&|s| {
        s.fields.push(field(
            "c",
            RowTypeV3::CountOnly {
                canonical_type_sha256: "a".repeat(64),
            },
        ))
    });
}

#[test]
fn sorted_run_headers_are_canonical_and_checked() {
    let header = SortedRunHeaderV1::new(&run_spec(), 0);
    let text = header.to_json();
    assert!(
        SortedRunHeaderV1::from_json(&text.replace("\":", "\": ")).is_err(),
        "canonical"
    );
    let mut other = header.clone();
    other.codec = "axon-row-exchange-v1".into();
    assert!(
        SortedRunHeaderV1::from_json(&other.to_json()).is_err(),
        "codec"
    );
    let mut other = header.clone();
    other.partition = 1;
    assert!(
        SortedRunHeaderV1::from_json(&other.to_json()).is_err(),
        "partition 0 only"
    );
    let mut other = header.clone();
    other.schema_fingerprint = "0".repeat(64);
    assert!(
        SortedRunHeaderV1::from_json(&other.to_json()).is_err(),
        "fingerprint"
    );
    let mut other = header;
    other.spec.order.clear();
    other.schema_fingerprint = other.spec.fingerprint();
    assert!(
        SortedRunHeaderV1::from_json(&other.to_json()).is_err(),
        "a valid spec"
    );
}

fn invalid(task: &TaskEnvelopeV3) -> ValidationErrorV3 {
    task.validate().expect_err("refused")
}

fn with_run_partition(
    mut task: TaskEnvelopeV3,
    edit: impl FnOnce(
        &mut OperatorSpecV3,
        &mut Vec<SealedInputRefV3>,
        &mut Option<u32>,
        &mut SinkSpecV3,
    ),
) -> TaskEnvelopeV3 {
    let TaskKindV3::RunPartition {
        operator,
        inputs,
        output_partition,
        sink,
    } = &mut task.task
    else {
        unreachable!()
    };
    edit(operator, inputs, output_partition, sink);
    task
}

#[test]
fn sort_run_operator_rules() {
    let sort = |edit: &dyn Fn(&mut SortRunSpecV3)| {
        with_run_partition(sort_run_task(), |op, _, _, _| {
            if let OperatorSpecV3::SortRun { spec, .. } = op {
                edit(spec)
            }
        })
    };
    for task in [
        sort(&|s| s.input_tasks.clear()),
        sort(&|s| s.input_tasks.push("q-t00004".into())),
        sort(&|s| s.fetch = Some(0)),
        sort(&|s| s.fetch = Some(MAX_SORT_FETCH_ROWS_V3 + 1)),
        sort(&|s| s.run.fields.pop().map(|_| ()).unwrap_or(())),
        with_run_partition(sort_run_task(), |_, _, partition, _| *partition = Some(1)),
        with_run_partition(sort_run_task(), |_, inputs, _, _| inputs[0].port = 1),
        with_run_partition(sort_run_task(), |_, inputs, _, _| {
            inputs[0].schema_fingerprint = "0".repeat(64)
        }),
        with_run_partition(sort_run_task(), |_, _, _, sink| {
            sink.output = OutputKindV3::RowExchange
        }),
        with_run_partition(sort_run_task(), |_, _, _, sink| {
            sink.schema_fingerprint = "0".repeat(64)
        }),
        with_run_partition(sort_run_task(), |_, _, _, sink| {
            sink.partitioning = exchange(1, &["id"]).partitioning()
        }),
    ] {
        let e = invalid(&task);
        assert!(
            matches!(
                e,
                ValidationErrorV3::InvalidSortOperator(_)
                    | ValidationErrorV3::InvalidSink(_)
                    | ValidationErrorV3::InvalidPartition { .. }
            ),
            "{e}"
        );
    }
}

#[test]
fn merge_runs_operator_rules() {
    let merge = |final_merge: bool, edit: &dyn Fn(&mut MergeRunsSpecV3)| {
        with_run_partition(merge_runs_task(final_merge), |op, _, _, _| {
            if let OperatorSpecV3::MergeRuns { spec, .. } = op {
                edit(spec)
            }
        })
    };
    for task in [
        merge(false, &|s| s.runs.clear()),
        merge(false, &|s| {
            s.runs = (0..65).map(|i| format!("r{i}")).collect()
        }),
        merge(false, &|s| s.runs.push("sort-00002".into())),
        // Only the final merge skips an offset.
        merge(false, &|s| s.offset = 1),
        merge(true, &|s| s.fetch = Some(0)),
        merge(true, &|s| s.offset = MAX_SORT_FETCH_ROWS_V3 + 1),
        with_run_partition(merge_runs_task(true), |_, inputs, _, _| {
            inputs[0].partition = 1
        }),
        with_run_partition(merge_runs_task(true), |_, inputs, _, _| {
            inputs[0].schema_fingerprint = exchange(1, &["id"]).fingerprint()
        }),
        with_run_partition(merge_runs_task(true), |_, _, _, sink| {
            sink.output = OutputKindV3::RowExchange
        }),
        with_run_partition(merge_runs_task(false), |_, _, _, sink| {
            sink.schema_fingerprint = "0".repeat(64)
        }),
        with_run_partition(merge_runs_task(true), |_, _, partition, _| {
            *partition = None
        }),
    ] {
        let e = invalid(&task);
        assert!(
            matches!(
                e,
                ValidationErrorV3::InvalidSortOperator(_)
                    | ValidationErrorV3::InvalidSink(_)
                    | ValidationErrorV3::InvalidPartition { .. }
            ),
            "{e}"
        );
    }
}

#[test]
fn row_number_operator_rules() {
    let window = |edit: &dyn Fn(&mut RowNumberSpecV3)| {
        with_run_partition(row_number_task(), |op, _, _, _| {
            if let OperatorSpecV3::RowNumber { spec, .. } = op {
                edit(spec)
            }
        })
    };
    for task in [
        // No declared tie keys: refused (nondeterministic row numbers).
        window(&|s| s.ties.clear()),
        window(&|s| s.output_name = "id".into()),
        window(&|s| s.output_name = String::new()),
        window(&|s| s.ties.push(key("at", false, false))),
        window(&|s| s.order.push(key("missing", false, false))),
        with_run_partition(row_number_task(), |op, _, _, _| {
            if let OperatorSpecV3::RowNumber { partition, .. } = op {
                *partition = 8
            }
        }),
        with_run_partition(row_number_task(), |_, inputs, _, _| inputs[0].partition = 4),
        with_run_partition(row_number_task(), |_, _, partition, _| *partition = Some(4)),
        with_run_partition(row_number_task(), |_, _, _, sink| {
            sink.partitioning = PartitioningSpecV3::single()
        }),
        with_run_partition(row_number_task(), |_, _, _, sink| {
            sink.output = OutputKindV3::SortedRunExchange
        }),
    ] {
        let e = invalid(&task);
        assert!(
            matches!(
                e,
                ValidationErrorV3::InvalidSortOperator(_)
                    | ValidationErrorV3::InvalidSink(_)
                    | ValidationErrorV3::InvalidPartition { .. }
            ),
            "{e}"
        );
    }
}

/// A scan never writes sorted runs, and no earlier operator accepts a sorted-run sink.
#[test]
fn sorted_run_sinks_are_written_only_by_sorts_and_merges() {
    let fixture = std::fs::read_to_string(format!(
        "{}/tests/fixtures/v3/task-scan-to-objects-row-exchange.json",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let mut task = TaskEnvelopeV3::from_json(fixture.trim_end()).unwrap();
    task.validate().unwrap();
    if let TaskKindV3::ScanToObjects { sink, .. } = &mut task.task {
        sink.output = OutputKindV3::SortedRunExchange;
    }
    assert!(matches!(
        task.validate(),
        Err(ValidationErrorV3::InvalidSink(_))
    ));
}
