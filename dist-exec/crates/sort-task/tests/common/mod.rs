//! Seals hand-written exchange and run parts through the commit protocol with an inspector that
//! vouches for each stage's fingerprint, so the sort operators' own checks are what refuse bad
//! inputs, and builds their envelopes.
#![allow(dead_code)]
use std::sync::Arc;

use arrow_array::RecordBatch;
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::{
    AttemptWriter, CommitStore, Coordinator, CoordinatorOptions, PartInspector, WriterOptions,
};
use axon_scan_leaf::export::row_exchange::encode_part;
use axon_scan_leaf::export::sorted_run::encode_run_part;
use axon_scan_leaf::export::{ordered_output, row_number_output};
use axon_scan_task::v3::*;
use axon_scan_task::{KeyHashV2, LeafErrorKindV1};
use axon_sort_task::{execute_run_partition, SortMetrics, SortOptions};
use bytes::Bytes;

pub const ROOT: &str = "s3://sorted/run/";
pub const PLAN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

pub fn field(name: &str, data_type: RowTypeV3) -> RowFieldV3 {
    RowFieldV3 {
        name: name.into(),
        nullable: true,
        data_type,
    }
}

pub fn exchange(fields: Vec<RowFieldV3>, key: &str, partitions: u32) -> RowExchangeSpecV3 {
    let key_type =
        JoinKeyTypeV3::coerce(&fields.iter().find(|f| f.name == key).unwrap().data_type).unwrap();
    RowExchangeSpecV3 {
        fields,
        key_columns: vec![key.into()],
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types: vec![key_type],
            num_partitions: partitions,
        },
    }
}

pub fn asc(column: &str) -> SortKeyV3 {
    SortKeyV3 {
        column: column.into(),
        descending: false,
        nulls_first: false,
    }
}

/// Vouches for the stage's fingerprint whatever the part holds.
struct Lenient(String);

impl PartInspector for Lenient {
    fn schema_fingerprint(&self, _codec: PartCodecV3, _bytes: &[u8]) -> Result<String, String> {
        Ok(self.0.clone())
    }
}

/// One part to seal: its partition, the rows its manifest entry records, and its bytes.
pub struct Part {
    pub partition: u32,
    pub rows: u64,
    pub bytes: Bytes,
}

pub fn exchange_part(spec: &RowExchangeSpecV3, partition: u32, batch: RecordBatch) -> Part {
    Part {
        partition,
        rows: batch.num_rows() as u64,
        bytes: encode_part(spec, partition, &[batch]).unwrap(),
    }
}

pub fn run_part(spec: &SortedRunSpecV3, batches: &[RecordBatch]) -> Part {
    Part {
        partition: 0,
        rows: batches.iter().map(|b| b.num_rows() as u64).sum(),
        bytes: encode_run_part(spec, batches).unwrap(),
    }
}

pub fn sink_limits() -> SinkLimitsV3 {
    SinkLimitsV3 {
        max_parts: 100_000,
        max_open_partitions: 1,
        max_bytes: 1 << 34,
    }
}

fn plan(
    id: &str,
    stage: &str,
    output: OutputKindV3,
    fingerprint: String,
    partitioning: PartitioningSpecV3,
    tasks: &[(String, Option<u32>)],
) -> StagePlanV3 {
    StagePlanV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: id.into(),
        plan_digest: PLAN.into(),
        stage_id: stage.into(),
        output_root: ROOT.into(),
        output,
        schema_fingerprint: fingerprint,
        partitioning,
        limits: sink_limits(),
        tasks: tasks
            .iter()
            .map(|(task_id, output_partition)| PlannedTaskV3 {
                task_id: task_id.clone(),
                output_partition: *output_partition,
            })
            .collect(),
    }
}

/// One execution in an in-memory store, its stages registered as they are added.
pub struct Env {
    pub store: Arc<dyn CommitStore>,
    pub root: OutputRootV3,
    pub id: String,
}

impl Env {
    pub async fn new(id: &str) -> Self {
        let store: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        Self::with_store(id, store).await
    }

    /// An execution in `store` (a local file system store can be shared with a child process).
    pub async fn with_store(id: &str, store: Arc<dyn CommitStore>) -> Self {
        let root = OutputRootV3::parse(ROOT).unwrap();
        let env = Self {
            store,
            root,
            id: id.into(),
        };
        let clock = axon_object_commit::clock::SystemClock;
        let inspector = Lenient(String::new());
        Coordinator::new(
            env.store.as_ref(),
            env.root.clone(),
            &clock,
            &inspector,
            CoordinatorOptions::new("test"),
        )
        .start_execution(id, PLAN, u64::MAX / 4)
        .await
        .unwrap();
        env
    }

    /// Registers a stage and seals it with `tasks` (each writing its parts) through a lenient
    /// acceptance. Returns its seal.
    async fn seal(
        &self,
        stage: &str,
        output: OutputKindV3,
        fingerprint: String,
        partitioning: PartitioningSpecV3,
        tasks: Vec<(String, Vec<Part>)>,
    ) -> ObjectRefV3 {
        let clock = axon_object_commit::clock::SystemClock;
        let inspector = Lenient(fingerprint.clone());
        let coordinator = Coordinator::new(
            self.store.as_ref(),
            self.root.clone(),
            &clock,
            &inspector,
            CoordinatorOptions::new(format!("test-{stage}")),
        );
        let ids: Vec<(String, Option<u32>)> =
            tasks.iter().map(|(t, _)| (t.clone(), None)).collect();
        coordinator
            .register_stage(&plan(
                &self.id,
                stage,
                output,
                fingerprint.clone(),
                partitioning.clone(),
                &ids,
            ))
            .await
            .unwrap();
        let sink = SinkSpecV3 {
            output,
            output_root: ROOT.into(),
            partitioning,
            schema_fingerprint: fingerprint,
            part_target_bytes: 1 << 20,
            limits: sink_limits(),
        };
        for (task, parts) in tasks {
            let fence = coordinator
                .begin_attempt(&self.id, stage, &task)
                .await
                .unwrap()
                .fence;
            let identity = TaskIdentityV3 {
                execution_id: self.id.clone(),
                plan_digest: PLAN.into(),
                stage_id: stage.into(),
                task_id: task,
                fence,
                invocation_id: "i".into(),
            };
            let mut writer = AttemptWriter::for_sink(
                self.store.as_ref(),
                identity.clone(),
                &sink,
                &self.root,
                WriterOptions::default(),
            )
            .unwrap();
            for p in parts {
                writer
                    .write_part(p.partition, None, p.rows, p.bytes)
                    .await
                    .unwrap();
            }
            let receipt = writer.finish().await.unwrap();
            coordinator.accept(&identity, &receipt).await.unwrap();
        }
        coordinator.seal_stage(&self.id, stage).await.unwrap()
    }

    /// Seals an exchange stage `scan` of `spec`.
    pub async fn seal_exchange(
        &self,
        spec: &RowExchangeSpecV3,
        tasks: Vec<(String, Vec<Part>)>,
    ) -> ObjectRefV3 {
        self.seal(
            "scan",
            OutputKindV3::RowExchange,
            spec.fingerprint(),
            spec.partitioning(),
            tasks,
        )
        .await
    }

    /// Seals a run stage `sort` of `spec` (one run per task).
    pub async fn seal_runs(
        &self,
        spec: &SortedRunSpecV3,
        tasks: Vec<(String, Vec<Part>)>,
    ) -> ObjectRefV3 {
        self.seal(
            "sort",
            OutputKindV3::SortedRunExchange,
            spec.fingerprint(),
            PartitioningSpecV3::single(),
            tasks,
        )
        .await
    }

    /// Registers the stage a task writes (one planned task, its output partition).
    pub async fn register_output(
        &self,
        stage: &str,
        task: &str,
        sink: &SinkSpecV3,
        output_partition: Option<u32>,
    ) {
        let clock = axon_object_commit::clock::SystemClock;
        let inspector = Lenient(String::new());
        Coordinator::new(
            self.store.as_ref(),
            self.root.clone(),
            &clock,
            &inspector,
            CoordinatorOptions::new("test-out"),
        )
        .register_stage(&plan(
            &self.id,
            stage,
            sink.output,
            sink.schema_fingerprint.clone(),
            sink.partitioning.clone(),
            &[(task.into(), output_partition)],
        ))
        .await
        .unwrap();
    }

    fn input(
        &self,
        stage: &str,
        partition: u32,
        fingerprint: String,
        seal: &ObjectRefV3,
    ) -> SealedInputRefV3 {
        SealedInputRefV3 {
            port: 0,
            input_root: ROOT.into(),
            stage_id: stage.into(),
            partition,
            schema_fingerprint: fingerprint,
            seal: seal.clone(),
        }
    }

    fn envelope(&self, stage: &str, task: &str, kind: TaskKindV3) -> TaskEnvelopeV3 {
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: TaskIdentityV3 {
                execution_id: self.id.clone(),
                plan_digest: PLAN.into(),
                stage_id: stage.into(),
                task_id: task.into(),
                fence: 1,
                invocation_id: "i".into(),
            },
            deadline_at_ms: u64::MAX / 4,
            task: kind,
        };
        envelope.validate().unwrap();
        envelope
    }

    /// A `SortRun` of `input_tasks` of the sealed exchange into a run of `run`.
    pub async fn sort_envelope(
        &self,
        input: &RowExchangeSpecV3,
        seal: &ObjectRefV3,
        input_tasks: &[&str],
        run: &SortedRunSpecV3,
        fetch: Option<u64>,
        limits: SortLimitsV3,
    ) -> TaskEnvelopeV3 {
        let sink = SinkSpecV3 {
            output: OutputKindV3::SortedRunExchange,
            output_root: ROOT.into(),
            partitioning: PartitioningSpecV3::single(),
            schema_fingerprint: run.fingerprint(),
            part_target_bytes: 64 << 10,
            limits: sink_limits(),
        };
        self.register_output("runs", "sort-00000", &sink, Some(0))
            .await;
        self.envelope(
            "runs",
            "sort-00000",
            TaskKindV3::RunPartition {
                operator: OperatorSpecV3::SortRun {
                    spec: Box::new(SortRunSpecV3 {
                        input: input.clone(),
                        input_tasks: input_tasks.iter().map(|t| t.to_string()).collect(),
                        run: run.clone(),
                        fetch,
                    }),
                    limits,
                },
                inputs: vec![self.input("scan", 0, input.fingerprint(), seal)],
                output_partition: Some(0),
                sink,
            },
        )
    }

    /// A final `MergeRuns` of `runs` of the sealed run stage into the ordered result.
    pub async fn merge_envelope(
        &self,
        run: &SortedRunSpecV3,
        seal: &ObjectRefV3,
        runs: &[String],
        limits: SortLimitsV3,
    ) -> TaskEnvelopeV3 {
        let (_, fingerprint) = ordered_output(run).unwrap();
        let sink = SinkSpecV3 {
            output: OutputKindV3::ParquetExport,
            output_root: ROOT.into(),
            partitioning: PartitioningSpecV3::single(),
            schema_fingerprint: fingerprint,
            part_target_bytes: 1 << 20,
            limits: sink_limits(),
        };
        self.register_output("result", "result-00000", &sink, Some(0))
            .await;
        self.envelope(
            "result",
            "result-00000",
            TaskKindV3::RunPartition {
                operator: OperatorSpecV3::MergeRuns {
                    spec: Box::new(MergeRunsSpecV3 {
                        run: run.clone(),
                        runs: runs.to_vec(),
                        offset: 0,
                        fetch: None,
                    }),
                    limits,
                },
                inputs: vec![self.input("sort", 0, run.fingerprint(), seal)],
                output_partition: Some(0),
                sink,
            },
        )
    }

    /// An intermediate `MergeRuns` of `runs` of the sealed run stage into one run, keeping
    /// `fetch` rows.
    pub async fn intermediate_merge_envelope(
        &self,
        run: &SortedRunSpecV3,
        seal: &ObjectRefV3,
        runs: &[String],
        fetch: Option<u64>,
        limits: SortLimitsV3,
    ) -> TaskEnvelopeV3 {
        let sink = SinkSpecV3 {
            output: OutputKindV3::SortedRunExchange,
            output_root: ROOT.into(),
            partitioning: PartitioningSpecV3::single(),
            schema_fingerprint: run.fingerprint(),
            part_target_bytes: 64 << 10,
            limits: sink_limits(),
        };
        self.register_output("merge-1", "merge-1-00000", &sink, Some(0))
            .await;
        self.envelope(
            "merge-1",
            "merge-1-00000",
            TaskKindV3::RunPartition {
                operator: OperatorSpecV3::MergeRuns {
                    spec: Box::new(MergeRunsSpecV3 {
                        run: run.clone(),
                        runs: runs.to_vec(),
                        offset: 0,
                        fetch,
                    }),
                    limits,
                },
                inputs: vec![self.input("sort", 0, run.fingerprint(), seal)],
                output_partition: Some(0),
                sink,
            },
        )
    }

    /// A `RowNumber` of partition `partition` of the sealed exchange.
    pub async fn window_envelope(
        &self,
        spec: &RowNumberSpecV3,
        seal: &ObjectRefV3,
        partition: u32,
        limits: SortLimitsV3,
    ) -> TaskEnvelopeV3 {
        let (_, fingerprint) = row_number_output(spec).unwrap();
        let sink = SinkSpecV3 {
            output: OutputKindV3::ParquetExport,
            output_root: ROOT.into(),
            partitioning: spec.input.partitioning(),
            schema_fingerprint: fingerprint,
            part_target_bytes: 1 << 20,
            limits: sink_limits(),
        };
        let task = format!("window-{partition:05}");
        self.register_output("window", &task, &sink, Some(partition))
            .await;
        self.envelope(
            "window",
            &task,
            TaskKindV3::RunPartition {
                operator: OperatorSpecV3::RowNumber {
                    spec: Box::new(spec.clone()),
                    partition,
                    limits,
                },
                inputs: vec![self.input("scan", partition, spec.input.fingerprint(), seal)],
                output_partition: Some(partition),
                sink,
            },
        )
    }
}

/// Runs the task; returns its output rows or its error kind and message (after checking that a
/// failed invocation left no receipt), and its metrics.
pub async fn run_with(
    store: &Arc<dyn CommitStore>,
    envelope: &TaskEnvelopeV3,
    options: SortOptions,
) -> (Result<u64, (LeafErrorKindV1, String)>, SortMetrics) {
    run_clocked(
        store,
        envelope,
        options,
        &axon_scan_leaf::ManualClock::new(1),
    )
    .await
}

/// [`run_with`] on `clock`.
pub async fn run_clocked(
    store: &Arc<dyn CommitStore>,
    envelope: &TaskEnvelopeV3,
    options: SortOptions,
    clock: &dyn axon_scan_leaf::Clock,
) -> (Result<u64, (LeafErrorKindV1, String)>, SortMetrics) {
    let root = OutputRootV3::parse(ROOT).unwrap();
    let outcome = execute_run_partition(envelope, store.as_ref(), &root, clock, options)
        .await
        .unwrap();
    let receipt = root.receipt(&envelope.identity).unwrap().object_key;
    let stored = store.get(&receipt, 1 << 20).await.unwrap();
    let result = match outcome.result.outcome {
        Ok(TaskOutputV3::ObjectsWritten { receipt }) => {
            assert!(stored.is_some());
            Ok(receipt.totals.rows)
        }
        Err(e) => {
            assert!(stored.is_none(), "a failed task wrote no receipt");
            Err((e.kind, e.message))
        }
    };
    (result, outcome.metrics)
}

pub fn corrupt(r: Result<u64, (LeafErrorKindV1, String)>, needle: &str) {
    let (kind, message) = r.expect_err("refused");
    assert_eq!(kind, LeafErrorKindV1::Corrupt, "{message}");
    assert!(message.contains(needle), "{needle:?} in {message}");
}

pub fn limits(pool: u64, buffered: u64) -> SortLimitsV3 {
    SortLimitsV3 {
        max_part_bytes: 64 << 20,
        max_pool_bytes: pool,
        max_scratch_bytes: 1 << 30,
        batch_rows: 8192,
        max_buffered_bytes: buffered,
    }
}
