//! Seals a hand-built aggregate-state stage through the real commit protocol (coordinator,
//! writer, acceptance, seal) and builds the `FinalAggregate` envelope over it.
#![allow(dead_code)]
use std::sync::Arc;

use axon_object_commit::{
    AttemptWriter, CommitStore, Coordinator, CoordinatorOptions, MemoryCommitStore, WriterOptions,
};
use axon_reduce_task::{execute_run_partition, ReduceOptions, ReduceOutcome};
use axon_scan_task::v3::agg_state::encode_part;
use axon_scan_task::v3::*;
use axon_scan_task::*;
use bytes::Bytes;

pub const NOW: u64 = 1_800_000_000_000;
pub const DIGEST: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

/// `GROUP BY k` (Int64, nullable) with `COUNT(*)`.
pub fn spec() -> AggStateSpecV3 {
    AggStateSpecV3 {
        aggregate: PartialAggSpecV2 {
            group_by: vec!["k".into()],
            aggs: vec![AggSpecV2 {
                func: AggFuncV2::CountStar,
                column: None,
                alias: "n".into(),
            }],
        },
        input_fields: vec![AggInputFieldV3 {
            name: "k".into(),
            nullable: true,
            data_type: AggInputTypeV3::Int64,
        }],
    }
}

/// One group `(k, COUNT = n)`.
pub fn group(k: i64, n: u64) -> GroupStateV2 {
    GroupStateV2 {
        keys: vec![ScalarV1::Int64(k)],
        states: vec![AggStateV2::Count(n)],
    }
}

fn hash1() -> PartitioningSpecV3 {
    PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["k".into()],
            num_partitions: 1,
        },
    }
}

fn limits() -> SinkLimitsV3 {
    SinkLimitsV3 {
        max_parts: 100_000,
        max_open_partitions: 1,
        max_bytes: 1 << 30,
    }
}

pub struct Sealed {
    pub store: Arc<MemoryCommitStore>,
    pub authorized: OutputRootV3,
    pub envelope: TaskEnvelopeV3,
    pub seal: ObjectRefV3,
}

/// Seals stage `partial` of execution `execution` under `root`: task `task_ids[i]` writes the
/// parts `tasks[i]` (each a list of groups, written in order, one manifest page per
/// `page_entries` parts) and is accepted; then builds the reducer's envelope for partition 0.
pub async fn sealed_stage(
    root: &str,
    execution: &str,
    task_ids: &[String],
    tasks: &[Vec<Vec<GroupStateV2>>],
    page_entries: usize,
) -> Sealed {
    let clock = axon_object_commit::ManualClock::new(NOW);
    let store = Arc::new(MemoryCommitStore::new(Arc::new(
        axon_object_commit::ManualClock::new(NOW),
    )));
    let root = OutputRootV3::parse(root).unwrap();
    let inspector = axon_scan_leaf::export::ExchangePartInspector;
    let coordinator = Coordinator::new(
        store.as_ref(),
        root.clone(),
        &clock,
        &inspector,
        CoordinatorOptions::new("test-coordinator"),
    );
    let spec = spec();
    let fingerprint = spec.fingerprint();
    let deadline = NOW + 1_000_000_000;
    coordinator
        .start_execution(execution, DIGEST, deadline)
        .await
        .unwrap();
    let sink = SinkSpecV3 {
        output: OutputKindV3::AggregateStateExchange,
        output_root: root.url(),
        partitioning: hash1(),
        schema_fingerprint: fingerprint.clone(),
        part_target_bytes: 4 << 20,
        limits: limits(),
    };
    let plan = StagePlanV3 {
        contract_version: CONTRACT_VERSION_V3,
        execution_id: execution.into(),
        plan_digest: DIGEST.into(),
        stage_id: "partial".into(),
        output_root: root.url(),
        output: OutputKindV3::AggregateStateExchange,
        schema_fingerprint: fingerprint.clone(),
        partitioning: hash1(),
        limits: limits(),
        tasks: task_ids
            .iter()
            .map(|t| PlannedTaskV3 {
                task_id: t.clone(),
                output_partition: None,
            })
            .collect(),
    };
    coordinator.register_stage(&plan).await.unwrap();
    for (task_id, parts) in task_ids.iter().zip(tasks) {
        let grant = coordinator
            .begin_attempt(execution, "partial", task_id)
            .await
            .unwrap();
        let identity = grant.identity("inv");
        let mut writer = AttemptWriter::for_sink(
            store.as_ref(),
            identity.clone(),
            &sink,
            &root,
            WriterOptions {
                page_entries,
                ..WriterOptions::default()
            },
        )
        .unwrap();
        for groups in parts {
            let bytes =
                encode_part(&AggStatePartHeaderV1::new(&fingerprint, 0, 1), groups).unwrap();
            writer
                .write_part(0, None, groups.len() as u64, Bytes::from(bytes))
                .await
                .unwrap();
        }
        let receipt = writer.finish().await.unwrap();
        coordinator.accept(&identity, &receipt).await.unwrap();
    }
    let seal = coordinator.seal_stage(execution, "partial").await.unwrap();
    let (_, output_fingerprint) = axon_reduce_task::output_schema(&spec).unwrap();
    let envelope = TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: execution.into(),
            plan_digest: DIGEST.into(),
            stage_id: "final".into(),
            task_id: "reduce-00000".into(),
            fence: 1,
            invocation_id: "r".into(),
        },
        deadline_at_ms: deadline,
        task: TaskKindV3::RunPartition {
            operator: OperatorSpecV3::FinalAggregate {
                spec: spec.clone(),
                partition: 0,
                limits: FinalAggregateLimitsV3 {
                    max_groups: 1 << 20,
                    max_distinct_values: 1 << 20,
                    max_part_bytes: 64 << 20,
                    max_buffered_bytes: 256 << 20,
                },
            },
            inputs: vec![SealedInputRefV3 {
                port: 0,
                input_root: root.url(),
                stage_id: "partial".into(),
                partition: 0,
                schema_fingerprint: fingerprint,
                seal: seal.clone(),
            }],
            output_partition: Some(0),
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: root.url(),
                partitioning: hash1(),
                schema_fingerprint: output_fingerprint,
                part_target_bytes: 1 << 20,
                limits: limits(),
            },
        },
    };
    envelope.validate().unwrap();
    Sealed {
        store,
        authorized: root,
        envelope,
        seal,
    }
}

/// Sets the reducer's `max_buffered_bytes`.
pub fn with_budget(mut envelope: TaskEnvelopeV3, budget: u64) -> TaskEnvelopeV3 {
    if let TaskKindV3::RunPartition {
        operator: OperatorSpecV3::FinalAggregate { limits, .. },
        ..
    } = &mut envelope.task
    {
        limits.max_buffered_bytes = budget;
    }
    envelope
}

pub async fn reduce(sealed: &Sealed, envelope: &TaskEnvelopeV3) -> ReduceOutcome {
    execute_run_partition(
        envelope,
        sealed.store.as_ref(),
        &sealed.authorized,
        &axon_scan_leaf::ManualClock::new(NOW),
        ReduceOptions::default(),
    )
    .await
    .unwrap()
}

/// The reducer's published rows `(k, n)`, read back from its receipt (one manifest page).
pub async fn rows(store: &dyn CommitStore, outcome: &ReduceOutcome) -> Vec<(i64, i64)> {
    use arrow_array::Array;
    let Ok(TaskOutputV3::ObjectsWritten { receipt }) = &outcome.result.outcome else {
        panic!("expected a receipt: {:?}", outcome.result.outcome)
    };
    let get = |key: String, bytes: u64| async move {
        store.get(&key, bytes).await.unwrap().unwrap().bytes
    };
    let text = get(receipt.receipt.key.clone(), receipt.receipt.bytes).await;
    let receipt = CompletionReceiptV3::from_json(std::str::from_utf8(&text).unwrap()).unwrap();
    let mut out = Vec::new();
    if let Some(page) = receipt.first_page {
        let text = get(page.key.clone(), page.bytes).await;
        let page = ManifestPageV3::from_json(std::str::from_utf8(&text).unwrap()).unwrap();
        for entry in page.entries {
            let bytes = get(entry.key.clone(), entry.bytes).await;
            let (_, batches) = axon_scan_leaf::export::decode_part(bytes, None).unwrap();
            for batch in batches {
                let k = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap();
                let n = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    out.push((k.value(i), n.value(i)));
                }
            }
        }
    }
    out.sort();
    out
}
