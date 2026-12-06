//! The broadcast route of [`super::run_join`] (Milestone 3 PR 5).
//!
//! 1. **Build (`broadcast`).** Every scan task of the dimension side runs as a `ScanToObjects`
//!    task with a `BroadcastExchange` sink on its planned placement (Workers or native), writing
//!    its filtered rows in the `axon-row-exchange-v1` codec with single routing. Acceptance
//!    decodes every part, as for any exchange. The stage is **sealed once**: the immutable
//!    broadcast build every probe task reads.
//! 2. **Admission.** Before any probe task starts, the sealed build's manifest bytes (its
//!    decoded estimate: the codec is uncompressed Arrow IPC) must be within the plan's
//!    `max_build_bytes`, and those bytes times the number of probe tasks within
//!    `max_replicated_bytes`; otherwise the run fails with a typed `LimitExceeded` and nothing
//!    is published.
//! 3. **Join (`join`).** One `BroadcastJoin` per probe scan task, native placement only: it runs
//!    its probe scan itself and joins it with the whole build (the probe side is never
//!    exchanged). A failed or lost join task reruns alone, at a new fence, from the same seal.
//!    The stage is sealed and its totals read back, then the caller publishes it.
use std::time::Instant;

use axon_join_task::{JoinMetrics, DOCUMENT_DECODE_FACTOR};
use axon_object_commit::{ConsumeError, ConsumerOptions, SealedInput};
use axon_scan_coordinator::{BroadcastJoinPlan, Placement};
use axon_scan_leaf::export::encoder::slice_cost;
use axon_scan_leaf::export::row_exchange::ExpectedPart;
use axon_scan_leaf::export::{decode_row_exchange_part, RowExchangeHeaderInspector};
use axon_scan_task::v3::{HashJoinSpecV3, ObjectRefV3, OutputKindV3, SealedInputRefV3};
use axon_scan_task::LeafErrorKindV1;
use futures::{stream, StreamExt};

use super::{add, JoinRunError, JoinSummary, JoinTaskSummary, Run, TaskReport};

/// The coordinator's read budget for verifying a sealed broadcast build itself (documents at
/// [`DOCUMENT_DECODE_FACTOR`] times their declared sizes; one part at a time on top).
const VERIFY_DOCUMENT_BYTES: u64 = 64 << 20;

impl Run<'_> {
    /// Reads and verifies the whole sealed broadcast build as a broadcast join would before its
    /// result can exist: the seal (a `BroadcastExchange` stage routed as the build spec), every
    /// receipt and page (size, SHA-256, identity, dense sequences, totals; each document
    /// reserved before it is read), every part (size and SHA-256 against its manifest entry,
    /// within `max_part_bytes`), its header (fingerprint, partition), its canonical encoding,
    /// every row's partition, its row count, and the decoded bytes against the admitted cap.
    /// Failures are typed like a join task's (`Corrupt`, `LimitExceeded`, `Io`) and attributed to
    /// the join stage's task `task_id`.
    async fn verify_build(
        &self,
        plan: &BroadcastJoinPlan,
        seal: &ObjectRefV3,
        task_id: &str,
    ) -> Result<(), JoinRunError> {
        let typed = |kind: LeafErrorKindV1, message: String| JoinRunError::Task {
            stage: plan.join_stage_id.clone(),
            task_id: task_id.into(),
            kind,
            message: format!("verifying the sealed broadcast build: {message}"),
        };
        let consume = |e: ConsumeError| {
            let kind = if let ConsumeError::TooLarge { .. } = e {
                LeafErrorKindV1::LimitExceeded
            } else if e.is_structural() {
                LeafErrorKindV1::Corrupt
            } else {
                LeafErrorKindV1::Io
            };
            typed(kind, e.to_string())
        };
        let seal_bytes = seal.bytes.saturating_mul(DOCUMENT_DECODE_FACTOR);
        if seal_bytes > VERIFY_DOCUMENT_BYTES {
            return Err(typed(
                LeafErrorKindV1::LimitExceeded,
                format!(
                    "the seal's {} bytes are over the verification budget",
                    seal.bytes
                ),
            ));
        }
        let reference = SealedInputRefV3 {
            port: HashJoinSpecV3::port(plan.build_side()),
            input_root: plan.output_root.clone(),
            stage_id: plan.build.stage_id.clone(),
            partition: 0,
            schema_fingerprint: plan.build.fingerprint.clone(),
            seal: seal.clone(),
        };
        let max_part_bytes = plan.limits.max_part_bytes;
        let sealed = SealedInput::open_with(
            self.output,
            &reference,
            self.execution_id,
            self.plan_digest,
            self.authorized,
            ConsumerOptions {
                max_part_bytes,
                retries: 3,
            },
        )
        .await
        .map_err(consume)?;
        if sealed.seal().output != OutputKindV3::BroadcastExchange
            || sealed.seal().partitioning != plan.build.spec.partitioning()
        {
            return Err(typed(
                LeafErrorKindV1::Corrupt,
                "the stored seal is not a broadcast build routed as its spec".into(),
            ));
        }
        let mut cursor = sealed.parts();
        let mut receipt = 0u64;
        let mut decoded_bytes = 0u64;
        loop {
            let next = cursor
                .next_budgeted(|what, object| {
                    let documents = if what == "receipt" {
                        receipt = object.bytes;
                        object.bytes
                    } else {
                        receipt.saturating_add(object.bytes)
                    };
                    let held = documents
                        .saturating_mul(DOCUMENT_DECODE_FACTOR)
                        .saturating_add(seal_bytes);
                    if held > VERIFY_DOCUMENT_BYTES {
                        return Err(ConsumeError::TooLarge {
                            what,
                            key: object.key.clone(),
                            limit: VERIFY_DOCUMENT_BYTES,
                            size: held,
                        });
                    }
                    Ok(())
                })
                .await
                .map_err(consume)?;
            let Some(part) = next else { break };
            let entry = part.entry().clone();
            if entry.bytes > max_part_bytes {
                return Err(typed(
                    LeafErrorKindV1::LimitExceeded,
                    format!(
                        "part {} has {} bytes, over max_part_bytes {max_part_bytes}",
                        entry.key, entry.bytes
                    ),
                ));
            }
            let bytes = sealed
                .read_part(&part, &RowExchangeHeaderInspector)
                .await
                .map_err(consume)?;
            let decoded = decode_row_exchange_part(
                &bytes,
                Some(ExpectedPart {
                    spec: &plan.build.spec,
                    partition: 0,
                }),
            )
            .map_err(|e| typed(e.kind.clone(), format!("part {}: {}", entry.key, e.message)))?;
            if decoded.rows != entry.rows {
                return Err(typed(
                    LeafErrorKindV1::Corrupt,
                    format!(
                        "part {} holds {} rows, its manifest entry {}",
                        entry.key, decoded.rows, entry.rows
                    ),
                ));
            }
            decoded_bytes = decoded
                .batches
                .iter()
                .map(slice_cost)
                .fold(decoded_bytes, u64::saturating_add);
            if decoded_bytes > plan.max_build_bytes {
                return Err(typed(
                    LeafErrorKindV1::LimitExceeded,
                    format!(
                        "the build decodes to more than {decoded_bytes} bytes, over \
                         max_build_bytes {}",
                        plan.max_build_bytes
                    ),
                ));
            }
        }
        Ok(())
    }

    async fn build_task(
        &self,
        plan: &BroadcastJoinPlan,
        index: usize,
    ) -> Result<TaskReport, JoinRunError> {
        let task = &plan.build.tasks[index];
        let task_id = task.task_id().to_string();
        let placement = self.placement(task.placement, index);
        self.drive(
            &plan.build.stage_id,
            &task_id,
            placement,
            Some(plan.build_side()),
            Self::exchange_faults(&self.options.faults.broadcast, &task_id),
            |fence, invocation| {
                plan.build_envelope(index, fence, invocation, self.deadline_at_ms)
                    .map_err(|e| JoinRunError::Invalid(e.to_string()))
            },
        )
        .await
    }

    async fn broadcast_join_task(
        &self,
        plan: &BroadcastJoinPlan,
        index: usize,
        build_seal: &ObjectRefV3,
    ) -> Result<(usize, TaskReport), JoinRunError> {
        let task_id = plan.probes[index].task_id.clone();
        let report = self
            .drive(
                &plan.join_stage_id,
                &task_id,
                Placement::Native,
                Some(plan.probe_side()),
                self.join_faults(None, &task_id),
                |fence, invocation| {
                    plan.join_envelope(index, fence, invocation, self.deadline_at_ms, build_seal)
                        .map_err(|e| JoinRunError::Invalid(e.to_string()))
                },
            )
            .await?;
        Ok((index, report))
    }

    /// Runs the broadcast route (see the module docs). Returns the build's seal and the join
    /// stage's.
    pub(super) async fn broadcast_route(
        &self,
        plan: &BroadcastJoinPlan,
        summary: &mut JoinSummary,
    ) -> Result<(Vec<(String, ObjectRefV3)>, ObjectRefV3), JoinRunError> {
        let options = self.options;
        // Both stages are known at planning (one join per probe scan task): registered first.
        self.register(&plan.build_stage_plan()).await?;
        self.register(&plan.join_stage_plan()).await?;
        // Stage 1: the broadcast build, scanned once.
        let started = Instant::now();
        if let Some(empty) = &plan.build.empty {
            self.empty_task(&plan.build.stage_id, empty).await?;
        }
        let mut reports = stream::iter(0..plan.build.tasks.len())
            .map(|index| self.build_task(plan, index))
            .buffer_unordered(options.max_concurrency);
        while let Some(report) = reports.next().await {
            let report = report?;
            add(&mut summary.broadcast_stage, &report);
            for (url, n) in report.endpoints {
                *summary.endpoints.entry(url).or_default() += n;
            }
        }
        drop(reports);
        let build_seal = self
            .seal_into(&plan.build.stage_id, &mut summary.broadcast_stage)
            .await?;
        summary.broadcast_stage.wall = started.elapsed();
        if options.faults.corrupt_build_part {
            self.corrupt_first_part(
                &plan.output_root,
                (&plan.build.stage_id, &plan.build.fingerprint),
                1,
                &build_seal,
            )
            .await?;
        }
        // Admission of the sealed build, before any probe task starts.
        let bytes = summary.broadcast_stage.bytes;
        let probes = plan.probes.len() as u64;
        // No probe task replicates nothing: a fully pruned probe side is admitted on the build
        // cap alone (and the build is still verified below).
        let replicated = bytes.saturating_mul(probes);
        summary.broadcast_build_bytes = bytes;
        summary.broadcast_replicated_bytes = replicated;
        let declined = |message: String| JoinRunError::Task {
            stage: plan.join_stage_id.clone(),
            task_id: "*".into(),
            kind: LeafErrorKindV1::LimitExceeded,
            message,
        };
        if bytes > plan.max_build_bytes {
            return Err(declined(format!(
                "declined before any probe task started: the sealed broadcast build holds \
                 {bytes} bytes (its decoded estimate), over max_build_bytes {} (use the hash \
                 route)",
                plan.max_build_bytes
            )));
        }
        if replicated > plan.max_replicated_bytes {
            return Err(declined(format!(
                "declined before any probe task started: the broadcast build's {bytes} bytes \
                 replicated to {probes} probe tasks is {replicated} bytes, over \
                 max_replicated_bytes {} (use the hash route)",
                plan.max_replicated_bytes
            )));
        }
        // Stage 2: one fused probe scan + join per probe scan task.
        let started = Instant::now();
        if let Some(empty) = &plan.empty_join {
            // No probe task reads the build: an empty probe side skips the join, never the
            // build's verification, which the coordinator does itself before the empty result.
            self.verify_build(plan, &build_seal, &empty.task_id).await?;
            self.empty_task(&plan.join_stage_id, empty).await?;
        }
        let mut joins = vec![JoinTaskSummary::default(); plan.probes.len()];
        let mut reports = stream::iter(0..plan.probes.len())
            .map(|index| self.broadcast_join_task(plan, index, &build_seal))
            .buffer_unordered(options.join_concurrency);
        while let Some(report) = reports.next().await {
            let (index, report) = report?;
            add(&mut summary.join_stage, &report);
            joins[index] = JoinTaskSummary {
                partition: 0,
                task_id: plan.probes[index].task_id.clone(),
                split: None,
                attempts: report.attempts,
                fence: report.fence,
                metrics: report
                    .metrics
                    .as_deref()
                    .and_then(JoinMetrics::from_header_json)
                    .unwrap_or_default(),
                endpoint: report.endpoint,
            };
        }
        drop(reports);
        let seal = self
            .seal_into(&plan.join_stage_id, &mut summary.join_stage)
            .await?;
        summary.join_stage.wall = started.elapsed();
        summary.joins = joins;
        Ok((vec![(plan.build.stage_id.clone(), build_seal)], seal))
    }
}
