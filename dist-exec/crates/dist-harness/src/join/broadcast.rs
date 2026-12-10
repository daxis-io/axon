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

use axon_join_task::JoinMetrics;
use axon_scan_coordinator::{BroadcastJoinPlan, Placement};
use axon_scan_leaf::EpochClock;
use axon_scan_task::v3::{HashJoinSpecV3, ObjectRefV3, SealedInputRefV3, TaskIdentityV3};
use axon_scan_task::LeafErrorKindV1;
use futures::{stream, StreamExt};

use super::{add, JoinRunError, JoinSummary, JoinTaskSummary, Run, TaskReport};

impl Run<'_> {
    /// Reads and verifies the whole sealed broadcast build through the join's own build reader
    /// ([`axon_join_task::verify_broadcast_build`]: its accounting against the join's
    /// `max_buffered_bytes`, every document reserved before it is read and each part reserved
    /// at `PART_VERIFY_FACTOR` times its size before it is fetched; the seal's kind and
    /// routing, the manifest's decoded estimate, each part's size, SHA-256, fingerprint,
    /// partition, canonical form, rows and the decoded cap). Failures are the join's typed
    /// errors, attributed to the join stage's task `task_id`.
    async fn verify_build(
        &self,
        plan: &BroadcastJoinPlan,
        seal: &ObjectRefV3,
        task_id: &str,
    ) -> Result<(), JoinRunError> {
        let reference = SealedInputRefV3 {
            port: HashJoinSpecV3::port(plan.build_side()),
            input_root: plan.output_root.clone(),
            stage_id: plan.build.stage_id.clone(),
            partition: 0,
            schema_fingerprint: plan.build.fingerprint.clone(),
            seal: seal.clone(),
        };
        let identity = TaskIdentityV3 {
            execution_id: self.execution_id.into(),
            plan_digest: self.plan_digest.into(),
            stage_id: plan.join_stage_id.clone(),
            task_id: task_id.into(),
            fence: 1,
            invocation_id: "verify".into(),
        };
        axon_join_task::verify_broadcast_build(
            &identity,
            self.deadline_at_ms,
            &reference,
            &plan.build.spec,
            &plan.limits,
            self.output,
            self.authorized,
            &EpochClock,
            axon_join_task::JoinOptions::default(),
        )
        .await
        .map(|_| ())
        .map_err(|e| JoinRunError::Task {
            stage: plan.join_stage_id.clone(),
            task_id: task_id.into(),
            kind: e.kind.clone(),
            message: format!("verifying the sealed broadcast build: {}", e.message),
        })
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
