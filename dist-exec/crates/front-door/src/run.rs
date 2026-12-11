//! Runs a [`Planned`] query through its `axon-dist-harness` driver with the execution's
//! [`RunControl`] and absolute deadline, and condenses the driver's summary into bounded
//! [`RunMetricsV1`]. Leaf tasks go to the scan Worker pool and native tasks (scans over the leaf
//! floor, reducers, joins, sorts, merges, windows) to the native executor service pool, by the
//! plan's placement.
use std::sync::Arc;

use axon_dist_harness::{
    run_export, run_join, run_order_by, run_reduce, run_row_number, Executor, ExportError,
    ExportOptions, JoinInput, JoinOptions, JoinRunError, ReduceOptions, ReduceRunError, RunControl,
    SortRunError, SortRunOptions, StageSummary,
};
use axon_object_commit::CommitStore;
use axon_scan_task::v3::OutputRootV3;
use object_store::ObjectStore;

use crate::api::{ManifestRefV1, RunMetricsV1, StageMetricsV1};
use crate::plan::Planned;

/// What every run shares.
#[derive(Clone)]
pub struct RunContext {
    pub table_store: Arc<dyn ObjectStore>,
    pub output: Arc<dyn CommitStore>,
    pub authorized: OutputRootV3,
    pub executor: Executor,
    /// Endpoint base URLs of the leaf (Worker) pool, to attribute invocations.
    pub leaf_endpoints: Vec<String>,
    pub max_concurrency: usize,
    pub task_concurrency: usize,
    pub native_max_buffered_bytes: u64,
    /// Native sort/window scratch for in-process runs (tests).
    pub scratch_root: Option<std::path::PathBuf>,
}

/// A typed run failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RunError {
    #[error("cancelled: {0}")]
    Cancelled(String),
    #[error("deadline exceeded at {deadline_at_ms} ms")]
    DeadlineExceeded { deadline_at_ms: u64 },
    #[error("execution conflict: {0}")]
    Conflict(String),
    #[error("publication outcome unknown: {0}")]
    OutcomeUnknown(String),
    #[error("task failed ({kind}): {message}")]
    Task { kind: String, message: String },
    #[error("plan refused: {0}")]
    Plan(String),
    #[error("{0}")]
    Failed(String),
}

impl From<ExportError> for RunError {
    fn from(e: ExportError) -> Self {
        match e {
            ExportError::Cancelled(r) => RunError::Cancelled(r),
            ExportError::DeadlineExceeded { deadline_at_ms } => {
                RunError::DeadlineExceeded { deadline_at_ms }
            }
            ExportError::Conflict(m) => RunError::Conflict(m),
            ExportError::OutcomeUnknown(m) => RunError::OutcomeUnknown(m),
            ExportError::CloseFailed(m) => RunError::OutcomeUnknown(m),
            ExportError::Plan(m) => RunError::Plan(m),
            ExportError::Task { kind, message, .. } => RunError::Task {
                kind: format!("{kind:?}"),
                message,
            },
            other => RunError::Failed(other.to_string()),
        }
    }
}

impl From<ReduceRunError> for RunError {
    fn from(e: ReduceRunError) -> Self {
        match e {
            ReduceRunError::Cancelled(r) => RunError::Cancelled(r),
            ReduceRunError::DeadlineExceeded { deadline_at_ms } => {
                RunError::DeadlineExceeded { deadline_at_ms }
            }
            ReduceRunError::Conflict(m) => RunError::Conflict(m),
            ReduceRunError::OutcomeUnknown { reason, .. } => RunError::OutcomeUnknown(reason),
            ReduceRunError::CloseFailed(m) => RunError::OutcomeUnknown(m),
            ReduceRunError::Plan(m) => RunError::Plan(m),
            ReduceRunError::Task { kind, message, .. } => RunError::Task {
                kind: format!("{kind:?}"),
                message,
            },
            other => RunError::Failed(other.to_string()),
        }
    }
}

impl From<JoinRunError> for RunError {
    fn from(e: JoinRunError) -> Self {
        match e {
            JoinRunError::Cancelled(r) => RunError::Cancelled(r),
            JoinRunError::DeadlineExceeded { deadline_at_ms } => {
                RunError::DeadlineExceeded { deadline_at_ms }
            }
            JoinRunError::Conflict(m) => RunError::Conflict(m),
            JoinRunError::OutcomeUnknown { reason, .. } => RunError::OutcomeUnknown(reason),
            JoinRunError::CloseFailed(m) => RunError::OutcomeUnknown(m),
            JoinRunError::Plan(p) => RunError::Plan(p.to_string()),
            JoinRunError::Task { kind, message, .. } => RunError::Task {
                kind: format!("{kind:?}"),
                message,
            },
            other => RunError::Failed(other.to_string()),
        }
    }
}

impl From<SortRunError> for RunError {
    fn from(e: SortRunError) -> Self {
        match e {
            SortRunError::Cancelled(r) => RunError::Cancelled(r),
            SortRunError::DeadlineExceeded { deadline_at_ms } => {
                RunError::DeadlineExceeded { deadline_at_ms }
            }
            SortRunError::Conflict(m) => RunError::Conflict(m),
            SortRunError::OutcomeUnknown { reason, .. } => RunError::OutcomeUnknown(reason),
            SortRunError::CloseFailed(m) => RunError::OutcomeUnknown(m),
            SortRunError::Plan(p) => RunError::Plan(p.to_string()),
            SortRunError::Task { kind, message, .. } => RunError::Task {
                kind: format!("{kind:?}"),
                message,
            },
            other => RunError::Failed(other.to_string()),
        }
    }
}

fn stage(name: &str, s: &StageSummary) -> StageMetricsV1 {
    StageMetricsV1 {
        stage: name.into(),
        tasks: s.tasks,
        leaf_tasks: s.placement.leaf,
        native_tasks: s.placement.native,
        attempts: s.attempts,
        retries: s.retries,
        http_resends: s.http_resends,
        parts: s.parts,
        rows: s.rows,
        bytes: s.bytes,
        peak_task_buffered: s.peak_task_buffered,
        wall_ms: s.wall.as_millis().min(u64::MAX as u128) as u64,
    }
}

impl RunContext {
    fn is_leaf(&self, endpoint: &str) -> bool {
        self.leaf_endpoints
            .iter()
            .any(|base| endpoint.starts_with(base.trim_end_matches('/')))
    }

    fn invocations<'a>(
        &self,
        metrics: &mut RunMetricsV1,
        endpoints: impl Iterator<Item = (&'a String, u64)>,
    ) {
        for (url, n) in endpoints {
            if self.is_leaf(url) {
                metrics.leaf_invocations += n;
            } else {
                metrics.native_invocations += n;
            }
        }
    }
}

fn finish(metrics: &mut RunMetricsV1, result_stage: &str) {
    if let Some(s) = metrics.stages.iter().find(|s| s.stage == result_stage) {
        metrics.result_rows = s.rows;
        metrics.result_parts = s.parts;
        metrics.result_bytes = s.bytes;
    }
    metrics.written_parts = metrics.stages.iter().map(|s| s.parts).sum();
    metrics.written_bytes = metrics.stages.iter().map(|s| s.bytes).sum();
    metrics.peak_accounted_bytes = metrics
        .stages
        .iter()
        .map(|s| s.peak_task_buffered)
        .max()
        .unwrap_or(0)
        .max(metrics.peak_accounted_bytes);
}

/// Runs `planned` to publication (or a typed failure; nothing is published on failure) under
/// the execution's absolute deadline `deadline_at_ms`, the instant fixed at admission, passed to
/// the driver unchanged (planning, task envelopes and the commit closure all use it).
pub async fn run(
    ctx: &RunContext,
    planned: Planned,
    control: RunControl,
    deadline_at_ms: u64,
    max_retries: u32,
) -> Result<(ManifestRefV1, RunMetricsV1), RunError> {
    let mut m = RunMetricsV1::default();
    let started = std::time::Instant::now();
    let manifest = match planned {
        Planned::Export { uri, request, spec } => {
            let options = ExportOptions {
                executor: ctx.executor.clone(),
                max_concurrency: ctx.max_concurrency,
                max_retries,
                native_max_buffered_bytes: ctx.native_max_buffered_bytes,
                deadline_at_ms: Some(deadline_at_ms),
                control,
                ..ExportOptions::default()
            };
            let (sealed, s) = run_export(
                &uri,
                request,
                spec,
                options,
                ctx.table_store.clone(),
                ctx.output.clone(),
                ctx.authorized.clone(),
            )
            .await?;
            m.stages.push(StageMetricsV1 {
                stage: sealed.stage_id.clone(),
                tasks: s.tasks,
                leaf_tasks: s.placement.leaf,
                native_tasks: s.placement.native,
                attempts: s.attempts,
                retries: s.retries,
                http_resends: s.http_resends,
                parts: s.parts,
                rows: s.rows,
                bytes: s.bytes,
                peak_task_buffered: s.peak_task_buffered,
                wall_ms: s.wall.as_millis() as u64,
            });
            for (url, e) in &s.endpoints {
                if ctx.is_leaf(url) {
                    m.leaf_invocations += e.receipts;
                    m.leaf_task_wall_ms += e.wall.as_millis() as u64;
                } else {
                    m.native_invocations += e.receipts;
                    m.native_task_wall_ms += e.wall.as_millis() as u64;
                }
            }
            finish(&mut m, &sealed.stage_id);
            ManifestRefV1::Export(sealed)
        }
        Planned::Aggregate { uri, request, spec } => {
            let options = ReduceOptions {
                executor: ctx.executor.clone(),
                max_concurrency: ctx.max_concurrency,
                reducer_concurrency: ctx.task_concurrency,
                max_retries,
                native_max_buffered_bytes: ctx.native_max_buffered_bytes,
                deadline_at_ms: Some(deadline_at_ms),
                control,
                ..ReduceOptions::default()
            };
            let (sealed, s) = run_reduce(
                &uri,
                request,
                spec,
                options,
                ctx.table_store.clone(),
                ctx.output.clone(),
                ctx.authorized.clone(),
            )
            .await?;
            m.stages.push(stage(&sealed.partial_stage_id, &s.partial));
            m.stages.push(stage(&sealed.final_stage_id, &s.final_stage));
            ctx.invocations(&mut m, s.endpoints.iter().map(|(k, v)| (k, *v)));
            m.native_invocations += s.reducers.len() as u64;
            m.peak_accounted_bytes = s
                .reducers
                .iter()
                .map(|r| r.metrics.peak_buffered_bytes)
                .max()
                .unwrap_or(0);
            finish(&mut m, &sealed.final_stage_id);
            ManifestRefV1::Reduce(sealed)
        }
        Planned::Join { left, right, spec } => {
            let options = JoinOptions {
                executor: ctx.executor.clone(),
                max_concurrency: ctx.max_concurrency,
                join_concurrency: ctx.task_concurrency,
                max_retries,
                deadline_at_ms: Some(deadline_at_ms),
                control,
                ..JoinOptions::default()
            };
            let input = |(uri, request): (String, axon_scan_coordinator::ScanRequest)| JoinInput {
                table_uri: uri,
                request,
                store: ctx.table_store.clone(),
            };
            let (sealed, s) = run_join(
                input(left),
                input(right),
                spec,
                options,
                ctx.output.clone(),
                ctx.authorized.clone(),
            )
            .await?;
            for (name, st) in [
                ("left", &s.left),
                ("right", &s.right),
                ("broadcast", &s.broadcast_stage),
            ] {
                if st.tasks > 0 {
                    m.stages.push(stage(name, st));
                }
            }
            m.stages.push(stage(&sealed.join_stage_id, &s.join_stage));
            ctx.invocations(&mut m, s.endpoints.iter().map(|(k, v)| (k, *v)));
            m.native_invocations += s.joins.len() as u64;
            m.peak_pool_bytes = s
                .joins
                .iter()
                .map(|j| j.metrics.peak_pool_bytes)
                .max()
                .unwrap_or(0);
            m.peak_accounted_bytes = s
                .joins
                .iter()
                .map(|j| j.metrics.peak_buffered_bytes)
                .max()
                .unwrap_or(0);
            finish(&mut m, &sealed.join_stage_id);
            ManifestRefV1::Join(sealed)
        }
        Planned::OrderBy { uri, request, spec } => {
            let options = sort_options(ctx, control, deadline_at_ms, max_retries);
            let (sealed, s) = run_order_by(
                JoinInput {
                    table_uri: uri,
                    request,
                    store: ctx.table_store.clone(),
                },
                spec,
                options,
                ctx.output.clone(),
                ctx.authorized.clone(),
            )
            .await?;
            sort_metrics(ctx, &mut m, &s);
            finish(&mut m, &sealed.result_stage_id);
            ManifestRefV1::OrderBy(sealed)
        }
        Planned::RowNumber { uri, request, spec } => {
            let options = sort_options(ctx, control, deadline_at_ms, max_retries);
            let (sealed, s) = run_row_number(
                JoinInput {
                    table_uri: uri,
                    request,
                    store: ctx.table_store.clone(),
                },
                spec,
                options,
                ctx.output.clone(),
                ctx.authorized.clone(),
            )
            .await?;
            sort_metrics(ctx, &mut m, &s);
            finish(&mut m, &sealed.window_stage_id);
            ManifestRefV1::RowNumber(sealed)
        }
    };
    m.wall_ms = started.elapsed().as_millis() as u64;
    Ok((manifest, m))
}

fn sort_options(
    ctx: &RunContext,
    control: RunControl,
    deadline_at_ms: u64,
    max_retries: u32,
) -> SortRunOptions {
    SortRunOptions {
        executor: ctx.executor.clone(),
        max_concurrency: ctx.max_concurrency,
        task_concurrency: ctx.task_concurrency,
        max_retries,
        deadline_at_ms: Some(deadline_at_ms),
        scratch_root: ctx.scratch_root.clone(),
        control,
        ..SortRunOptions::default()
    }
}

fn sort_metrics(ctx: &RunContext, m: &mut RunMetricsV1, s: &axon_dist_harness::SortSummary) {
    m.stages.push(stage("scan", &s.exchange));
    for (name, st) in &s.stages {
        m.stages.push(stage(name, st));
    }
    ctx.invocations(m, s.endpoints.iter().map(|(k, v)| (k, *v)));
    m.native_invocations += s.tasks.len() as u64;
    for t in &s.tasks {
        m.peak_pool_bytes = m.peak_pool_bytes.max(t.metrics.peak_pool_bytes);
        m.peak_accounted_bytes = m.peak_accounted_bytes.max(t.metrics.peak_buffered_bytes);
        m.spill_count += t.metrics.spill_count;
        m.spilled_bytes += t.metrics.spilled_bytes;
    }
}

/// The canonical commit root of front door execution `execution_id`:
/// `<authorized>x/<execution_id>/`, for a valid execution id only (one path segment, never
/// reserved), so a root is never another execution's parent or descendant. Readback and cleanup
/// compare roots for **equality** with it.
pub fn execution_root(
    authorized: &OutputRootV3,
    execution_id: &str,
) -> Result<OutputRootV3, String> {
    if !crate::api::valid_execution_id(execution_id) {
        return Err(format!("invalid execution id {execution_id:?}"));
    }
    OutputRootV3::parse(&format!("{}x/{execution_id}/", authorized.url()))
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_execution_root_is_one_segment_below_the_authorized_root() {
        let authorized = OutputRootV3::parse("s3://exchange/bench/").unwrap();
        assert_eq!(
            execution_root(&authorized, "q-1").unwrap().url(),
            "s3://exchange/bench/x/q-1/"
        );
        for bad in ["", "q-1/sub", "../q", "_control", "q 1"] {
            assert!(execution_root(&authorized, bad).is_err(), "{bad:?}");
        }
    }
}
