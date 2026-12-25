use std::{fmt, io, sync::Arc};

use axon_scan_task::ScanTask;
use ballista_core::execution_plans::plan_algebra::PartitionSliceableResolver;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result, tree_node::TreeNodeRecursion};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};

use crate::admission::ScanNode;
use crate::rejected;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ScanAttempt {
    pub job: String,
    pub stage: usize,
    pub stage_attempt: usize,
    pub task: usize,
    pub task_attempt: u32,
    pub scan: u64,
    pub slice: usize,
}

impl ScanAttempt {
    fn new(tid: &str, scan: u64, slice: usize) -> Option<Self> {
        let mut segments = tid.strip_prefix("TID ")?.split('/');
        let job = segments.next()?;
        let (stage, stage_attempt) = segments.next()?.split_once('.')?;
        let (task, task_attempt) = segments.next()?.split_once('.')?;
        if segments.next().is_some()
            || job.is_empty()
            || !job.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return None;
        }
        Some(Self {
            job: job.into(),
            stage: stage.parse().ok()?,
            stage_attempt: stage_attempt.parse().ok()?,
            task: task.parse().ok()?,
            task_attempt: task_attempt.parse().ok()?,
            scan,
            slice,
        })
    }
}

/// The runner classifies a failure at the transport boundary. No remote error
/// text crosses into Ballista's plan display, status or scheduler logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanError {
    Transient,
    Terminal,
}

impl From<ScanError> for DataFusionError {
    fn from(error: ScanError) -> Self {
        match error {
            ScanError::Transient => {
                Self::IoError(io::Error::other("temporary scan runner failure"))
            }
            ScanError::Terminal => Self::Execution("terminal scan runner failure".into()),
        }
    }
}

#[async_trait::async_trait]
pub trait ScanRunner: Send + Sync {
    fn deadline(&self) -> Option<Instant> {
        None
    }

    async fn scan(
        &self,
        attempt: ScanAttempt,
        task: ScanTask,
        schema: SchemaRef,
    ) -> std::result::Result<
        BoxStream<'static, std::result::Result<RecordBatch, ScanError>>,
        ScanError,
    >;
}

pub(crate) struct Runner {
    pub inner: Arc<dyn ScanRunner>,
    pub slots: Arc<Semaphore>,
}

pub(crate) struct Scan {
    pub node: Arc<ScanNode>,
    pub slices: Vec<usize>,
    runner: Option<Arc<Runner>>,
    properties: Arc<PlanProperties>,
}

impl Scan {
    pub(crate) fn new(
        node: Arc<ScanNode>,
        slices: Vec<usize>,
        runner: Option<Arc<Runner>>,
    ) -> Result<Self> {
        let mut seen = std::collections::HashSet::with_capacity(slices.len());
        if slices
            .iter()
            .any(|&id| id >= node.plan.tasks.len() || !seen.insert(id))
        {
            return Err(rejected("invalid Delta scan slice IDs"));
        }
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(node.plan.schema.clone()),
            Partitioning::UnknownPartitioning(slices.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            node,
            slices,
            runner,
            properties,
        })
    }
}

impl fmt::Debug for Scan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, f)
    }
}

impl DisplayAs for Scan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "AxonDeltaScan: scan={}, slices={:?}",
            self.node.id, self.slices
        )
    }
}

impl ExecutionPlan for Scan {
    fn name(&self) -> &str {
        "AxonDeltaScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(rejected("Delta scan has no children"));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let slice = *self
            .slices
            .get(partition)
            .ok_or_else(|| rejected("invalid local scan partition"))?;
        let mut task = self.node.plan.tasks[slice].clone();
        if !self.node.table.matches_task(&task) {
            return Err(rejected("Delta task changed the admitted root or snapshot"));
        }
        let attempt = ctx
            .task_id()
            .and_then(|tid| ScanAttempt::new(&tid, self.node.id, slice))
            .ok_or_else(|| rejected("missing or invalid Ballista task identity"))?;
        task.set_attempt(attempt.task_attempt);
        let runner = self
            .runner
            .clone()
            .ok_or_else(|| rejected("Delta scan runner is missing"))?;
        let batch_size = ctx.session_config().batch_size();
        let schema = self.schema();
        let expected = schema.clone();
        let output = stream::once(async move {
            let acquire = runner.slots.clone().acquire_owned();
            let permit = match runner.inner.deadline() {
                Some(deadline) => timeout_at(deadline, acquire)
                    .await
                    .map_err(|_| ScanError::Terminal)?,
                None => acquire.await,
            }
            .map_err(|_| ScanError::Terminal)?;
            let batches = runner.inner.scan(attempt, task, expected.clone()).await?;
            Ok::<_, ScanError>(stream::try_unfold(
                (batches, permit, expected),
                |(mut batches, permit, expected)| async move {
                    let Some(batch) = batches.next().await.transpose()? else {
                        return Ok(None);
                    };
                    if batch.schema() != expected {
                        return Err(ScanError::Terminal);
                    }
                    Ok(Some((batch, (batches, permit, expected))))
                },
            ))
        })
        .try_flatten();
        let output = output
            .map_ok(move |batch| {
                let rows = batch.num_rows();
                if rows <= batch_size {
                    stream::iter([Ok::<_, ScanError>(batch)]).left_stream()
                } else {
                    stream::iter((0..rows).step_by(batch_size).map(move |offset| {
                        Ok(batch.slice(offset, (rows - offset).min(batch_size)))
                    }))
                    .right_stream()
                }
            })
            .try_flatten()
            .map_err(DataFusionError::from);
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
}

#[derive(Debug)]
pub struct ScanSliceResolver;

impl PartitionSliceableResolver for ScanSliceResolver {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        partitions: &[usize],
    ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
        let scan = plan.downcast_ref::<Scan>()?;
        Some((|| {
            if !children.is_empty() {
                return Err(rejected("Delta scan has no children"));
            }
            let slices = partitions
                .iter()
                .map(|&i| {
                    scan.slices
                        .get(i)
                        .copied()
                        .ok_or_else(|| rejected("invalid local scan partition"))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(
                Arc::new(Scan::new(scan.node.clone(), slices, scan.runner.clone())?)
                    as Arc<dyn ExecutionPlan>,
            )
        })())
    }
}
