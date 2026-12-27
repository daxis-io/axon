use ballista_core::config::ExecutionMode;
use ballista_core::extension::SessionConfigExt;
use std::sync::Arc;

use bytes::BufMut;
use datafusion::common::{Result, tree_node::TreeNodeRecursion};
use datafusion::datasource::source_as_provider;
use datafusion::execution::{TaskContext, context::SQLOptions};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::logical_plan::{AsLogicalPlan, LogicalExtensionCodec};
use datafusion_proto::physical_plan::{AsExecutionPlan, PhysicalExtensionCodec};
use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};

use crate::admission::Provider;
use crate::rejected;

pub fn read_only_sql_options() -> SQLOptions {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_copy(false)
        .with_allow_statements(false)
}

/// The scheduler's logical ingress type. Even a client using the gRPC endpoint
/// directly must submit a read-only plan over admitted providers.
#[derive(Clone)]
pub struct ReadOnlyLogicalPlan(LogicalPlanNode);

impl std::fmt::Debug for ReadOnlyLogicalPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReadOnlyLogicalPlan")
    }
}

impl AsLogicalPlan for ReadOnlyLogicalPlan {
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        LogicalPlanNode::try_decode(bytes)
            .map(Self)
            .map_err(|_| rejected("invalid client logical plan"))
    }

    fn try_encode<B: BufMut>(&self, bytes: &mut B) -> Result<()> {
        self.0.try_encode(bytes)
    }

    fn try_into_logical_plan(
        &self,
        ctx: &TaskContext,
        codec: &dyn LogicalExtensionCodec,
    ) -> Result<LogicalPlan> {
        if !matches!(
            ctx.session_config().ballista_execution_mode(),
            Ok(ExecutionMode::Staged)
        ) {
            return Err(rejected("Delta scans require staged Ballista execution"));
        }
        let plan = self
            .0
            .try_into_logical_plan(ctx, codec)
            .map_err(|_| rejected("invalid or unadmitted client logical plan"))?;
        read_only_sql_options()
            .verify_plan(&plan)
            .map_err(|_| rejected("client logical plan must be read-only"))?;
        plan.apply_with_subqueries(|plan| {
            if let LogicalPlan::TableScan(scan) = plan {
                let provider = source_as_provider(&scan.source)
                    .map_err(|_| rejected("client logical plan reads an unadmitted table"))?;
                if !provider.is::<Provider>() {
                    return Err(rejected("client logical plan reads an unadmitted table"));
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(plan)
    }

    fn try_from_logical_plan(
        plan: &LogicalPlan,
        codec: &dyn LogicalExtensionCodec,
    ) -> Result<Self> {
        LogicalPlanNode::try_from_logical_plan(plan, codec).map(Self)
    }
}

/// Use this type for scheduler ingress and the stock physical format for
/// executor dispatch. Ballista accepts physical plans by default.
#[derive(Clone)]
pub struct RejectClientPhysicalPlan(PhysicalPlanNode);

impl std::fmt::Debug for RejectClientPhysicalPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RejectClientPhysicalPlan")
    }
}

impl AsExecutionPlan for RejectClientPhysicalPlan {
    fn try_decode(_: &[u8]) -> Result<Self> {
        Err(rejected("client-supplied physical plans are disabled"))
    }

    fn try_encode<B: BufMut>(&self, bytes: &mut B) -> Result<()> {
        self.0.try_encode(bytes)
    }

    fn try_into_physical_plan(
        &self,
        ctx: &TaskContext,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.try_into_physical_plan(ctx, codec)
    }

    fn try_from_physical_plan(
        plan: Arc<dyn ExecutionPlan>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<Self> {
        PhysicalPlanNode::try_from_physical_plan(plan, codec).map(Self)
    }
}
