#[cfg(test)]
pub(crate) mod logging;
mod rpc;
#[cfg(test)]
mod tests;

use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::{Schema, SchemaRef};
use arrow_flight::flight_service_server::FlightServiceServer;
use axon_scan_task::ScanTask;
use axon_scan_task::stream::{Identity, Metrics};
use ballista_core::BALLISTA_PROTOCOL_VERSION;
use ballista_core::config::{
    BALLISTA_ADAPTIVE_PLANNER_ENABLED, BALLISTA_CLIENT_PULL, BALLISTA_EXECUTION_MODE,
    BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK, BALLISTA_SEMI_JOIN_REDUCTION,
    BALLISTA_SHUFFLE_WRITER_CHANNEL_CAPACITY, TaskSchedulingPolicy,
};
use ballista_core::execution_plans::DistributedQueryExec;
use ballista_core::extension::SessionConfigExt;
use ballista_core::registry::BallistaFunctionRegistry;
use ballista_core::serde::BallistaCodec;
use ballista_core::serde::protobuf::{
    ExecutorOperatingSystemSpecification, ExecutorRegistration, ExecutorResource,
    ExecutorSpecification, executor_resource::Resource, scheduler_grpc_client::SchedulerGrpcClient,
    scheduler_grpc_server::SchedulerGrpcServer,
};
use ballista_core::shutdown::ShutdownNotifier;
use ballista_core::utils::{
    GrpcServerConfig, create_grpc_server, default_session_builder, tcp_incoming_from_listener,
};
use ballista_executor::executor::{Executor, TasksDrainedFuture};
use ballista_executor::executor_process::ExecutorProcessConfig;
use ballista_executor::executor_server;
use ballista_executor::flight_service::BallistaFlightService;
use ballista_executor::metrics::LoggingMetricsCollector;
use ballista_scheduler::cluster::BallistaCluster;
use ballista_scheduler::config::{SchedulerConfig, TaskDistributionPolicy};
use ballista_scheduler::scheduler_process::create_scheduler;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
use futures::TryStreamExt;
use futures::stream::{self, BoxStream};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, timeout, timeout_at};
use uuid::Uuid;

use crate::admission::PlanningBudget;
use crate::guest::{Gate, validate_result_schema};
use crate::process::{
    QUERY_BYTES, SCRATCH_BYTES, ScratchMonitor, check_exit_deadline, check_usage, request_cancel,
    scratch_root,
};
use crate::{
    AdmissionRegistry, HttpScanRunner, ReadOnlyLogicalPlan, RejectClientPhysicalPlan, ScanAttempt,
    ScanError, ScanLogicalCodec, ScanPhysicalCodec, ScanRunner, ScanSliceResolver, TableSpec,
    read_only_sql_options, rejected,
};
use rpc::{HostRpc, SUBMITTER_HEADER};

const EXECUTOR_ID: &str = "axon-host-executor";
const VCORES: usize = 3;
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(5);
static HOST_SLOT: Semaphore = Semaphore::const_new(1);

/// Trusted admission and execution settings for one query.
pub struct HostQuery {
    pub sql: String,
    pub tables: Vec<TableSpec>,
    pub worker: SocketAddr,
    pub leaf_secret: String,
    pub deadline: Instant,
    pub max_concurrent_scans: NonZeroUsize,
    pub adaptive: bool,
    pub one_slice_per_task: bool,
}

enum Backend {
    Loopback(SocketAddr, String),
    Gate(Arc<Gate>),
}

struct Query {
    sql: String,
    tables: Vec<TableSpec>,
    backend: Backend,
    deadline: Instant,
    max_concurrent_scans: NonZeroUsize,
    adaptive: bool,
    one_slice_per_task: bool,
}

impl From<HostQuery> for Query {
    fn from(query: HostQuery) -> Self {
        Self {
            sql: query.sql,
            tables: query.tables,
            backend: Backend::Loopback(query.worker, query.leaf_secret),
            deadline: query.deadline,
            max_concurrent_scans: query.max_concurrent_scans,
            adaptive: query.adaptive,
            one_slice_per_task: query.one_slice_per_task,
        }
    }
}

pub enum QueryEvent {
    Schema(SchemaRef),
    Batch(RecordBatch),
}

/// A private Ballista host for one submission. Rows are provisional until
/// `finish` returns success. Dropping the handle cancels the query.
pub struct TrustedQuery {
    events: mpsc::Receiver<QueryEvent>,
    result: oneshot::Receiver<Result<()>>,
    cancel: watch::Sender<Option<&'static str>>,
    thread: Option<std::thread::JoinHandle<()>>,
    upload_limit: Option<usize>,
}

impl TrustedQuery {
    /// Start after [crate::prepare_guest_process] and [crate::arm_guest_exit].
    /// The query deadline may not exceed the armed deadline.
    pub fn start(
        query: HostQuery,
        record_metrics: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::start_checked(query.into(), record_metrics)
    }

    pub(crate) fn start_guest(
        sql: String,
        tables: Vec<TableSpec>,
        gate: Arc<Gate>,
    ) -> Result<Self> {
        let stats = gate.clone();
        Self::start_checked(
            Query {
                sql,
                tables,
                deadline: gate.deadline,
                backend: Backend::Gate(gate),
                max_concurrent_scans: NonZeroUsize::new(crate::guest::WORKER_CONCURRENCY).unwrap(),
                adaptive: false,
                one_slice_per_task: false,
            },
            move |_, metrics| stats.record_scan(metrics),
        )
    }

    #[cfg(test)]
    pub(crate) fn start_guest_test(
        sql: String,
        tables: Vec<TableSpec>,
        gate: Arc<Gate>,
    ) -> Result<Self> {
        Self::launch_inner(
            Query {
                sql,
                tables,
                deadline: gate.deadline,
                backend: Backend::Gate(gate),
                max_concurrent_scans: NonZeroUsize::new(crate::guest::WORKER_CONCURRENCY).unwrap(),
                adaptive: false,
                one_slice_per_task: false,
            },
            |_, _| {},
            |_, _, _, _| {},
            None,
        )
    }

    fn start_checked(
        query: Query,
        record_metrics: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
    ) -> Result<Self> {
        let scratch = scratch_root()?;
        check_exit_deadline(query.deadline.into_std())?;
        Self::launch_inner(query, record_metrics, |_, _, _, _| {}, Some(scratch))
    }

    #[cfg(test)]
    pub(crate) fn start_loopback_test(
        query: HostQuery,
        record_metrics: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::launch(query, record_metrics, |_, _, _, _| {})
    }

    #[cfg(test)]
    pub(crate) fn launch(
        query: HostQuery,
        record_metrics: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
        observe: impl FnOnce([SocketAddr; 3], &Arc<AdmissionRegistry>, &str, &str) + Send + 'static,
    ) -> Result<Self> {
        Self::launch_inner(query.into(), record_metrics, observe, None)
    }

    fn launch_inner(
        query: Query,
        record_metrics: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
        observe: impl FnOnce([SocketAddr; 3], &Arc<AdmissionRegistry>, &str, &str) + Send + 'static,
        root: Option<&'static Path>,
    ) -> Result<Self> {
        let upload_limit = match &query.backend {
            Backend::Loopback(..) => None,
            Backend::Gate(gate) => Some(gate.upload_limit),
        };
        let (send_events, events) = mpsc::channel(1);
        let (complete, result) = oneshot::channel();
        let cancel = match &query.backend {
            Backend::Loopback(..) => watch::channel(None).0,
            Backend::Gate(gate) => gate.stopped.clone(),
        };
        let mut cancelled = cancel.subscribe();
        let scratch_cancel = cancel.clone();
        let thread = std::thread::Builder::new()
            .name("axon-ballista-query".into())
            .spawn(move || {
                let outcome = (|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .on_thread_start(quiet_blocking_worker)
                        .build()
                        .map_err(|_| host_error("host runtime failed"))?;
                    let slot = runtime.block_on(async {
                        tokio::select! {
                            biased;
                            reason = cancel_reason(&mut cancelled) => Err(host_error(reason)),
                            result = timeout_at(query.deadline, HOST_SLOT.acquire()) => {
                                result
                                    .map_err(|_| host_error("query deadline expired"))?
                                    .map_err(|_| host_error("host query slot closed"))
                            }
                        }
                    })?;
                    let scratch = match root {
                        Some(root) => tempfile::tempdir_in(root),
                        None => tempfile::tempdir(),
                    }
                    .map_err(|_| host_error("host work directory failed"))?;
                    let monitor = root
                        .map(|_| ScratchMonitor::start(scratch.path().to_owned(), scratch_cancel))
                        .transpose()?;
                    let path = scratch
                        .path()
                        .to_str()
                        .ok_or_else(|| host_error("host work directory must be UTF-8"))?;
                    let planning = PlanningBudget::new(query.deadline);
                    let result = catch_unwind(AssertUnwindSafe(|| {
                        runtime.block_on(run(
                            query,
                            record_metrics,
                            observe,
                            send_events,
                            cancelled.clone(),
                            path,
                            &planning,
                        ))
                    }))
                    .unwrap_or_else(|_| Err(host_error("host query panicked")));
                    planning.stop();
                    // A failed physical plan can drop siblings' join handles.
                    // Their blocking work still depends on this runtime's I/O and timer drivers.
                    runtime.block_on(planning.drain());
                    // The pinned scheduler has background tasks which outlive its gRPC server.
                    drop(runtime);
                    drop(monitor);
                    let check = root.map(|_| check_usage(scratch.path()));
                    let cancelled = *cancelled.borrow();
                    let cleaned = scratch
                        .close()
                        .map_err(|_| host_error("host scratch cleanup failed"));
                    drop(slot);
                    cleaned?;
                    if let Some(reason) = cancelled {
                        return Err(host_error(reason));
                    }
                    if let Some(checked) = check {
                        checked.map_err(host_error)?;
                    }
                    result
                })();
                let _ = complete.send(outcome);
            })
            .map_err(|_| host_error("host thread failed"))?;
        Ok(Self {
            events,
            result,
            cancel,
            thread: Some(thread),
            upload_limit,
        })
    }

    /// The authority's upload allowance for a guest query.
    pub fn guest_upload_limit(&self) -> Option<usize> {
        self.upload_limit
    }

    pub async fn next_event(&mut self) -> Option<QueryEvent> {
        self.events.recv().await
    }

    pub fn cancel(&mut self) {
        request_cancel(&self.cancel, "query cancelled");
    }

    /// Waits for shutdown and returns the final query outcome.
    /// Cancellation or a failed final scratch check during shutdown also
    /// invalidates a result whose rows have already been delivered.
    pub async fn finish(mut self) -> Result<()> {
        while self.next_event().await.is_some() {}
        let outcome = (&mut self.result).await;
        self.thread
            .take()
            .unwrap()
            .join()
            .map_err(|_| host_error("host query thread failed"))?;
        outcome.map_err(|_| host_error("host ended before reporting the outcome"))?
    }
}

impl Drop for TrustedQuery {
    fn drop(&mut self) {
        if self.thread.is_some() {
            self.cancel();
        }
    }
}

fn quiet_blocking_worker() {
    // The coordinator resolves snapshots in a nested spawn_blocking. Keep
    // its worker dispatch quiet for the lifetime of this runtime thread.
    thread_local! {
        static DISPATCH: tracing::dispatcher::DefaultGuard =
            tracing::dispatcher::set_default(&tracing::Dispatch::none());
    }
    DISPATCH.with(|_| {});
}

pub(crate) fn host_error(message: &'static str) -> DataFusionError {
    DataFusionError::Execution(message.into())
}

async fn cancel_reason(cancelled: &mut watch::Receiver<Option<&'static str>>) -> &'static str {
    match cancelled.wait_for(Option::is_some).await {
        Ok(reason) => reason.unwrap_or("query cancelled"),
        Err(_) => "query cancelled",
    }
}

fn host_config(adaptive: bool, one_slice: bool, guest: bool) -> SessionConfig {
    let config = SessionConfig::new_with_ballista()
        .with_target_partitions(VCORES)
        .set_bool("datafusion.optimizer.expand_views_at_output", guest)
        .set_str(BALLISTA_EXECUTION_MODE, "staged")
        .set_bool(BALLISTA_CLIENT_PULL, false)
        .set_bool(BALLISTA_ADAPTIVE_PLANNER_ENABLED, adaptive)
        .set_str(
            BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK,
            if one_slice { "1" } else { "0" },
        );
    if guest {
        // The scheduler runs this rewrite after the guest has reserved its scans.
        config
            .with_batch_size(1024)
            .set_str(BALLISTA_SHUFFLE_WRITER_CHANNEL_CAPACITY, "1")
            .set_bool(BALLISTA_SEMI_JOIN_REDUCTION, false)
    } else {
        config
    }
}

fn query_runtime(scratch: &str) -> Result<Arc<RuntimeEnv>> {
    RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(QUERY_BYTES)))
        .with_temp_file_path(scratch)
        .with_max_temp_directory_size(SCRATCH_BYTES)
        .build_arc()
        .map_err(|_| host_error("guest_query_runtime_failed"))
}

fn scheduler_session(config: SessionConfig, runtime: Arc<RuntimeEnv>) -> Result<SessionState> {
    let session = default_session_builder(config)?;
    let id = session.session_id().to_owned();
    Ok(SessionStateBuilder::new_from_existing(session)
        .with_session_id(id)
        .with_runtime_env(runtime)
        .build())
}

fn planner_context(config: SessionConfig, runtime: Arc<RuntimeEnv>) -> SessionContext {
    SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features()
            .build(),
    )
}

fn query_executor(
    metadata: ExecutorRegistration,
    scratch: &str,
    runtime: Arc<RuntimeEnv>,
    config: SessionConfig,
    planner: &SessionState,
) -> Executor {
    Executor::with_default_execution_engine(
        metadata,
        scratch,
        Arc::new(move |_| {
            #[cfg(test)]
            tests::observe_pool(2, &runtime);
            Ok(runtime.clone())
        }),
        Arc::new(move || config.clone()),
        Arc::new(BallistaFunctionRegistry::from(planner)),
        Arc::new(LoggingMetricsCollector::default()),
        VCORES,
    )
}

async fn bind_loopback() -> Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(|_| host_error("host listener bind failed"))?;
    let address = listener
        .local_addr()
        .map_err(|_| host_error("host listener address failed"))?;
    Ok((listener, address))
}

fn finalize_guest_plan(state: &SessionState, plan: LogicalPlan) -> Result<LogicalPlan> {
    // The scheduler optimizes again, which can expand views only exposed by the first pass.
    let plan = state
        .optimize(&plan)
        .map_err(|_| rejected("cannot finalize guest result schema"))?;
    validate_result_schema(plan.schema().as_arrow()).map_err(host_error)?;
    Ok(plan)
}

fn validate_guest_result_types(plan: &LogicalPlan, physical: &Schema) -> Result<()> {
    let declared = plan
        .schema()
        .as_arrow()
        .fields()
        .iter()
        .map(|field| field.data_type());
    if !declared.eq(physical.fields().iter().map(|field| field.data_type())) {
        return Err(host_error("guest_result_schema_mismatch"));
    }
    Ok(())
}

fn guest_scan_count(
    plan: Arc<dyn ExecutionPlan>,
    config: &datafusion::common::config::ConfigOptions,
) -> Result<usize> {
    use ballista_scheduler::planner::{DefaultDistributedPlanner, DistributedPlanner};
    use datafusion::physical_expr::Distribution;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;

    fn count(plan: &dyn ExecutionPlan, repeated: bool, multi_partition: bool) -> Result<usize> {
        if let Some(scan) = plan.downcast_ref::<crate::scan::Scan>() {
            return if repeated {
                Err(host_error("guest_scan_repeated_build"))
            } else {
                Ok(scan.slices.len())
            };
        }
        let whole = plan.is::<CoalescePartitionsExec>() || plan.is::<SortPreservingMergeExec>();
        let requirements = plan.input_distribution_requirements();
        let mut slices = 0usize;
        for (index, child) in plan.children().into_iter().enumerate() {
            let collects = whole
                || matches!(
                    requirements.per_child_distributions().nth(index),
                    Some(Distribution::SinglePartition)
                );
            let child_repeated = repeated || (multi_partition && collects);
            slices = slices.saturating_add(count(child.as_ref(), child_repeated, multi_partition)?);
        }
        Ok(slices)
    }

    let mut planner = DefaultDistributedPlanner::new();
    let stages = planner
        .plan_query_stages(&"guest-preflight".to_owned().into(), plan, config)
        .map_err(|_| host_error("guest_stage_planning"))?;
    let mut slices = 0usize;
    for stage in stages {
        let plan = stage.children()[0];
        let multi = plan.properties().output_partitioning().partition_count() > 1;
        slices = slices.saturating_add(count(plan.as_ref(), false, multi)?);
    }
    Ok(slices)
}

async fn run(
    query: Query,
    record_metrics: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
    observe: impl FnOnce([SocketAddr; 3], &Arc<AdmissionRegistry>, &str, &str),
    output: mpsc::Sender<QueryEvent>,
    mut cancelled: watch::Receiver<Option<&'static str>>,
    scratch: &str,
    planning: &PlanningBudget,
) -> Result<()> {
    let deadline = query.deadline;
    let stopped = planning.subscribe();
    let (http, gate) = match query.backend {
        Backend::Loopback(worker, secret) => (
            HttpScanRunner::new(worker, &secret, deadline, record_metrics)
                .map_err(DataFusionError::from)?,
            None,
        ),
        Backend::Gate(gate) => (
            HttpScanRunner::through_guest_gate(gate.clone(), record_metrics),
            Some(gate),
        ),
    };
    let registry = Arc::new(AdmissionRegistry::for_host(planning.clone(), gate.clone()));
    let runner = Arc::new(HostRunner { http, stopped });
    let config = host_config(query.adaptive, query.one_slice_per_task, gate.is_some());
    let submitter = Uuid::new_v4().to_string();
    let client_config = config
        .clone()
        .with_ballista_grpc_metadata([(SUBMITTER_HEADER.into(), submitter.clone())].into());
    let runtime = query_runtime(scratch)?;
    let ctx = planner_context(client_config, runtime.clone());
    #[cfg(test)]
    {
        crate::real_worker::rss::pool(&ctx.runtime_env().memory_pool);
        tests::observe_pool(0, &ctx.runtime_env());
    }
    let plan = tokio::select! {
        reason = cancel_reason(&mut cancelled) => return Err(host_error(reason)),
        result = timeout_at(deadline, async {
            if gate.is_none() {
                tracing::info!("Planning an admitted Ballista query");
            }
            for table in query.tables {
                let name = table.name.clone();
                let table = registry.admit(table).await?;
                ctx.register_table(name.as_str(), table)
                    .map_err(|_| rejected("cannot register admitted Delta table"))?;
            }
            let plan = ctx.sql_with_options(&query.sql, read_only_sql_options()).await
                .and_then(|frame| frame.into_optimized_plan())
                .map_err(|_| rejected("cannot plan read-only SQL"))?;
            let state = ctx.state();
            let plan = if gate.is_some() {
                finalize_guest_plan(&state, plan)?
            } else {
                plan
            };
            // Plan every scan before opening a Worker connection. The scheduler
            // independently validates the projected scans it creates on decode.
            let physical = state.create_physical_plan(&plan).await
                .map_err(|_| rejected("query cannot use the admitted Worker slices"))?;
            if let Some(gate) = &gate {
                validate_guest_result_types(&plan, &physical.schema())?;
                let slices = guest_scan_count(physical, config.options())?;
                gate.reserve(slices).map_err(host_error)?;
            }
            Ok::<_, DataFusionError>(plan)
        }) => result.map_err(|_| host_error("query deadline expired"))??,
    };

    #[cfg(test)]
    crate::real_worker::rss::mark("planned");

    let (listener, address) = bind_loopback().await?;
    let (flight_listener, flight_addr) = bind_loopback().await?;
    let (executor_reservation, executor_addr) = bind_loopback().await?;
    let logical = Arc::new(ScanLogicalCodec::new(registry.clone()));
    let physical = Arc::new(ScanPhysicalCodec::new(registry.clone()));
    let session_config = config.clone();
    let scheduler_runtime = runtime.clone();
    let scheduler_config = Arc::new(
        SchedulerConfig {
            bind_host: address.ip().to_string(),
            external_host: address.ip().to_string(),
            bind_port: address.port(),
            scheduling_policy: TaskSchedulingPolicy::PushStaged,
            task_distribution: TaskDistributionPolicy::RoundRobin,
            disable_dataframe_cache: true,
            override_logical_codec: Some(logical.clone()),
            override_physical_codec: Some(physical),
            override_config_producer: Some(Arc::new(move || session_config.clone())),
            override_session_builder: Some(Arc::new(move |config| {
                let session = scheduler_session(config, scheduler_runtime.clone())?;
                #[cfg(test)]
                tests::observe_pool(1, session.runtime_env());
                Ok(session)
            })),
            ..SchedulerConfig::default()
        }
        .with_partition_sliceable_resolver(Arc::new(ScanSliceResolver)),
    );
    let cluster = BallistaCluster::new_from_config(&scheduler_config)
        .await
        .map_err(|_| host_error("host cluster initialization failed"))?;
    let scheduler = create_scheduler::<ReadOnlyLogicalPlan, RejectClientPhysicalPlan>(
        cluster,
        scheduler_config,
    )
    .await
    .map_err(|_| host_error("host scheduler initialization failed"))?;
    let (stop_scheduler, scheduler_shutdown) = oneshot::channel::<()>();
    let grpc_config = GrpcServerConfig::default();
    let rpc = HostRpc::new(
        scheduler.clone(),
        ctx.session_id(),
        submitter.clone(),
        &config,
        executor_addr,
        flight_addr,
    );
    let incoming = tcp_incoming_from_listener(listener, &grpc_config);
    let scheduler_server = tokio::spawn(
        create_grpc_server(&grpc_config)
            .add_service(SchedulerGrpcServer::new(rpc))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = scheduler_shutdown.await;
            }),
    );

    let metadata = ExecutorRegistration {
        id: EXECUTOR_ID.into(),
        host: Some(executor_addr.ip().to_string()),
        grpc_port: executor_addr.port().into(),
        port: flight_addr.port().into(),
        specification: Some(ExecutorSpecification {
            resources: vec![ExecutorResource {
                resource: Some(Resource::Vcores(VCORES as u32)),
            }],
        }),
        os_info: Some(ExecutorOperatingSystemSpecification {
            system_name: std::env::consts::OS.into(),
            physical_cores: VCORES as u32,
            ..Default::default()
        }),
        ballista_protocol_version: BALLISTA_PROTOCOL_VERSION,
    };
    let executor = Arc::new(query_executor(
        metadata,
        scratch,
        runtime,
        config.clone(),
        &ctx.state(),
    ));
    let codec = BallistaCodec::<LogicalPlanNode, PhysicalPlanNode>::new(
        logical.clone(),
        Arc::new(
            ScanPhysicalCodec::new(registry.clone())
                .with_runner(runner, query.max_concurrent_scans),
        ),
    );
    let executor_options = Arc::new(ExecutorProcessConfig {
        executor_id: EXECUTOR_ID.into(),
        bind_host: executor_addr.ip().to_string(),
        external_host: Some(executor_addr.ip().to_string()),
        port: flight_addr.port(),
        grpc_port: executor_addr.port(),
        scheduler_host: address.ip().to_string(),
        scheduler_port: address.port(),
        task_scheduling_policy: TaskSchedulingPolicy::PushStaged,
        vcores: VCORES,
        ..ExecutorProcessConfig::default()
    });
    let mut shutdown = ShutdownNotifier::new();
    let mut flight_shutdown = shutdown.subscribe_for_shutdown();
    let incoming = tcp_incoming_from_listener(flight_listener, &grpc_config);
    let flight_dir = scratch.to_owned();
    let mut flight_server = tokio::spawn(async move {
        create_grpc_server(&grpc_config)
            .add_service(FlightServiceServer::new(BallistaFlightService::new(
                flight_dir,
            )))
            .serve_with_incoming_shutdown(incoming, flight_shutdown.recv())
            .await
    });
    let scheduler_url = format!("http://{address}");
    let (stop_executor, _stop_requests) = mpsc::channel(1);
    let mut executor_server = tokio::select! {
        reason = cancel_reason(&mut cancelled) => return Err(host_error(reason)),
        result = timeout_at(deadline, async {
            let client = SchedulerGrpcClient::connect(scheduler_url.clone())
                .await
                .map_err(|_| host_error("host scheduler connection failed"))?;
            drop(executor_reservation);
            executor_server::startup(
                client, executor_options.clone(), executor.clone(), codec, stop_executor,
                &shutdown, executor_options.health.clone(),
            )
            .await
            .map_err(|_| host_error("host executor initialization failed"))
        }) => result.map_err(|_| host_error("query deadline expired"))??,
    };
    observe(
        [address, executor_addr, flight_addr],
        &registry,
        &ctx.session_id(),
        &submitter,
    );
    let distributed = DistributedQueryExec::<ReadOnlyLogicalPlan>::with_extension(
        scheduler_url,
        config.ballista_config(),
        plan,
        logical,
        ctx.session_id(),
    );
    let outcome = tokio::select! {
        reason = cancel_reason(&mut cancelled) => Err(host_error(reason)),
        result = timeout_at(deadline, async {
            let mut rows = distributed.execute(0, ctx.task_ctx())?;
            output.send(QueryEvent::Schema(rows.schema())).await
                .map_err(|_| host_error("query cancelled"))?;
            // Ballista submits on the first poll, even if the caller has not read the schema.
            let Some(first) = rows.try_next().await? else {
                return Ok(());
            };
            output.send(QueryEvent::Batch(first)).await
                .map_err(|_| host_error("query cancelled"))?;
            loop {
                // Apply channel backpressure before Flight decodes the next batch.
                let slot = output.reserve().await.map_err(|_| host_error("query cancelled"))?;
                let Some(batch) = rows.try_next().await? else {
                    break;
                };
                slot.send(QueryEvent::Batch(batch));
            }
            Ok(())
        }) => result.unwrap_or_else(|_| Err(host_error("query deadline expired"))),
    };

    scheduler.start_draining();
    planning.stop();
    let cancel_job = outcome.is_err().then(|| distributed.job_id()).flatten();
    drop((distributed, ctx, registry));
    let drained = timeout(SHUTDOWN_LIMIT, async {
        if let Some(job) = cancel_job {
            let _ = scheduler.cancel_job(job).await;
        }
        TasksDrainedFuture(executor).await;
        let _ = shutdown.notify_shutdown.send(());
        drop(shutdown.shutdown_complete_tx);
        let (executor_done, flight_done, _) = tokio::join!(
            &mut executor_server,
            &mut flight_server,
            shutdown.shutdown_complete_rx.recv()
        );
        executor_done.is_ok_and(|done| done.is_ok()) && flight_done.is_ok_and(|done| done.is_ok())
    })
    .await;
    scheduler.trigger_shutdown();
    let _ = stop_scheduler.send(());
    let scheduler_done = timeout(SHUTDOWN_LIMIT, scheduler_server)
        .await
        .is_ok_and(|joined| joined.is_ok_and(|done| done.is_ok()));
    if !matches!(drained, Ok(true)) || !scheduler_done {
        return Err(host_error("host shutdown failed"));
    }
    outcome
}

struct HostRunner {
    http: HttpScanRunner,
    stopped: watch::Receiver<bool>,
}

type ScanStream = BoxStream<'static, std::result::Result<RecordBatch, ScanError>>;

#[async_trait::async_trait]
impl ScanRunner for HostRunner {
    fn deadline(&self) -> Option<Instant> {
        self.http.deadline()
    }

    async fn scan(
        &self,
        attempt: ScanAttempt,
        task: ScanTask,
        schema: SchemaRef,
    ) -> std::result::Result<ScanStream, ScanError> {
        let mut stopped = self.stopped.clone();
        // Close this query's HTTP I/O even when Ballista has yet to cancel a task.
        let rows = tokio::select! {
            biased;
            _ = stopped.wait_for(|stopped| *stopped) => return Err(ScanError::Terminal),
            rows = self.http.scan(attempt, task, schema) => rows?,
        };
        Ok(Box::pin(stream::try_unfold(
            (rows, stopped),
            |(mut rows, mut stopped)| async move {
                let next = tokio::select! {
                    biased;
                    _ = stopped.wait_for(|stopped| *stopped) => return Err(ScanError::Terminal),
                    row = rows.try_next() => row?,
                };
                Ok(next.map(|row| (row, (rows, stopped))))
            },
        )))
    }
}
