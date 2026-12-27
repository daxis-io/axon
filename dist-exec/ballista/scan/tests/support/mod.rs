use std::net::{Ipv4Addr, TcpListener as StdListener};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::row::{RowConverter, SortField};
use axon_ballista_scan::{
    AdmissionRegistry, ReadOnlyLogicalPlan, RejectClientPhysicalPlan, ScanAttempt, ScanError,
    ScanLogicalCodec, ScanPhysicalCodec, ScanRunner, ScanSliceResolver, TableSpec,
    read_only_sql_options,
};
use axon_scan_leaf::{ObjectStoreRangeReader, SystemClock, execute};
use axon_scan_task::LeafPayloadV1;
use axon_scan_task::{LeafPayloadV2, LeafResult, ScanTask, TaskLimitsV2};
use ballista::extension::SessionContextExt;
use ballista_core::config::{
    BALLISTA_ADAPTIVE_PLANNER_ENABLED, BALLISTA_EXECUTION_MODE,
    BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK, TaskSchedulingPolicy,
};
use ballista_core::extension::SessionConfigExt;
use ballista_executor::executor_process::{ExecutorProcessConfig, start_executor_process};
use ballista_scheduler::cluster::BallistaCluster;
use ballista_scheduler::config::{SchedulerConfig, TaskDistributionPolicy};
use ballista_scheduler::scheduler_process::{create_scheduler, start_grpc_service_with_listener};
use ballista_scheduler::scheduler_server::SchedulerServer;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_kernel::Snapshot;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::stream::{self, BoxStream};
use object_store::local::LocalFileSystem;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use url::Url;

pub fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/scan-coordinator/tests/data")
        .join(name)
        .canonicalize()
        .unwrap()
}

pub fn file_url(path: &Path) -> String {
    Url::from_directory_path(path.canonicalize().unwrap())
        .unwrap()
        .to_string()
}

pub fn oracle(root: &str, pin: u64) -> (SchemaRef, Vec<RecordBatch>) {
    let engine = Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    let snapshot = Snapshot::builder_for(root)
        .at_version(pin)
        .build(engine.as_ref())
        .unwrap();
    let schema = Arc::new(snapshot.schema().as_ref().try_into_arrow().unwrap());
    let batches = snapshot
        .scan_builder()
        .build()
        .unwrap()
        .execute(engine)
        .unwrap()
        .map(|data| {
            RecordBatch::from(*ArrowEngineData::try_from_engine_data(data.unwrap()).unwrap())
        })
        .collect();
    (schema, batches)
}

pub async fn admit(
    registry: &Arc<AdmissionRegistry>,
    name: &str,
    root: &str,
    pin: u64,
    bytes: u64,
) -> Arc<dyn TableProvider> {
    let root = root.to_owned();
    let columns = tokio::task::spawn_blocking({
        let root = root.clone();
        move || {
            let engine = DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build();
            let snapshot = Snapshot::builder_for(&root)
                .at_version(pin)
                .build(&engine)
                .unwrap();
            snapshot.schema().field_names().cloned().collect()
        }
    })
    .await
    .unwrap();
    registry
        .admit(TableSpec {
            name: name.into(),
            root,
            snapshot_version: pin,
            columns,
            target_task_bytes: 1,
            limits: TaskLimitsV2 {
                max_buffered_bytes: bytes,
                max_output_bytes: 4 << 20,
                max_groups: 1024,
                max_distinct_values: 1024,
                deadline_ms: 10_000,
            },
        })
        .await
        .unwrap()
}

pub async fn native(root: String, pin: u64) -> SessionContext {
    let (schema, batches) = tokio::task::spawn_blocking(move || oracle(&root, pin))
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table(
        "fact",
        Arc::new(MemTable::try_new(schema, vec![batches]).unwrap()),
    )
    .unwrap();
    ctx
}

pub fn typed_multiset(batches: &[RecordBatch], schema: &SchemaRef) -> Vec<Vec<u8>> {
    let converter = RowConverter::new(
        schema
            .fields()
            .iter()
            .map(|field| SortField::new(field.data_type().clone()))
            .collect(),
    )
    .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        assert_eq!(&batch.schema(), schema);
        let converted = converter.convert_columns(batch.columns()).unwrap();
        rows.extend(converted.iter().map(|row| row.as_ref().to_vec()));
    }
    rows.sort_unstable();
    rows
}

pub async fn query(
    ctx: &SessionContext,
    sql: &str,
) -> datafusion::common::Result<(SchemaRef, Vec<RecordBatch>)> {
    let query = ctx.sql_with_options(sql, read_only_sql_options()).await?;
    let schema = Arc::new(query.schema().as_arrow().clone());
    timeout(Duration::from_secs(35), query.collect())
        .await
        .expect("SQL test timed out")
        .map(|rows| (schema, rows))
}

#[derive(Clone, Copy)]
pub enum Fault {
    Once,
    Terminal,
    AlwaysTransient,
    BundledOnce,
}

#[derive(Default)]
pub struct LocalRunner {
    calls: Mutex<Vec<ScanAttempt>>,
    fault: Option<Fault>,
    injected_bundle_failure: AtomicBool,
    emitted_before_error: Arc<AtomicUsize>,
    active: Arc<AtomicUsize>,
}

struct ActiveRead(Arc<AtomicUsize>);

impl Drop for ActiveRead {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl LocalRunner {
    pub fn with_fault(fault: Fault) -> Self {
        Self {
            fault: Some(fault),
            ..Self::default()
        }
    }

    pub fn take_calls(&self) -> Vec<ScanAttempt> {
        std::mem::take(&mut self.calls.lock().unwrap())
    }

    pub fn partial_batches(&self) -> usize {
        self.emitted_before_error.load(Ordering::Relaxed)
    }

    fn record(&self, attempt: &ScanAttempt) -> Option<ScanError> {
        let mut calls = self.calls.lock().unwrap();
        let error = match self.fault {
            Some(Fault::Once) if attempt.slice == 0 && attempt.task_attempt == 0 => {
                Some(ScanError::Transient)
            }
            Some(Fault::Terminal) if attempt.slice == 0 => Some(ScanError::Terminal),
            Some(Fault::BundledOnce)
                if attempt.task_attempt == 0
                    && calls.iter().any(|previous| {
                        previous.slice != attempt.slice
                            && previous.job == attempt.job
                            && previous.stage == attempt.stage
                            && previous.stage_attempt == attempt.stage_attempt
                            && previous.task == attempt.task
                            && previous.task_attempt == attempt.task_attempt
                            && previous.scan == attempt.scan
                    })
                    && !self.injected_bundle_failure.swap(true, Ordering::Relaxed) =>
            {
                Some(ScanError::Transient)
            }
            _ => None,
        };
        calls.push(attempt.clone());
        error
    }
}

#[async_trait::async_trait]
impl ScanRunner for LocalRunner {
    async fn scan(
        &self,
        attempt: ScanAttempt,
        task: ScanTask,
        _: arrow::datatypes::SchemaRef,
    ) -> Result<BoxStream<'static, Result<RecordBatch, ScanError>>, ScanError> {
        let error = self.record(&attempt);
        if matches!(self.fault, Some(Fault::AlwaysTransient)) {
            return Err(ScanError::Transient);
        }
        let active = ActiveRead(self.active.clone());
        assert_eq!(
            active.0.fetch_add(1, Ordering::Relaxed),
            0,
            "runner calls overlap"
        );
        tokio::task::yield_now().await;
        let ipc = match execute(
            &task,
            &ObjectStoreRangeReader::local(),
            &SystemClock::default(),
        )
        .await
        .map_err(|_| ScanError::Terminal)?
        {
            LeafResult::V1(reply) => match reply.outcome {
                Ok(LeafPayloadV1::ArrowIpc { base64 }) => base64,
                _ => return Err(ScanError::Terminal),
            },
            LeafResult::V2(reply) => match reply.outcome {
                Ok(LeafPayloadV2::ArrowIpc { base64 }) => base64,
                _ => return Err(ScanError::Terminal),
            },
        };
        let ipc = STANDARD.decode(ipc).map_err(|_| ScanError::Terminal)?;
        let batches = StreamReader::try_new(std::io::Cursor::new(ipc), None)
            .map_err(|_| ScanError::Terminal)?
            .map(move |batch| {
                // The fixture holds this read open for the lifetime of the batch stream.
                let _active = &active;
                batch.map_err(|_| ScanError::Terminal)
            });
        if let Some(error) = error {
            let emitted = self.emitted_before_error.clone();
            return Ok(Box::pin(stream::iter(
                batches
                    .take(1)
                    .inspect(move |batch| {
                        if batch.is_ok() {
                            emitted.fetch_add(1, Ordering::Relaxed);
                        }
                    })
                    .chain([Err(error)]),
            )));
        }
        Ok(Box::pin(stream::iter(batches)))
    }
}

type TestScheduler = SchedulerServer<ReadOnlyLogicalPlan, RejectClientPhysicalPlan>;

pub struct Loopback {
    pub address: std::net::SocketAddr,
    scheduler: TestScheduler,
    serving: JoinHandle<()>,
    executor: JoinHandle<()>,
    _scratch: TempDir,
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.executor.abort();
        self.scheduler.trigger_shutdown();
        self.serving.abort();
    }
}

impl Loopback {
    pub async fn start(registry: Arc<AdmissionRegistry>, runner: Arc<dyn ScanRunner>) -> Self {
        let host = Ipv4Addr::LOCALHOST;
        let listener = TcpListener::bind((host, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let config = Arc::new(
            SchedulerConfig {
                bind_host: host.to_string(),
                external_host: host.to_string(),
                bind_port: address.port(),
                scheduling_policy: TaskSchedulingPolicy::PushStaged,
                task_distribution: TaskDistributionPolicy::RoundRobin,
                override_logical_codec: Some(Arc::new(ScanLogicalCodec::new(registry.clone()))),
                override_physical_codec: Some(Arc::new(ScanPhysicalCodec::new(registry.clone()))),
                ..SchedulerConfig::default()
            }
            .with_partition_sliceable_resolver(Arc::new(ScanSliceResolver)),
        );
        let cluster = BallistaCluster::new_from_config(&config).await.unwrap();
        let scheduler =
            create_scheduler::<ReadOnlyLogicalPlan, RejectClientPhysicalPlan>(cluster, config)
                .await
                .unwrap();
        let serving = tokio::spawn({
            let scheduler = scheduler.clone();
            async move {
                start_grpc_service_with_listener(listener, scheduler)
                    .await
                    .unwrap()
            }
        });

        let flight = StdListener::bind((host, 0)).unwrap();
        let grpc = StdListener::bind((host, 0)).unwrap();
        let scratch = tempfile::tempdir().unwrap();
        let options = Arc::new(ExecutorProcessConfig {
            executor_id: "scan-test".into(),
            bind_host: host.to_string(),
            external_host: Some(host.to_string()),
            port: flight.local_addr().unwrap().port(),
            grpc_port: grpc.local_addr().unwrap().port(),
            scheduler_host: host.to_string(),
            scheduler_port: address.port(),
            work_dir: Some(scratch.path().to_str().unwrap().into()),
            vcores: 3,
            task_scheduling_policy: TaskSchedulingPolicy::PushStaged,
            override_physical_codec: Some(Arc::new(
                ScanPhysicalCodec::new(registry).with_runner(runner, NonZeroUsize::MIN),
            )),
            ..ExecutorProcessConfig::default()
        });
        drop((flight, grpc));
        let executor = tokio::spawn(async move { start_executor_process(options).await.unwrap() });
        let services = Self {
            address,
            scheduler,
            serving,
            executor,
            _scratch: scratch,
        };
        timeout(Duration::from_secs(15), async {
            while services
                .scheduler
                .state
                .executor_manager
                .get_executor_metadata("scan-test")
                .await
                .is_err()
            {
                assert!(
                    !services.serving.is_finished() && !services.executor.is_finished(),
                    "Ballista stopped before executor registration"
                );
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("executor did not register");
        services
    }

    pub async fn context(
        &self,
        registry: Arc<AdmissionRegistry>,
        adaptive: bool,
        cap: u64,
    ) -> SessionContext {
        let config = SessionConfig::new_with_ballista()
            .with_target_partitions(3)
            .set_str(BALLISTA_EXECUTION_MODE, "staged")
            .set_bool(BALLISTA_ADAPTIVE_PLANNER_ENABLED, adaptive)
            .set_str(BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK, &cap.to_string())
            .with_ballista_logical_extension_codec(Arc::new(ScanLogicalCodec::new(registry)));
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        SessionContext::remote_with_state(&format!("df://{}", self.address), state)
            .await
            .unwrap()
    }
}
