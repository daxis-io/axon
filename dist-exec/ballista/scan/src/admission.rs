mod storage;

pub(crate) use storage::PlanningBudget;
use storage::PlanningStore;

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::datatypes::SchemaRef;
use axon_scan_coordinator::{Placement, ScanCoordinator, ScanRequest, table_root_uri};
use axon_scan_leaf::export::output_schema;
use axon_scan_task::stream::MAX_ROW_GROUPS;
use axon_scan_task::{CONTRACT_VERSION_V2, ScanTask, ScanTaskV2, TaskLimitsV2};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Result, TableReference};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::{ExecutionPlan, empty::EmptyExec};
use delta_kernel::KernelResult;
use delta_kernel_default_engine::executor::{TaskExecutor, tokio::TokioBackgroundExecutor};
use delta_kernel_default_engine::{DefaultEngineBuilder, storage::store_from_url};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
use tracing::instrument::WithSubscriber;
use url::Url;

use crate::guest::{Gate, GateStore, ROW_GROUPS, SLICE_BYTES, WORKER_HEADROOM, WORKER_READS};
use crate::http::preflight_request;
use crate::rejected;
use crate::scan::Scan;

pub struct TableSpec {
    pub name: String,
    pub root: String,
    pub snapshot_version: u64,
    pub columns: Vec<String>,
    pub limits: TaskLimitsV2,
    pub target_task_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TablePin {
    pub version: u8,
    pub admission_id: u64,
    pub name: String,
    pub snapshot_version: u64,
    pub root_digest: [u8; 32],
    pub schema_digest: [u8; 32],
}

impl TablePin {
    pub(crate) fn matches_task(&self, task: &ScanTask) -> bool {
        let table = task.table();
        let digest: [u8; 32] = Sha256::digest(table.root_uri.as_bytes()).into();
        table.snapshot_version == self.snapshot_version && digest == self.root_digest
    }

    pub(crate) fn matches_name(&self, name: &TableReference) -> bool {
        name.table() == self.name
            && name.schema().is_none_or(|schema| schema == "public")
            && name.catalog().is_none_or(|catalog| catalog == "datafusion")
    }
}

pub(crate) fn schema_digest(schema: &SchemaRef) -> [u8; 32] {
    // The leaf builds this schema without Arrow metadata maps.
    Sha256::digest(format!("{schema:?}").as_bytes()).into()
}

pub(crate) struct Planned {
    pub schema: SchemaRef,
    pub tasks: Vec<ScanTask>,
    requires_native: bool,
    oversize: bool,
    too_many_reads: bool,
}

type ProjectionCache = HashMap<Vec<usize>, Arc<OnceCell<Arc<Planned>>>>;

pub(crate) struct AdmittedTable {
    pub pin: TablePin,
    pub schema: SchemaRef,
    columns: Vec<String>,
    coordinator: Arc<ScanCoordinator>,
    request: ScanRequest,
    plans: Mutex<ProjectionCache>,
}

pub(crate) struct ScanNode {
    pub id: u64,
    pub table: TablePin,
    pub plan: Arc<Planned>,
    pub schema_digest: [u8; 32],
}

/// In-process table and scan registry shared by the scheduler and loopback
/// executor. Their codecs hold it for their lifetime. Entries are not tied to
/// a Ballista job and are not removed when a job finishes.
#[derive(Default)]
pub struct AdmissionRegistry {
    http: bool,
    budget: Option<PlanningBudget>,
    guest: Option<Arc<Gate>>,
    sequence: AtomicU64,
    plans_built: AtomicUsize,
    tables: Mutex<HashMap<u64, Arc<AdmittedTable>>>,
    nodes: Mutex<HashMap<u64, Arc<ScanNode>>>,
}

impl fmt::Debug for AdmissionRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdmissionRegistry")
    }
}

impl AdmissionRegistry {
    #[cfg(test)]
    pub(crate) fn for_http() -> Self {
        Self {
            http: true,
            ..Self::default()
        }
    }

    pub(crate) fn for_host(budget: PlanningBudget, guest: Option<Arc<Gate>>) -> Self {
        Self {
            http: true,
            budget: Some(budget),
            guest,
            ..Self::default()
        }
    }

    /// Loads a table from trusted admission metadata before SQL submission.
    pub async fn admit(self: &Arc<Self>, mut spec: TableSpec) -> Result<Arc<dyn TableProvider>> {
        let id = self.sequence.fetch_add(1, Ordering::Relaxed);
        let coordinator = if let Some(guest) = &self.guest {
            let budget = self
                .budget
                .clone()
                .ok_or_else(|| rejected("guest_planning_missing"))?;
            let active = budget
                .enter()
                .await
                .map_err(|_| rejected("guest_planning_cancelled"))?;
            let root = spec.root.clone();
            let version = spec.snapshot_version;
            let guest = guest.clone();
            let (coordinator, columns) = tokio::task::spawn_blocking(move || {
                let _active = active;
                without_storage_traces(|| open_guest_coordinator(&root, version, guest, budget))
            })
            .await
            .map_err(|_| rejected("guest_table_schema"))??;
            spec.columns = columns;
            coordinator
                .with_max_row_groups_per_task(ROW_GROUPS)
                .with_worker_budget(WORKER_READS, WORKER_HEADROOM)
        } else {
            without_storage_traces(|| open_coordinator(&spec.root, self.budget.clone()))?
                .with_max_row_groups_per_task(MAX_ROW_GROUPS)
        };
        let coordinator = Arc::new(coordinator);
        let request = ScanRequest {
            query_id: format!("admission-{id}"),
            snapshot_version: Some(spec.snapshot_version),
            projection: spec.columns.clone(),
            predicate: None,
            aggregate: None,
            limits: spec.limits,
            output_partitions: None,
            target_task_bytes: spec.target_task_bytes,
        };
        let (root_digest, full) = self
            .plan(&coordinator, request.clone())
            .await
            .map_err(rejected)?;
        let schema = full.schema.clone();
        let pin = TablePin {
            version: 1,
            admission_id: id,
            name: spec.name,
            snapshot_version: spec.snapshot_version,
            root_digest,
            schema_digest: schema_digest(&schema),
        };
        let indices = (0..spec.columns.len()).collect();
        let plans = HashMap::from([(indices, Arc::new(OnceCell::new_with(Some(full))))]);
        let table = Arc::new(AdmittedTable {
            pin,
            schema,
            columns: spec.columns,
            coordinator,
            request,
            plans: Mutex::new(plans),
        });
        self.tables.lock().unwrap().insert(id, table.clone());
        Ok(Arc::new(Provider {
            registry: self.clone(),
            table,
        }))
    }

    #[cfg(test)]
    pub(crate) fn change_planned_root(&self, root: &str) {
        for table in self.tables.lock().unwrap().values() {
            for cell in table.plans.lock().unwrap().values_mut() {
                let plan = cell.get().unwrap();
                let mut tasks = plan.tasks.clone();
                for task in &mut tasks {
                    let table = match task {
                        ScanTask::V1(task) => &mut task.table,
                        ScanTask::V2(task) => &mut task.table,
                    };
                    table.root_uri = root.into();
                }
                *cell = Arc::new(OnceCell::new_with(Some(Arc::new(Planned {
                    schema: plan.schema.clone(),
                    tasks,
                    requires_native: plan.requires_native,
                    oversize: plan.oversize,
                    too_many_reads: plan.too_many_reads,
                }))));
            }
        }
    }

    pub fn plans_built(&self) -> usize {
        self.plans_built.load(Ordering::Relaxed)
    }

    pub(crate) fn table(&self, pin: &TablePin) -> Result<Arc<AdmittedTable>> {
        self.tables
            .lock()
            .unwrap()
            .get(&pin.admission_id)
            .filter(|table| table.pin == *pin)
            .cloned()
            .ok_or_else(|| rejected("unknown Delta table admission"))
    }

    pub(crate) fn node(&self, id: u64) -> Result<Arc<ScanNode>> {
        self.nodes
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(|| rejected("unknown Delta scan node"))
    }

    async fn plan(
        &self,
        coordinator: &Arc<ScanCoordinator>,
        request: ScanRequest,
    ) -> std::result::Result<([u8; 32], Arc<Planned>), &'static str> {
        self.plans_built.fetch_add(1, Ordering::Relaxed);
        let projection = request.projection.clone();
        let limits = request.limits.clone();
        let pinned = request.snapshot_version;
        // The planner's borrowing footer stream cannot cross the Send boundary of TableProvider::scan.
        let coordinator = Arc::clone(coordinator);
        let runtime = tokio::runtime::Handle::current();
        let active = match &self.budget {
            Some(budget) => Some(
                budget
                    .enter()
                    .await
                    .map_err(|_| "Delta planning cancelled")?,
            ),
            None => None,
        };
        #[cfg(test)]
        let budget = self.budget.clone();
        let plan = tokio::task::spawn_blocking(move || {
            // Keep tracking the blocking planner if DataFusion drops the scan future.
            let _active = active;
            without_storage_traces(|| {
                runtime.block_on(async {
                    #[cfg(test)]
                    crate::real_worker::planning_barrier(&request, budget.as_ref()).await;
                    coordinator.plan_scan(request).await
                })
            })
        })
        .await
        .map_err(|_| "Delta planning task failed")?
        .map_err(|_| "Delta planning failed")?;
        if Some(plan.snapshot_version) != pinned {
            return Err("Delta planning changed the admitted snapshot");
        }
        let root_digest = Sha256::digest(plan.table_root.as_bytes()).into();
        let schema = output_schema(&ScanTaskV2 {
            contract_version: CONTRACT_VERSION_V2,
            query_id: String::new(),
            task_id: String::new(),
            attempt: 0,
            table: plan.template.table,
            physical_schema: plan.template.physical_schema,
            logical_schema: plan.template.logical_schema,
            physical_predicate: None,
            files: Vec::new(),
            projection,
            residual_filter: None,
            aggregate: None,
            output_partitioning: None,
            limits,
        })
        .map_err(|_| "unsupported Delta scan schema")?;
        let requires_native = plan
            .tasks
            .iter()
            .any(|task| task.placement == Placement::Native);
        let oversize = self.guest.is_some()
            && plan
                .tasks
                .iter()
                .any(|task| task.projected_compressed_bytes > SLICE_BYTES);
        let too_many_reads = self.guest.is_some()
            && plan
                .tasks
                .iter()
                .any(|task| task.worker_reads > WORKER_READS);
        let tasks = plan.tasks.into_iter().map(|task| task.task).collect();
        Ok((
            root_digest,
            Arc::new(Planned {
                schema,
                tasks,
                requires_native,
                oversize,
                too_many_reads,
            }),
        ))
    }
}

pub(crate) struct Provider {
    pub registry: Arc<AdmissionRegistry>,
    pub table: Arc<AdmittedTable>,
}

impl fmt::Debug for Provider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdmittedDelta")
    }
}

#[async_trait::async_trait]
impl TableProvider for Provider {
    fn schema(&self) -> SchemaRef {
        self.table.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !filters.is_empty() {
            return Err(rejected("Delta row filters must remain in DataFusion"));
        }
        let indices = projection.map_or_else(
            || (0..self.table.columns.len()).collect(),
            <[usize]>::to_vec,
        );
        let expected = self
            .table
            .schema
            .project(&indices)
            .map_err(|_| rejected("invalid Delta projection"))?;
        let cell = self
            .table
            .plans
            .lock()
            .unwrap()
            .entry(indices.clone())
            .or_default()
            .clone();
        let plan = cell
            .get_or_try_init(|| async {
                let mut request = self.table.request.clone();
                request.projection = indices
                    .iter()
                    .map(|&i| self.table.columns[i].clone())
                    .collect();
                let (root, plan) = self.registry.plan(&self.table.coordinator, request).await?;
                if root != self.table.pin.root_digest {
                    return Err("Delta planning changed the admitted root");
                }
                Ok(plan)
            })
            .await
            .map_err(rejected)?;
        if plan.schema.as_ref() != &expected {
            return Err(rejected("Delta projection schema changed"));
        }
        if plan.requires_native {
            let code = self
                .registry
                .guest
                .as_ref()
                .map_or("Delta slice exceeds the Worker placement limit", |gate| {
                    gate.reject("guest_scan_row_group_bytes")
                });
            return Err(rejected(code));
        }
        if plan.oversize {
            let gate = self.registry.guest.as_ref().unwrap();
            return Err(rejected(gate.reject("guest_scan_slice_bytes")));
        }
        if plan.too_many_reads {
            let gate = self.registry.guest.as_ref().unwrap();
            return Err(rejected(gate.reject("guest_scan_read_limit")));
        }
        for task in &plan.tasks {
            if !self.table.pin.matches_task(task) {
                return Err(rejected("Delta task changed the admitted root or snapshot"));
            }
            if self.registry.http {
                preflight_request(task).map_err(|_| {
                    let code = self
                        .registry
                        .guest
                        .as_ref()
                        .map_or("Delta slice exceeds the HTTP request limit", |gate| {
                            gate.reject("guest_scan_request_bytes")
                        });
                    rejected(code)
                })?;
            }
        }
        if plan.tasks.is_empty() {
            return Ok(Arc::new(EmptyExec::new(plan.schema.clone())));
        }

        let id = self.registry.sequence.fetch_add(1, Ordering::Relaxed);
        let node = Arc::new(ScanNode {
            id,
            table: self.table.pin.clone(),
            plan: plan.clone(),
            schema_digest: schema_digest(&plan.schema),
        });
        self.registry.nodes.lock().unwrap().insert(id, node.clone());
        Ok(Arc::new(Scan::new(
            node,
            (0..plan.tasks.len()).collect(),
            None,
        )?))
    }
}

fn without_storage_traces<T>(action: impl FnOnce() -> T) -> T {
    // Kernel span fields contain the admitted root, including on failed planning.
    tracing::dispatcher::with_default(&tracing::Dispatch::none(), action)
}

fn open_coordinator(root: &str, budget: Option<PlanningBudget>) -> Result<ScanCoordinator> {
    let open_failed = || rejected("cannot open admitted Delta root");
    let normalized = table_root_uri(root).map_err(|_| open_failed())?;
    let url = Url::parse(&normalized).map_err(|_| open_failed())?;
    let store = store_from_url(&url).map_err(|_| open_failed())?;
    let store: Arc<dyn object_store::ObjectStore> = match budget {
        Some(budget) => Arc::new(PlanningStore {
            inner: store,
            budget,
        }),
        None => store,
    };
    let engine = DefaultEngineBuilder::new(store.clone())
        .with_task_executor(Arc::new(QuietStorageTasks::default()))
        .build();
    Ok(ScanCoordinator::new(root, Arc::new(engine), store))
}

fn open_guest_coordinator(
    root: &str,
    version: u64,
    gate: Arc<Gate>,
    budget: PlanningBudget,
) -> Result<(ScanCoordinator, Vec<String>)> {
    let table = axon_scan_task::location::TableRoot::parse(root)
        .map_err(|_| rejected("guest_table_root"))?;
    let store = Arc::new(PlanningStore {
        inner: Arc::new(GateStore::new(gate, table.object_prefix())),
        budget,
    });
    let engine = Arc::new(
        DefaultEngineBuilder::new(store.clone())
            .with_task_executor(Arc::new(QuietStorageTasks::default()))
            .build(),
    );
    let snapshot = delta_kernel::Snapshot::builder_for(root)
        .at_version(version)
        .build(engine.as_ref())
        .map_err(|_| rejected("guest_table_schema"))?;
    let columns = snapshot
        .schema()
        .fields()
        .map(|field| field.name().to_owned())
        .collect();
    Ok((ScanCoordinator::new(root, engine, store), columns))
}

// Kernel's background runtime does not inherit the planning thread's dispatch.
#[derive(Default)]
struct QuietStorageTasks(TokioBackgroundExecutor);

impl TaskExecutor for QuietStorageTasks {
    type Guard<'a> = <TokioBackgroundExecutor as TaskExecutor>::Guard<'a>;

    fn block_on<F>(&self, task: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.0
            .block_on(task.with_subscriber(tracing::Dispatch::none()))
    }

    fn spawn<F>(&self, task: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.0
            .spawn(task.with_subscriber(tracing::Dispatch::none()));
    }

    fn spawn_blocking<F, T>(&self, task: F) -> BoxFuture<'_, KernelResult<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.0.spawn_blocking(move || without_storage_traces(task))
    }

    fn enter(&self) -> Self::Guard<'_> {
        self.0.enter()
    }
}
