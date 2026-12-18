//! Bounded in-process or HTTP fan-out, with HTTP executors selected by plan placement.
//!
//! Version 1 plans reduce every task's groups in one [`GroupReducer`]. Version 2 plans with
//! `output_partitions` reduce through hash partitions: a [`PartitionLedger`] accounts for each
//! task exactly once, and each accepted slice crosses a bounded exchange (at most
//! `HarnessOptions.max_queued_slices` slices and `max_queued_bytes` bytes queued, with
//! backpressure) to its partition's reducer, which merges it at once. Partition reducers run on
//! at most `reducer_concurrency` threads, each holding only its own groups under its own caps;
//! they finalize independently and are concatenated.
pub mod control;
mod exchange;
pub mod export;
pub mod join;
pub mod reduce;
pub mod sort;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use axon_leaf_client::{EndpointAttempt, LeafClient};
use axon_scan_coordinator::{table_root_uri, Placement, ScanCoordinator, ScanRequest};
use axon_scan_leaf::{IoError, ObjectStoreRangeReader, RangeFuture, RangeReader, SystemClock};
use axon_scan_reducer::{
    concatenate_partitions, concatenate_rows, finalize_aggregates, finalize_aggregates_v2,
    GroupReducer, GroupReducerV2, PartitionLedger, PartitionMetrics, PartitionedReducer,
    PayloadShape, Reducer, ReducerLimits,
};
use axon_scan_task::{
    LeafErrorKindV1, LeafMetricsV1, LeafPayloadV1, LeafPayloadV2, LeafResult, PartialAggSpecV1,
    ScanTask,
};
pub use control::{PublishGate, RunControl};
use delta_kernel::{engine::arrow_conversion::TryIntoArrow, Snapshot};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
pub use exchange::ExchangeMetrics;
pub use export::{
    read_export, run_export, ExportError, ExportFaults, ExportOptions, ExportSummary, SealedExport,
};
use futures::{stream, StreamExt};
pub use join::{
    read_join, run_join, ExchangeFaults, JoinFaults, JoinInput, JoinOptions, JoinRunError,
    JoinSummary, JoinTaskSummary, JoinedPart, ReadJoinError, SealedJoin,
};
use object_store::ObjectStore;
pub use reduce::{
    read_reduce, read_reduce_bounded, run_reduce, ReduceFaults, ReduceOptions, ReduceRunError,
    ReduceSummary, ReducedPart, ReducerSummary, SealedReduce, StageSummary,
};
pub use sort::{
    read_row_number, read_sorted, run_order_by, run_row_number, ReadSortError, SealedSort,
    SealedWindow, SortFaults, SortInput, SortRunError, SortRunOptions, SortSummary,
    SortTaskSummary, SortedPart,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

#[derive(Debug, Clone, Default)]
pub struct FaultInjection {
    /// Inject a failed first range read. Nonempty sets are rejected with the HTTP executor.
    pub fail_first: BTreeSet<String>,
    pub duplicate: BTreeSet<String>,
    pub duplicate_late: BTreeSet<String>,
}
/// Where a plan's scan tasks execute. HTTP never falls back across placements.
#[derive(Debug, Clone, Default)]
pub enum Executor {
    #[default]
    InProcess,
    Http {
        leaf_pool: Arc<LeafClient>,
        native_pool: Option<Arc<LeafClient>>,
    },
}
impl Executor {
    fn pool(&self, placement: Placement) -> Result<Option<&LeafClient>, HarnessError> {
        match (self, placement) {
            (Self::InProcess, _) => Ok(None),
            (Self::Http { leaf_pool, .. }, Placement::Leaf) => Ok(Some(leaf_pool)),
            (Self::Http { native_pool, .. }, Placement::Native) => native_pool
                .as_deref()
                .map(Some)
                .ok_or(HarnessError::MissingNativePool),
        }
    }
}

#[derive(Debug, Clone)]
pub struct HarnessOptions {
    pub executor: Executor,
    pub max_concurrency: usize,
    pub max_retries: u32,
    pub native_max_buffered_bytes: u64,
    pub fault_injection: FaultInjection,
    /// Partition reducer threads (version 2 partitioned plans).
    pub reducer_concurrency: usize,
    /// Most partition slices queued between acceptance and merge.
    pub max_queued_slices: usize,
    /// Most bytes ([`axon_scan_reducer::group_state_bytes`] units) queued between acceptance and
    /// merge; a single larger slice is admitted only into an otherwise byte-empty queue.
    pub max_queued_bytes: u64,
}
impl Default for HarnessOptions {
    fn default() -> Self {
        Self {
            executor: Executor::InProcess,
            max_concurrency: 8,
            max_retries: 1,
            native_max_buffered_bytes: 256 << 20,
            fault_injection: FaultInjection::default(),
            reducer_concurrency: 4,
            max_queued_slices: 64,
            max_queued_bytes: 64 << 20,
        }
    }
}
#[derive(Debug, Default, Clone)]
pub struct PlacementCounts {
    pub leaf: u64,
    pub native: u64,
}

#[derive(Debug, Default, Clone)]
pub struct EndpointMetrics {
    /// Tasks with a successful leaf outcome, not including reducer duplicate deliveries.
    pub tasks_served: u64,
    /// Retry requests sent to this endpoint (including harness and HTTP retries).
    pub retries: u64,
    /// Storage bytes reported by validated leaf results, including retryable leaf errors.
    pub bytes_fetched: u64,
    /// Sum of request times, including failed HTTP sends, excluding queueing and backoff.
    pub wall: Duration,
}

#[derive(Debug, Default, Clone)]
pub struct Metrics {
    pub rows_read: u64,
    pub rows_after_dv: u64,
    pub rows_after_filter: u64,
    pub bytes_fetched: u64,
    pub peak_buffered_bytes: u64,
    pub tasks: u64,
    /// Resends at either retry layer.
    pub retries: u64,
    /// Number of planned tasks per placement, excluding retries.
    pub placement: PlacementCounts,
    /// Per-query HTTP stats by /scan URL. Endpoints not contacted are omitted.
    pub endpoints: BTreeMap<String, EndpointMetrics>,
    /// The plan's contract version.
    pub contract_version: u32,
    /// One entry per partition, in partition order, for partitioned plans; empty otherwise.
    pub partitions: Vec<PartitionMetrics>,
    /// The partition exchange, for partitioned plans.
    pub exchange: ExchangeMetrics,
    /// Groups the one reducer held, for unpartitioned aggregate plans.
    pub reducer_groups: u64,
}
impl Metrics {
    /// The largest number of groups any one reducer held.
    pub fn max_reducer_groups(&self) -> u64 {
        self.partitions
            .iter()
            .map(|p| p.peak_groups)
            .max()
            .unwrap_or(self.reducer_groups)
    }
    /// The largest number of distinct values any one partition reducer held.
    pub fn max_partition_distinct_values(&self) -> u64 {
        self.partitions
            .iter()
            .map(|p| p.peak_distinct_values)
            .max()
            .unwrap_or(0)
    }
}
#[derive(Debug, thiserror::Error)]
pub enum HarnessError {
    #[error("{0}")]
    Execution(String),
    #[error("plan requires native placement but no native HTTP pool is configured")]
    MissingNativePool,
    #[error("fail_first range fault injection requires the in-process executor")]
    HttpFailFirst,
    #[error(transparent)]
    Http(#[from] axon_leaf_client::ClientError),
    #[error(transparent)]
    Reduce(#[from] axon_scan_reducer::ReduceError),
}

async fn leaf(task: &ScanTask, reader: &dyn RangeReader) -> Result<LeafResult, HarnessError> {
    axon_scan_leaf::execute(task, reader, &SystemClock::default())
        .await
        .map_err(|error| HarnessError::Execution(error.to_string()))
}

/// Where accepted results go: one reducer per contract version and output shape.
enum Reduction {
    V1 {
        tasks: Reducer<axon_scan_task::LeafResultV1>,
        groups: Option<GroupReducer>,
    },
    V2 {
        tasks: Reducer<axon_scan_task::LeafResultV2>,
        groups: GroupReducerV2,
    },
    Partitioned {
        ledger: PartitionLedger,
        exchange: exchange::Exchange,
    },
}

impl Reduction {
    /// Accounts for one delivery exactly once and merges its payload (partitioned slices cross
    /// the bounded exchange). Returns `false` once a partition reducer has failed.
    async fn add(&mut self, result: LeafResult) -> Result<bool, HarnessError> {
        let mismatch = || HarnessError::Execution("result version differs from the plan".into());
        match (self, result) {
            (Reduction::V1 { tasks, groups }, LeafResult::V1(result)) => {
                let Some(groups) = groups else {
                    // Rows stay with the ledger until `finish`.
                    tasks.add(result)?;
                    return Ok(true);
                };
                // An identical duplicate of a released task has no payload left to merge.
                let Some(payload) = tasks.add_and_release(result)? else {
                    return Ok(true);
                };
                let LeafPayloadV1::PartialAggregates { groups: partial } = payload else {
                    return Err(HarnessError::Execution("expected aggregate payload".into()));
                };
                for group in partial {
                    groups.add(group)?;
                }
                Ok(true)
            }
            (Reduction::V2 { tasks, groups }, LeafResult::V2(result)) => {
                let Some(payload) = tasks.add_and_release(result)? else {
                    return Ok(true);
                };
                let LeafPayloadV2::PartialAggregates { groups: partial } = payload else {
                    return Err(HarnessError::Execution("expected aggregate payload".into()));
                };
                for group in partial {
                    groups.add(group)?;
                }
                Ok(true)
            }
            (Reduction::Partitioned { ledger, exchange }, LeafResult::V2(result)) => {
                for slice in ledger.accept(result)? {
                    if !exchange.send(slice).await? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Err(mismatch()),
        }
    }
}

struct FailOnce<'a> {
    inner: &'a ObjectStoreRangeReader,
    pending: std::sync::atomic::AtomicBool,
}
impl RangeReader for FailOnce<'_> {
    fn get_range<'a>(&'a self, location: &'a str, range: std::ops::Range<u64>) -> RangeFuture<'a> {
        if self
            .pending
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            Box::pin(async { Err(IoError::new("injected first read failure")) })
        } else {
            self.inner.get_range(location, range)
        }
    }
}

pub async fn run_query(
    table_uri: &str,
    request: ScanRequest,
    options: HarnessOptions,
) -> Result<(RecordBatch, Metrics), HarnessError> {
    let root = table_root_uri(table_uri).map_err(|e| HarnessError::Execution(e.to_string()))?;
    let url =
        delta_kernel::try_parse_uri(&root).map_err(|e| HarnessError::Execution(e.to_string()))?;
    let store = store_from_url(&url).map_err(|e| HarnessError::Execution(e.to_string()))?;
    run_query_with_store(table_uri, request, options, store).await
}

/// Like [`run_query`], using a caller-supplied store for the planner and in-process executor.
/// Store paths must follow [`ScanCoordinator::new`]'s mapping.
pub async fn run_query_with_store(
    table_uri: &str,
    request: ScanRequest,
    options: HarnessOptions,
    store: Arc<dyn ObjectStore>,
) -> Result<(RecordBatch, Metrics), HarnessError> {
    if options.max_concurrency == 0 || options.reducer_concurrency == 0 {
        return Err(HarnessError::Execution(
            "max_concurrency and reducer_concurrency must be positive".into(),
        ));
    }
    if matches!(options.executor, Executor::Http { .. })
        && !options.fault_injection.fail_first.is_empty()
    {
        return Err(HarnessError::HttpFailFirst);
    }
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let coordinator = ScanCoordinator::new(table_uri, engine.clone(), store.clone());
    let plan = coordinator
        .plan_scan(request.clone())
        .await
        .map_err(|e| HarnessError::Execution(e.to_string()))?;
    if plan.stats.native_tasks > 0 {
        options.executor.pool(Placement::Native)?;
    }
    let mut url = delta_kernel::try_parse_uri(&plan.table_root)
        .map_err(|e| HarnessError::Execution(e.to_string()))?;
    let snapshot = Snapshot::builder_for(url.as_str())
        .at_version(plan.snapshot_version)
        .build(engine.as_ref())
        .map_err(|e| HarnessError::Execution(e.to_string()))?;
    let input: Schema = snapshot
        .schema()
        .as_ref()
        .try_into_arrow()
        .map_err(|e: arrow_schema::ArrowError| HarnessError::Execution(e.to_string()))?;
    let input = Arc::new(Schema::new(
        input
            .fields()
            .iter()
            .map(|f| Field::new(f.name(), f.data_type().clone(), f.is_nullable()))
            .collect::<Vec<_>>(),
    ));
    url.set_path("/");
    url.set_query(None);
    url.set_fragment(None);
    let reader = ObjectStoreRangeReader::new(store, url.as_str());
    let ids: Vec<_> = plan
        .tasks
        .iter()
        .map(|t| t.task.task_id().to_string())
        .collect();
    let limits = &request.limits;
    let max_groups = usize::try_from(limits.max_groups).unwrap_or(usize::MAX);
    let mut reduction = match (plan.contract_version, request.output_partitions) {
        (1, _) => Reduction::V1 {
            // A delivery of the wrong shape is rejected before validation (see `expect_shape`).
            tasks: Reducer::new(&request.query_id, ids).expect_shape(
                if request.aggregate.is_some() {
                    PayloadShape::Aggregates
                } else {
                    PayloadShape::Rows
                },
            ),
            groups: request
                .aggregate
                .as_ref()
                .map(|_| GroupReducer::new(max_groups)),
        },
        (_, None) => Reduction::V2 {
            tasks: Reducer::new(&request.query_id, ids).expect_shape(PayloadShape::Aggregates),
            groups: GroupReducerV2::new(max_groups, limits.max_distinct_values),
        },
        (_, Some(n)) => {
            let spec = request
                .aggregate
                .clone()
                .ok_or_else(|| HarnessError::Execution("missing aggregate".into()))?;
            let reducer_limits = ReducerLimits {
                max_groups: limits.max_groups,
                max_distinct_values: limits.max_distinct_values,
            };
            let (ledger, parts) =
                PartitionedReducer::new(&request.query_id, ids, n, reducer_limits)?.into_parts()?;
            Reduction::Partitioned {
                ledger,
                exchange: exchange::Exchange::start(
                    parts,
                    options.reducer_concurrency,
                    input.clone(),
                    spec,
                    options.max_queued_slices,
                    options.max_queued_bytes,
                )?,
            }
        }
    };
    let mut metrics = Metrics {
        tasks: plan.tasks.len() as u64,
        contract_version: plan.contract_version,
        placement: PlacementCounts {
            leaf: plan.stats.leaf_tasks,
            native: plan.stats.native_tasks,
        },
        ..Metrics::default()
    };
    let faults = &options.fault_injection;
    let executor = &options.executor;
    let mut results = stream::iter(plan.tasks.into_iter().map(|item| {
        let reader = &reader;
        async move {
            let pool = executor.pool(item.placement)?;
            let mut task = item.task;
            if item.placement == Placement::Native {
                let bytes = task.max_buffered_bytes().max(options.native_max_buffered_bytes);
                task.set_max_buffered_bytes(bytes);
            }
            let io = FailOnce { inner: reader, pending: std::sync::atomic::AtomicBool::new(faults.fail_first.contains(task.task_id())) };
            let mut attempts = Vec::new();
            let mut retries = 0u32;
            let result = loop {
                let (result, http) = if let Some(pool) = pool {
                    let _slot = pool.acquire_call_slot().await;
                    pool.execute_with_attempts(&task).await?
                } else {
                    let result = leaf(&task, &io).await?;
                    result.validate().map_err(axon_scan_reducer::ReduceError::from)?;
                    (result, Vec::new())
                };
                attempts.push(Attempt {
                    leaf: result.metrics().clone(),
                    http,
                    succeeded: result.error().is_none(),
                });
                let retryable = matches!(result.error(), Some(error) if matches!(error.kind, LeafErrorKindV1::Io | LeafErrorKindV1::Internal));
                if !retryable || retries >= options.max_retries { break result; }
                retries += 1;
                let attempt = task.attempt().checked_add(1).ok_or_else(|| HarnessError::Execution("attempt overflow".into()))?;
                task.set_attempt(attempt);
            };
            let duplicate = faults.duplicate.contains(task.task_id());
            let late = faults.duplicate_late.contains(task.task_id());
            Ok::<_, HarnessError>((result, attempts, duplicate, late))
        }
    }))
    .buffered(options.max_concurrency);
    let mut output_bytes = 0u64;
    while let Some(result) = results.next().await {
        let (result, attempts, duplicate, late) = result?;
        if request.aggregate.is_none() {
            if let LeafResult::V1(axon_scan_task::LeafResultV1 {
                outcome: Ok(LeafPayloadV1::ArrowIpc { base64 }),
                ..
            }) = &result
            {
                let bytes = (base64.len() / 4)
                    .checked_mul(3)
                    .and_then(|n| {
                        n.checked_sub(base64.bytes().rev().take_while(|b| *b == b'=').count())
                    })
                    .ok_or(axon_scan_reducer::ReduceError::OutputLimit)?;
                output_bytes = output_bytes
                    .checked_add(
                        u64::try_from(bytes)
                            .map_err(|_| axon_scan_reducer::ReduceError::OutputLimit)?,
                    )
                    .ok_or(axon_scan_reducer::ReduceError::OutputLimit)?;
                if output_bytes > request.limits.max_output_bytes {
                    return Err(axon_scan_reducer::ReduceError::OutputLimit.into());
                }
            }
        }
        accumulate(&mut metrics, attempts)?;
        let mut deliveries = vec![result.clone()];
        if duplicate {
            deliveries.push(result.clone());
        }
        if late {
            deliveries.push(result);
        }
        let mut running = true;
        for delivery in deliveries {
            running = reduction.add(delivery).await?;
            if !running {
                break;
            }
        }
        if !running {
            // A partition reducer failed; `finish` below reports why.
            break;
        }
    }
    let batch = match reduction {
        Reduction::V1 { tasks, groups } => {
            let payloads = tasks.finish()?;
            match (&request.aggregate, groups) {
                (Some(spec), Some(groups)) => {
                    let spec = PartialAggSpecV1::try_from(spec.clone())
                        .map_err(|e| HarnessError::Execution(e.to_string()))?;
                    metrics.reducer_groups = groups.len() as u64;
                    finalize_aggregates(input, &spec, groups.into_groups())?
                }
                _ => {
                    let fields = request
                        .projection
                        .iter()
                        .map(|name| {
                            input
                                .field_with_name(name)
                                .cloned()
                                .map_err(|e| HarnessError::Execution(e.to_string()))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    concatenate_rows(
                        Arc::new(Schema::new(fields)),
                        payloads,
                        usize::try_from(request.limits.max_output_bytes).unwrap_or(usize::MAX),
                    )?
                }
            }
        }
        Reduction::V2 { tasks, groups } => {
            tasks.finish()?;
            let spec = request
                .aggregate
                .as_ref()
                .ok_or_else(|| HarnessError::Execution("missing aggregate".into()))?;
            metrics.reducer_groups = groups.len() as u64;
            finalize_aggregates_v2(input, spec, groups.into_groups())?
        }
        Reduction::Partitioned { ledger, exchange } => {
            // A partition reducer's own error comes first; then every task must be accounted for.
            let (reduced, exchange) = exchange.finish().await?;
            ledger.finish()?;
            metrics.exchange = exchange;
            let schema = reduced
                .first()
                .map(|(batch, _)| batch.schema())
                .ok_or_else(|| HarnessError::Execution("no partitions".into()))?;
            let batches: Vec<RecordBatch> = reduced.iter().map(|(b, _)| b.clone()).collect();
            metrics.partitions = reduced.into_iter().map(|(_, m)| m).collect();
            concatenate_partitions(schema, &batches)?
        }
    };
    Ok((batch, metrics))
}

struct Attempt {
    leaf: LeafMetricsV1,
    http: Vec<EndpointAttempt>,
    succeeded: bool,
}

fn accumulate(metrics: &mut Metrics, attempts: Vec<Attempt>) -> Result<(), HarnessError> {
    let overflow = || HarnessError::Execution("metrics overflow".into());
    for (
        attempt_index,
        Attempt {
            leaf: m,
            http,
            succeeded,
        },
    ) in attempts.into_iter().enumerate()
    {
        metrics.rows_read = metrics
            .rows_read
            .checked_add(m.rows_read)
            .ok_or_else(overflow)?;
        metrics.rows_after_dv = metrics
            .rows_after_dv
            .checked_add(m.rows_after_dv)
            .ok_or_else(overflow)?;
        metrics.rows_after_filter = metrics
            .rows_after_filter
            .checked_add(m.rows_after_filter)
            .ok_or_else(overflow)?;
        metrics.bytes_fetched = metrics
            .bytes_fetched
            .checked_add(m.bytes_fetched)
            .ok_or_else(overflow)?;
        metrics.peak_buffered_bytes = metrics.peak_buffered_bytes.max(m.peak_buffered_bytes);
        let request_count = http.len();
        let retries = u64::from(attempt_index > 0) + request_count.saturating_sub(1) as u64;
        metrics.retries = metrics.retries.checked_add(retries).ok_or_else(overflow)?;
        for (request_index, request) in http.into_iter().enumerate() {
            let endpoint = metrics.endpoints.entry(request.endpoint).or_default();
            endpoint.wall = endpoint
                .wall
                .checked_add(request.wall)
                .ok_or_else(overflow)?;
            endpoint.retries = endpoint
                .retries
                .checked_add(u64::from(attempt_index > 0 || request_index > 0))
                .ok_or_else(overflow)?;
            if request_index + 1 == request_count {
                endpoint.tasks_served = endpoint
                    .tasks_served
                    .checked_add(u64::from(succeeded))
                    .ok_or_else(overflow)?;
                endpoint.bytes_fetched = endpoint
                    .bytes_fetched
                    .checked_add(m.bytes_fetched)
                    .ok_or_else(overflow)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_metrics_overflow_is_reported() {
        let endpoint = "http://localhost/scan";
        for saturated in [
            EndpointMetrics {
                wall: Duration::MAX,
                ..Default::default()
            },
            EndpointMetrics {
                retries: u64::MAX,
                ..Default::default()
            },
            EndpointMetrics {
                tasks_served: u64::MAX,
                ..Default::default()
            },
            EndpointMetrics {
                bytes_fetched: u64::MAX,
                ..Default::default()
            },
        ] {
            let mut metrics = Metrics {
                endpoints: BTreeMap::from([(endpoint.into(), saturated)]),
                ..Default::default()
            };
            let http = vec![
                EndpointAttempt {
                    endpoint: "http://other/scan".into(),
                    wall: Duration::ZERO,
                },
                EndpointAttempt {
                    endpoint: endpoint.into(),
                    wall: Duration::from_millis(1),
                },
            ];
            let leaf = LeafMetricsV1 {
                rows_read: 0,
                rows_after_dv: 0,
                rows_after_filter: 0,
                bytes_fetched: 1,
                row_groups_read: 0,
                peak_buffered_bytes: 0,
            };
            assert!(matches!(
                accumulate(&mut metrics, vec![Attempt { leaf, http, succeeded: true }]),
                Err(HarnessError::Execution(message)) if message == "metrics overflow"
            ));
        }
    }
}
