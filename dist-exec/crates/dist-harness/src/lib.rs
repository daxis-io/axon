//! Local bounded fan-out. Native placements use the same native leaf in milestone 1.
use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use axon_scan_coordinator::{plan_scan, Placement, ScanRequest};
use axon_scan_leaf::{IoError, ObjectStoreRangeReader, RangeFuture, RangeReader, SystemClock};
use axon_scan_reducer::{concatenate_rows, finalize_aggregates, GroupReducer, Reducer};
use axon_scan_task::{LeafErrorKindV1, LeafPayloadV1, LeafResultV1, ScanTaskV1};
use delta_kernel::{engine::arrow_conversion::TryIntoArrow, Snapshot};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use futures::{stream, StreamExt};
use std::{collections::BTreeSet, sync::Arc};

#[derive(Debug, Clone, Default)]
pub struct FaultInjection {
    pub fail_first: BTreeSet<String>,
    pub duplicate: BTreeSet<String>,
    pub duplicate_late: BTreeSet<String>,
}
#[derive(Debug, Clone)]
pub struct HarnessOptions {
    pub max_concurrency: usize,
    pub max_retries: u32,
    pub native_max_buffered_bytes: u64,
    pub fault_injection: FaultInjection,
}
impl Default for HarnessOptions {
    fn default() -> Self {
        Self {
            max_concurrency: 8,
            max_retries: 1,
            native_max_buffered_bytes: 256 << 20,
            fault_injection: FaultInjection::default(),
        }
    }
}
#[derive(Debug, Default, Clone)]
pub struct Metrics {
    pub rows_read: u64,
    pub rows_after_dv: u64,
    pub rows_after_filter: u64,
    pub bytes_fetched: u64,
    pub peak_buffered_bytes: u64,
    pub tasks: u64,
    pub retries: u64,
}
#[derive(Debug, thiserror::Error)]
pub enum HarnessError {
    #[error("{0}")]
    Execution(String),
    #[error(transparent)]
    Reduce(#[from] axon_scan_reducer::ReduceError),
}

async fn leaf(task: &ScanTaskV1, reader: &dyn RangeReader) -> Result<LeafResultV1, HarnessError> {
    axon_scan_leaf::execute_task(task, reader, &SystemClock::default())
        .await
        .map_err(|error| HarnessError::Execution(error.to_string()))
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
    if options.max_concurrency == 0 {
        return Err(HarnessError::Execution(
            "max_concurrency must be positive".into(),
        ));
    }
    let plan = plan_scan(table_uri, request.clone())
        .await
        .map_err(|e| HarnessError::Execution(e.to_string()))?;
    let mut url = delta_kernel::try_parse_uri(table_uri)
        .map_err(|e| HarnessError::Execution(e.to_string()))?;
    let store = store_from_url(&url).map_err(|e| HarnessError::Execution(e.to_string()))?;
    let engine = DefaultEngineBuilder::new(store.clone()).build();
    let snapshot = Snapshot::builder_for(url.as_str())
        .at_version(plan.snapshot_version)
        .build(&engine)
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
    let ids: Vec<_> = plan.tasks.iter().map(|t| t.task.task_id.clone()).collect();
    let mut reducer = Reducer::new(&request.query_id, ids);
    let mut metrics = Metrics {
        tasks: plan.tasks.len() as u64,
        ..Metrics::default()
    };
    let faults = &options.fault_injection;
    let mut results = stream::iter(plan.tasks.into_iter().map(|item| {
        let reader = &reader;
        async move {
            let mut task = item.task;
            if item.placement == Placement::Native {
                task.limits.max_buffered_bytes = task.limits.max_buffered_bytes.max(options.native_max_buffered_bytes);
            }
            let io = FailOnce { inner: reader, pending: std::sync::atomic::AtomicBool::new(faults.fail_first.contains(&task.task_id)) };
            let mut attempts = Vec::new();
            let mut retries = 0u32;
            let result = loop {
                let result = leaf(&task, &io).await?;
                result.validate().map_err(axon_scan_reducer::ReduceError::from)?;
                let retryable = matches!(&result.outcome, Err(error) if matches!(error.kind, LeafErrorKindV1::Io | LeafErrorKindV1::Internal));
                if !retryable || retries >= options.max_retries { break result; }
                attempts.push(result.metrics);
                retries += 1;
                task.attempt = task.attempt.checked_add(1).ok_or_else(|| HarnessError::Execution("attempt overflow".into()))?;
            };
            let duplicate = faults.duplicate.contains(&task.task_id);
            let late = faults.duplicate_late.contains(&task.task_id);
            Ok::<_, HarnessError>((result, attempts, retries, duplicate, late))
        }
    }))
    .buffered(options.max_concurrency);
    let mut group_reducer = request.aggregate.as_ref().map(|_| {
        GroupReducer::new(usize::try_from(request.limits.max_groups).unwrap_or(usize::MAX))
    });
    let mut output_bytes = 0u64;
    while let Some(result) = results.next().await {
        let (result, mut attempts, retries, duplicate, late) = result?;
        result
            .validate()
            .map_err(axon_scan_reducer::ReduceError::from)?;
        if request.aggregate.is_none() {
            if let Ok(LeafPayloadV1::ArrowIpc { base64 }) = &result.outcome {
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
        attempts.push(result.metrics.clone());
        for m in &attempts {
            metrics.rows_read = metrics
                .rows_read
                .checked_add(m.rows_read)
                .ok_or_else(|| HarnessError::Execution("metrics overflow".into()))?;
            metrics.rows_after_dv = metrics
                .rows_after_dv
                .checked_add(m.rows_after_dv)
                .ok_or_else(|| HarnessError::Execution("metrics overflow".into()))?;
            metrics.rows_after_filter = metrics
                .rows_after_filter
                .checked_add(m.rows_after_filter)
                .ok_or_else(|| HarnessError::Execution("metrics overflow".into()))?;
            metrics.bytes_fetched = metrics
                .bytes_fetched
                .checked_add(m.bytes_fetched)
                .ok_or_else(|| HarnessError::Execution("metrics overflow".into()))?;
            metrics.peak_buffered_bytes = metrics.peak_buffered_bytes.max(m.peak_buffered_bytes);
        }
        metrics.retries = metrics
            .retries
            .checked_add(u64::from(retries))
            .ok_or_else(|| HarnessError::Execution("metrics overflow".into()))?;
        let task_id = result.task_id.clone();
        if duplicate {
            reducer.add(result.clone())?;
        }
        let late_result = late.then(|| result.clone());
        reducer.add(result)?;
        if let Some(groups) = &mut group_reducer {
            let LeafPayloadV1::PartialAggregates { groups: partial } = reducer
                .take_payload(&task_id)
                .ok_or_else(|| HarnessError::Execution("missing aggregate payload".into()))?
            else {
                return Err(HarnessError::Execution("expected aggregate payload".into()));
            };
            for group in partial {
                groups.add(group)?;
            }
        }
        if let Some(result) = late_result {
            reducer.add(result)?;
        }
    }
    let payloads = reducer.finish()?;
    let batch = if let Some(spec) = &request.aggregate {
        let groups =
            group_reducer.ok_or_else(|| HarnessError::Execution("missing group reducer".into()))?;
        finalize_aggregates(input, spec, groups.into_groups())?
    } else {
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
    };
    Ok((batch, metrics))
}
