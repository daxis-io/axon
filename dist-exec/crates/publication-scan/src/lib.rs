//! A bounded native scan over one immutable, externally authorized publication.
//! Only caller-supplied bytes are visible to the scan leaf. The host must obtain the
//! approved request digest from its own admission state and reauthorize disclosure.
mod input;
#[cfg(unix)]
pub mod store;

use axon_object_commit::checksum::sha256_hex;
use axon_scan_leaf::{execute_task, Clock, EpochClock, MemoryRangeReader, SystemClock};
use axon_scan_task::{
    AggFuncV1, AggSpecV1, AggStateV1, ColumnMappingModeV1, FileTaskV1, LeafErrorKindV1,
    LeafPayloadV1, PartialAggSpecV1, RowGroupRefV1, ScalarV1, ScanTaskV1, TableRefV1, TaskLimitsV1,
    CONTRACT_VERSION,
};
use input::{Input, Pair, Request};
use serde::Serialize;
use serde_json::json;

pub use input::MAX_WIRE;

#[derive(Debug, thiserror::Error, PartialEq, Eq, Clone, Copy, serde::Deserialize, Serialize)]
pub enum Refusal {
    #[error("INVALID_REQUEST")]
    Invalid,
    #[error("INTEGRITY")]
    Integrity,
    #[error("LIMIT")]
    Limit,
    #[error("EXPIRED")]
    Expired,
    #[error("INVALID_PARQUET")]
    Parquet,
    #[error("ARITHMETIC_OVERFLOW")]
    Overflow,
    #[error("EXECUTION_FAILED")]
    Execution,
    #[error("NOT_FOUND")]
    NotFound,
    #[error("OUTCOME_UNKNOWN")]
    Unknown,
    #[error("UNAVAILABLE")]
    Unavailable,
}

fn canonical(value: &impl Serialize) -> Result<Vec<u8>, Refusal> {
    let mut value = serde_json::to_value(value).map_err(|_| Refusal::Invalid)?;
    value.sort_all_objects();
    serde_json::to_vec(&value).map_err(|_| Refusal::Invalid)
}

#[derive(Serialize)]
struct Aggregate {
    rows: u64,
    cents: i64,
}

#[derive(Default, Serialize)]
struct Usage {
    input_bytes: u64,
    rows: u64,
    tasks: u64,
}

struct Budget<'a> {
    wall: &'a dyn Clock,
    elapsed: SystemClock,
    start: u64,
    end: u64,
}

impl Budget<'_> {
    fn remaining(&self) -> Result<u64, Refusal> {
        let now = self.wall.now_ms();
        // Clip both leaf tasks to the same admitted interval, even if wall time stalls.
        let elapsed = self.elapsed.now_ms();
        let left = self
            .end
            .saturating_sub(now.max(self.start.saturating_add(elapsed)))
            .min(4000_u64.saturating_sub(elapsed));
        if now < self.start || now == 0 || left == 0 {
            return Err(Refusal::Expired);
        }
        Ok(left)
    }
}

/// Return a canonical receipt only after both inputs succeed. No catalog or object
/// store access, output writer, result cache or fallback to unpinned data.
pub async fn execute(raw: &[u8], approved_sha256: &str) -> Result<Vec<u8>, Refusal> {
    let start = EpochClock.now_ms();
    let elapsed = SystemClock::default();
    let request = Request::parse(raw, approved_sha256)?;
    execute_bound(request, approved_sha256, start, elapsed).await
}

async fn execute_bound(
    request: Request,
    approved: &str,
    start: u64,
    elapsed: SystemClock,
) -> Result<Vec<u8>, Refusal> {
    let budget = Budget {
        wall: &EpochClock,
        start,
        elapsed,
        end: request.deadline_ms.min(request.publication.expires_ms),
    };
    budget.remaining()?;
    let inputs = request.inputs()?;
    let mut usage = Usage::default();
    let orders = scan(inputs.orders, approved, &budget, &mut usage).await?;
    let refunds = scan(inputs.refunds, approved, &budget, &mut usage).await?;
    let mut receipt = json!({
        "invocation": request.invocation,
        "publication_sha256": request.publication_sha256,
        "result": Pair { orders, refunds },
        "usage": usage,
    });
    receipt["receipt_sha256"] = json!(sha256_hex(&canonical(&receipt)?));
    let result = canonical(&receipt)?;
    budget.remaining()?;
    Ok(result)
}

async fn scan(
    input: Input,
    approved: &str,
    budget: &Budget<'_>,
    usage: &mut Usage,
) -> Result<Aggregate, Refusal> {
    let deadline_ms = budget.remaining()?;
    let mut reader = MemoryRangeReader::new();
    // These locations exist only inside this invocation's in-memory reader.
    let root = format!("s3://supplied-publication/{approved}/");
    let path = format!("{root}{}.parquet", input.name);
    let size = input.data.len() as u64;
    reader.insert(path.clone(), input.data);
    let schema = json!({"type":"struct","fields":[
        {"name":"amount_cents","type":"long","nullable":false,"metadata":{}}
    ]});
    let task = ScanTaskV1 {
        contract_version: CONTRACT_VERSION,
        query_id: approved.into(),
        task_id: input.name.into(),
        attempt: 1,
        table: TableRefV1 {
            root_uri: root,
            // Version of this supplied-file layout. The source pin is the publication digest.
            snapshot_version: 0,
            column_mapping_mode: ColumnMappingModeV1::None,
            reader_features: vec![],
        },
        physical_schema: schema.clone(),
        logical_schema: schema,
        physical_predicate: None,
        projection: vec!["amount_cents".into()],
        residual_filter: None,
        aggregate: Some(PartialAggSpecV1 {
            group_by: vec![],
            aggs: vec![
                AggSpecV1 {
                    // COUNT(column) must match both the physical rows and the declared
                    // count, so SUM cannot silently omit a null amount.
                    func: AggFuncV1::Count,
                    column: Some("amount_cents".into()),
                    alias: "rows".into(),
                },
                AggSpecV1 {
                    func: AggFuncV1::Sum,
                    column: Some("amount_cents".into()),
                    alias: "cents".into(),
                },
            ],
        }),
        files: vec![FileTaskV1 {
            path,
            size,
            modification_time: 0,
            num_records: Some(input.rows),
            partition_values: Default::default(),
            deletion_vector: None,
            transform: None,
            row_groups: vec![RowGroupRefV1 {
                index: 0,
                first_row_index: 0,
                num_rows: input.rows,
            }],
            non_finite_partitions: vec![],
        }],
        limits: TaskLimitsV1 {
            max_buffered_bytes: 4 << 20,
            max_groups: 1,
            max_output_bytes: 16384,
            deadline_ms,
        },
    };
    let result = execute_task(&task, &reader, &budget.elapsed)
        .await
        .map_err(|_| Refusal::Execution)?;
    budget.remaining()?;
    result.validate().map_err(|_| Refusal::Execution)?;
    let metrics = result.metrics;
    if result.query_id != task.query_id
        || result.task_id != task.task_id
        || result.attempt != task.attempt
    {
        return Err(Refusal::Execution);
    }
    let payload = result.outcome.map_err(|error| match error.kind {
        LeafErrorKindV1::ArithmeticOverflow => Refusal::Overflow,
        LeafErrorKindV1::LimitExceeded => Refusal::Limit,
        _ => Refusal::Execution,
    })?;
    let LeafPayloadV1::PartialAggregates { groups } = payload else {
        return Err(Refusal::Execution);
    };
    let [group] = groups.as_slice() else {
        return Err(Refusal::Execution);
    };
    let [AggStateV1::Count(rows), AggStateV1::Sum(Some(ScalarV1::Int64(cents)))] =
        group.states.as_slice()
    else {
        return Err(Refusal::Execution);
    };
    if !group.keys.is_empty()
        || *rows != input.rows
        || metrics.rows_read != *rows
        || metrics.rows_after_dv != *rows
        || metrics.rows_after_filter != *rows
        || metrics.row_groups_read != 1
        || metrics.bytes_fetched == 0
    {
        return Err(Refusal::Execution);
    }
    // Unique supplied bytes, not the potentially overlapping range fetches of the leaf.
    usage.input_bytes += size;
    usage.rows += metrics.rows_read;
    usage.tasks += 1;
    Ok(Aggregate {
        rows: *rows,
        cents: *cents,
    })
}
