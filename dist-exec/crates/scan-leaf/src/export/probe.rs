//! The **fused probe scan** of a broadcast join: a version 2 row scan whose filtered rows go to
//! a consumer (the join's probe side) while the scan runs, instead of to object storage.
//!
//! [`scan_rows`] runs the same pipeline and admissions as an export (footer, deletion vectors,
//! column mapping, decode, logical reconstruction, residual filter; every allocation that grows
//! with the input reserved against `limits.max_buffered_bytes` before it is made), so it keeps
//! the leaf memory contract: measured heap at most `2 × max_buffered_bytes + 8 MiB`. The rows a
//! [`RowConsumer`] still holds (batches in flight to, or inside, the join) are charged like task
//! state, so every fetch and decode check sees them, and each batch is charged before it is
//! handed over.
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use axon_scan_task::{LeafMetricsV1, ScanTaskV2};

use super::WriteFuture;
use crate::clock::{Clock, Deadline};
use crate::error::{LeafError, Result};
use crate::io::{MaybeSendSync, RangeReader};

/// Where a fused probe scan's rows go.
pub trait RowConsumer: MaybeSendSync {
    /// Takes one non-empty batch of filtered rows in the scan's output schema (projection
    /// order, logical types). A slow consumer applies backpressure by not completing.
    fn push(&mut self, rows: RecordBatch) -> WriteFuture<'_, ()>;

    /// The bytes of earlier batches this consumer may still hold (in flight to, or inside, its
    /// downstream), charged against the scan's `max_buffered_bytes`. A conservative bound: a
    /// held batch's retained Arrow memory (`get_array_memory_size`, its buffers whole). The scan
    /// hands over only compact batches (a view of a larger decoded batch is copied out first),
    /// so that is about its own rows.
    fn held(&self) -> u64;

    /// Whether the consumer needs no more rows (its downstream failed): the scan then stops at
    /// its next decoded range, even one whose rows the filter removes entirely.
    fn stopped(&self) -> bool {
        false
    }
}

/// Runs `task` (a version 2 row scan: no aggregate, no output partitioning) as a fused probe
/// scan, handing every non-empty filtered batch to `consumer` in the scan's output schema
/// ([`super::output_schema`]). The budget is the smaller of `limits.deadline_ms` and what
/// remains until `deadline_at_ms` (absolute, milliseconds since the Unix epoch on `clock`).
/// Every failure is a typed [`LeafError`] (`Corrupt` for bad files, `LimitExceeded` for the
/// budget or the deadline); `metrics` holds the work done either way.
pub async fn scan_rows(
    task: &ScanTaskV2,
    io: &dyn RangeReader,
    clock: &dyn Clock,
    deadline_at_ms: u64,
    consumer: &mut dyn RowConsumer,
    metrics: &mut LeafMetricsV1,
) -> Result<(SchemaRef, u64, u64)> {
    let budget = deadline_at_ms
        .saturating_sub(clock.now_ms())
        .min(task.limits.deadline_ms);
    let deadline = Deadline::start(clock, budget);
    deadline.check(clock)?;
    task.validate()
        .map_err(|e| LeafError::invalid(e.to_string()))?;
    if task.aggregate.is_some() || task.output_partitioning.is_some() {
        return Err(LeafError::invalid(
            "a probe scan reads rows: no aggregate and no output partitioning",
        ));
    }
    crate::exec::run_stream(task, consumer, io, clock, deadline, metrics).await
}

/// A copy of `batch` whose arrays own exactly their rows (no buffer shared with, or pinning, a
/// larger parent). The caller reserves its size first.
pub(crate) fn compact(batch: &RecordBatch) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            let data = column.to_data();
            let mut copy =
                arrow_data::transform::MutableArrayData::new(vec![&data], false, data.len());
            copy.try_extend(0, 0, data.len())
                .map_err(|e| LeafError::internal(format!("compacting a probe batch: {e}")))?;
            Ok(arrow_array::make_array(copy.freeze()))
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| LeafError::internal(format!("compacting a probe batch: {e}")))
}
