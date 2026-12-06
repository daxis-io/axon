//! The `BroadcastJoin` operator: the whole sealed broadcast build joined with the rows of one
//! fused probe scan.
//!
//! 1. **Admission.** Beyond the envelope's rules (see `axon_scan_task::v3::broadcast`), the sink
//!    root is checked against the probe table exactly as a leaf checks a scan's sink
//!    (`axon_scan_leaf::export::check_sink_root`), the probe scan's rows must be exactly the
//!    probe side's spec (derived from the scan as the coordinator derives it), and the build
//!    input must be a `BroadcastExchange` stage of the build side's spec. The broadcast build's
//!    **decoded size is estimated from its sealed manifest** (the sum of its entries' bytes;
//!    receipts and pages reserved before they are read) and declined over
//!    `limits.max_build_bytes` before any part is read.
//! 2. **Build.** Every broadcast part is reserved (twice its size) before it is read, verified
//!    and decoded exactly as a `HashJoin` build part; the decoded Arrow bytes are **verified
//!    against `max_build_bytes` while reading**. DataFusion's pool then holds the batches.
//! 3. **Probe.** The probe scan runs in this task ([`axon_scan_leaf::export::scan_rows`]: the
//!    leaf's pipeline and memory contract under the probe scan's own `max_buffered_bytes`), and
//!    its batches stream through a bounded channel into the same `HashJoinExec` (`CollectLeft`
//!    over the broadcast build, inner, NULL keys never equal). The batches in flight (the
//!    channel's, the one DataFusion probes, the one being handed over) are charged to the scan.
//! 4. **Output.** As a `HashJoin`'s, with `Single` partitioning.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use axon_scan_leaf::export::encoder::slice_cost;
use axon_scan_leaf::export::{exchange_schema, row_exchange_spec, RowConsumer, WriteFuture};
use axon_scan_leaf::{LeafError, RangeReader};
use axon_scan_task::v3::{
    BroadcastJoinLimitsV3, CompletionReceiptRefV3, HashJoinSpecV3, JoinSideV3, OutputKindV3,
    SealedInputRefV3, SinkSpecV3,
};
use axon_scan_task::{LeafErrorKindV1, ScanTaskV2};
use datafusion::error::DataFusionError;
use tokio::sync::mpsc;

use crate::{
    error, invalid, output_schema, BatchResult, Held, Input, JoinMetrics, Joiner, ProbeSource,
    SideMetrics, CHANNEL_BATCHES,
};

/// The probe batches a broadcast join may hold at once beyond the one being handed over: the
/// channel's, the one DataFusion probes, and one more for the join's own transients.
const PROBE_BATCHES_IN_FLIGHT: usize = CHANNEL_BATCHES + 2;

/// The fused probe scan's consumer: sends each batch (in the probe side's exchange schema) to
/// the join's probe channel, and reports the last [`PROBE_BATCHES_IN_FLIGHT`] batches as held.
struct ChannelConsumer<'f> {
    sender: Option<mpsc::Sender<BatchResult>>,
    schema: SchemaRef,
    in_flight: VecDeque<u64>,
    failed: &'f AtomicBool,
}

/// The consumer stops the scan once the join's output has failed (that failure is reported).
const STOPPED: &str = "the join's output failed; the probe scan stopped";

impl RowConsumer for ChannelConsumer<'_> {
    fn push(&mut self, rows: RecordBatch) -> WriteFuture<'_, ()> {
        Box::pin(async move {
            if self.failed.load(Ordering::Relaxed) {
                return Err(LeafError::new(LeafErrorKindV1::Internal, STOPPED));
            }
            let batch = RecordBatch::try_new(self.schema.clone(), rows.columns().to_vec())
                .map_err(|e| {
                    LeafError::new(
                        LeafErrorKindV1::Internal,
                        format!("the probe scan's rows are not the probe side's: {e}"),
                    )
                })?;
            drop(rows);
            let cost = slice_cost(&batch);
            let Some(sender) = &self.sender else {
                // The join needs no more probe rows (its build side is empty); the scan still
                // runs to the end, so a bad probe file never hides behind an empty result.
                return Ok(());
            };
            if sender.send(Ok(batch)).await.is_err() {
                self.sender = None;
                self.in_flight.clear();
                return Ok(());
            }
            self.in_flight.push_back(cost);
            while self.in_flight.len() > PROBE_BATCHES_IN_FLIGHT {
                self.in_flight.pop_front();
            }
            Ok(())
        })
    }

    fn held(&self) -> u64 {
        self.in_flight.iter().sum()
    }
}

impl Joiner<'_> {
    /// Runs a `BroadcastJoin` (see the module docs).
    pub(crate) async fn run_broadcast(
        &self,
        spec: &HashJoinSpecV3,
        probe_scan: &ScanTaskV2,
        limits: &BroadcastJoinLimitsV3,
        inputs: &[SealedInputRefV3],
        sink: &SinkSpecV3,
        metrics: &mut JoinMetrics,
    ) -> Result<CompletionReceiptRefV3, LeafError> {
        metrics.broadcast = 1;
        let io = self.table.ok_or_else(|| {
            error(
                LeafErrorKindV1::UnsupportedFeature,
                "a BroadcastJoin fuses a probe scan, and this executor has no table reader",
            )
        })?;
        axon_scan_leaf::export::check_sink_root(sink, self.authorized, &probe_scan.table.root_uri)?;
        let (out_schema, fingerprint) = output_schema(spec)?;
        if fingerprint != sink.schema_fingerprint {
            return Err(invalid(format!(
                "the joined schema has fingerprint {fingerprint}, the sink expects {}",
                sink.schema_fingerprint
            )));
        }
        let (build_side, probe_side) = match spec.build_side {
            JoinSideV3::Left => (JoinSideV3::Left, JoinSideV3::Right),
            JoinSideV3::Right => (JoinSideV3::Right, JoinSideV3::Left),
        };
        metrics.build_port = HashJoinSpecV3::port(build_side);
        // The probe scan must produce exactly the probe side's rows: derived from the scan as
        // the coordinator derives it.
        let probe_spec = spec.side(probe_side);
        let derived = row_exchange_spec(
            probe_scan,
            &probe_spec.key_columns,
            probe_spec.routing.num_partitions,
        )?;
        if &derived != probe_spec {
            return Err(invalid(
                "the probe scan's rows are not the probe side's spec (fields, keys or key types)",
            ));
        }
        let mut limits = limits.as_hash_join();
        if let Some(cap) = self.options.max_buffered_bytes {
            limits.max_buffered_bytes = limits.max_buffered_bytes.min(cap);
        }
        if let Some(cap) = self.options.max_pool_bytes {
            limits.max_pool_bytes = limits.max_pool_bytes.min(cap);
        }
        let reference = inputs
            .iter()
            .find(|i| i.port == HashJoinSpecV3::port(build_side))
            .ok_or_else(|| invalid("a broadcast join needs its broadcast build input"))?;
        let build = Input {
            name: "broadcast build",
            spec: spec.side(build_side),
            reference,
        };
        let held = Held::default();
        let build_sealed = self
            .open(&build, &limits, &held, OutputKindV3::BroadcastExchange)
            .await?;
        // Admission: the build's decoded size, estimated from its sealed manifest alone.
        self.admit(&build_sealed, &limits, &held).await?;
        self.check_deadline()?;
        let receipt = self
            .join(
                spec,
                sink,
                &out_schema,
                &fingerprint,
                &limits,
                (&build, &build_sealed, Some(limits.max_build_bytes)),
                ProbeSource::Scan {
                    scan: probe_scan,
                    io,
                    schema: exchange_schema(probe_spec),
                },
                &held,
                metrics,
            )
            .await;
        metrics.peak_buffered_bytes = metrics
            .peak_buffered_bytes
            .max(held.peak.load(Ordering::Relaxed));
        receipt
    }

    /// Runs the fused probe scan, streaming its batches to the join. Stops (reporting nothing)
    /// once the join's output has failed.
    pub(crate) async fn scan_probe(
        &self,
        scan: &ScanTaskV2,
        io: &dyn RangeReader,
        schema: SchemaRef,
        sender: mpsc::Sender<BatchResult>,
        failed: &AtomicBool,
    ) -> Result<SideMetrics, LeafError> {
        let mut consumer = ChannelConsumer {
            sender: Some(sender),
            schema,
            in_flight: VecDeque::new(),
            failed,
        };
        let mut leaf = axon_scan_task::LeafMetricsV1 {
            rows_read: 0,
            rows_after_dv: 0,
            rows_after_filter: 0,
            row_groups_read: 0,
            bytes_fetched: 0,
            peak_buffered_bytes: 0,
        };
        let outcome = axon_scan_leaf::export::scan_rows(
            scan,
            io,
            self.clock,
            self.task.deadline_at_ms,
            &mut consumer,
            &mut leaf,
        )
        .await;
        let metrics = |rows: u64| SideMetrics {
            tasks: 1,
            rows,
            rows_read: leaf.rows_read,
            bytes_fetched: leaf.bytes_fetched,
            peak_buffered_bytes: leaf.peak_buffered_bytes,
            ..SideMetrics::default()
        };
        match outcome {
            Ok((_, rows, _)) => Ok(metrics(rows)),
            // The output's own failure is the one reported.
            Err(_) if failed.load(Ordering::Relaxed) => Ok(metrics(leaf.rows_after_filter)),
            Err(e) => {
                if let Some(tx) = &consumer.sender {
                    let _ = tx
                        .send(Err(DataFusionError::Execution(format!(
                            "probe scan failed: {e}"
                        ))))
                        .await;
                }
                Err(e)
            }
        }
    }
}
