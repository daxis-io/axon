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
//! 3. **Batch size.** As a `HashJoin`'s: before DataFusion runs, the output batch size is
//!    derived from the widest build row (a first pass over the build, every part verified and
//!    the decoded cap checked) and the widest probe row (the probe schema's fixed width, or a
//!    first, measuring pass of the probe scan that keeps no batch), and a joined row that
//!    cannot fit the output allowance alone is a typed `LimitExceeded`.
//! 4. **Probe.** The probe scan runs in this task ([`axon_scan_leaf::export::scan_rows`]: the
//!    leaf's pipeline and memory contract under the probe scan's own `max_buffered_bytes`), and
//!    its batches stream through a bounded channel into the same `HashJoinExec` (`CollectLeft`
//!    over the broadcast build, inner, NULL keys never equal). The batches in flight (the
//!    channel's, the one DataFusion probes, the one being handed over) are charged to the scan,
//!    and the scan stops at its next decoded range once the join's output has failed.
//! 5. **Output.** As a `HashJoin`'s, with `Single` partitioning.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use axon_object_commit::CommitStore;
use axon_scan_leaf::export::encoder::slice_cost;
use axon_scan_leaf::export::{exchange_schema, row_exchange_spec, RowConsumer, WriteFuture};
use axon_scan_leaf::{Clock, LeafError, RangeReader};
use axon_scan_task::v3::{
    BroadcastJoinLimitsV3, CompletionReceiptRefV3, HashJoinSpecV3, JoinSideV3, OperatorSpecV3,
    OutputKindV3, OutputRootV3, PartitioningSpecV3, RowExchangeSpecV3, SealedInputRefV3,
    SinkLimitsV3, SinkSpecV3, TaskEnvelopeV3, TaskIdentityV3, TaskKindV3, CONTRACT_VERSION_V3,
};
use axon_scan_task::{LeafErrorKindV1, ScanTaskV2};
use datafusion::error::DataFusionError;
use tokio::sync::mpsc;

use crate::{
    error, fixed_row_width, invalid, output_batch_rows, output_schema, widest_row, Held, Input,
    Item, JoinMetrics, JoinOptions, Joiner, PartReader, ProbeSource, Role, SideMetrics,
    CHANNEL_BATCHES,
};

/// What [`verify_broadcast_build`] read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BuildVerification {
    pub tasks: u64,
    pub parts: u64,
    pub rows: u64,
    pub bytes: u64,
    /// The decoded batches' Arrow bytes (checked against `limits.max_build_bytes`).
    pub decoded_bytes: u64,
    /// The accounted peak against `limits.max_buffered_bytes`.
    pub peak_buffered_bytes: u64,
}

/// Reads and verifies a whole sealed broadcast build exactly as a `BroadcastJoin`'s build
/// reader does, without joining it: for a coordinator whose probe side has no task (a fully
/// pruned probe), so the empty result is published only over a verified build.
///
/// It runs the join's own reader under the join's own accounting (`limits.max_buffered_bytes`,
/// capped by `options.max_buffered_bytes`): the seal reserved from its declared size before it
/// is read, the input checked to be a `BroadcastExchange` stage routed as `spec`, the build's
/// decoded size admitted from its manifests before any part is read (`limits.max_build_bytes`),
/// then every part, one at a time, with each receipt and manifest page reserved before it is
/// read and the ledgers and [`crate::PART_VERIFY_FACTOR`] times the part's size reserved
/// **before the part is fetched**: verified (size, SHA-256, header fingerprint and partition),
/// decoded in full (canonical form, every row's partition, the manifest's row count) and its
/// decoded bytes checked against the cap. A part that does not fit is a typed `LimitExceeded`
/// before it is read; bad bytes are `Corrupt`; a retryable read is `Io`.
#[allow(clippy::too_many_arguments)]
pub async fn verify_broadcast_build(
    identity: &TaskIdentityV3,
    deadline_at_ms: u64,
    reference: &SealedInputRefV3,
    spec: &RowExchangeSpecV3,
    limits: &BroadcastJoinLimitsV3,
    store: &dyn CommitStore,
    authorized: &OutputRootV3,
    clock: &dyn Clock,
    options: JoinOptions,
) -> Result<BuildVerification, LeafError> {
    // The reader needs only the identity and the deadline of a task; the rest never runs.
    let envelope = TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: identity.clone(),
        deadline_at_ms,
        task: TaskKindV3::RunPartition {
            operator: OperatorSpecV3::Noop,
            inputs: vec![reference.clone()],
            output_partition: None,
            sink: SinkSpecV3 {
                output: OutputKindV3::ParquetExport,
                output_root: authorized.url(),
                partitioning: PartitioningSpecV3::single(),
                schema_fingerprint: reference.schema_fingerprint.clone(),
                part_target_bytes: 1,
                limits: SinkLimitsV3 {
                    max_parts: 1,
                    max_open_partitions: 1,
                    max_bytes: 1,
                },
            },
        },
    };
    let joiner = Joiner {
        task: &envelope,
        store,
        authorized,
        clock,
        options,
        table: None,
    };
    joiner.check_deadline()?;
    let mut limits = limits.as_hash_join();
    if let Some(cap) = options.max_buffered_bytes {
        limits.max_buffered_bytes = limits.max_buffered_bytes.min(cap);
    }
    let input = Input {
        name: "broadcast build",
        spec,
        reference,
    };
    let held = Held::default();
    let result = async {
        let sealed = joiner
            .open(&input, &limits, &held, OutputKindV3::BroadcastExchange)
            .await?;
        joiner.admit(&sealed, &limits, &held).await?;
        let mut reader = PartReader::new(&input, &sealed, &held, Role::Build)
            .with(None, Some(limits.max_build_bytes));
        let mut verified = BuildVerification::default();
        while let Some((decoded, _charge, bytes)) =
            joiner.next_part(&mut reader, &held, &limits).await?
        {
            verified.parts += 1;
            verified.rows += decoded.rows;
            verified.bytes += bytes;
        }
        verified.tasks = reader.tasks.len() as u64;
        verified.decoded_bytes = reader.decoded;
        Ok::<_, LeafError>(verified)
    }
    .await;
    let peak = held.peak.load(Ordering::Relaxed);
    result.map(|verified| BuildVerification {
        peak_buffered_bytes: peak,
        ..verified
    })
}

/// The probe batches a broadcast join may hold at once beyond the one being handed over: the
/// channel's, the one DataFusion probes, and one more for the join's own transients.
const PROBE_BATCHES_IN_FLIGHT: usize = CHANNEL_BATCHES + 2;

/// The fused probe scan's consumer: sends each batch (in the probe side's exchange schema) to
/// the join's probe channel, and reports the last [`PROBE_BATCHES_IN_FLIGHT`] batches as held.
struct ChannelConsumer<'f> {
    sender: Option<mpsc::Sender<Item>>,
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
            // What the batch keeps alive (its buffers whole; the scan hands over compact
            // batches, so about its own rows).
            let cost = (batch.get_array_memory_size() as u64).max(slice_cost(&batch));
            let Some(sender) = &self.sender else {
                // The join needs no more probe rows (its build side is empty); the scan still
                // runs to the end, so a bad probe file never hides behind an empty result.
                return Ok(());
            };
            // The scan charges its batches in flight itself (`held`): no part charge travels.
            if sender.send((Ok(batch), None)).await.is_err() {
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

    fn stopped(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }
}

/// The measuring pass's consumer: records the widest row and keeps nothing.
#[derive(Default)]
struct WidestConsumer {
    widest: u64,
}

impl RowConsumer for WidestConsumer {
    fn push(&mut self, rows: RecordBatch) -> WriteFuture<'_, ()> {
        Box::pin(async move {
            self.widest = self.widest.max(widest_row(&rows));
            Ok(())
        })
    }

    fn held(&self) -> u64 {
        0
    }
}

fn empty_leaf_metrics() -> axon_scan_task::LeafMetricsV1 {
    axon_scan_task::LeafMetricsV1 {
        rows_read: 0,
        rows_after_dv: 0,
        rows_after_filter: 0,
        row_groups_read: 0,
        bytes_fetched: 0,
        peak_buffered_bytes: 0,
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
        let build_parts = self.admit(&build_sealed, &limits, &held).await?;
        self.check_deadline()?;
        // The output batch size, admitted before DataFusion runs as a `HashJoin`'s: the widest
        // build row (a first pass, the decoded cap checked) and the widest probe row (its fixed
        // width, or a measuring pass of the probe scan). An empty build or an empty probe means
        // an empty result: the admission is skipped (both are still read in full below).
        let cap = Some(limits.max_build_bytes);
        let columns = out_schema.fields().len() as u64;
        let probe_schema = exchange_schema(probe_spec);
        let mut build_widest = 0;
        let mut probe_widest = 0;
        if build_parts > 0 {
            let widest = self.widest_row(
                &build,
                &build_sealed,
                Role::Build,
                &held,
                &limits,
                None,
                cap,
            );
            build_widest = widest.await?;
            probe_widest = match fixed_row_width(&probe_schema) {
                // The probe's emptiness is unknown without scanning it: a fixed width the
                // admission refuses is checked against a measuring pass first (0 when empty).
                Some(fixed) if output_batch_rows(&limits, columns, build_widest, fixed).is_ok() => {
                    fixed
                }
                _ => self.probe_widest(probe_scan, io, metrics).await?,
            };
        }
        let batch_rows = output_batch_rows(&limits, columns, build_widest, probe_widest)?;
        metrics.output_batch_rows = batch_rows;
        let receipt = self
            .join(
                spec,
                sink,
                &out_schema,
                &fingerprint,
                &limits,
                batch_rows,
                (&build, &build_sealed, cap),
                ProbeSource::Scan {
                    scan: probe_scan,
                    io,
                    schema: probe_schema,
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

    /// The measuring pass: the probe scan's widest row, its batches dropped as they come (the
    /// leaf memory contract holds; nothing is held between batches). 0 when it has no rows.
    async fn probe_widest(
        &self,
        scan: &ScanTaskV2,
        io: &dyn RangeReader,
        metrics: &mut JoinMetrics,
    ) -> Result<u64, LeafError> {
        let mut consumer = WidestConsumer::default();
        let mut leaf = empty_leaf_metrics();
        let outcome = axon_scan_leaf::export::scan_rows(
            scan,
            io,
            self.clock,
            self.task.deadline_at_ms,
            &mut consumer,
            &mut leaf,
        )
        .await;
        metrics.probe_rows_read += leaf.rows_read;
        metrics.probe_bytes_fetched += leaf.bytes_fetched;
        metrics.probe_peak_buffered_bytes = metrics
            .probe_peak_buffered_bytes
            .max(leaf.peak_buffered_bytes);
        outcome?;
        Ok(consumer.widest)
    }

    /// Runs the fused probe scan, streaming its batches to the join. Stops (reporting nothing)
    /// once the join's output has failed.
    pub(crate) async fn scan_probe(
        &self,
        scan: &ScanTaskV2,
        io: &dyn RangeReader,
        schema: SchemaRef,
        sender: mpsc::Sender<Item>,
        failed: &AtomicBool,
    ) -> Result<SideMetrics, LeafError> {
        let mut consumer = ChannelConsumer {
            sender: Some(sender),
            schema,
            in_flight: VecDeque::new(),
            failed,
        };
        let mut leaf = empty_leaf_metrics();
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
                        .send((
                            Err(DataFusionError::Execution(format!(
                                "probe scan failed: {e}"
                            ))),
                            None,
                        ))
                        .await;
                }
                Err(e)
            }
        }
    }
}
