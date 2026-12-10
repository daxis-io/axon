//! Broadcast joins and skew controls for the distributed inner equijoin (Milestone 3 PR 5).
//!
//! Both are **additions** to contract version 3: no existing document changes its bytes.
//!
//! **Broadcast exchange.** [`super::OutputKindV3::BroadcastExchange`] is the build side of a
//! broadcast join: a `ScanToObjects` task writes its filtered rows in the unchanged
//! `axon-row-exchange-v1` codec (`.rows` parts) with **single routing**: the sink is
//! hash-partitioned by the key columns into exactly **one** partition (`num_partitions: 1`), so
//! every row's coerced key hashes to partition 0, which the codec checks like any other
//! partition. The output kind is what makes it a broadcast: the stage is sealed once as one
//! immutable build that every probe task reads whole, and a `BroadcastJoin` accepts only an input
//! whose seal says `BroadcastExchange`. Its fingerprint is the exchange spec's
//! ([`super::RowExchangeSpecV3::fingerprint`], routing included).
//!
//! **Broadcast join.** [`super::OperatorSpecV3::BroadcastJoin`] joins the whole broadcast build
//! with the rows of **one probe scan task** that the join task runs itself (a fused scan, the
//! same pipeline as a leaf: deletion vectors, column mapping, projection and the residual
//! filter). The probe side is never exchanged. The spec is a [`super::HashJoinSpecV3`] whose two
//! exchange specs route to one partition: the build side's spec is the broadcast exchange's,
//! the probe side's describes the probe scan's rows (fields, key columns, key coercion). The
//! task reads exactly one input, the broadcast stage on the build side's port, partition 0. Its
//! output is Parquet parts with `Single` partitioning. Native placement only: a Worker refuses
//! it with a typed `UnsupportedFeature`.
//!
//! **Probe splitting.** [`super::OperatorSpecV3::HashJoinProbeSplit`] is a `HashJoin` of one
//! hash partition that reads the **whole build side** of the partition but only a share of its
//! **probe side**: the partition's probe parts in the consumer's canonical order (the seal's
//! winners in order; each winner's manifest pages from the last to the first; entries in page
//! order), numbered from 0, of which sub-task `index` of `count` (2..=16) reads those whose
//! number is `index` modulo `count`. The `count` sub-tasks of a partition are separate tasks of the join
//! stage (each fenced, each with its own receipt), all writing output partition `partition`;
//! together they read every probe part exactly once and each build row `count` times, which is
//! exact for an inner join (every output row pairs one probe row with one build row).
use serde::{Deserialize, Serialize};

use super::row_exchange::{HashJoinLimitsV3, HashJoinSpecV3, JoinSideV3, MAX_JOIN_BATCH_ROWS_V3};
use super::{
    OutputKindV3, PartitionSchemeV3, SealedInputRefV3, SinkSpecV3, TaskIdentityV3,
    ValidationErrorV3,
};
use crate::{location, ScanTaskV2, ValidationError};

/// The most sub-tasks one hot partition's probe side is split into (the planner never plans
/// more, and a task naming more is invalid).
pub const MAX_PROBE_SPLITS_V3: u32 = 16;

/// Caps of one `BroadcastJoin` task. The join runs in DataFusion 56 under a bounded memory
/// pool, as a `HashJoin` does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BroadcastJoinLimitsV3 {
    /// The largest broadcast part read (the consumer's per-part read budget).
    pub max_part_bytes: u64,
    /// The decoded Arrow bytes of the whole broadcast build. Estimated from the sealed manifest
    /// before any part is read (the sum of its entries' bytes: the codec is uncompressed Arrow
    /// IPC, so a part's bytes bound the decoded buffers sliced from it), and verified while
    /// reading (the decoded batches' buffer bytes). More is a typed `LimitExceeded`.
    pub max_build_bytes: u64,
    /// The DataFusion memory pool: the build side's batches, their concatenation and the hash
    /// table. An overage is a typed `LimitExceeded` (the hash join does not spill).
    pub max_pool_bytes: u64,
    /// Rows per DataFusion batch (1..=65,536).
    pub batch_rows: u64,
    /// Output rows of this task (a many-to-many blow-up is a typed `LimitExceeded`).
    pub max_output_rows: u64,
    /// Output bytes of this task (Arrow memory of the joined rows).
    pub max_output_bytes: u64,
    /// The join's accounting bound outside the pool and the probe scan (a conservative proxy,
    /// reserved before every allocation that grows with the input): the build's documents and
    /// the build part being verified, the joined batch being encoded, the encoder, the manifest
    /// and the receipt. The fused probe scan keeps the leaf memory contract under its own
    /// `limits.max_buffered_bytes`.
    pub max_buffered_bytes: u64,
}

impl BroadcastJoinLimitsV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        if self.max_part_bytes == 0
            || self.max_build_bytes == 0
            || self.max_pool_bytes == 0
            || self.max_output_rows == 0
            || self.max_output_bytes == 0
            || self.max_buffered_bytes == 0
        {
            return Err(ValidationErrorV3::InvalidJoinOperator(
                "every broadcast join limit must be positive",
            ));
        }
        if !(1..=MAX_JOIN_BATCH_ROWS_V3).contains(&self.batch_rows) {
            return Err(ValidationErrorV3::InvalidJoinOperator(
                "batch_rows must be 1..=65536",
            ));
        }
        Ok(())
    }

    /// The same caps in the shape of a `HashJoin`'s (`max_build_bytes` is then the decoded
    /// build cap).
    pub fn as_hash_join(&self) -> HashJoinLimitsV3 {
        HashJoinLimitsV3 {
            max_part_bytes: self.max_part_bytes,
            max_build_bytes: self.max_build_bytes,
            max_pool_bytes: self.max_pool_bytes,
            batch_rows: self.batch_rows,
            max_output_rows: self.max_output_rows,
            max_output_bytes: self.max_output_bytes,
            max_buffered_bytes: self.max_buffered_bytes,
        }
    }
}

/// Which share of a hot partition's probe side one `HashJoinProbeSplit` sub-task reads: the
/// probe parts whose number in the consumer's canonical order is `index` modulo `count`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeSplitV3 {
    /// 0..count.
    pub index: u32,
    /// 2..=16 sub-tasks of the partition.
    pub count: u32,
}

impl ProbeSplitV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        if !(2..=MAX_PROBE_SPLITS_V3).contains(&self.count) || self.index >= self.count {
            return Err(ValidationErrorV3::InvalidJoinOperator(
                "a probe split is index 0..count of 2..=16 sub-tasks",
            ));
        }
        Ok(())
    }

    /// Whether the probe part numbered `ordinal` (from 0, in the consumer's canonical order)
    /// belongs to this sub-task.
    pub fn owns(&self, ordinal: u64) -> bool {
        ordinal % u64::from(self.count) == u64::from(self.index)
    }
}

/// A broadcast exchange sink's rules: rows only, hash-partitioned by its key columns into
/// exactly one partition (single routing).
pub(super) fn validate_broadcast_sink(
    scan: &ScanTaskV2,
    sink: &SinkSpecV3,
) -> Result<(), ValidationErrorV3> {
    if scan.aggregate.is_some() || scan.output_partitioning.is_some() {
        return Err(ValidationErrorV3::InvalidSink(
            "a broadcast exchange writes rows, not partial aggregates",
        ));
    }
    match &sink.partitioning.scheme {
        PartitionSchemeV3::Hash { num_partitions, .. } if *num_partitions == 1 => Ok(()),
        _ => Err(ValidationErrorV3::InvalidSink(
            "a broadcast exchange has single routing: hash-partitioned by its key columns into \
             exactly one partition",
        )),
    }
}

/// `BroadcastJoin` rules: the spec's routing is single; exactly one input, the broadcast build
/// on the build side's port, partition 0, with the build side's fingerprint; the probe scan is a
/// valid row scan bound to the task's identity (execution, task, fence) that projects its key
/// columns and shares no objects with the output root; no fixed output partition; a Parquet
/// sink with `Single` partitioning.
#[allow(clippy::too_many_arguments)]
pub(super) fn validate_broadcast_join(
    spec: &HashJoinSpecV3,
    probe: &ScanTaskV2,
    limits: &BroadcastJoinLimitsV3,
    identity: &TaskIdentityV3,
    inputs: &[SealedInputRefV3],
    output_partition: Option<u32>,
    sink: &SinkSpecV3,
) -> Result<(), ValidationErrorV3> {
    let bad = |reason| Err(ValidationErrorV3::InvalidJoinOperator(reason));
    spec.validate()?;
    limits.validate()?;
    if spec.left.routing.num_partitions != 1 {
        return bad("a broadcast join's exchange specs route to a single partition");
    }
    let build_side = spec.build_side;
    let probe_side = match build_side {
        JoinSideV3::Left => JoinSideV3::Right,
        JoinSideV3::Right => JoinSideV3::Left,
    };
    let [input] = inputs else {
        return bad("a broadcast join reads exactly one input: the broadcast build");
    };
    if input.port != HashJoinSpecV3::port(build_side) || input.partition != 0 {
        return bad("the broadcast build is partition 0 on the build side's port");
    }
    if input.schema_fingerprint != spec.side(build_side).fingerprint() {
        return bad(
            "the input's schema fingerprint is not the build side's row-exchange fingerprint",
        );
    }
    probe.validate().map_err(ValidationErrorV3::Scan)?;
    if probe.query_id != identity.execution_id {
        return Err(ValidationErrorV3::IdentityMismatch(
            "probe scan query_id is not execution_id",
        ));
    }
    if probe.task_id != identity.task_id {
        return Err(ValidationErrorV3::IdentityMismatch(
            "probe scan task_id is not task_id",
        ));
    }
    if u64::from(probe.attempt) != identity.fence {
        return Err(ValidationErrorV3::IdentityMismatch(
            "probe scan attempt is not the fence",
        ));
    }
    if probe.aggregate.is_some() || probe.output_partitioning.is_some() {
        return bad("the probe scan reads rows: no aggregate and no output partitioning");
    }
    for key in &spec.side(probe_side).key_columns {
        if !probe.projection.contains(key) {
            return Err(ValidationErrorV3::ColumnNotProjected(key.clone()));
        }
    }
    let table = location::TableRoot::parse(&probe.table.root_uri)
        .map_err(|e| ValidationErrorV3::Scan(ValidationError::InvalidTableRoot(e)))?;
    let output = sink.root()?;
    if output.table_root().contains_root(&table) || table.contains_root(output.table_root()) {
        return Err(ValidationErrorV3::OutputRootOverlapsTable {
            output: output.url(),
            table: table.url(),
        });
    }
    if output_partition.is_some() {
        return bad("a broadcast join has no fixed output partition (its output is single)");
    }
    if sink.output != OutputKindV3::ParquetExport {
        return bad("a BroadcastJoin writes joined rows as Parquet parts");
    }
    if sink.partitioning.scheme != PartitionSchemeV3::Single {
        return bad("a broadcast join's output partitioning is single");
    }
    Ok(())
}
