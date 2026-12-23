//! Skew controls of the hash route (Milestone 3 PR 5).
//!
//! Once both exchanges are sealed, the driver walks their manifests (the seals, every receipt
//! and page, no part) into a per-partition histogram of bytes, rows and parts per side
//! ([`PartitionLoad`]) and asks [`JoinPlan::skew_layout`] for the join stage's layout **before
//! any join starts**:
//!
//! - a partition whose **build** side exceeds the join's `max_build_bytes` cannot be joined (the
//!   hash table would not fit): the run fails with a typed `LimitExceeded` before any join of
//!   the stage starts, so nothing is published;
//! - a partition whose build side fits but whose **probe** side exceeds
//!   [`SkewSpec::max_probe_bytes`] is split into `k = ceil(probe / max_probe_bytes)` (at most
//!   [`SkewSpec::max_splits`]) `HashJoinProbeSplit` sub-tasks, each reading the whole build
//!   partition and every `k`-th probe part; each is a separate fenced task with its own receipt
//!   (valid for inner joins: every output row pairs one probe row with one build row);
//! - every other partition is one `HashJoin`, as before.
//!
//! More partitions fix **collisions** (several warm keys that happen to share a partition), not
//! a single **hot key**: every row of one key hashes to one partition at any `P`. Probe
//! splitting spreads a hot key's probe rows over sub-tasks; a hot key whose build rows alone
//! exceed the budget fails typed. Salting (spreading one key's build rows) is out of scope.
use std::collections::BTreeMap;

use axon_scan_task::v3::TaskIdentityV3;
use axon_scan_task::v3::{
    HashJoinSpecV3, JoinSideV3, ObjectRefV3, OperatorSpecV3, PlannedTaskV3, ProbeSplitV3,
    SealedInputRefV3, StagePlanV3, TaskEnvelopeV3, TaskKindV3, CONTRACT_VERSION_V3,
    MAX_PROBE_SPLITS_V3, MAX_STAGE_TASKS_V3,
};

use crate::{JoinPlan, PlanError};

/// The default probe bytes one join task reads before its partition is split.
pub const DEFAULT_SKEW_PROBE_BYTES: u64 = 512 << 20;
/// The default most sub-tasks of one split partition.
pub const DEFAULT_SKEW_MAX_SPLITS: u32 = 16;

/// The hash route's skew controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct SkewSpec {
    /// A partition whose probe side (sealed exchange bytes) exceeds this is split. A
    /// work-balancing target, not a memory cap: the probe side is streamed.
    pub max_probe_bytes: u64,
    /// The most sub-tasks of one partition (1 disables splitting; at most 16,
    /// [`MAX_PROBE_SPLITS_V3`]).
    pub max_splits: u32,
}

impl Default for SkewSpec {
    fn default() -> Self {
        Self {
            max_probe_bytes: DEFAULT_SKEW_PROBE_BYTES,
            max_splits: DEFAULT_SKEW_MAX_SPLITS,
        }
    }
}

impl SkewSpec {
    pub(crate) fn validate(&self) -> Result<(), PlanError> {
        if self.max_probe_bytes == 0 || !(1..=MAX_PROBE_SPLITS_V3).contains(&self.max_splits) {
            return Err(PlanError::InvalidRequest(
                "skew controls need a positive max_probe_bytes and 1..=16 max_splits".into(),
            ));
        }
        Ok(())
    }
}

/// One partition's share of a sealed exchange stage (from its manifests).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionLoad {
    pub bytes: u64,
    pub rows: u64,
    pub parts: u64,
}

/// One task of the join stage: a whole partition, or one probe split of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinUnit {
    pub task_id: String,
    pub partition: u32,
    pub split: Option<ProbeSplitV3>,
}

/// The join stage's layout: its tasks, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkewLayout {
    pub units: Vec<JoinUnit>,
    /// Split partitions and their sub-task counts.
    pub splits: BTreeMap<u32, u32>,
    /// Partitions whose probe side exceeds `max_probe_bytes` (split, or at `max_splits` still
    /// over the target).
    pub hot_probe: Vec<u32>,
}

/// A partition whose build side exceeds the join's `max_build_bytes`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotBuildPartition {
    pub partition: u32,
    pub bytes: u64,
    pub max_build_bytes: u64,
}

impl JoinPlan {
    /// The task id of partition `partition`'s split `index` (`join-00003-s02`).
    pub fn split_task_id(partition: u32, index: u32) -> String {
        format!("join-{partition:05}-s{index:02}")
    }

    /// The join stage's layout from both sides' per-partition loads (`build` and `probe` by the
    /// plan's build side; one entry per partition): `Err` with every partition whose build side
    /// is over `max_build_bytes`.
    pub fn skew_layout(
        &self,
        build: &[PartitionLoad],
        probe: &[PartitionLoad],
    ) -> Result<SkewLayout, Vec<HotBuildPartition>> {
        let hot_build: Vec<HotBuildPartition> = build
            .iter()
            .enumerate()
            .filter(|(_, load)| load.bytes > self.join_limits.max_build_bytes)
            .map(|(p, load)| HotBuildPartition {
                partition: p as u32,
                bytes: load.bytes,
                max_build_bytes: self.join_limits.max_build_bytes,
            })
            .collect();
        if !hot_build.is_empty() {
            return Err(hot_build);
        }
        let mut layout = SkewLayout {
            units: Vec::with_capacity(self.joins.len()),
            splits: BTreeMap::new(),
            hot_probe: Vec::new(),
        };
        // One sub-task per `max_probe_bytes` of probe, at most one per probe part and
        // `max_splits` per partition.
        let wanted: Vec<u64> = self
            .joins
            .iter()
            .map(|join| {
                let load = probe
                    .get(join.partition as usize)
                    .copied()
                    .unwrap_or_default();
                if load.bytes <= self.skew.max_probe_bytes {
                    return 1;
                }
                load.bytes
                    .div_ceil(self.skew.max_probe_bytes)
                    .min(load.parts)
                    .min(u64::from(self.skew.max_splits.min(MAX_PROBE_SPLITS_V3)))
                    .max(1)
            })
            .collect();
        // The stage holds at most MAX_STAGE_TASKS_V3 tasks: when the extra sub-tasks would pass
        // it, every split partition's extra share is scaled down alike (deterministically).
        let counts = fit_task_cap(&wanted, MAX_STAGE_TASKS_V3 as u64);
        for (join, count) in self.joins.iter().zip(&counts) {
            let load = probe
                .get(join.partition as usize)
                .copied()
                .unwrap_or_default();
            if load.bytes <= self.skew.max_probe_bytes {
                layout.units.push(JoinUnit {
                    task_id: join.task_id.clone(),
                    partition: join.partition,
                    split: None,
                });
                continue;
            }
            layout.hot_probe.push(join.partition);
            let count = *count as u32;
            if count < 2 {
                layout.units.push(JoinUnit {
                    task_id: join.task_id.clone(),
                    partition: join.partition,
                    split: None,
                });
                continue;
            }
            layout.splits.insert(join.partition, count);
            for index in 0..count {
                layout.units.push(JoinUnit {
                    task_id: Self::split_task_id(join.partition, index),
                    partition: join.partition,
                    split: Some(ProbeSplitV3 { index, count }),
                });
            }
        }
        Ok(layout)
    }

    /// The join stage's immutable plan for `units` (one task per unit, each assigned its
    /// partition: a split partition's sub-tasks all write it).
    pub fn join_stage_plan_for(&self, units: &[JoinUnit]) -> StagePlanV3 {
        let mut plan = self.join_stage_plan();
        plan.tasks = units
            .iter()
            .map(|u| PlannedTaskV3 {
                task_id: u.task_id.clone(),
                output_partition: Some(u.partition),
            })
            .collect();
        plan
    }

    /// The envelope of one join unit for one invocation of a granted `fence`: a `HashJoin` of
    /// its partition, or a `HashJoinProbeSplit` sub-task.
    #[allow(clippy::too_many_arguments)]
    pub fn unit_envelope(
        &self,
        unit: &JoinUnit,
        fence: u64,
        invocation_id: &str,
        deadline_at_ms: u64,
        left_seal: &ObjectRefV3,
        right_seal: &ObjectRefV3,
    ) -> Result<TaskEnvelopeV3, PlanError> {
        let index = self
            .joins
            .iter()
            .position(|j| j.partition == unit.partition)
            .ok_or_else(|| PlanError::InvalidRequest(format!("no join {}", unit.partition)))?;
        let Some(split) = unit.split else {
            return self.join_envelope(
                index,
                fence,
                invocation_id,
                deadline_at_ms,
                left_seal,
                right_seal,
            );
        };
        let join = &self.joins[index];
        let input = |side: JoinSideV3, seal: &ObjectRefV3| {
            let stage = self.stage(side);
            SealedInputRefV3 {
                port: HashJoinSpecV3::port(side),
                input_root: self.output_root.clone(),
                stage_id: stage.stage_id.clone(),
                partition: join.partition,
                schema_fingerprint: stage.fingerprint.clone(),
                seal: seal.clone(),
            }
        };
        let envelope = TaskEnvelopeV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: TaskIdentityV3 {
                execution_id: self.execution_id.clone(),
                plan_digest: self.plan_digest.clone(),
                stage_id: self.join_stage_id.clone(),
                task_id: unit.task_id.clone(),
                fence,
                invocation_id: invocation_id.into(),
            },
            deadline_at_ms,
            task: TaskKindV3::RunPartition {
                operator: OperatorSpecV3::HashJoinProbeSplit {
                    spec: Box::new(self.spec.clone()),
                    partition: join.partition,
                    split,
                    limits: self.join_limits.clone(),
                },
                inputs: vec![
                    input(JoinSideV3::Left, left_seal),
                    input(JoinSideV3::Right, right_seal),
                ],
                output_partition: Some(join.partition),
                sink: join.sink.clone(),
            },
        };
        envelope
            .validate()
            .map_err(|e| PlanError::InvalidRequest(format!("join split {}: {e}", unit.task_id)))?;
        Ok(envelope)
    }
}

/// Per-partition task counts (each at least 1) scaled so their sum is at most `max`: when the
/// extra sub-tasks (`count - 1` per partition) exceed the room left after one task per
/// partition, every partition's extra share is scaled down alike (floor), deterministically.
fn fit_task_cap(wanted: &[u64], max: u64) -> Vec<u64> {
    let room = max.saturating_sub(wanted.len() as u64);
    let extra: u64 = wanted.iter().map(|w| w.saturating_sub(1)).sum();
    wanted
        .iter()
        .map(|w| {
            let w = (*w).max(1);
            if extra <= room {
                w
            } else {
                1 + (w - 1) * room / extra
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{fit_task_cap, SkewSpec};

    #[test]
    fn at_most_sixteen_sub_tasks_per_partition() {
        let spec = |max_splits| SkewSpec {
            max_probe_bytes: 1,
            max_splits,
        };
        assert!(spec(1).validate().is_ok());
        assert!(spec(16).validate().is_ok());
        for refused in [0, 17, 64] {
            assert!(spec(refused).validate().is_err(), "{refused}");
        }
    }

    #[test]
    fn split_counts_fit_the_stage_task_cap() {
        // Under the cap: unchanged.
        assert_eq!(fit_task_cap(&[1, 4, 1, 2], 16), vec![1, 4, 1, 2]);
        // 2,048 partitions all wanting 16 sub-tasks: 32,768 tasks, scaled to fit 16,384.
        let wanted = vec![16u64; 2048];
        let fitted = fit_task_cap(&wanted, 16_384);
        assert!(fitted.iter().sum::<u64>() <= 16_384);
        assert!(fitted.iter().all(|c| *c == fitted[0] && *c >= 2));
        // Uneven wants keep their proportions (floor), never below one task.
        let fitted = fit_task_cap(&[64, 2, 1, 33], 20);
        assert!(fitted.iter().sum::<u64>() <= 20, "{fitted:?}");
        assert!(fitted.iter().all(|c| *c >= 1));
        assert!(fitted[0] > fitted[3] && fitted[3] > fitted[1]);
    }
}
