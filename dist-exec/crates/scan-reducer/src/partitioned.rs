//! Hash-partitioned final aggregation: `P` independent partition reducers, each holding only the
//! groups whose keys hash to it, behind one exactly-once task ledger.
//!
//! A leaf emits `PartitionedAggregates`: its groups split by `partition_of(keys, P)`. The
//! [`PartitionLedger`] accounts for every task exactly once (validation, identity, digests of
//! released payloads, missing and conflicting tasks) and releases the slices of each task's first
//! verified delivery. Each slice is merged into its [`PartitionReducer`] as it arrives, so a
//! reducer holds only merged state: at most `max_groups` groups and `max_distinct_values`
//! distinct values, however many tasks repeat the same groups. Every cap is checked before the
//! state it guards is built (see `GroupReducerV2`), and a slice applies entirely or not at all.
//!
//! Failure is sticky. Once a partition reducer, the ledger or a [`PartitionedReducer`] fails,
//! it stays failed: every later `add`, `finish`, `into_parts` and `finalize` returns an error,
//! so a failed reduction can never yield finalizable state. Nothing is queued here; a caller
//! that runs reducers elsewhere (other threads, other Workers) bounds its own queue (see
//! `axon-dist-harness`). Partition outputs are disjoint by key, so the final result is their
//! concatenation in any order.
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use axon_scan_task::{
    partition_of, GroupStateV2, LeafPayloadV2, LeafResultV2, PartialAggSpecV2, PartitionV2,
    MAX_OUTPUT_PARTITIONS,
};

use crate::v2::{distinct_total, StagedGroups};
use crate::{finalize, GroupReducerV2, PayloadShape, ReduceError, Reducer, Semantics};

/// Caps that apply to each partition reducer separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReducerLimits {
    pub max_groups: u64,
    pub max_distinct_values: u64,
}

/// What one partition reducer received and held. Merged state only grows, so the final values
/// are the peaks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionMetrics {
    pub partition: u32,
    /// Task slices merged.
    pub input_slices: u64,
    /// Partial groups received in those slices (before merging).
    pub input_groups: u64,
    /// Peak merged groups.
    pub peak_groups: u64,
    /// Peak distinct values held across the partition's groups and `CountDistinct` aggregates.
    pub peak_distinct_values: u64,
    /// Peak merged state in [`crate::group_state_bytes`] units.
    pub peak_state_bytes: u64,
}

/// One hash partition's reducer. Slices are merged as they arrive, never queued.
pub struct PartitionReducer {
    partition: u32,
    num_partitions: u32,
    limits: ReducerLimits,
    groups: GroupReducerV2,
    metrics: PartitionMetrics,
    poisoned: bool,
}

/// A slice merge computed by [`PartitionReducer::stage_slice`], not yet applied.
pub(crate) struct StagedSlice {
    groups: StagedGroups,
    input_groups: u64,
}

impl PartitionReducer {
    pub fn new(
        partition: u32,
        num_partitions: u32,
        limits: ReducerLimits,
    ) -> Result<Self, ReduceError> {
        if !(1..=MAX_OUTPUT_PARTITIONS).contains(&num_partitions) || partition >= num_partitions {
            return Err(ReduceError::IncompatibleState);
        }
        Ok(Self {
            partition,
            num_partitions,
            limits,
            groups: GroupReducerV2::new(
                usize::try_from(limits.max_groups).unwrap_or(usize::MAX),
                limits.max_distinct_values,
            ),
            metrics: PartitionMetrics {
                partition,
                ..PartitionMetrics::default()
            },
            poisoned: false,
        })
    }

    pub fn partition(&self) -> u32 {
        self.partition
    }

    /// Merges one task's slice of this partition now, entirely or not at all. Any error
    /// poisons the reducer.
    pub fn add_slice(&mut self, groups: Vec<GroupStateV2>) -> Result<(), ReduceError> {
        let staged = self.stage_slice(groups);
        self.apply(staged)
    }

    /// Merges one group now (a one-group slice, checked the same way); it must hash to this
    /// partition. Any error poisons the reducer.
    pub fn add(&mut self, group: GroupStateV2) -> Result<(), ReduceError> {
        let staged = self
            .check_slice(std::slice::from_ref(&group))
            .and_then(|()| self.stage_checked(std::iter::once(group), 1));
        self.apply(staged)
    }

    fn apply(&mut self, staged: Result<StagedSlice, ReduceError>) -> Result<(), ReduceError> {
        match staged {
            Ok(staged) => {
                self.commit_slice(staged);
                Ok(())
            }
            Err(e) => {
                self.poisoned = true;
                Err(e)
            }
        }
    }

    /// Computes a slice's merge without applying it (see [`Self::check_slice`]).
    pub(crate) fn stage_slice(
        &self,
        groups: Vec<GroupStateV2>,
    ) -> Result<StagedSlice, ReduceError> {
        self.check_slice(&groups)?;
        let count = groups.len() as u64;
        self.stage_checked(groups, count)
    }

    /// Allocation-free checks that run before any key is hashed or any state is built: a slice
    /// with more groups than `max_groups`, or whose distinct values (per group or in total)
    /// exceed `max_distinct_values`, is refused; then a group of another partition is refused.
    fn check_slice(&self, groups: &[GroupStateV2]) -> Result<(), ReduceError> {
        if self.poisoned {
            return Err(ReduceError::PreviousFailure);
        }
        if groups.len() as u64 > self.limits.max_groups {
            return Err(ReduceError::GroupLimit);
        }
        let mut distinct = 0u64;
        for group in groups {
            let own = distinct_total(group);
            distinct = distinct.saturating_add(own);
            if own > self.limits.max_distinct_values || distinct > self.limits.max_distinct_values {
                return Err(ReduceError::DistinctLimit);
            }
        }
        for group in groups {
            let expected = partition_of(&group.keys, self.num_partitions);
            if expected != self.partition {
                return Err(ReduceError::WrongPartition {
                    partition: self.partition,
                    expected,
                });
            }
        }
        Ok(())
    }

    fn stage_checked(
        &self,
        groups: impl IntoIterator<Item = GroupStateV2>,
        input_groups: u64,
    ) -> Result<StagedSlice, ReduceError> {
        Ok(StagedSlice {
            groups: self.groups.stage(groups)?,
            input_groups,
        })
    }

    /// Applies a merge staged against the current state.
    pub(crate) fn commit_slice(&mut self, staged: StagedSlice) {
        let m = &mut self.metrics;
        m.input_slices += 1;
        m.input_groups += staged.input_groups;
        m.peak_groups = m.peak_groups.max(staged.groups.groups() as u64);
        m.peak_distinct_values = m.peak_distinct_values.max(staged.groups.distinct_values());
        m.peak_state_bytes = m.peak_state_bytes.max(staged.groups.state_bytes());
        self.groups.commit(staged.groups);
    }

    /// Marks the reducer failed: every later merge and `finalize` is an error.
    pub(crate) fn poison(&mut self) {
        self.poisoned = true;
    }

    pub fn metrics(&self) -> PartitionMetrics {
        self.metrics
    }

    /// Finalizes this partition's groups to SQL types, independently of every other partition.
    /// A poisoned reducer (one whose merge failed) returns `PreviousFailure`.
    /// A global aggregate (no `group_by`) yields its one row from the partition its empty key
    /// hashes to (a default row when no task ran) and no rows from every other partition.
    pub fn finalize(
        self,
        input: Arc<Schema>,
        spec: &PartialAggSpecV2,
    ) -> Result<(RecordBatch, PartitionMetrics), ReduceError> {
        if self.poisoned {
            return Err(ReduceError::PreviousFailure);
        }
        let metrics = self.metrics;
        let global_home = partition_of(&[], self.num_partitions);
        let batch = finalize(input, spec, self.groups.into_groups(), Semantics::V2)?;
        // A global aggregate's one group hashes to `global_home` (and `add` admits groups only
        // to their own partition), so every other partition is empty, not a default row.
        if spec.group_by.is_empty() && self.partition != global_home {
            return Ok((batch.slice(0, 0), metrics));
        }
        Ok((batch, metrics))
    }
}

/// Exactly-once accounting for partitioned results: each planned task is accepted once (a
/// matching duplicate, before or after release, adds nothing; a conflicting delivery, a failure
/// or an invalid result is an error and poisons [`Self::finish`]).
///
/// Before a result is validated or digested, allocation-free checks reject a successful payload
/// of another shape (rows or unpartitioned aggregates) and a payload that could never fit:
/// another partition count, a partition out of range, a slice with more groups than
/// `max_groups`, or a group or slice with more distinct values than `max_distinct_values`. They
/// compare against the whole cap, not what is left of it, so an identical duplicate of an
/// accepted task is never refused; the remaining budgets are enforced, without allocating past
/// them, when the slices are merged.
pub struct PartitionLedger {
    tasks: Reducer<LeafResultV2>,
    num_partitions: u32,
    limits: ReducerLimits,
    failed: bool,
}

impl PartitionLedger {
    pub fn new<I, S>(
        query: &str,
        tasks: I,
        num_partitions: u32,
        limits: ReducerLimits,
    ) -> Result<Self, ReduceError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if !(1..=MAX_OUTPUT_PARTITIONS).contains(&num_partitions) {
            return Err(ReduceError::IncompatibleState);
        }
        Ok(Self {
            tasks: Reducer::new(query, tasks).expect_shape(PayloadShape::PartitionedAggregates),
            num_partitions,
            limits,
            failed: false,
        })
    }

    /// Rejects, without allocating, a successful payload of another shape than
    /// `PartitionedAggregates` and a partitioned payload that cannot fit the caps (see the type
    /// docs). Failed outcomes are left to the ledger.
    fn precheck(&self, result: &LeafResultV2) -> Result<(), ReduceError> {
        let (num_partitions, partitions) = match &result.outcome {
            Ok(LeafPayloadV2::PartitionedAggregates {
                num_partitions,
                partitions,
            }) => (num_partitions, partitions),
            Ok(_) => return Err(ReduceError::IncompatibleState),
            Err(_) => return Ok(()),
        };
        if *num_partitions != self.num_partitions {
            return Err(ReduceError::IncompatibleState);
        }
        for slice in partitions {
            if slice.partition >= self.num_partitions {
                return Err(ReduceError::IncompatibleState);
            }
            if slice.groups.len() as u64 > self.limits.max_groups {
                return Err(ReduceError::GroupLimit);
            }
            let mut distinct = 0u64;
            for group in &slice.groups {
                let own = distinct_total(group);
                distinct = distinct.saturating_add(own);
                if own > self.limits.max_distinct_values
                    || distinct > self.limits.max_distinct_values
                {
                    return Err(ReduceError::DistinctLimit);
                }
            }
        }
        Ok(())
    }

    pub fn num_partitions(&self) -> u32 {
        self.num_partitions
    }

    /// Accounts for one delivery and returns the slices to merge: the partitions of a task's
    /// first verified delivery, ascending (`LeafResultV2::validate` has checked that each group
    /// hashes to its partition), or nothing for an identical duplicate.
    pub fn accept(&mut self, result: LeafResultV2) -> Result<Vec<PartitionV2>, ReduceError> {
        let outcome = self.accept_inner(result);
        self.failed |= outcome.is_err();
        outcome
    }

    fn accept_inner(&mut self, result: LeafResultV2) -> Result<Vec<PartitionV2>, ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        self.precheck(&result)?;
        let Some(payload) = self.tasks.add_and_release(result)? else {
            return Ok(Vec::new()); // An identical delivery of an already released task.
        };
        let LeafPayloadV2::PartitionedAggregates {
            num_partitions,
            partitions,
        } = payload
        else {
            return Err(ReduceError::IncompatibleState);
        };
        if num_partitions != self.num_partitions {
            return Err(ReduceError::IncompatibleState);
        }
        Ok(partitions)
    }

    /// Marks the ledger failed, so [`Self::finish`] reports it.
    pub(crate) fn poison(&mut self) {
        self.failed = true;
    }

    /// Checks that no delivery failed and every planned task was accounted for.
    pub fn finish(self) -> Result<(), ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        self.tasks.finish().map(|_| ())
    }
}

/// `P` independent partition reducers behind one [`PartitionLedger`], merging each accepted
/// slice into its partition as it arrives. A task applies atomically: all of its slices are
/// staged against their partitions' caps first, and committed only if every one fits. Any
/// failure poisons the reducer, its ledger and every partition. [`Self::into_parts`] hands the
/// ledger and the reducers to a caller that merges partitions concurrently.
pub struct PartitionedReducer {
    ledger: PartitionLedger,
    partitions: Vec<PartitionReducer>,
    failed: bool,
}

impl PartitionedReducer {
    pub fn new<I, S>(
        query: &str,
        tasks: I,
        num_partitions: u32,
        limits: ReducerLimits,
    ) -> Result<Self, ReduceError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Ok(Self {
            ledger: PartitionLedger::new(query, tasks, num_partitions, limits)?,
            partitions: (0..num_partitions)
                .map(|p| PartitionReducer::new(p, num_partitions, limits))
                .collect::<Result<_, _>>()?,
            failed: false,
        })
    }

    pub fn num_partitions(&self) -> u32 {
        self.ledger.num_partitions()
    }

    /// Accounts for one delivery exactly once and merges the slices of a task's first verified
    /// delivery into their partitions, all of them or none. Any error is sticky: it poisons the
    /// reducer, the ledger and every partition, and every later call fails.
    pub fn add(&mut self, result: LeafResultV2) -> Result<(), ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        let outcome = self.add_inner(result);
        if outcome.is_err() {
            self.failed = true;
            self.ledger.poison();
            self.partitions
                .iter_mut()
                .for_each(PartitionReducer::poison);
        }
        outcome
    }

    fn add_inner(&mut self, result: LeafResultV2) -> Result<(), ReduceError> {
        let slices = self.ledger.accept(result)?;
        // Stage every slice (distinct partitions, validated) before committing any.
        let mut staged = Vec::with_capacity(slices.len());
        for slice in slices {
            let partition = slice.partition as usize;
            let part = self
                .partitions
                .get(partition)
                .ok_or(ReduceError::IncompatibleState)?;
            staged.push((partition, part.stage_slice(slice.groups)?));
        }
        for (partition, slice) in staged {
            self.partitions[partition].commit_slice(slice);
        }
        Ok(())
    }

    /// Every partition's metrics, in partition order.
    pub fn metrics(&self) -> Vec<PartitionMetrics> {
        self.partitions
            .iter()
            .map(PartitionReducer::metrics)
            .collect()
    }

    /// Checks every planned task was accounted for and returns the independent partition
    /// reducers, in partition order, ready to [`PartitionReducer::finalize`].
    pub fn finish(self) -> Result<Vec<PartitionReducer>, ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        self.ledger.finish()?;
        Ok(self.partitions)
    }

    /// The ledger and the partition reducers, for a caller that merges partitions concurrently.
    /// A failed reducer has no parts to give: `PreviousFailure`.
    pub fn into_parts(self) -> Result<(PartitionLedger, Vec<PartitionReducer>), ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        Ok((self.ledger, self.partitions))
    }
}

/// Concatenates finalized partition batches (disjoint by group key).
pub fn concatenate_partitions(
    schema: Arc<Schema>,
    batches: &[RecordBatch],
) -> Result<RecordBatch, ReduceError> {
    arrow_select::concat::concat_batches(&schema, batches)
        .map_err(|e| ReduceError::Arrow(e.to_string()))
}
