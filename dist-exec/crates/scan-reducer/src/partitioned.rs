//! Hash-partitioned final aggregation: `P` independent partition reducers, each holding only the
//! groups whose keys hash to it, behind one exactly-once task ledger.
//!
//! A leaf emits `PartitionedAggregates`: its groups split by `partition_of(keys, P)`. The
//! [`PartitionLedger`] accounts for every task exactly once (validation, identity, digests of
//! released payloads, missing and conflicting tasks) and releases the slices of each task's first
//! verified delivery. Each slice is merged into its [`PartitionReducer`] as it arrives, so a
//! reducer holds only merged state: at most `max_groups` groups and `max_distinct_values`
//! distinct values, however many tasks repeat the same groups. Nothing is queued here; a caller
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

use crate::{finalize, GroupReducerV2, ReduceError, Reducer, Semantics};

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
    groups: GroupReducerV2,
    metrics: PartitionMetrics,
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
            groups: GroupReducerV2::new(
                usize::try_from(limits.max_groups).unwrap_or(usize::MAX),
                limits.max_distinct_values,
            ),
            metrics: PartitionMetrics {
                partition,
                ..PartitionMetrics::default()
            },
        })
    }

    pub fn partition(&self) -> u32 {
        self.partition
    }

    /// Merges one task's slice of this partition now.
    pub fn add_slice(&mut self, groups: Vec<GroupStateV2>) -> Result<(), ReduceError> {
        self.metrics.input_slices += 1;
        self.metrics.input_groups += groups.len() as u64;
        for group in groups {
            self.add(group)?;
        }
        Ok(())
    }

    /// Merges one group now; it must hash to this partition.
    pub fn add(&mut self, group: GroupStateV2) -> Result<(), ReduceError> {
        let expected = partition_of(&group.keys, self.num_partitions);
        if expected != self.partition {
            return Err(ReduceError::WrongPartition {
                partition: self.partition,
                expected,
            });
        }
        self.groups.add(group)?;
        let m = &mut self.metrics;
        m.peak_groups = m.peak_groups.max(self.groups.len() as u64);
        m.peak_distinct_values = m.peak_distinct_values.max(self.groups.distinct_values());
        m.peak_state_bytes = m.peak_state_bytes.max(self.groups.state_bytes());
        Ok(())
    }

    pub fn metrics(&self) -> PartitionMetrics {
        self.metrics
    }

    /// Finalizes this partition's groups to SQL types, independently of every other partition.
    /// A global aggregate (no `group_by`) yields its one row from the partition its empty key
    /// hashes to (a default row when no task ran) and no rows from every other partition.
    pub fn finalize(
        self,
        input: Arc<Schema>,
        spec: &PartialAggSpecV2,
    ) -> Result<(RecordBatch, PartitionMetrics), ReduceError> {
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
pub struct PartitionLedger {
    tasks: Reducer<LeafResultV2>,
    num_partitions: u32,
    failed: bool,
}

impl PartitionLedger {
    pub fn new<I, S>(query: &str, tasks: I, num_partitions: u32) -> Result<Self, ReduceError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if !(1..=MAX_OUTPUT_PARTITIONS).contains(&num_partitions) {
            return Err(ReduceError::IncompatibleState);
        }
        Ok(Self {
            tasks: Reducer::new(query, tasks),
            num_partitions,
            failed: false,
        })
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
        let task_id = result.task_id.clone();
        self.tasks.add(result)?;
        let Some(payload) = self.tasks.take_payload(&task_id) else {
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

    /// Checks that no delivery failed and every planned task was accounted for.
    pub fn finish(self) -> Result<(), ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        self.tasks.finish().map(|_| ())
    }
}

/// `P` independent partition reducers behind one [`PartitionLedger`], merging each accepted
/// slice into its partition as it arrives. [`Self::into_parts`] hands the ledger and the
/// reducers to a caller that merges partitions concurrently.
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
            ledger: PartitionLedger::new(query, tasks, num_partitions)?,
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
    /// delivery into their partitions. Any error poisons [`Self::finish`].
    pub fn add(&mut self, result: LeafResultV2) -> Result<(), ReduceError> {
        let outcome = self.add_inner(result);
        self.failed |= outcome.is_err();
        outcome
    }

    fn add_inner(&mut self, result: LeafResultV2) -> Result<(), ReduceError> {
        for slice in self.ledger.accept(result)? {
            self.partitions[slice.partition as usize].add_slice(slice.groups)?;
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
    pub fn into_parts(self) -> (PartitionLedger, Vec<PartitionReducer>) {
        (self.ledger, self.partitions)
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
