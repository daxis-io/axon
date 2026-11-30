//! Hash-partitioned final aggregation: `P` independent partition reducers, each holding only the
//! groups whose keys hash to it, behind one exactly-once task ledger.
//!
//! A leaf emits `PartitionedAggregates`: its groups split by `partition_of(keys, P)`. The
//! [`PartitionedReducer`] accounts for every task exactly once (validation, identity, digest of
//! released payloads, missing and conflicting tasks) and moves each released partition slice to
//! that partition's inbox — the in-memory stand-in for an exchange through object storage. Each
//! [`PartitionReducer`] then merges its inbox into at most `max_groups` groups and
//! `max_distinct_values` distinct values, and finalizes independently; partition outputs are
//! disjoint by key, so the final result is their concatenation in any order.
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use axon_scan_task::{
    partition_of, GroupStateV2, LeafPayloadV2, LeafResultV2, PartialAggSpecV2,
    MAX_OUTPUT_PARTITIONS,
};

use crate::{finalize, GroupReducerV2, ReduceError, Reducer, Semantics};

/// Caps that apply to each partition reducer separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReducerLimits {
    pub max_groups: u64,
    pub max_distinct_values: u64,
}

/// What one partition reducer held. Groups and distinct values only grow while merging, so the
/// final values are the peaks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionMetrics {
    pub partition: u32,
    /// Partial groups received from leaves (before merging).
    pub input_groups: u64,
    /// Peak merged groups.
    pub peak_groups: u64,
    /// Peak distinct values held across the partition's groups and `CountDistinct` aggregates.
    pub peak_distinct_values: u64,
}

/// One hash partition's reducer.
pub struct PartitionReducer {
    partition: u32,
    num_partitions: u32,
    inbox: Vec<Vec<GroupStateV2>>,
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
            inbox: Vec::new(),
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

    /// Queues one task's slice of this partition (merged by [`Self::reduce`]).
    pub fn receive(&mut self, groups: Vec<GroupStateV2>) {
        self.metrics.input_groups += groups.len() as u64;
        self.inbox.push(groups);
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
        self.metrics.peak_groups = self.metrics.peak_groups.max(self.groups.len() as u64);
        self.metrics.peak_distinct_values = self
            .metrics
            .peak_distinct_values
            .max(self.groups.distinct_values());
        Ok(())
    }

    /// Merges every queued slice into the bounded group state.
    pub fn reduce(&mut self) -> Result<(), ReduceError> {
        for slice in std::mem::take(&mut self.inbox) {
            for group in slice {
                self.add(group)?;
            }
        }
        Ok(())
    }

    pub fn metrics(&self) -> PartitionMetrics {
        self.metrics
    }

    /// Reduces the inbox and finalizes this partition's groups to SQL types. A global aggregate
    /// (no `group_by`) yields its one row from the partition its empty key hashes to (a default
    /// row when no task ran) and no rows from every other partition.
    pub fn finalize(
        mut self,
        input: Arc<Schema>,
        spec: &PartialAggSpecV2,
    ) -> Result<(RecordBatch, PartitionMetrics), ReduceError> {
        self.reduce()?;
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

/// `P` independent partition reducers behind one exactly-once task ledger.
pub struct PartitionedReducer {
    tasks: Reducer<LeafResultV2>,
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
        if !(1..=MAX_OUTPUT_PARTITIONS).contains(&num_partitions) {
            return Err(ReduceError::IncompatibleState);
        }
        Ok(Self {
            tasks: Reducer::new(query, tasks),
            partitions: (0..num_partitions)
                .map(|p| PartitionReducer::new(p, num_partitions, limits))
                .collect::<Result<_, _>>()?,
            failed: false,
        })
    }

    pub fn num_partitions(&self) -> u32 {
        self.partitions.len() as u32
    }

    /// Accounts for one delivery exactly once. The first verified delivery of a task is released
    /// and its slices are queued on their partitions; a matching duplicate (before or after
    /// release) adds nothing; a conflicting one, a failure, or any invalid result is an error and
    /// poisons [`Self::finish`].
    pub fn add(&mut self, result: LeafResultV2) -> Result<(), ReduceError> {
        let outcome = self.add_inner(result);
        self.failed |= outcome.is_err();
        outcome
    }

    fn add_inner(&mut self, result: LeafResultV2) -> Result<(), ReduceError> {
        let task_id = result.task_id.clone();
        self.tasks.add(result)?;
        let Some(payload) = self.tasks.take_payload(&task_id) else {
            return Ok(()); // An identical delivery of an already released task.
        };
        let LeafPayloadV2::PartitionedAggregates {
            num_partitions,
            partitions,
        } = payload
        else {
            return Err(ReduceError::IncompatibleState);
        };
        if num_partitions != self.num_partitions() {
            return Err(ReduceError::IncompatibleState);
        }
        // `LeafResultV2::validate` checked that every group hashes to its partition.
        for slice in partitions {
            self.partitions[slice.partition as usize].receive(slice.groups);
        }
        Ok(())
    }

    /// Checks every planned task was accounted for and returns the independent partition
    /// reducers, in partition order, ready to [`PartitionReducer::finalize`].
    pub fn finish(self) -> Result<Vec<PartitionReducer>, ReduceError> {
        if self.failed {
            return Err(ReduceError::PreviousFailure);
        }
        self.tasks.finish()?;
        Ok(self.partitions)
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
