//! One bounded row scan, followed by independently editable aggregates over its batches.
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use arrow_array::{new_null_array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use axon_scan_task::{
    AggFuncV2, AggStateV2, GroupStateV2, LeafMetricsV1, PartialAggSpecV2, ScalarV1, ScanTaskV2,
    SumValueV2, TaskLimitsV2, DECIMAL256_MAX_PRECISION,
};
use serde_json::Value;

use crate::agg::{
    AggPlan, Aggregator, Semantics, DISTINCT_VALUE_BYTES, GROUP_BYTES, GROUP_SLOT_BYTES,
};
use crate::clock::Deadline;
use crate::export::{scan_rows, RowConsumer, WriteFuture};
use crate::filter::{self, Pred};
use crate::plan::{self, Output};
use crate::{Clock, IoError, LeafError, RangeFuture, RangeReader};

#[derive(Debug, PartialEq, Eq)]
pub enum GroupError {
    Cancelled,
    Leaf(LeafError),
}

impl std::fmt::Display for GroupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => f.write_str("shared scan cancelled"),
            Self::Leaf(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for GroupError {}

/// A one-way stop signal for a group or a single branch.
#[derive(Clone, Default)]
pub struct ScanCancel(Arc<AtomicBool>);

impl ScanCancel {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn stopped(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Retained batches and cached answers. Cloning this counter keeps no data alive.
#[derive(Clone, Default)]
pub struct GroupMemory(Arc<AtomicU64>);

impl GroupMemory {
    pub fn bytes(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

struct Charge {
    memory: GroupMemory,
    bytes: u64,
}

impl Charge {
    fn new(memory: &GroupMemory) -> Self {
        Self {
            memory: memory.clone(),
            bytes: 0,
        }
    }

    fn add(&mut self, bytes: u64) {
        self.bytes += bytes;
        self.memory.0.fetch_add(bytes, Ordering::Relaxed);
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.memory.0.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

struct Cached {
    groups: Arc<Vec<GroupStateV2>>,
    _charge: Charge,
}

struct Branch {
    spec: PartialAggSpecV2,
    plan: AggPlan,
    filter: Option<Pred>,
    filter_json: Option<String>,
    cancel: ScanCancel,
    runs: u64,
    cached: Option<Cached>,
}

// Cast literal operands even when the input is empty. A zero-length array skips the cast.
fn validate_filter(predicate: &Pred, schema: &Schema) -> Result<(), LeafError> {
    let fields = schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true));
    let columns = schema
        .fields()
        .iter()
        .map(|f| new_null_array(f.data_type(), 1))
        .collect();
    let probe = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields.collect::<Vec<_>>())),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    predicate.evaluate(&probe)?;
    Ok(())
}

/// One immutable input task. Only completed collections publish answers.
pub struct SharedScanGroup {
    task: ScanTaskV2,
    schema: SchemaRef,
    branches: BTreeMap<String, Branch>,
    cancel: ScanCancel,
    memory: GroupMemory,
    resident: Option<Resident>,
    metrics: LeafMetricsV1,
}

impl SharedScanGroup {
    pub fn new(task: ScanTaskV2) -> Result<Self, LeafError> {
        task.validate()
            .map_err(|e| LeafError::invalid(e.to_string()))?;
        let plan = plan::compile(&task, Semantics::V2)?;
        let Output::Rows { schema, .. } = plan.output else {
            return Err(LeafError::invalid("a shared scan requires a row task"));
        };
        if let Some(predicate) = plan.filter {
            validate_filter(&predicate, &plan.work_schema)?;
        }
        Ok(Self {
            task,
            schema,
            branches: BTreeMap::new(),
            cancel: ScanCancel::default(),
            memory: GroupMemory::default(),
            resident: None,
            metrics: crate::exec::empty_metrics(),
        })
    }

    /// Validate against the projected schema before replacing a branch. A changed spec
    /// gets a fresh cancellation handle. Setting a detached branch attaches it again.
    pub fn set_branch(
        &mut self,
        name: &str,
        spec: PartialAggSpecV2,
        filter: Option<Value>,
    ) -> Result<ScanCancel, LeafError> {
        // Kernel scalar equality conflates signed zeros. Arrow orders -0.0 before +0.0.
        let filter_json = filter.as_ref().map(Value::to_string);
        let old = self.branches.get(name);
        if let Some(b) = old {
            if b.spec == spec && b.filter_json == filter_json && !b.cancel.stopped() {
                return Ok(b.cancel.clone());
            }
        }
        let predicate = filter.as_ref().map(filter::parse).transpose()?;
        if let Some(p) = &predicate {
            validate_filter(p, &self.schema)?;
        }
        // Reuse the task's projection, alias and aggregate argument checks.
        self.task.aggregate = Some(spec);
        let valid = self.task.validate();
        let spec = self.task.aggregate.take().expect("just assigned");
        valid.map_err(|e| LeafError::invalid(e.to_string()))?;
        let plan = AggPlan::compile(&spec, Semantics::V2, |name| {
            let index = self
                .schema
                .index_of(name)
                .map_err(|e| LeafError::invalid(e.to_string()))?;
            Ok((index, self.schema.field(index).data_type().clone()))
        })?;
        if self.stopped() {
            self.resident = None;
        }
        let cancel = ScanCancel::default();
        self.branches.insert(
            name.to_owned(),
            Branch {
                spec,
                plan,
                filter: predicate,
                filter_json,
                cancel: cancel.clone(),
                runs: old.map_or(0, |b| b.runs),
                cached: None,
            },
        );
        Ok(cancel)
    }

    pub fn cancel_handle(&self) -> ScanCancel {
        self.cancel.clone()
    }

    pub fn memory(&self) -> GroupMemory {
        self.memory.clone()
    }

    /// Metrics for the most recent input scan, including a failed attempt.
    pub fn metrics(&self) -> &LeafMetricsV1 {
        &self.metrics
    }

    /// Successful collections of this branch, across edits.
    pub fn runs(&self, name: &str) -> u64 {
        self.branches.get(name).map_or(0, |b| b.runs)
    }

    /// The group charges its cached copy once. After eviction or drop, callers
    /// retaining an Arc own its memory outside the group's budget.
    pub fn result(&self, name: &str) -> Option<Arc<Vec<GroupStateV2>>> {
        let b = self.branches.get(name)?;
        if self.cancel.stopped() || b.cancel.stopped() {
            return None;
        }
        Some(b.cached.as_ref()?.groups.clone())
    }

    fn stopped(&self) -> bool {
        self.cancel.stopped() || self.branches.values().all(|b| b.cancel.stopped())
    }

    /// With no branches this succeeds without I/O. Otherwise scan once and run
    /// only branches without a cached answer.
    pub async fn collect(
        &mut self,
        io: &dyn RangeReader,
        clock: &dyn Clock,
    ) -> Result<(), GroupError> {
        if self.branches.is_empty() {
            return Ok(());
        }
        let deadline = Deadline::start(clock, self.task.limits.deadline_ms);
        for b in self.branches.values_mut() {
            if b.cancel.stopped() {
                b.cached = None;
            }
        }
        let outcome = self.collect_active(io, clock, deadline).await;
        if self.stopped() {
            self.resident = None;
            for b in self.branches.values_mut() {
                b.cached = None;
            }
            return Err(GroupError::Cancelled);
        }
        for (name, result) in outcome.map_err(GroupError::Leaf)? {
            let branch = self.branches.get_mut(&name).expect("registered branch");
            if !branch.cancel.stopped() {
                branch.cached = Some(result);
                branch.runs += 1;
            }
        }
        Ok(())
    }

    async fn collect_active(
        &mut self,
        io: &dyn RangeReader,
        clock: &dyn Clock,
        deadline: Deadline,
    ) -> Result<Vec<(String, Cached)>, LeafError> {
        if self.stopped() {
            return Ok(Vec::new());
        }
        if self.resident.is_none() {
            let reader = Producer { group: self, io };
            let mut sink = Sink {
                reader: &reader,
                data: Resident {
                    batches: vec![],
                    charge: Charge::new(&self.memory),
                },
            };
            let mut metrics = crate::exec::empty_metrics();
            let scan = scan_rows(
                &self.task,
                &reader,
                clock,
                u64::MAX,
                &mut sink,
                &mut metrics,
            )
            .await;
            let data = sink.data;
            self.metrics = metrics;
            scan?;
            self.resident = Some(data);
        }
        let resident = self.resident.as_ref().expect("scan completed");
        let mut pending = Vec::new();
        for (name, b) in &self.branches {
            if b.cached.is_some() || b.cancel.stopped() {
                continue;
            }
            let check = || {
                if self.cancel.stopped() || b.cancel.stopped() {
                    return Err(LeafError::internal("aggregate stopped"));
                }
                deadline.check(clock)
            };
            let result = b.aggregate(resident, &self.schema, &self.task.limits, check);
            if !b.cancel.stopped() {
                pending.push((name.clone(), result?));
            }
        }
        deadline.check(clock)?;
        Ok(pending)
    }
}

impl Branch {
    fn aggregate(
        &self,
        data: &Resident,
        schema: &Schema,
        limits: &TaskLimitsV2,
        mut check: impl FnMut() -> Result<(), LeafError>,
    ) -> Result<Cached, LeafError> {
        check()?;
        let memory = &data.charge.memory;
        let available = limits.max_buffered_bytes - memory.bytes();
        let limit = || LeafError::limit("shared aggregate exceeds max_buffered_bytes");
        // Reserve conversion up front: the table and converted groups coexist at finish.
        let state_budget = available / 2;
        // Aggregator::new creates the global group immediately.
        if self.spec.group_by.is_empty()
            && GROUP_BYTES + GROUP_SLOT_BYTES * self.spec.aggs.len() as u64 > state_budget
        {
            return Err(limit());
        }
        let mut agg = Aggregator::new(
            self.plan.clone(),
            limits.max_groups,
            limits.max_distinct_values,
        )?;
        // Pred::evaluate expands literals into arrays alongside masks and numeric casts.
        let filter_row_bytes = self
            .filter_json
            .as_ref()
            .map_or(0, |v| 64 + 2 * v.len() as u64);
        for batch in &data.batches {
            check()?;
            let rows = batch.num_rows() as u64;
            // Row-to-group indices, predicate scratch and a full filtered copy.
            let mut scratch = rows.saturating_mul(8 + filter_row_bytes);
            if self.filter.is_some() {
                scratch = scratch.saturating_add(batch.get_array_memory_size() as u64);
            }
            let budget = available.checked_sub(scratch).ok_or_else(limit)?;
            if agg.state_bytes() > budget {
                return Err(limit());
            }
            agg.set_byte_budget(budget.min(state_budget));
            let filtered;
            let input = if let Some(p) = &self.filter {
                filtered = filter_record_batch(batch, &filter::keep_mask(&p.evaluate(batch)?))?;
                &filtered
            } else {
                batch
            };
            agg.update(input.columns(), input.num_rows())?;
        }
        // The table and the converted answer coexist during finish.
        let reserved = self.result_bound(schema, &agg)?;
        if reserved > available - agg.state_bytes() {
            return Err(limit());
        }
        let groups = Arc::new(agg.finish(&mut check)?);
        let retained = result_bytes(&groups);
        if retained > reserved {
            return Err(LeafError::limit(
                "shared aggregate exceeded its conversion reservation",
            ));
        }
        let mut charge = Charge::new(memory);
        charge.add(retained);
        Ok(Cached {
            groups,
            _charge: charge,
        })
    }

    fn result_bound(&self, schema: &Schema, agg: &Aggregator) -> Result<u64, LeafError> {
        let (groups, distinct) = agg.state_counts();
        let keys = self.spec.group_by.len() as u64;
        let states = self.spec.aggs.len() as u64;
        // The V2 table charges raw strings and binary values in addition to its fixed
        // slots (twice for keys). Keep those bytes separate from output cardinalities.
        let fixed = GROUP_BYTES + GROUP_SLOT_BYTES * (keys + states);
        let mut raw = agg.state_bytes() - groups * fixed - distinct * DISTINCT_VALUE_BYTES;
        let mut per_group = size_of::<GroupStateV2>() as u64
            + keys * size_of::<ScalarV1>() as u64
            + states * size_of::<AggStateV2>() as u64;
        let mut distinct_extra = 0;
        let mut binary = false;
        let mut scalar_extra = |ty: &DataType| match ty {
            DataType::Decimal128(..) => 40, // i128 string capacity, including sign
            DataType::Timestamp(_, Some(tz)) => tz.len() as u64,
            DataType::Binary => {
                binary = true;
                3
            } // base64 padding in addition to 4/3 expansion
            _ => 0,
        };
        for name in &self.spec.group_by {
            per_group += scalar_extra(schema.field_with_name(name)?.data_type());
        }
        for a in &self.spec.aggs {
            let Some(name) = &a.column else { continue };
            let ty = schema.field_with_name(name)?.data_type();
            match a.func {
                AggFuncV2::Count | AggFuncV2::CountStar => {}
                AggFuncV2::CountDistinct => distinct_extra = distinct_extra.max(scalar_extra(ty)),
                // Wide AVG formats i256 in chunks. Allow a capacity doubling.
                AggFuncV2::Avg if matches!(ty, DataType::Decimal128(..)) => {
                    per_group += 2 * (1 + u64::from(DECIMAL256_MAX_PRECISION))
                }
                AggFuncV2::Sum | AggFuncV2::Avg | AggFuncV2::Min | AggFuncV2::Max => {
                    per_group += scalar_extra(ty)
                }
            }
        }
        if binary {
            raw = raw.saturating_add(raw.div_ceil(3));
        }
        // sorted_distinct collects in place from (encoded key, scalar) pairs. Its
        // output vector can retain the full allocation even after dropping the keys.
        let distinct_slot = size_of::<(Vec<u8>, ScalarV1)>() as u64;
        Ok(RESULT_HEADER
            .saturating_add(raw)
            .saturating_add(groups.saturating_mul(per_group))
            .saturating_add(distinct.saturating_mul(distinct_slot + distinct_extra)))
    }
}

// Arc holds the top-level Vec header and two reference counts.
const RESULT_HEADER: u64 = (size_of::<Vec<GroupStateV2>>() + 2 * size_of::<usize>()) as u64;

fn scalar_heap(value: &ScalarV1) -> usize {
    match value {
        ScalarV1::Utf8(s)
        | ScalarV1::Binary(s)
        | ScalarV1::Decimal128 { value: s, .. }
        | ScalarV1::TimestampMicros { tz: Some(s), .. } => s.capacity(),
        ScalarV1::Null
        | ScalarV1::Boolean(_)
        | ScalarV1::Int64(_)
        | ScalarV1::Float64(_)
        | ScalarV1::Date32(_)
        | ScalarV1::TimestampMicros { tz: None, .. } => 0,
    }
}

fn result_bytes(groups: &Vec<GroupStateV2>) -> u64 {
    let scalars = |v: &Vec<ScalarV1>| {
        v.capacity() * size_of::<ScalarV1>() + v.iter().map(scalar_heap).sum::<usize>()
    };
    let mut bytes = groups.capacity() * size_of::<GroupStateV2>();
    for group in groups {
        bytes += scalars(&group.keys) + group.states.capacity() * size_of::<AggStateV2>();
        for state in &group.states {
            bytes += match state {
                AggStateV2::Count(_) => 0,
                AggStateV2::CountDistinct { values } => scalars(values),
                AggStateV2::Min(v) | AggStateV2::Max(v) => v.as_ref().map_or(0, scalar_heap),
                AggStateV2::Sum(sum) | AggStateV2::Avg { sum, .. } => match sum {
                    Some(
                        SumValueV2::Decimal128 { value, .. } | SumValueV2::Decimal256 { value, .. },
                    ) => value.capacity(),
                    Some(SumValueV2::Int64(_) | SumValueV2::Float64(_)) | None => 0,
                },
            };
        }
    }
    RESULT_HEADER + bytes as u64
}

struct Resident {
    batches: Vec<RecordBatch>,
    charge: Charge,
}

struct Producer<'a> {
    group: &'a SharedScanGroup,
    io: &'a dyn RangeReader,
}

// RowConsumer::stopped runs at decoded ranges. Also gate each new GET between ranges.
impl RangeReader for Producer<'_> {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        if self.group.stopped() {
            return Box::pin(async { Err(IoError::new("shared scan stopped")) });
        }
        self.io.get_range(location, range)
    }
}

struct Sink<'a> {
    reader: &'a Producer<'a>,
    data: Resident,
}

impl RowConsumer for Sink<'_> {
    fn push(&mut self, rows: RecordBatch) -> WriteFuture<'_, ()> {
        // scan_rows has already admitted this batch alongside the decoder and held().
        // Even a zero-column batch occupies a slot in the growing vector.
        let bytes = rows.get_array_memory_size() as u64 + 2 * size_of::<RecordBatch>() as u64;
        if bytes > self.reader.group.task.limits.max_buffered_bytes - self.held() {
            return Box::pin(async {
                Err(LeafError::limit(
                    "resident batches exceed max_buffered_bytes",
                ))
            });
        }
        self.data.charge.add(bytes);
        self.data.batches.push(rows);
        Box::pin(async { Ok(()) })
    }
    fn held(&self) -> u64 {
        self.data.charge.bytes
    }
    fn stopped(&self) -> bool {
        self.reader.group.stopped()
    }
}
