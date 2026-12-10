//! The aggregate-state exchange sink (`axon-agg-state-v1`, workload 3 over object storage).
//!
//! A `ScanToObjects` task with an `AggregateStateExchange` sink runs the version 2 partial
//! aggregation exactly as [`crate::execute_task_v2`] does (same pipeline, caps and routing by
//! `axon-key-hash-v1`), then writes each partition's groups as state parts instead of an inline
//! payload. [`StateSink`] encodes one partition at a time: its groups sorted strictly ascending
//! by canonical key (so a retried task writes the same bytes), one canonical JSON line per group
//! (see `axon_scan_task::v3::agg_state`), closing a part once it reaches the part target.
//!
//! Bounds (`max_buffered_bytes` is a conservative accounting proxy, reserved before every
//! allocation that grows with the input): converting the aggregation table to contract groups
//! is reserved first (the table and the converted groups coexist while it runs), each line's
//! length is measured before it is encoded, and every growth of the part buffer, the copies an
//! upload makes, the manifest entry (with its part key), a completed manifest page and finally
//! the last page and the receipt are reserved together with the converted state still held,
//! before they are allocated. The hard per-part ceiling is the export's
//! (`min(2 × part_target, max_bytes, 256 MiB)`, and at most the sink budget); a single group
//! whose line exceeds it is `LimitExceeded`. The deadline is checked every 1,024 groups and
//! before every part write.
use std::cmp::Ordering;

use arrow_schema::{DataType, TimeUnit};
use axon_object_commit::PartInspector;
use axon_scan_task::key_hash::cmp_canonical_keys;
use axon_scan_task::v3::agg_state::{
    group_line_len, header_line, inspect_part as inspect_state_part, trailer_line, write_group_line,
};
use axon_scan_task::v3::{
    AggInputFieldV3, AggInputTypeV3, AggStatePartHeaderV1, AggStateSpecV3, PartCodecV3, PartEntryV3,
};
use axon_scan_task::{AggFuncV2, GroupStateV2, ScanTaskV2};
use bytes::Bytes;

use super::encoder::{EncoderLimits, ReadyPart};
use super::{ExportOptions, PartWriter};
use crate::agg::Semantics;
use crate::clock::{Clock, Deadline};
use crate::error::{LeafError, Result};
use crate::exec::{MANIFEST_ENTRY_BYTES, RECEIPT_BYTES};
use crate::plan;

/// The longest trailer line (`{"groups":<u64>}\n`).
const TRAILER_MAX_BYTES: u64 = 32;
/// Groups encoded between deadline checks.
const CHECK_GROUPS: usize = 1024;

/// The contract type of an aggregate input column.
pub(crate) fn input_type(t: &DataType) -> Result<AggInputTypeV3> {
    Ok(match t {
        DataType::Boolean => AggInputTypeV3::Boolean,
        DataType::Int8 => AggInputTypeV3::Int8,
        DataType::Int16 => AggInputTypeV3::Int16,
        DataType::Int32 => AggInputTypeV3::Int32,
        DataType::Int64 => AggInputTypeV3::Int64,
        DataType::Float32 => AggInputTypeV3::Float32,
        DataType::Float64 => AggInputTypeV3::Float64,
        DataType::Date32 => AggInputTypeV3::Date32,
        DataType::Utf8 => AggInputTypeV3::Utf8,
        DataType::Binary => AggInputTypeV3::Binary,
        DataType::Decimal128(precision, scale) => AggInputTypeV3::Decimal128 {
            precision: *precision,
            scale: *scale,
        },
        DataType::Timestamp(TimeUnit::Microsecond, tz) => AggInputTypeV3::TimestampMicros {
            tz: tz.as_ref().map(|t| t.to_string()),
        },
        other => {
            return Err(LeafError::unsupported(format!(
                "aggregating a {other} column over an aggregate-state exchange"
            )))
        }
    })
}

/// The Arrow type of a contract aggregate input type (the inverse of the leaf's mapping).
pub fn arrow_input_type(t: &AggInputTypeV3) -> DataType {
    match t {
        AggInputTypeV3::Boolean => DataType::Boolean,
        AggInputTypeV3::Int8 => DataType::Int8,
        AggInputTypeV3::Int16 => DataType::Int16,
        AggInputTypeV3::Int32 => DataType::Int32,
        AggInputTypeV3::Int64 => DataType::Int64,
        AggInputTypeV3::Float32 => DataType::Float32,
        AggInputTypeV3::Float64 => DataType::Float64,
        AggInputTypeV3::Date32 => DataType::Date32,
        AggInputTypeV3::Utf8 => DataType::Utf8,
        AggInputTypeV3::Binary => DataType::Binary,
        AggInputTypeV3::Decimal128 { precision, scale } => DataType::Decimal128(*precision, *scale),
        AggInputTypeV3::TimestampMicros { tz } => {
            DataType::Timestamp(TimeUnit::Microsecond, tz.as_deref().map(Into::into))
        }
        // Only COUNT reads it, and COUNT's result does not depend on the input type.
        AggInputTypeV3::CountOnly { .. } => DataType::Null,
    }
}

/// The aggregate-state spec of an aggregate scan: its aggregate and the types the leaf reads
/// its input columns as (from the compiled plan, so the coordinator and the leaf agree).
pub fn agg_state_spec(scan: &ScanTaskV2) -> Result<AggStateSpecV3> {
    let aggregate = scan
        .aggregate
        .clone()
        .ok_or_else(|| LeafError::invalid("an aggregate-state exchange needs an aggregate"))?;
    let compiled = plan::compile(scan, Semantics::V2)?;
    let mut input_fields = Vec::new();
    for name in AggStateSpecV3::input_columns(&aggregate) {
        let field = compiled
            .work_schema
            .field_with_name(&name)
            .map_err(|_| LeafError::invalid(format!("column {name} is not in the scan")))?;
        // A column only COUNT reads may be of any type (a list, map or struct): its values never
        // reach the exchange, so it is fingerprinted by the SHA-256 of its canonical type text.
        let count_only = !aggregate.group_by.contains(&name)
            && aggregate
                .aggs
                .iter()
                .all(|a| a.column.as_ref() != Some(&name) || a.func == AggFuncV2::Count);
        let data_type = match input_type(field.data_type()) {
            Ok(t) => t,
            // Fixed-size whatever the type's width (a struct of hundreds of children).
            Err(_) if count_only => AggInputTypeV3::CountOnly {
                canonical_type_sha256: super::schema::sha256_hex(
                    super::canonical_type(field.data_type())?.as_bytes(),
                ),
            },
            Err(e) => return Err(e),
        };
        input_fields.push(AggInputFieldV3 {
            nullable: field.is_nullable(),
            data_type,
            name,
        });
    }
    let spec = AggStateSpecV3 {
        aggregate,
        input_fields,
    };
    spec.validate()
        .map_err(|e| LeafError::invalid(e.to_string()))?;
    Ok(spec)
}

/// What the state sink did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StateSinkStats {
    pub parts: u64,
    pub groups: u64,
    pub bytes: u64,
    /// The largest part.
    pub max_part_bytes: u64,
    /// The most the sink held at once (the part buffer's capacity and its upload copies).
    pub peak_held_bytes: u64,
    /// The most the task held at a reservation that passed (state, sink and manifest).
    pub peak_task_bytes: u64,
}

/// The bounded encoder of state parts; see the module docs.
pub(crate) struct StateSink<'w> {
    writer: &'w mut dyn PartWriter,
    clock: &'w dyn Clock,
    deadline: Deadline,
    /// Every group is checked against it before it is encoded (shape, types, canonical keys).
    spec: AggStateSpecV3,
    fingerprint: String,
    num_partitions: u32,
    task_limit: u64,
    part_target: u64,
    max_part_bytes: u64,
    max_parts: u64,
    max_bytes: u64,
    upload_copies: u64,
    /// Aggregation state still held while the sink writes (charged like the scan's state).
    outside: u64,
    /// The manifest page the writer is building: the entries since the last page.
    manifest: u64,
    /// One manifest entry: its fixed charge plus the invocation's (fixed-width) part key.
    entry_bytes: u64,
    stats: StateSinkStats,
}

impl<'w> StateSink<'w> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        writer: &'w mut dyn PartWriter,
        clock: &'w dyn Clock,
        deadline: Deadline,
        spec: AggStateSpecV3,
        num_partitions: u32,
        max_buffered_bytes: u64,
        sink: &axon_scan_task::v3::SinkSpecV3,
        options: ExportOptions,
        part_key_bytes: u64,
    ) -> Result<Self> {
        let budget = (max_buffered_bytes / 2)
            .min(options.max_sink_bytes.unwrap_or(u64::MAX))
            .max(2);
        // Part boundaries depend on the task's sink spec only (its target and ceiling), never
        // on the executor's limits, so a retried task writes the same parts anywhere; an
        // executor whose budget cannot hold a part of the ceiling refuses the task.
        let part_target = sink.part_target_bytes.max(1);
        let max_part_bytes =
            EncoderLimits::part_ceiling(sink.part_target_bytes, sink.limits.max_bytes);
        if max_part_bytes == 0 {
            return Err(LeafError::invalid(
                "aggregate-state sink limits must be positive",
            ));
        }
        if max_part_bytes > budget {
            return Err(LeafError::limit(format!(
                "the task's {max_part_bytes}-byte state part ceiling does not fit this \
                 executor's sink budget of {budget} bytes (half of max_buffered_bytes)"
            )));
        }
        let fingerprint = spec.fingerprint();
        Ok(Self {
            writer,
            clock,
            deadline,
            spec,
            fingerprint,
            num_partitions,
            task_limit: max_buffered_bytes,
            part_target,
            max_part_bytes,
            max_parts: sink.limits.max_parts,
            max_bytes: sink.limits.max_bytes,
            upload_copies: options.upload_copies,
            outside: 0,
            manifest: 0,
            entry_bytes: MANIFEST_ENTRY_BYTES.saturating_add(part_key_bytes),
            stats: StateSinkStats::default(),
        })
    }

    fn check(&self) -> Result<()> {
        self.deadline.check(self.clock)
    }

    pub(crate) fn stats(&self) -> StateSinkStats {
        self.stats
    }

    pub(crate) fn part_target(&self) -> u64 {
        self.part_target
    }

    pub(crate) fn max_part_bytes(&self) -> u64 {
        self.max_part_bytes
    }

    /// Sets the aggregation state still held (charged in every reservation).
    pub(crate) fn set_outside(&mut self, bytes: u64) {
        self.outside = bytes;
    }

    /// Refuses `incoming` bytes that would take the task past `max_buffered_bytes` with
    /// `held` already in the sink.
    fn reserve(&mut self, what: &str, held: u64, incoming: u64) -> Result<()> {
        let total = self
            .outside
            .saturating_add(self.manifest)
            .saturating_add(held)
            .saturating_add(incoming);
        if total > self.task_limit {
            return Err(LeafError::limit(format!(
                "{what} needs {incoming} bytes; holding {held} in the state sink and {} outside \
                 it would exceed max_buffered_bytes {}",
                self.outside.saturating_add(self.manifest),
                self.task_limit
            )));
        }
        self.stats.peak_task_bytes = self.stats.peak_task_bytes.max(total);
        self.stats.peak_held_bytes = self
            .stats
            .peak_held_bytes
            .max(held.saturating_add(incoming));
        Ok(())
    }

    /// Grows `buf` to hold `extra` more bytes: capacity doubles up to the part ceiling, and the
    /// growth is reserved before it is allocated.
    fn grow(&mut self, buf: &mut Vec<u8>, extra: u64) -> Result<()> {
        let needed = (buf.len() as u64).saturating_add(extra);
        let capacity = buf.capacity() as u64;
        if needed <= capacity {
            return Ok(());
        }
        let target = needed
            .max(capacity.saturating_mul(2))
            .max(4096)
            .min(self.max_part_bytes.max(needed));
        self.reserve("growing a state part", capacity, target)?;
        let additional = usize::try_from(target - buf.len() as u64)
            .map_err(|_| LeafError::limit("a state part does not fit in memory"))?;
        buf.reserve_exact(additional);
        Ok(())
    }

    /// Writes one partition's groups as parts, consuming them (each group is dropped once
    /// encoded), checking the deadline every 1,024 groups and before every part write.
    pub(crate) async fn write_partition(
        &mut self,
        partition: u32,
        mut groups: Vec<GroupStateV2>,
    ) -> Result<()> {
        if groups.is_empty() {
            return Ok(());
        }
        self.check()?;
        // Canonical keys are unique within a task's groups: the order is total and strict.
        groups.sort_unstable_by(|a, b| cmp_canonical_keys(&a.keys, &b.keys));
        self.check()?;
        let header = header_line(&AggStatePartHeaderV1::new(
            &self.fingerprint,
            partition,
            self.num_partitions,
        ))
        .map_err(|e| LeafError::internal(e.to_string()))?;
        let fixed = (header.len() as u64).saturating_add(TRAILER_MAX_BYTES);
        let mut buf: Vec<u8> = Vec::new();
        let mut in_part = 0u64;
        let mut previous: Option<Vec<axon_scan_task::ScalarV1>> = None;
        for (i, group) in groups.into_iter().enumerate() {
            if i % CHECK_GROUPS == 0 {
                self.check()?;
            }
            if let Some(previous) = &previous {
                if cmp_canonical_keys(previous, &group.keys) != Ordering::Less {
                    return Err(LeafError::internal("duplicate group key in one task"));
                }
            }
            // Only valid, canonical groups are encoded (one accepted encoding per group).
            self.spec
                .check_shape(&group)
                .map_err(|e| LeafError::internal(format!("a state group: {e}")))?;
            self.spec
                .check_types(&group)
                .map_err(|e| LeafError::internal(format!("a state group: {e}")))?;
            let line = group_line_len(&group).map_err(|e| LeafError::internal(e.to_string()))?;
            if fixed.saturating_add(line) > self.max_part_bytes {
                return Err(LeafError::limit(format!(
                    "one group's state encodes to {line} bytes, over the {}-byte part ceiling",
                    self.max_part_bytes
                )));
            }
            if in_part > 0
                && ((buf.len() as u64) >= self.part_target
                    || (buf.len() as u64)
                        .saturating_add(line)
                        .saturating_add(TRAILER_MAX_BYTES)
                        > self.max_part_bytes)
            {
                self.close(partition, std::mem::take(&mut buf), in_part)
                    .await?;
                in_part = 0;
            }
            if in_part == 0 {
                self.grow(&mut buf, fixed.saturating_add(line))?;
                buf.extend_from_slice(&header);
            } else {
                self.grow(&mut buf, line.saturating_add(TRAILER_MAX_BYTES))?;
            }
            write_group_line(&group, &mut buf).map_err(|e| LeafError::internal(e.to_string()))?;
            in_part += 1;
            previous = Some(group.keys);
        }
        if in_part > 0 {
            self.close(partition, buf, in_part).await?;
        }
        Ok(())
    }

    /// Appends the trailer and writes the part. Its bytes stay charged until the write returns,
    /// and the copies the upload makes are reserved before it starts.
    async fn close(&mut self, partition: u32, mut buf: Vec<u8>, groups: u64) -> Result<()> {
        self.check()?;
        let trailer = trailer_line(groups).map_err(|e| LeafError::internal(e.to_string()))?;
        self.grow(&mut buf, trailer.len() as u64)?;
        buf.extend_from_slice(&trailer);
        let size = buf.len() as u64;
        if size > self.max_part_bytes {
            return Err(LeafError::limit(format!(
                "a {size}-byte state part exceeds the {}-byte part ceiling",
                self.max_part_bytes
            )));
        }
        if self.stats.parts >= self.max_parts {
            return Err(LeafError::limit(format!(
                "sink limit max_parts {} exceeded",
                self.max_parts
            )));
        }
        if self.stats.bytes.saturating_add(size) > self.max_bytes {
            return Err(LeafError::limit(format!(
                "sink limit max_bytes {} exceeded",
                self.max_bytes
            )));
        }
        // Everything the write can hold, reserved before it starts: the upload's copies, the
        // new manifest entry and, when this part completes a manifest page, the page's JSON
        // and that upload's copies (the part's retained buffer is `held`).
        let copies = 1 + self.upload_copies;
        let flushes =
            (self.stats.parts + 1).is_multiple_of(axon_scan_task::v3::MAX_PAGE_ENTRIES_V3 as u64);
        let page = if flushes {
            self.manifest
                .saturating_add(self.entry_bytes)
                .saturating_mul(copies)
        } else {
            0
        };
        let retained = buf.capacity() as u64;
        self.reserve(
            "uploading a state part",
            retained,
            size.saturating_mul(self.upload_copies)
                .saturating_add(self.entry_bytes)
                .saturating_add(page),
        )?;
        self.stats.parts += 1;
        self.stats.groups += groups;
        self.stats.bytes += size;
        self.stats.max_part_bytes = self.stats.max_part_bytes.max(size);
        self.writer
            .write_part(ReadyPart {
                partition,
                partition_values: None,
                rows: groups,
                bytes: Bytes::from(buf),
                retained,
            })
            .await?;
        // The writer buffers one manifest page of 1,024 entries before writing it.
        self.manifest = if flushes {
            0
        } else {
            self.manifest.saturating_add(self.entry_bytes)
        };
        Ok(())
    }

    /// Reserves the writer's `finish`: the last manifest page's JSON and the receipt, each with
    /// its upload copies, next to the entries already held.
    pub(crate) fn reserve_commit(&mut self) -> Result<()> {
        let copies = 1 + self.upload_copies;
        let manifest = self.manifest;
        self.manifest = 0;
        let outcome = self.reserve(
            "writing the last manifest page and the receipt",
            0,
            manifest
                .saturating_mul(copies)
                .saturating_add(RECEIPT_BYTES.saturating_mul(copies)),
        );
        self.manifest = manifest;
        outcome
    }
}

/// The acceptance and consumer inspector of `axon-agg-state-v1` parts: the header and trailer
/// (canonical), the group count against the entry's `rows` and the partition against the
/// entry's. A reducer decodes every group in full.
#[derive(Debug, Default, Clone, Copy)]
pub struct AggStatePartInspector;

impl PartInspector for AggStatePartInspector {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        if codec != PartCodecV3::AggStateV1 {
            return Err(format!("{codec:?} parts are not aggregate states"));
        }
        inspect_state_part(bytes)
            .map(|(header, _)| header.schema_fingerprint)
            .map_err(|e| e.to_string())
    }

    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        if entry.codec != PartCodecV3::AggStateV1 {
            return Err(format!("{:?} parts are not aggregate states", entry.codec));
        }
        let (header, groups) = inspect_state_part(bytes).map_err(|e| e.to_string())?;
        if header.partition != entry.partition {
            return Err(format!(
                "the part declares partition {}, its entry {}",
                header.partition, entry.partition
            ));
        }
        if groups != entry.rows {
            return Err(format!(
                "the part holds {groups} groups, its entry records {} rows",
                entry.rows
            ));
        }
        Ok(header.schema_fingerprint)
    }
}

/// One inspector for every exchange codec a coordinator accepts: Parquet parts through
/// [`super::ParquetPartInspector`], aggregate states through [`AggStatePartInspector`], row
/// exchange parts through [`super::row_exchange::RowExchangePartInspector`], sorted-run parts
/// through [`super::sorted_run::SortedRunPartInspector`].
#[derive(Debug, Default, Clone, Copy)]
pub struct ExchangePartInspector;

impl PartInspector for ExchangePartInspector {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        match codec {
            PartCodecV3::AggStateV1 => AggStatePartInspector.schema_fingerprint(codec, bytes),
            PartCodecV3::RowExchangeV1 => {
                super::row_exchange::RowExchangePartInspector.schema_fingerprint(codec, bytes)
            }
            PartCodecV3::SortedRunV1 => {
                super::sorted_run::SortedRunPartInspector.schema_fingerprint(codec, bytes)
            }
            _ => super::ParquetPartInspector.schema_fingerprint(codec, bytes),
        }
    }

    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        match entry.codec {
            PartCodecV3::AggStateV1 => AggStatePartInspector.inspect_entry(entry, bytes),
            PartCodecV3::RowExchangeV1 => {
                super::row_exchange::RowExchangePartInspector.inspect_entry(entry, bytes)
            }
            PartCodecV3::SortedRunV1 => {
                super::sorted_run::SortedRunPartInspector.inspect_entry(entry, bytes)
            }
            _ => super::ParquetPartInspector.inspect_entry(entry, bytes),
        }
    }
}
