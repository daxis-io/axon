//! The executor side of `axon-sorted-run-v1` (see `axon_scan_task::v3::sort`): decoding and
//! verifying sorted-run parts, and checking a run's order across its parts.
//!
//! A sorted-run part has the row exchange's framing, checked by the same code
//! ([`super::row_exchange`]): every message header before any body, no compression, dictionary
//! or custom message metadata, no empty batch, values valid for their fields, nothing after the
//! stream, at least one row, and **one accepted byte form** (re-encoded through
//! [`super::encoder::canonical_batch`] and compared). Its header ([`SortedRunHeaderV1`]) declares
//! the run's fields and **order**; [`decode_run_part`] checks every row against the row before
//! it under that order, so a part whose rows are out of order is `Corrupt`. A run's parts are
//! read in sequence order, and [`RunOrder`] checks each part's first row against the previous
//! part's last row, so the order holds across the whole run. Comparisons are Arrow's
//! ([`arrow_ord::ord::make_comparator`]: floats in total order, as DataFusion 56 sorts).
use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_ord::ord::make_comparator;
use arrow_schema::{Field, Schema, SchemaRef, SortOptions};
use axon_object_commit::PartInspector;
use axon_scan_task::v3::{
    ordered_parquet_fingerprint, PartCodecV3, PartEntryV3, RowNumberSpecV3, SortKeyV3,
    SortedRunHeaderV1, SortedRunSpecV3, SORTED_RUN_HEADER_KEY,
};
use bytes::Bytes;

use super::agg_state::arrow_input_type;
use super::encoder::canonical_batch;
use super::row_exchange::{corrupt_as, decode_stream, exchange_schema, schema_message};
use super::schema::schema_fingerprint;
use crate::error::{LeafError, Result};

/// What this codec's errors name.
const PART: &str = "sorted run part";

fn corrupt(message: impl Into<String>) -> LeafError {
    corrupt_as(PART, message)
}

/// The Arrow schema of a run's parts (no metadata).
pub fn run_schema(spec: &SortedRunSpecV3) -> SchemaRef {
    Arc::new(Schema::new(
        spec.fields
            .iter()
            .map(|f| Field::new(&f.name, arrow_input_type(&f.data_type), f.nullable))
            .collect::<Vec<_>>(),
    ))
}

/// The ordered result of a sort: its schema (the run's fields, no metadata) and its stage
/// fingerprint, [`ordered_parquet_fingerprint`] of the parts' export fingerprint and the order.
/// The coordinator, the final merge and the reader derive it the same way.
pub fn ordered_output(spec: &SortedRunSpecV3) -> Result<(SchemaRef, String)> {
    let schema = run_schema(spec);
    let export = schema_fingerprint(schema.fields(), &[])?;
    Ok((schema, ordered_parquet_fingerprint(&export, &spec.order)))
}

/// The schema of a `RowNumber` window's output (every input field, then the row number as
/// DataFusion 56's non-null `UInt64`) and its export fingerprint (the window stage's sink
/// fingerprint).
pub fn row_number_output(spec: &RowNumberSpecV3) -> Result<(SchemaRef, String)> {
    let mut fields: Vec<Field> = exchange_schema(&spec.input)
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields.push(Field::new(
        &spec.output_name,
        arrow_schema::DataType::UInt64,
        false,
    ));
    let schema = Arc::new(Schema::new(fields));
    let fingerprint = schema_fingerprint(schema.fields(), &[])?;
    Ok((schema, fingerprint))
}

/// The acceptance inspector of an ordered result's Parquet parts: the export inspector's checks
/// (footer, embedded schema, rows), returning the **ordered** fingerprint of the part's export
/// fingerprint and `order`, which the stage declares. Other codecs go to
/// [`super::ExchangePartInspector`].
#[derive(Debug, Clone)]
pub struct OrderedParquetInspector {
    pub order: Vec<SortKeyV3>,
}

impl PartInspector for OrderedParquetInspector {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        let fingerprint = super::ExchangePartInspector.schema_fingerprint(codec, bytes)?;
        Ok(match codec {
            PartCodecV3::Parquet => ordered_parquet_fingerprint(&fingerprint, &self.order),
            _ => fingerprint,
        })
    }

    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        let fingerprint = super::ExchangePartInspector.inspect_entry(entry, bytes)?;
        Ok(match entry.codec {
            PartCodecV3::Parquet => ordered_parquet_fingerprint(&fingerprint, &self.order),
            _ => fingerprint,
        })
    }
}

/// Arrow's sort options of a key.
pub fn sort_options(key: &SortKeyV3) -> SortOptions {
    SortOptions {
        descending: key.descending,
        nulls_first: key.nulls_first,
    }
}

/// A verified sorted-run part: its header and rows (zero-copy over the part's bytes), in order.
#[derive(Debug, Clone)]
pub struct DecodedRun {
    pub header: SortedRunHeaderV1,
    pub batches: Vec<RecordBatch>,
    pub rows: u64,
}

/// Checks that rows follow an order: within each batch, across batches, and across parts. Of
/// the last row seen it keeps only the order's key columns, as a one-row copy (never a view of a
/// part, never the row's other columns): what it holds is bounded by the key's width.
#[derive(Debug, Clone)]
pub struct RunOrder {
    keys: Vec<(usize, SortOptions)>,
    /// The last row's key columns, in the order's key order.
    last: Option<Vec<ArrayRef>>,
    rows: u64,
}

impl RunOrder {
    /// The order of `spec` over its run schema.
    pub fn new(spec: &SortedRunSpecV3) -> Result<Self> {
        Self::over(
            &spec
                .fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            &spec.order,
        )
    }

    /// `order` over rows whose columns are `names`.
    pub fn over(names: &[&str], order: &[SortKeyV3]) -> Result<Self> {
        let keys = order
            .iter()
            .map(|k| {
                names
                    .iter()
                    .position(|n| *n == k.column)
                    .map(|i| (i, sort_options(k)))
                    .ok_or_else(|| {
                        LeafError::invalid(format!("sort key {} is not a column", k.column))
                    })
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            keys,
            last: None,
            rows: 0,
        })
    }

    /// Compares the retained key columns `last` (one row) with row `j` of `b` under the order.
    fn compare_last(&self, last: &[ArrayRef], b: &RecordBatch, j: usize) -> Result<Ordering> {
        for ((column, options), key) in self.keys.iter().zip(last) {
            let cmp = make_comparator(key.as_ref(), b.column(*column), *options)
                .map_err(|e| LeafError::internal(format!("comparing sort keys: {e}")))?;
            match cmp(0, j) {
                Ordering::Equal => {}
                other => return Ok(other),
            }
        }
        Ok(Ordering::Equal)
    }

    /// Checks every row of `batch` against the one before it (the previous batch's last row
    /// first) and remembers its last row. `what` names the rows in the error.
    pub fn check(&mut self, batch: &RecordBatch, what: &str) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        if let Some(last) = &self.last {
            if self.compare_last(last, batch, 0)? == Ordering::Greater {
                return Err(corrupt(format!(
                    "{what}: row {} is ordered before the row preceding it (the run's declared \
                     order)",
                    self.rows
                )));
            }
        }
        // Row by row within the batch, with one comparator per key over the batch itself.
        let comparators = self
            .keys
            .iter()
            .map(|(column, options)| {
                make_comparator(batch.column(*column), batch.column(*column), *options)
                    .map_err(|e| LeafError::internal(format!("comparing sort keys: {e}")))
            })
            .collect::<Result<Vec<_>>>()?;
        for row in 1..n {
            let mut ordering = Ordering::Equal;
            for cmp in &comparators {
                ordering = cmp(row - 1, row);
                if ordering != Ordering::Equal {
                    break;
                }
            }
            if ordering == Ordering::Greater {
                return Err(corrupt(format!(
                    "{what}: row {} is ordered before the row preceding it (the run's declared \
                     order)",
                    self.rows + row as u64
                )));
            }
        }
        self.remember(batch)?;
        self.rows = self.rows.saturating_add(n as u64);
        Ok(())
    }

    /// Checks that `part` (already checked within itself) starts at or after the last row seen,
    /// and remembers its last row: the order across a run's parts, in sequence.
    pub fn follow(&mut self, part: &DecodedRun, what: &str) -> Result<()> {
        let (Some(first), Some(last)) = (part.batches.first(), part.batches.last()) else {
            return Ok(());
        };
        if let Some(previous) = &self.last {
            if self.compare_last(previous, first, 0)? == Ordering::Greater {
                return Err(corrupt(format!(
                    "{what} starts before the end of the part preceding it in the run (the \
                     run's declared order)"
                )));
            }
        }
        self.remember(last)?;
        self.rows = self.rows.saturating_add(part.rows);
        Ok(())
    }

    fn remember(&mut self, batch: &RecordBatch) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        // A one-row copy of the key columns only: never a view that would keep the whole part
        // alive, never the row's other (possibly wide) columns.
        let index = UInt32Array::from(vec![(n - 1) as u32]);
        let keys = self
            .keys
            .iter()
            .map(|(column, _)| arrow_select::take::take(batch.column(*column), &index, None))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        self.last = Some(keys);
        Ok(())
    }

    /// The retained key columns' Arrow memory (what the checker holds).
    pub fn held_bytes(&self) -> u64 {
        self.last.as_ref().map_or(0, |keys| {
            keys.iter()
                .map(|key| key.get_array_memory_size() as u64)
                .sum()
        })
    }
}

fn check_schema(
    schema: &SchemaRef,
    expected: Option<&SortedRunSpecV3>,
) -> Result<SortedRunHeaderV1> {
    let metadata = schema.metadata();
    let text = match (metadata.len(), metadata.get(SORTED_RUN_HEADER_KEY)) {
        (1, Some(text)) => text,
        _ => {
            return Err(corrupt(format!(
                "the schema metadata is not exactly the {SORTED_RUN_HEADER_KEY} header"
            )))
        }
    };
    let header = SortedRunHeaderV1::from_json(text).map_err(corrupt)?;
    if let Some(expected) = expected {
        if header.spec != *expected {
            return Err(corrupt(format!(
                "schema fingerprint {} is not the expected {}",
                header.schema_fingerprint,
                expected.fingerprint()
            )));
        }
    }
    let want = run_schema(&header.spec);
    let same = schema.fields().len() == want.fields().len()
        && schema.fields().iter().zip(want.fields()).all(|(a, b)| {
            a.name() == b.name()
                && a.data_type() == b.data_type()
                && a.is_nullable() == b.is_nullable()
                && a.metadata().is_empty()
        });
    if !same {
        return Err(corrupt("the stream schema is not the header spec's fields"));
    }
    Ok(header)
}

fn header_schema(header: &SortedRunHeaderV1) -> Schema {
    Schema::new_with_metadata(
        run_schema(&header.spec).fields().clone(),
        std::collections::HashMap::from([(SORTED_RUN_HEADER_KEY.to_string(), header.to_json())]),
    )
}

/// Decodes and verifies one sorted-run part: the shared framing and canonical form, the header
/// (with `expected`, exactly that spec), and **every row in the declared order** (each row at or
/// after the one before it). Every failure is a typed `Corrupt`.
pub fn decode_run_part(bytes: &Bytes, expected: Option<&SortedRunSpecV3>) -> Result<DecodedRun> {
    let mut order: Option<RunOrder> = None;
    let (header, batches, rows) = decode_stream(
        bytes,
        PART,
        |schema| check_schema(schema, expected),
        |h: &SortedRunHeaderV1, batch, _| {
            if order.is_none() {
                order = Some(RunOrder::new(&h.spec)?);
            }
            match order.as_mut() {
                Some(order) => order.check(batch, "the part"),
                None => Ok(()),
            }
        },
        header_schema,
    )?;
    Ok(DecodedRun {
        header,
        batches,
        rows,
    })
}

/// Encodes `batches` (already in order, in the run schema) as one part exactly as the sink's
/// encoder does. For tests and fixtures; executors encode through [`super::encoder::Encoder`].
pub fn encode_run_part(spec: &SortedRunSpecV3, batches: &[RecordBatch]) -> Result<Bytes> {
    let schema = header_schema(&SortedRunHeaderV1::new(spec, 0));
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &schema)?;
    for batch in batches {
        writer.write(&canonical_batch(batch)?)?;
    }
    writer.finish()?;
    Ok(Bytes::from(writer.into_inner()?))
}

/// Reads and checks only a part's header (its schema message), without its rows.
pub fn inspect_run_header(bytes: &[u8]) -> Result<SortedRunHeaderV1> {
    check_schema(&schema_message(bytes, PART)?, None)
}

/// The part inspector of a reader that decodes every part fully itself (a merge): it checks the
/// header against the manifest entry's partition and returns the declared fingerprint;
/// [`decode_run_part`] then checks every row and the reader the row count and the run's order.
#[derive(Debug, Default, Clone, Copy)]
pub struct SortedRunHeaderInspector;

impl PartInspector for SortedRunHeaderInspector {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        if codec != PartCodecV3::SortedRunV1 {
            return Err(format!("{codec:?} parts are not sorted-run parts"));
        }
        inspect_run_header(bytes)
            .map(|h| h.schema_fingerprint)
            .map_err(|e| e.message)
    }

    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        let fingerprint = self.schema_fingerprint(entry.codec, bytes)?;
        if entry.partition != 0 {
            return Err(format!(
                "a sorted-run part is partition 0, its entry {}",
                entry.partition
            ));
        }
        Ok(fingerprint)
    }
}

/// The consumer's part inspector for sorted-run parts (acceptance): decodes and verifies the
/// whole part ([`decode_run_part`]: header, schema, every row's order), then checks it against
/// its manifest entry (partition 0, rows) and returns its declared fingerprint. The order across
/// a run's parts is checked by the run's reader.
#[derive(Debug, Default, Clone, Copy)]
pub struct SortedRunPartInspector;

impl PartInspector for SortedRunPartInspector {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        if codec != PartCodecV3::SortedRunV1 {
            return Err(format!("{codec:?} parts are not sorted-run parts"));
        }
        decode_run_part(&Bytes::copy_from_slice(bytes), None)
            .map(|p| p.header.schema_fingerprint)
            .map_err(|e| e.message)
    }

    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        if entry.codec != PartCodecV3::SortedRunV1 {
            return Err(format!("{:?} parts are not sorted-run parts", entry.codec));
        }
        let part = decode_run_part(&Bytes::copy_from_slice(bytes), None).map_err(|e| e.message)?;
        if entry.partition != 0 {
            return Err(format!(
                "a sorted-run part is partition 0, its entry {}",
                entry.partition
            ));
        }
        if part.rows != entry.rows {
            return Err(format!(
                "the part holds {} rows, its entry records {}",
                part.rows, entry.rows
            ));
        }
        Ok(part.header.schema_fingerprint)
    }
}
