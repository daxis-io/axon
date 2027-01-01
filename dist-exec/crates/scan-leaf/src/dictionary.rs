//! Admission of what a scan's logical reconstruction allocates, before it allocates it.
//!
//! Two things a decoded row group grows into are invisible in its physical size:
//!
//! - **dictionary-encoded strings and binaries**, which a plain decode expands inside the
//!   Parquet reader (a 4 KiB value repeated 8,192 times is 32 MiB from a few KiB of pages);
//! - **literal columns** (Delta partition values, missing columns, row indices), which are
//!   absent from the file and rebuilt once per row.
//!
//! For every sink, byte-array leaves whose column chunk has a dictionary page are decoded as
//! Arrow dictionaries ([`dictionary_hint`]), so the expansion happens here ([`expand`]) and its
//! exact size ([`expanded_bytes`]) is known from the keys first. Literal widths are exact per row
//! ([`reconstruction_row_bytes`]). The scan admits each row range of a decoded batch against
//! `max_buffered_bytes` before reconstructing it, splitting a batch whose reconstruction would
//! exceed the per-batch allowance into smaller ranges ([`Ranges`]).
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::ArrowDictionaryKeyType;
use arrow_array::{downcast_dictionary_array, Array, ArrayRef, RecordBatch};
use arrow_buffer::ArrowNativeType;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use delta_kernel::expressions::Scalar;

use crate::error::{LeafError, Result};
use crate::plan::Source;

/// Bytes counted per row of a dictionary column besides its expanded values: keys, offsets and
/// validity.
const DICTIONARY_ROW_BYTES: u64 = 16;
/// Padding of the (at most three) buffers an expanded array allocates.
const ARRAY_PADDING_BYTES: u64 = 3 * 64;

/// The file schema with every byte-array leaf under `roots` whose column chunk has a dictionary
/// page (`dictionary(leaf)`, by Parquet leaf index) typed as an `Int32` dictionary of its plain
/// type, with the hinted leaves; `None` when no leaf qualifies (or the schema's leaves do not
/// line up with the file's `leaves`, which then decode plain as before).
pub(crate) fn dictionary_hint(
    schema: &Schema,
    roots: &[usize],
    leaves: usize,
    dictionary: &dyn Fn(usize) -> bool,
) -> Option<(SchemaRef, Vec<usize>)> {
    let mut leaf = 0;
    let mut hinted = Vec::new();
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let wanted = roots.contains(&i);
            let data_type = hint(f.data_type(), wanted, &mut leaf, &mut hinted, dictionary);
            f.as_ref().clone().with_data_type(data_type)
        })
        .collect();
    (!hinted.is_empty() && leaf == leaves).then(|| {
        (
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            hinted,
        )
    })
}

fn hint(
    data_type: &DataType,
    wanted: bool,
    leaf: &mut usize,
    hinted: &mut Vec<usize>,
    dictionary: &dyn Fn(usize) -> bool,
) -> DataType {
    let child = |f: &Arc<Field>, leaf: &mut usize, hinted: &mut Vec<usize>| {
        Arc::new(f.as_ref().clone().with_data_type(hint(
            f.data_type(),
            wanted,
            leaf,
            hinted,
            dictionary,
        )))
    };
    match data_type {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| child(f, leaf, hinted))
                .collect::<Vec<_>>()
                .into(),
        ),
        DataType::List(f) => DataType::List(child(f, leaf, hinted)),
        DataType::LargeList(f) => DataType::LargeList(child(f, leaf, hinted)),
        DataType::Map(f, sorted) => DataType::Map(child(f, leaf, hinted), *sorted),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
            let this = *leaf;
            *leaf += 1;
            if wanted && dictionary(this) {
                hinted.push(this);
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(data_type.clone()))
            } else {
                data_type.clone()
            }
        }
        other => {
            *leaf += 1;
            other.clone()
        }
    }
}

/// Reserve the declared variable-width working set *before* Parquet can
/// decompress a page. Without a page index a single value may occupy the
/// entire chunk, regardless of the requested batch size. Charge the decoded
/// page and Arrow values separately, plus offsets/keys and validity. Compact
/// dictionaries stay compact here. Their expansion is admitted per range
/// (or as a possible mixed-page spill) by the caller.
pub(crate) fn decode_reserve(
    group: &parquet::file::metadata::RowGroupMetaData,
    mask: &parquet::arrow::ProjectionMask,
    hinted: &[usize],
) -> Result<u64> {
    use parquet::basic::{Encoding, Type};
    let mut bytes = 0u64;
    for (leaf, chunk) in group.columns().iter().enumerate() {
        if !mask.leaf_included(leaf)
            || !matches!(
                chunk.column_type(),
                Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY
            )
        {
            continue;
        }
        let overflow = || LeafError::limit("Parquet decode reservation overflow");
        let page = u64::try_from(chunk.uncompressed_size())
            .map_err(|_| LeafError::corrupt("negative Parquet column size"))?;
        let count = u64::try_from(chunk.num_values())
            .map_err(|_| LeafError::corrupt("negative Parquet value count"))?;
        let values = if chunk.column_type() == Type::FIXED_LEN_BYTE_ARRAY {
            let width = u64::try_from(chunk.column_descr().type_length())
                .map_err(|_| LeafError::corrupt("invalid fixed byte array width"))?;
            count.checked_mul(width).ok_or_else(overflow)?
        } else if chunk.encodings().any(|e| e == Encoding::DELTA_BYTE_ARRAY)
            || (!hinted.contains(&leaf)
                && (chunk.dictionary_page_offset().is_some()
                    || chunk.encodings().any(|e| {
                        matches!(e, Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY)
                    })))
        {
            // Prefix compression and implicit dictionary expansion can exceed
            // the uncompressed page length. Older writers can omit this bound.
            let size = chunk.unencoded_byte_array_data_bytes().ok_or_else(|| {
                LeafError::unsupported("missing decoded size for encoded Parquet byte array")
            })?;
            u64::try_from(size).map_err(|_| LeafError::corrupt("negative decoded column size"))?
        } else {
            page
        };
        bytes = bytes
            .checked_add(page)
            .and_then(|n| n.checked_add(values))
            .and_then(|n| n.checked_add(count.checked_mul(9)?))
            .and_then(|n| n.checked_add(8))
            .ok_or_else(overflow)?;
    }
    Ok(bytes)
}

/// True when `data_type` holds a dictionary anywhere.
pub(crate) fn has_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, _) => true,
        DataType::Struct(fields) => fields.iter().any(|f| has_dictionary(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
            has_dictionary(f.data_type())
        }
        _ => false,
    }
}

/// Exactly what expanding every dictionary in `array` to its plain type allocates (values,
/// offsets and validity, with buffer padding); 0 without dictionaries. Read from the keys
/// without allocating.
pub(crate) fn expanded_bytes(array: &dyn Array) -> u64 {
    match array.data_type() {
        DataType::Dictionary(_, _) => dictionary_bytes(array),
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .map(|c| expanded_bytes(c.as_ref()))
            .sum(),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let (start, end) = (offsets[0] as usize, offsets[list.len()] as usize);
            expanded_bytes(list.values().slice(start, end - start).as_ref())
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = list.value_offsets();
            let (start, end) = (offsets[0] as usize, offsets[list.len()] as usize);
            expanded_bytes(list.values().slice(start, end - start).as_ref())
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let (start, end) = (offsets[0] as usize, offsets[map.len()] as usize);
            let entries: &dyn Array = map.entries();
            expanded_bytes(entries.slice(start, end - start).as_ref())
        }
        _ => 0,
    }
}

fn dictionary_bytes(array: &dyn Array) -> u64 {
    fn sum<K: ArrowDictionaryKeyType>(
        keys: &arrow_array::PrimitiveArray<K>,
        width: &dyn Fn(usize) -> u64,
    ) -> u64 {
        keys.values()
            .iter()
            .enumerate()
            .filter(|(i, _)| keys.is_valid(*i))
            .map(|(_, k)| width(k.as_usize()))
            .sum()
    }
    let len = array.len() as u64;
    let validity = len.div_ceil(8) + ARRAY_PADDING_BYTES;
    downcast_dictionary_array!(
        array => {
            let values = array.values();
            let keys = array.keys();
            match values.data_type() {
                DataType::Utf8 => {
                    let o = values.as_string::<i32>().value_offsets();
                    sum(keys, &|k| (o[k + 1] - o[k]) as u64) + (len + 1) * 4 + validity
                }
                DataType::LargeUtf8 => {
                    let o = values.as_string::<i64>().value_offsets();
                    sum(keys, &|k| (o[k + 1] - o[k]) as u64) + (len + 1) * 8 + validity
                }
                DataType::Binary => {
                    let o = values.as_binary::<i32>().value_offsets();
                    sum(keys, &|k| (o[k + 1] - o[k]) as u64) + (len + 1) * 4 + validity
                }
                DataType::LargeBinary => {
                    let o = values.as_binary::<i64>().value_offsets();
                    sum(keys, &|k| (o[k + 1] - o[k]) as u64) + (len + 1) * 8 + validity
                }
                other => {
                    // Fixed-width values: one value a row (nested dictionary values do not
                    // occur in decoded Parquet).
                    let width = other.primitive_width().unwrap_or(16) as u64;
                    len * width + validity + expanded_bytes(values.as_ref())
                }
            }
        },
        _ => 0
    )
}

/// `array` with its dictionaries expanded to `plain` (its type without the hint); unchanged
/// when it already is. Callers admit [`expanded_bytes`] first.
pub(crate) fn expand(array: ArrayRef, plain: &DataType) -> Result<ArrayRef> {
    if array.data_type() == plain {
        return Ok(array);
    }
    arrow_cast::cast(&array, plain)
        .map_err(|e| LeafError::corrupt(format!("expanding a dictionary column: {e}")))
}

/// The bytes rebuilding one row of a file allocates beyond its decoded columns: every literal
/// (partition values and other constants, at their exact width), every column missing from the
/// file (`missing`: its all-null array, nested children included) and the row index.
pub(crate) fn reconstruction_row_bytes(
    sources: &[Source],
    missing: &[DataType],
    row_index: bool,
) -> u64 {
    sources.iter().map(source_row_bytes).sum::<u64>()
        + missing.iter().map(null_row_bytes).sum::<u64>()
        + if row_index { 8 } else { 0 }
}

/// The bytes one element of an all-null array of `data_type` takes (`new_null_array`: zeroed
/// values or offsets, validity, and every struct child), padding aside.
pub(crate) fn null_row_bytes(data_type: &DataType) -> u64 {
    1 + match data_type {
        DataType::Null => 0,
        DataType::Struct(fields) => fields.iter().map(|f| null_row_bytes(f.data_type())).sum(),
        DataType::Utf8 | DataType::Binary | DataType::List(_) | DataType::Map(_, _) => 4,
        DataType::LargeUtf8 | DataType::LargeBinary | DataType::LargeList(_) => 8,
        DataType::FixedSizeBinary(n) => u64::try_from(*n).unwrap_or(0),
        DataType::FixedSizeList(f, n) => {
            u64::try_from(*n).unwrap_or(0) * null_row_bytes(f.data_type())
        }
        DataType::Dictionary(key, _) => key.primitive_width().unwrap_or(8) as u64,
        other => other.primitive_width().unwrap_or(16) as u64,
    }
}

/// What `new_null_array(data_type, len)` allocates, padding included.
pub(crate) fn null_bytes(data_type: &DataType, len: u64) -> u64 {
    null_row_bytes(data_type)
        .saturating_mul(len)
        .saturating_add(ARRAY_PADDING_BYTES)
}

fn source_row_bytes(source: &Source) -> u64 {
    match source {
        Source::Physical(_) => 0,
        Source::Struct(children) => 1 + children.iter().map(source_row_bytes).sum::<u64>(),
        Source::Literal(scalar) => match scalar {
            // The value, its offset, and the builder's iteration of it.
            Scalar::String(v) => v.len() as u64 + 4,
            Scalar::Binary(v) => v.len() as u64 + 4,
            // `vec![v; n]` then its bitmap.
            Scalar::Boolean(_) | Scalar::Byte(_) => 1,
            Scalar::Short(_) => 2,
            Scalar::Integer(_) | Scalar::Float(_) | Scalar::Date(_) => 4,
            Scalar::Decimal(_) => 16,
            // Long, double, timestamps; nulls (zeroed values or offsets).
            _ => 8,
        },
    }
}

/// What reconstructing `rows` allocates: its dictionaries expanded, plus `row_bytes` a row.
pub(crate) fn reconstruction_bytes(rows: &RecordBatch, row_bytes: u64) -> u64 {
    rows.columns()
        .iter()
        .map(|c| expanded_bytes(c.as_ref()))
        .sum::<u64>()
        .saturating_add(row_bytes.saturating_mul(rows.num_rows() as u64))
}

/// The logical size of `rows` once reconstructed: plain columns' own memory, dictionary
/// columns expanded (the shared dictionary is not charged per range), and `row_bytes` a row.
pub(crate) fn logical_bytes(rows: &RecordBatch, row_bytes: u64) -> u64 {
    let n = rows.num_rows() as u64;
    rows.columns()
        .iter()
        .map(|c| {
            if has_dictionary(c.data_type()) {
                expanded_bytes(c.as_ref()).saturating_add(n * DICTIONARY_ROW_BYTES)
            } else {
                let data = c.to_data();
                data.get_slice_memory_size()
                    .unwrap_or_else(|_| c.get_array_memory_size()) as u64
            }
        })
        .sum::<u64>()
        .saturating_add(row_bytes.saturating_mul(n))
}

/// Row ranges of a decoded batch whose reconstruction (`cost`, e.g. [`logical_bytes`] plus
/// schema-evolution nulls) fits `allowance` bytes, produced lazily by halving, in row order; a
/// single row is a range whatever it costs (its admission then decides).
pub(crate) struct Ranges<'a> {
    batch: &'a RecordBatch,
    cost: &'a (dyn Fn(&RecordBatch) -> u64 + Sync),
    allowance: u64,
    stack: Vec<(usize, usize)>,
}

impl<'a> Ranges<'a> {
    pub(crate) fn new(
        batch: &'a RecordBatch,
        allowance: u64,
        cost: &'a (dyn Fn(&RecordBatch) -> u64 + Sync),
    ) -> Self {
        Self {
            batch,
            cost,
            allowance,
            stack: vec![(0, batch.num_rows())],
        }
    }
}

impl Iterator for Ranges<'_> {
    /// `(offset, rows)`.
    type Item = (usize, usize);

    fn next(&mut self) -> Option<(usize, usize)> {
        while let Some((start, len)) = self.stack.pop() {
            if len == 0 {
                continue;
            }
            if len > 1 && (self.cost)(&self.batch.slice(start, len)) > self.allowance {
                let half = len / 2;
                self.stack.push((start + half, len - half));
                self.stack.push((start, half));
                continue;
            }
            return Some((start, len));
        }
        None
    }
}

/// The longest value of a PLAIN-encoded byte-array dictionary page of `values` values, or
/// `None` when the page is malformed.
pub(crate) fn longest_plain_value(page: &[u8], values: u32) -> Option<u64> {
    let mut at = 0usize;
    let mut longest = 0u64;
    for _ in 0..values {
        let len = page.get(at..at.checked_add(4)?)?;
        let len = u32::from_le_bytes(len.try_into().ok()?) as usize;
        at = at.checked_add(4)?.checked_add(len)?;
        if at > page.len() {
            return None;
        }
        longest = longest.max(len as u64);
    }
    Some(longest)
}

/// The `uncompressed_page_size` a Parquet page header (Thrift compact protocol) declares:
/// field 1 (`type`) then field 2, both `i32`, as writers emit them. `None` when the header does
/// not start that way (callers then fall back to a conservative bound).
pub(crate) fn page_uncompressed_size(header: &[u8]) -> Option<u64> {
    let mut at = 0usize;
    let mut field = 0u8;
    while field < 2 {
        let byte = *header.get(at)?;
        at += 1;
        let (delta, kind) = (byte >> 4, byte & 0x0f);
        // A long-form field id (delta 0), a stop byte or a non-`i32` field: not a header this
        // reads.
        if delta == 0 || kind != 5 {
            return None;
        }
        field = field.checked_add(delta)?;
        let mut value = 0u64;
        let mut shift = 0u32;
        loop {
            let b = *header.get(at)?;
            at += 1;
            value |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                return None;
            }
        }
        if field == 2 {
            // Zigzag: a negative size is not a size.
            let size = (value >> 1) as i64 ^ -((value & 1) as i64);
            return u64::try_from(size).ok();
        }
    }
    None
}
