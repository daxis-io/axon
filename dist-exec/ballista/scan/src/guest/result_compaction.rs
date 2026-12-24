use std::ops::Range;

use arrow::array::{
    Array, ArrayData, BinaryViewArray, ByteView, DictionaryArray, MAX_INLINE_VIEW_LEN,
    MutableArrayData, OffsetSizeTrait, PrimitiveArray, RecordBatch, StringViewArray, make_array,
};
use arrow::buffer::Buffer;
use arrow::datatypes::{ArrowDictionaryKeyType, ArrowNativeType, DataType, UnionMode};
use arrow::downcast_dictionary_array;
use arrow::error::ArrowError;
use arrow_select::dictionary::garbage_collect_any_dictionary;

use crate::MAX_PART_BYTES;

enum CompactionError {
    Full,
    Encoding,
}

impl From<ArrowError> for CompactionError {
    fn from(_: ArrowError) -> Self {
        Self::Encoding
    }
}

type Result<T> = std::result::Result<T, CompactionError>;

pub(super) fn applies(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View | DataType::BinaryView | DataType::Dictionary(..) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => applies(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| applies(field.data_type())),
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| applies(field.data_type())),
        _ => false,
    }
}

pub(super) fn batch(batch: &RecordBatch) -> super::gate::Result<Option<RecordBatch>> {
    let columns = batch
        .columns()
        .iter()
        .map(|array| {
            if applies(array.data_type()) {
                let rows = Rows::new(std::iter::once(0..array.len()));
                Ok(make_array(select(&array.to_data(), &rows)?))
            } else {
                Ok(array.clone())
            }
        })
        .collect::<Result<Vec<_>>>();
    match columns {
        Ok(columns) => RecordBatch::try_new(batch.schema(), columns)
            .map(Some)
            .map_err(|_| "guest_result_encoding"),
        Err(CompactionError::Full) => Ok(None),
        Err(CompactionError::Encoding) => Err("guest_result_encoding"),
    }
}

// Keep shared child slots shared, including overlapping ListView ranges.
struct Rows {
    ranges: Vec<(Range<usize>, usize)>,
    len: usize,
}

impl Rows {
    fn new(ranges: impl IntoIterator<Item = Range<usize>>) -> Self {
        let mut ranges: Vec<_> = ranges
            .into_iter()
            .filter(|range| !range.is_empty())
            .collect();
        ranges.sort_unstable_by_key(|range| range.start);
        let mut merged: Vec<(Range<usize>, usize)> = Vec::new();
        let mut len = 0;
        for range in ranges {
            if let Some((last, base)) = merged.last_mut()
                && range.start <= last.end
            {
                last.end = last.end.max(range.end);
                len = *base + last.len();
            } else {
                let count = range.len();
                merged.push((range, len));
                len += count;
            }
        }
        Self {
            ranges: merged,
            len,
        }
    }

    fn contiguous(&self) -> Option<usize> {
        match self.ranges.as_slice() {
            [] => Some(0),
            [(range, _)] => Some(range.start),
            _ => None,
        }
    }

    fn indices(&self) -> impl Iterator<Item = usize> + '_ {
        self.ranges.iter().flat_map(|(range, _)| range.clone())
    }

    fn remap(&self, index: usize) -> usize {
        let range = self
            .ranges
            .partition_point(|(range, _)| range.start <= index)
            - 1;
        let (range, base) = &self.ranges[range];
        base + (index - range.start)
    }
}

fn select(data: &ArrayData, rows: &Rows) -> Result<ArrayData> {
    if matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView) {
        return select_view(data, rows);
    }
    let mut builder = ArrayData::builder(data.data_type().clone())
        .len(rows.len)
        .nulls(
            data.nulls()
                .map(|nulls| rows.indices().map(|i| nulls.is_valid(i)).collect()),
        );
    match data.data_type() {
        DataType::Dictionary(..) => {
            let array = make_array(data.clone());
            let array = array.as_ref();
            return downcast_dictionary_array! {
                array => select_dictionary(array, rows),
                _ => unreachable!("dictionary type")
            };
        }
        DataType::List(_) | DataType::Map(..) => {
            let (buffers, child) = list::<i32>(data, rows, false)?;
            builder = builder.buffers(buffers).add_child_data(child);
        }
        DataType::LargeList(_) => {
            let (buffers, child) = list::<i64>(data, rows, false)?;
            builder = builder.buffers(buffers).add_child_data(child);
        }
        DataType::ListView(_) => {
            let (buffers, child) = list::<i32>(data, rows, true)?;
            builder = builder.buffers(buffers).add_child_data(child);
        }
        DataType::LargeListView(_) => {
            let (buffers, child) = list::<i64>(data, rows, true)?;
            builder = builder.buffers(buffers).add_child_data(child);
        }
        DataType::Union(fields, UnionMode::Dense) => {
            let types = data.buffer::<i8>(0);
            let offsets = data.buffer::<i32>(1);
            let mut new_offsets = vec![0; rows.len];
            let mut children = Vec::with_capacity(fields.len());
            for ((id, _), child) in fields.iter().zip(data.child_data()) {
                let indices = || {
                    rows.indices()
                        .enumerate()
                        .filter(|&(_, row)| types[row] == id)
                        .map(|(i, row)| (i, offsets[row] as usize))
                };
                let chosen = Rows::new(indices().map(|(_, index)| index..index + 1));
                for (i, index) in indices() {
                    new_offsets[i] = chosen.remap(index) as i32;
                }
                children.push(select(child, &chosen)?);
            }
            let types: Buffer = rows.indices().map(|i| types[i]).collect();
            builder = builder
                .add_buffer(types)
                .add_buffer(Buffer::from_vec(new_offsets))
                .child_data(children);
        }
        DataType::RunEndEncoded(ends, _) => {
            let children = match ends.data_type() {
                DataType::Int16 => runs::<i16>(data, rows)?,
                DataType::Int32 => runs::<i32>(data, rows)?,
                DataType::Int64 => runs::<i64>(data, rows)?,
                _ => return Err(CompactionError::Encoding),
            };
            builder = builder.child_data(children);
        }
        DataType::Struct(_)
        | DataType::FixedSizeList(..)
        | DataType::Union(_, UnionMode::Sparse) => {
            let stride = match data.data_type() {
                DataType::FixedSizeList(_, size) => *size as usize,
                _ => 1,
            };
            let child_rows = Rows::new(rows.ranges.iter().map(|(range, _)| {
                ((data.offset() + range.start) * stride)..((data.offset() + range.end) * stride)
            }));
            for child in data.child_data() {
                builder = builder.add_child_data(select(child, &child_rows)?);
            }
            if matches!(data.data_type(), DataType::Union(..)) {
                let types = data.buffer::<i8>(0);
                builder = builder.add_buffer(rows.indices().map(|i| types[i]).collect::<Buffer>());
            }
        }
        _ => {
            if let Some(offset) = rows.contiguous() {
                return Ok(data.slice(offset, rows.len));
            }
            let mut selected = MutableArrayData::try_new(vec![data], false, rows.len)?;
            for (range, _) in &rows.ranges {
                selected.try_extend(0, range.start, range.end)?;
            }
            return Ok(selected.freeze());
        }
    }
    Ok(builder.build()?)
}

fn select_dictionary<K: ArrowDictionaryKeyType>(
    dictionary: &DictionaryArray<K>,
    rows: &Rows,
) -> Result<ArrayData> {
    let values = dictionary.values();
    // Arrow's remap scales with the whole dictionary, and its filter can retain
    // shared child storage. Use it for dense selections of flat values.
    if let Some(offset) = rows.contiguous()
        && values.len() <= rows.len
        && (values.data_type().primitive_width().is_some()
            || matches!(
                values.data_type(),
                DataType::Null
                    | DataType::Boolean
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::FixedSizeBinary(_)
            ))
    {
        return Ok(garbage_collect_any_dictionary(&dictionary.slice(offset, rows.len))?.to_data());
    }

    let values_used = Rows::new(
        rows.indices()
            .filter_map(|i| dictionary.key(i))
            .map(|index| index..index + 1),
    );
    let keys: PrimitiveArray<K> = rows
        .indices()
        .map(|i| {
            dictionary
                .key(i)
                .map(|key| K::Native::usize_as(values_used.remap(key)))
        })
        .collect();
    let values = select(&values.to_data(), &values_used)?;
    Ok(DictionaryArray::try_new(keys, make_array(values))?.into_data())
}

fn list<O: OffsetSizeTrait>(
    data: &ArrayData,
    rows: &Rows,
    view: bool,
) -> Result<(Vec<Buffer>, ArrayData)> {
    let offsets = data.buffer::<O>(0);
    let sizes = view.then(|| data.buffer::<O>(1));
    let spans = || {
        rows.indices().map(|i| {
            let start = offsets[i].as_usize();
            let end = if data.is_null(i) {
                start
            } else if let Some(sizes) = sizes {
                start + sizes[i].as_usize()
            } else {
                offsets[i + 1].as_usize()
            };
            start..end
        })
    };
    let chosen = Rows::new(spans());
    let buffers = if view {
        let offsets: Buffer = spans()
            .map(|range| {
                O::usize_as(if range.is_empty() {
                    0
                } else {
                    chosen.remap(range.start)
                })
            })
            .collect();
        let sizes: Buffer = spans().map(|range| O::usize_as(range.len())).collect();
        vec![offsets, sizes]
    } else {
        let mut end = 0;
        let offsets: Buffer = std::iter::once(O::usize_as(0))
            .chain(spans().map(|range| {
                end += range.len();
                O::usize_as(end)
            }))
            .collect();
        vec![offsets]
    };
    Ok((buffers, select(&data.child_data()[0], &chosen)?))
}

fn runs<O: ArrowNativeType>(data: &ArrayData, rows: &Rows) -> Result<Vec<ArrayData>> {
    let ends = &data.child_data()[0];
    let values = ends.buffer::<O>(0);
    let mut new_ends = Vec::new();
    let mut slots = Vec::new();
    let mut count = 0;
    for (range, _) in &rows.ranges {
        let mut start = range.start + data.offset();
        let end = range.end + data.offset();
        let mut slot = values.partition_point(|value| value.as_usize() <= start);
        while start < end {
            let stop = end.min(values[slot].as_usize());
            count += stop - start;
            if slots.last() == Some(&slot) {
                *new_ends.last_mut().expect("selected run has an end") = O::usize_as(count);
            } else {
                slots.push(slot);
                new_ends.push(O::usize_as(count));
            }
            start = stop;
            slot += 1;
        }
    }
    let chosen = Rows::new(slots.into_iter().map(|slot| slot..slot + 1));
    Ok(vec![
        ArrayData::builder(ends.data_type().clone())
            .len(new_ends.len())
            .add_buffer(Buffer::from_vec(new_ends))
            .build()?,
        select(&data.child_data()[1], &chosen)?,
    ])
}

fn select_view(data: &ArrayData, rows: &Rows) -> Result<ArrayData> {
    let source = data.buffer::<u128>(0);
    let mut views = vec![0; rows.len];
    let mut references = Vec::new();
    let mut gc_safe = true;
    for (i, row) in rows.indices().enumerate() {
        let raw = source[row];
        if data.is_null(row) {
            // Arrow's gc also copies the bytes referenced by null views.
            gc_safe &= raw as u32 <= MAX_INLINE_VIEW_LEN;
            continue;
        }
        if raw as u32 <= MAX_INLINE_VIEW_LEN {
            views[i] = raw;
        } else {
            let view = ByteView::from(raw);
            let buffer = &data.buffers()[view.buffer_index as usize + 1];
            let start = view.offset as usize;
            let bytes = &buffer[start..start + view.length as usize];
            references.push((i, view, bytes));
        }
    }

    references.sort_unstable_by_key(|(_, _, bytes)| bytes.as_ptr() as usize);
    // Arrow copies each view independently. Use it when the copied ranges
    // are disjoint and their total size is within one part.
    if gc_safe
        && let Some(offset) = rows.contiguous()
        && references.windows(2).all(|pair| {
            let left = pair[0].2;
            left.as_ptr() as usize + left.len() <= pair[1].2.as_ptr() as usize
        })
    {
        if references
            .iter()
            .map(|(_, _, bytes)| bytes.len())
            .sum::<usize>()
            > MAX_PART_BYTES
        {
            return Err(CompactionError::Full);
        }
        let slice = data.slice(offset, rows.len);
        return Ok(match slice.data_type() {
            DataType::Utf8View => StringViewArray::from(slice).gc().into_data(),
            DataType::BinaryView => BinaryViewArray::from(slice).gc().into_data(),
            _ => unreachable!("view type"),
        });
    }

    // Keep overlapping or repeated references shared in the compact buffer.
    let mut packed = Vec::new();
    let mut end = 0usize;
    for (i, view, bytes) in references {
        let start = bytes.as_ptr() as usize;
        let overlap = end.saturating_sub(start);
        let offset = packed.len() - overlap;
        if overlap < bytes.len() {
            let tail = &bytes[overlap..];
            if tail.len() > MAX_PART_BYTES - packed.len() {
                return Err(CompactionError::Full);
            }
            packed.extend_from_slice(tail);
            end = start + bytes.len();
        }
        views[i] = view
            .with_buffer_index(0)
            .with_offset(offset as u32)
            .as_u128();
    }

    let mut buffers = vec![Buffer::from_vec(views)];
    if !packed.is_empty() {
        buffers.push(Buffer::from_vec(packed));
    }
    let nulls = data
        .nulls()
        .map(|nulls| rows.indices().map(|i| nulls.is_valid(i)).collect());
    Ok(ArrayData::builder(data.data_type().clone())
        .len(rows.len)
        .nulls(nulls)
        .buffers(buffers)
        .build()?)
}
