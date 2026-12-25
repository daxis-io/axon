use arrow::array::{
    Array, ArrayData, BinaryViewArray, GenericByteViewArray, MAX_INLINE_VIEW_LEN, RecordBatch,
    StringViewArray, make_array,
};
use arrow::buffer::Buffer;
use arrow::datatypes::{ArrowNativeType, ByteViewType, DataType, Schema};
use arrow::error::ArrowError;

use crate::MAX_PART_BYTES;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Split {
    Rows,
    Views,
    Unsupported,
}

pub(super) fn split_kind(schema: &Schema) -> Split {
    let mut kind = Split::Rows;
    for field in schema.flattened_fields() {
        match field.data_type() {
            DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Union(..)
            | DataType::RunEndEncoded(..) => return Split::Unsupported,
            DataType::Utf8View | DataType::BinaryView => kind = Split::Views,
            _ => {}
        }
    }
    kind
}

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

pub(super) fn batch(batch: &RecordBatch) -> super::gate::Result<Option<RecordBatch>> {
    let columns = batch
        .columns()
        .iter()
        .map(|column| compact(column.to_data()).map(make_array))
        .collect::<Result<Vec<_>>>();
    match columns {
        Ok(columns) => RecordBatch::try_new(batch.schema(), columns)
            .map(Some)
            .map_err(|_| "guest_result_encoding"),
        Err(CompactionError::Full) => Ok(None),
        Err(CompactionError::Encoding) => Err("guest_result_encoding"),
    }
}

fn compact(data: ArrayData) -> Result<ArrayData> {
    let children = match data.data_type() {
        DataType::Utf8View => return gc(StringViewArray::from(data)),
        DataType::BinaryView => return gc(BinaryViewArray::from(data)),
        DataType::List(_) | DataType::Map(..) => return trim_list::<i32>(data),
        DataType::LargeList(_) => return trim_list::<i64>(data),
        DataType::Struct(_) => data
            .child_data()
            .iter()
            .map(|child| compact(child.slice(data.offset(), data.len())))
            .collect::<Result<Vec<_>>>()?,
        DataType::FixedSizeList(_, width) => {
            let width = *width as usize;
            vec![compact(
                data.child_data()[0].slice(data.offset() * width, data.len() * width),
            )?]
        }
        _ => return Ok(data),
    };
    Ok(data.into_builder().offset(0).child_data(children).build()?)
}

fn trim_list<O: ArrowNativeType>(data: ArrayData) -> Result<ArrayData> {
    let offsets = &data.buffer::<O>(0)[..=data.len()];
    let first = offsets[0].as_usize();
    let end = offsets[data.len()].as_usize();
    let child = compact(data.child_data()[0].slice(first, end - first))?;
    let offsets: Buffer = offsets
        .iter()
        .map(|offset| O::usize_as(offset.as_usize() - first))
        .collect();
    Ok(data
        .into_builder()
        .offset(0)
        .buffers(vec![offsets])
        .child_data(vec![child])
        .build()?)
}

fn gc<T: ByteViewType>(mut array: GenericByteViewArray<T>) -> Result<ArrayData> {
    if let Some(nulls) = array.nulls()
        && (0..array.len())
            .any(|i| nulls.is_null(i) && array.views()[i] as u32 > MAX_INLINE_VIEW_LEN)
    {
        // Arrow GC counts and copies references even in null slots.
        let views: Vec<_> = array
            .views()
            .iter()
            .enumerate()
            .map(|(i, &view)| if nulls.is_null(i) { 0 } else { view })
            .collect();
        array = GenericByteViewArray::try_new(
            views.into(),
            array.data_buffers().clone(),
            Some(nulls.clone()),
        )?;
    }
    if array.total_buffer_bytes_used() > MAX_PART_BYTES {
        return Err(CompactionError::Full);
    }
    Ok(array.gc().into_data())
}
