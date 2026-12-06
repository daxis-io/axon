//! Delta schema handling without the kernel's `arrow` feature (which does not build on wasm32):
//! Delta-to-Arrow types, column-mapping names and ids, physical-to-logical array conformance and
//! kernel `Scalar` literals.
use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, ListArray, MapArray,
    StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow_cast::cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType as ArrowType, Field, Fields, TimeUnit};
use axon_scan_task::ColumnMappingModeV1;
use delta_kernel::expressions::Scalar;
use delta_kernel::schema::{
    ColumnMetadataKey, DataType, MetadataValue, PrimitiveType, StructField, StructType,
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::error::{LeafError, Result};

pub(crate) const UTC: &str = "UTC";
const LIST_ITEM: &str = "element";
const MAP_ENTRIES: &str = "key_value";

/// Arrow type for a Delta type: timestamps are microseconds (UTC for `timestamp`, naive for
/// `timestamp_ntz`), lists use an `element` item, maps use `key_value{key, value}` entries.
pub(crate) fn arrow_type(dt: &DataType) -> Result<ArrowType> {
    Ok(match dt {
        DataType::Primitive(p) => match p {
            PrimitiveType::String => ArrowType::Utf8,
            PrimitiveType::Long => ArrowType::Int64,
            PrimitiveType::Integer => ArrowType::Int32,
            PrimitiveType::Short => ArrowType::Int16,
            PrimitiveType::Byte => ArrowType::Int8,
            PrimitiveType::Float => ArrowType::Float32,
            PrimitiveType::Double => ArrowType::Float64,
            PrimitiveType::Boolean => ArrowType::Boolean,
            PrimitiveType::Binary => ArrowType::Binary,
            PrimitiveType::Date => ArrowType::Date32,
            PrimitiveType::Timestamp => {
                ArrowType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
            }
            PrimitiveType::TimestampNtz => ArrowType::Timestamp(TimeUnit::Microsecond, None),
            PrimitiveType::Decimal(d) => ArrowType::Decimal128(d.precision(), d.scale() as i8),
            #[allow(unreachable_patterns)]
            other => return Err(LeafError::unsupported(format!("Delta type {other:?}"))),
        },
        DataType::Array(a) => ArrowType::List(Arc::new(Field::new(
            LIST_ITEM,
            arrow_type(a.element_type())?,
            a.contains_null(),
        ))),
        DataType::Struct(s) => ArrowType::Struct(arrow_fields(s)?),
        DataType::Map(m) => ArrowType::Map(
            Arc::new(Field::new(
                MAP_ENTRIES,
                ArrowType::Struct(Fields::from(vec![
                    Field::new("key", arrow_type(m.key_type())?, false),
                    Field::new(
                        "value",
                        arrow_type(m.value_type())?,
                        m.value_contains_null(),
                    ),
                ])),
                false,
            )),
            false,
        ),
        #[allow(unreachable_patterns)]
        other => return Err(LeafError::unsupported(format!("Delta type {other:?}"))),
    })
}

pub(crate) fn arrow_field(f: &StructField) -> Result<Field> {
    Ok(Field::new(
        f.name(),
        arrow_type(f.data_type())?,
        f.is_nullable(),
    ))
}

pub(crate) fn arrow_fields(s: &StructType) -> Result<Fields> {
    s.fields()
        .map(arrow_field)
        .collect::<Result<Vec<_>>>()
        .map(Fields::from)
}

/// The parquet name of a logical field (`delta.columnMapping.physicalName` under id/name mode).
pub(crate) fn physical_name(f: &StructField, mode: &ColumnMappingModeV1) -> String {
    if *mode != ColumnMappingModeV1::None {
        if let Some(MetadataValue::String(name)) =
            f.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName)
        {
            return name.clone();
        }
    }
    f.name().clone()
}

/// The parquet field id a physical-schema field carries (`parquet.field.id`, else
/// `delta.columnMapping.id`).
fn field_id(f: &StructField) -> Option<i64> {
    [
        ColumnMetadataKey::ParquetFieldId,
        ColumnMetadataKey::ColumnMappingId,
    ]
    .iter()
    .find_map(|k| match f.get_config_value(k) {
        Some(MetadataValue::Number(n)) => Some(*n),
        _ => None,
    })
}

fn arrow_field_id(f: &Field) -> Option<i64> {
    f.metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|v| v.parse().ok())
}

/// Finds the file column (among `fields`, one struct level) for a physical-schema field, by the
/// table's column-mapping mode and nothing else:
///
/// - `None`: the field's (logical) name. `Name`: its physical name (the physical-schema name).
/// - `Id`: its parquet field id only. Every file column at this level must carry a field id; a
///   file without them is `Corrupt` (Delta's column-mapping reader requirements: refuse such a
///   file rather than guess by name). A physical field without an id is `InvalidTask`.
///
/// `Ok(None)` means the file has no such column (it was added later): the caller null-fills it.
pub(crate) fn find_field(
    fields: &Fields,
    physical: &StructField,
    mode: &ColumnMappingModeV1,
) -> Result<Option<usize>> {
    match mode {
        ColumnMappingModeV1::None | ColumnMappingModeV1::Name => {
            Ok(fields.iter().position(|f| f.name() == physical.name()))
        }
        ColumnMappingModeV1::Id => {
            let id = field_id(physical).ok_or_else(|| {
                LeafError::invalid(format!(
                    "column mapping mode id: physical field {} has no field id",
                    physical.name()
                ))
            })?;
            if let Some(f) = fields.iter().find(|f| arrow_field_id(f).is_none()) {
                return Err(LeafError::corrupt(format!(
                    "column mapping mode id: file column {} has no parquet field id",
                    f.name()
                )));
            }
            Ok(fields.iter().position(|f| arrow_field_id(f) == Some(id)))
        }
    }
}

/// Id mode, file side: every field that column matching can consult — each root and,
/// recursively, every struct child (including structs inside lists and maps) — must carry a
/// parquet field id, else the file is `Corrupt`. List element and map key/value wrapper fields
/// are positional and exempt. Applied to every file regardless of projection, so `COUNT(*)`
/// cannot read an id-less file either (the coordinator rejects such files at plan time).
pub(crate) fn check_file_field_ids(fields: &Fields) -> Result<()> {
    for f in fields {
        if arrow_field_id(f).is_none() {
            return Err(LeafError::corrupt(format!(
                "column mapping mode id: file column {} has no parquet field id",
                f.name()
            )));
        }
        check_nested_file_ids(f.data_type())?;
    }
    Ok(())
}

fn check_nested_file_ids(t: &ArrowType) -> Result<()> {
    match t {
        ArrowType::Struct(fields) => check_file_field_ids(fields),
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::FixedSizeList(f, _) => {
            check_nested_file_ids(f.data_type())
        }
        ArrowType::Map(entries, _) => match entries.data_type() {
            ArrowType::Struct(kv) => kv
                .iter()
                .try_for_each(|f| check_nested_file_ids(f.data_type())),
            _ => Ok(()),
        },
        _ => Ok(()),
    }
}

/// Id mode, task side: every physical-schema field (recursively, except metadata columns) must
/// carry a field id, else the task is `InvalidTask`.
pub(crate) fn check_physical_field_ids(schema: &StructType) -> Result<()> {
    fn walk(t: &DataType) -> Result<()> {
        match t {
            DataType::Struct(s) => check_physical_field_ids(s),
            DataType::Array(a) => walk(a.element_type()),
            DataType::Map(m) => walk(m.key_type()).and_then(|_| walk(m.value_type())),
            _ => Ok(()),
        }
    }
    for f in schema.fields() {
        if f.is_metadata_column() {
            continue;
        }
        if field_id(f).is_none() {
            return Err(LeafError::invalid(format!(
                "column mapping mode id: physical field {} has no field id",
                f.name()
            )));
        }
        walk(f.data_type())?;
    }
    Ok(())
}

fn conform_error(from: &ArrowType, to: &ArrowType) -> LeafError {
    LeafError::unsupported(format!("cannot read parquet type {from} as {to}"))
}

/// Physical encodings that Arrow's checked cast converts without changing any value (it errors
/// instead): narrower-or-equal integer storage (e.g. a `byte` stored as unannotated INT32; never
/// widening), decimal storage width at the same precision and scale, and string/binary
/// encodings. Dictionaries are unpacked first, and timestamps go through
/// [`timestamp_to_micros`]. Type widening (int to long, float to double, decimal precision,
/// date to timestamp_ntz) is deliberately absent: `typeWidening` is not a supported reader
/// feature in Milestone 1. Date64 is absent because its cast to Date32 truncates.
fn castable(from: &ArrowType, to: &ArrowType) -> bool {
    use ArrowType::*;
    let width = |t: &ArrowType| t.primitive_width().unwrap_or(usize::MAX);
    match (from, to) {
        (f, t) if f.is_integer() && t.is_integer() => width(f) >= width(t),
        (Decimal32(p1, s1) | Decimal64(p1, s1), Decimal128(p2, s2)) => p1 == p2 && s1 == s2,
        (LargeUtf8 | Utf8View, Utf8) => true,
        (LargeBinary | BinaryView, Binary) => true,
        _ => false,
    }
}

/// Converts any timestamp unit to microseconds exactly, tagging the target zone (the stored
/// values are UTC instants or wall-clock values either way; only the unit changes). Seconds and
/// milliseconds scale up with overflow checks; nanoseconds divide only when every value is a
/// whole number of microseconds (`v % 1000 == 0`, negatives included). Anything else would
/// silently truncate (Arrow's cast truncates even when not `safe`), so it is `Corrupt`: the file
/// holds values a Delta `timestamp`/`timestamp_ntz` (microsecond precision) cannot represent.
pub(crate) fn timestamp_to_micros(
    array: &ArrayRef,
    unit: &TimeUnit,
    tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
    };
    use arrow_schema::ArrowError;
    let inexact = |what: String| ArrowError::ComputeError(what);
    let out: std::result::Result<TimestampMicrosecondArray, ArrowError> = match unit {
        TimeUnit::Microsecond => Ok(array
            .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
            .clone()),
        TimeUnit::Millisecond => array
            .as_primitive::<TimestampMillisecondType>()
            .try_unary(|v| {
                v.checked_mul(1_000)
                    .ok_or_else(|| inexact(format!("timestamp {v} ms overflows microseconds")))
            }),
        TimeUnit::Second => array.as_primitive::<TimestampSecondType>().try_unary(|v| {
            v.checked_mul(1_000_000)
                .ok_or_else(|| inexact(format!("timestamp {v} s overflows microseconds")))
        }),
        TimeUnit::Nanosecond => array
            .as_primitive::<TimestampNanosecondType>()
            .try_unary(|v| {
                if v % 1_000 == 0 {
                    Ok(v / 1_000)
                } else {
                    Err(inexact(format!(
                        "timestamp {v} ns is not a whole number of microseconds"
                    )))
                }
            }),
    };
    let out = out.map_err(|e| LeafError::corrupt(format!("timestamp column: {e}")))?;
    Ok(Arc::new(out.with_timezone_opt(tz)))
}

/// What [`conform`] allocates to null-fill the nested fields of `array` that are missing from
/// its file (schema evolution), counted without allocating: the same field matching, through
/// structs, list elements and map entries (each at its own element count).
pub(crate) fn missing_nested_bytes(
    array: &dyn Array,
    physical: &DataType,
    logical: &DataType,
    mode: &ColumnMappingModeV1,
) -> u64 {
    match (physical, logical) {
        (DataType::Struct(ps), DataType::Struct(ls)) => {
            let Some(sa) = array.as_any().downcast_ref::<StructArray>() else {
                return 0;
            };
            ps.fields()
                .zip(ls.fields())
                .map(|(pf, lf)| match find_field(sa.fields(), pf, mode) {
                    Ok(Some(i)) => missing_nested_bytes(
                        sa.column(i).as_ref(),
                        pf.data_type(),
                        lf.data_type(),
                        mode,
                    ),
                    Ok(None) if lf.is_nullable() => arrow_type(lf.data_type())
                        .map_or(0, |t| crate::dictionary::null_bytes(&t, sa.len() as u64)),
                    _ => 0,
                })
                .sum()
        }
        (DataType::Array(pa), DataType::Array(la)) => {
            let values = match array.data_type() {
                ArrowType::List(_) => {
                    let list = arrow_array::cast::AsArray::as_list::<i32>(array);
                    let o = list.value_offsets();
                    let (start, end) = (o[0] as usize, o[list.len()] as usize);
                    list.values().slice(start, end - start)
                }
                ArrowType::LargeList(_) => {
                    let list = arrow_array::cast::AsArray::as_list::<i64>(array);
                    let o = list.value_offsets();
                    let (start, end) = (o[0] as usize, o[list.len()] as usize);
                    list.values().slice(start, end - start)
                }
                _ => return 0,
            };
            rebased_offsets_bytes(array)
                + missing_nested_bytes(values.as_ref(), pa.element_type(), la.element_type(), mode)
        }
        (DataType::Map(pm), DataType::Map(lm)) => {
            let Some(map) = array.as_any().downcast_ref::<MapArray>() else {
                return 0;
            };
            let o = map.value_offsets();
            let (start, end) = (o[0] as usize, o[map.len()] as usize);
            let keys = map.keys().slice(start, end - start);
            let values = map.values().slice(start, end - start);
            rebased_offsets_bytes(array)
                + missing_nested_bytes(keys.as_ref(), pm.key_type(), lm.key_type(), mode)
                + missing_nested_bytes(values.as_ref(), pm.value_type(), lm.value_type(), mode)
        }
        _ => 0,
    }
}

/// The offsets a sliced list or map gets rebased into when [`conform`] rebuilds only its
/// visible elements (`LargeList` is first cast to `List`, which builds new offsets too).
fn rebased_offsets_bytes(array: &dyn Array) -> u64 {
    let rebased = match array.data_type() {
        ArrowType::List(_) => {
            arrow_array::cast::AsArray::as_list::<i32>(array).value_offsets()[0] != 0
        }
        ArrowType::Map(_, _) => arrow_array::cast::AsArray::as_map(array).value_offsets()[0] != 0,
        ArrowType::LargeList(_) => true,
        _ => false,
    };
    if rebased {
        (array.len() as u64 + 1) * 4 + 64
    } else {
        0
    }
}

/// The offsets and the visible elements of a list or map whose child (`values`) may extend
/// beyond what its offsets reference (a slice keeps its parent's whole child): the child is
/// sliced to the referenced range (no copy) and, when that range does not start at 0, the
/// offsets are rebased onto it (`(len + 1) * 4` bytes, charged by
/// [`missing_nested_bytes`]).
fn visible_elements(
    offsets: &arrow_buffer::OffsetBuffer<i32>,
    values: &ArrayRef,
) -> (arrow_buffer::OffsetBuffer<i32>, ArrayRef) {
    // An offset buffer always holds at least one offset.
    let (start, end) = (offsets[0], offsets[offsets.len() - 1]);
    let visible = values.slice(start as usize, (end - start) as usize);
    if start == 0 {
        return (offsets.clone(), visible);
    }
    let rebased: Vec<i32> = offsets.iter().map(|o| o - start).collect();
    (
        arrow_buffer::OffsetBuffer::new(arrow_buffer::ScalarBuffer::from(rebased)),
        visible,
    )
}

/// Converts a decoded physical array into the logical type: renames nested fields to logical
/// names, null-fills nested fields missing from older files, and applies permitted casts.
pub(crate) fn conform(
    array: ArrayRef,
    physical: &DataType,
    logical: &DataType,
    mode: &ColumnMappingModeV1,
) -> Result<ArrayRef> {
    match (physical, logical) {
        (DataType::Struct(ps), DataType::Struct(ls)) => {
            let sa = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    conform_error(array.data_type(), &ArrowType::Struct(Fields::empty()))
                })?;
            if ps.num_fields() != ls.num_fields() {
                return Err(LeafError::invalid(
                    "physical and logical struct field counts differ",
                ));
            }
            let mut fields = Vec::with_capacity(ls.num_fields());
            let mut columns = Vec::with_capacity(ls.num_fields());
            for (pf, lf) in ps.fields().zip(ls.fields()) {
                let col = match find_field(sa.fields(), pf, mode)? {
                    Some(i) => conform(sa.column(i).clone(), pf.data_type(), lf.data_type(), mode)?,
                    None if lf.is_nullable() => {
                        new_null_array(&arrow_type(lf.data_type())?, sa.len())
                    }
                    None => {
                        return Err(LeafError::corrupt(format!(
                            "non-nullable nested field {} missing from file",
                            lf.name()
                        )))
                    }
                };
                fields.push(Field::new(
                    lf.name(),
                    col.data_type().clone(),
                    lf.is_nullable(),
                ));
                columns.push(col);
            }
            let out = StructArray::try_new(Fields::from(fields), columns, sa.nulls().cloned())
                .map_err(|e| LeafError::corrupt(format!("struct column: {e}")))?;
            Ok(Arc::new(out))
        }
        (DataType::Array(pa), DataType::Array(la)) => {
            let array = match array.data_type() {
                ArrowType::LargeList(f) => {
                    let target = ArrowType::List(Arc::new(Field::new(
                        LIST_ITEM,
                        f.data_type().clone(),
                        true,
                    )));
                    cast_with_options(&array, &target, &strict())?
                }
                _ => array,
            };
            let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                conform_error(
                    array.data_type(),
                    &arrow_type(logical).unwrap_or(ArrowType::Null),
                )
            })?;
            // Only the visible elements are rebuilt: a sliced list keeps its parent's whole
            // child array.
            let (offsets, visible) = visible_elements(list.offsets(), list.values());
            let values = conform(visible, pa.element_type(), la.element_type(), mode)?;
            let field = Arc::new(Field::new(
                LIST_ITEM,
                values.data_type().clone(),
                la.contains_null(),
            ));
            let out = ListArray::try_new(field, offsets, values, list.nulls().cloned())
                .map_err(|e| LeafError::corrupt(format!("list column: {e}")))?;
            Ok(Arc::new(out))
        }
        (DataType::Map(pm), DataType::Map(lm)) => {
            let map = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                conform_error(
                    array.data_type(),
                    &arrow_type(logical).unwrap_or(ArrowType::Null),
                )
            })?;
            // Only the visible entries are rebuilt (see the list case).
            let (offsets, keys) = visible_elements(map.offsets(), map.keys());
            let (_, values) = visible_elements(map.offsets(), map.values());
            let keys = conform(keys, pm.key_type(), lm.key_type(), mode)?;
            let values = conform(values, pm.value_type(), lm.value_type(), mode)?;
            let entry_fields = Fields::from(vec![
                Field::new("key", keys.data_type().clone(), false),
                Field::new(
                    "value",
                    values.data_type().clone(),
                    lm.value_contains_null(),
                ),
            ]);
            let entries = StructArray::try_new(entry_fields.clone(), vec![keys, values], None)
                .map_err(|e| LeafError::corrupt(format!("map entries: {e}")))?;
            let field = Arc::new(Field::new(
                MAP_ENTRIES,
                ArrowType::Struct(entry_fields),
                false,
            ));
            let out = MapArray::try_new(field, offsets, entries, map.nulls().cloned(), false)
                .map_err(|e| LeafError::corrupt(format!("map column: {e}")))?;
            Ok(Arc::new(out))
        }
        (DataType::Primitive(_), DataType::Primitive(_)) => {
            let expected = arrow_type(logical)?;
            // Unpacking a dictionary to its value type is exact.
            let array = match array.data_type() {
                ArrowType::Dictionary(_, value) => {
                    let value = value.as_ref().clone();
                    cast_with_options(&array, &value, &strict())?
                }
                _ => array,
            };
            if array.data_type() == &expected {
                Ok(array)
            } else if let (
                ArrowType::Timestamp(unit, _),
                ArrowType::Timestamp(TimeUnit::Microsecond, tz),
            ) = (array.data_type(), &expected)
            {
                let unit = *unit;
                timestamp_to_micros(&array, &unit, tz.clone())
            } else if castable(array.data_type(), &expected) {
                cast_with_options(&array, &expected, &strict())
                    .map_err(|e| LeafError::corrupt(format!("cannot convert column: {e}")))
            } else {
                Err(conform_error(array.data_type(), &expected))
            }
        }
        (p, l) => Err(LeafError::unsupported(format!(
            "physical type {p:?} cannot be read as logical type {l:?}"
        ))),
    }
}

fn strict() -> CastOptions<'static> {
    CastOptions {
        safe: false,
        ..Default::default()
    }
}

/// A column of `n` copies of a kernel literal, typed by the literal itself.
pub(crate) fn scalar_array(s: &Scalar, n: usize) -> Result<ArrayRef> {
    Ok(match s {
        Scalar::Integer(v) => Arc::new(Int32Array::from_value(*v, n)),
        Scalar::Long(v) => Arc::new(Int64Array::from_value(*v, n)),
        Scalar::Short(v) => Arc::new(Int16Array::from_value(*v, n)),
        Scalar::Byte(v) => Arc::new(Int8Array::from_value(*v, n)),
        Scalar::Float(v) => Arc::new(Float32Array::from_value(*v, n)),
        Scalar::Double(v) => Arc::new(Float64Array::from_value(*v, n)),
        Scalar::String(v) => Arc::new(StringArray::from_iter_values(std::iter::repeat_n(v, n))),
        Scalar::Boolean(v) => Arc::new(BooleanArray::from(vec![*v; n])),
        Scalar::Timestamp(v) => {
            Arc::new(TimestampMicrosecondArray::from_value(*v, n).with_timezone(UTC))
        }
        Scalar::TimestampNtz(v) => Arc::new(TimestampMicrosecondArray::from_value(*v, n)),
        Scalar::Date(v) => Arc::new(Date32Array::from_value(*v, n)),
        Scalar::Binary(v) => Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(v, n))),
        Scalar::Decimal(d) => {
            // A decimal literal's type deserializes field by field, unchecked: validate it.
            let (p, sc) = (d.precision(), d.scale());
            if !(1..=38).contains(&p) || sc > p {
                return Err(LeafError::invalid(format!(
                    "decimal literal type ({p}, {sc})"
                )));
            }
            let a =
                Decimal128Array::from_value(d.bits(), n).with_precision_and_scale(p, sc as i8)?;
            a.validate_decimal_precision(p)
                .map_err(|e| LeafError::invalid(format!("decimal literal: {e}")))?;
            Arc::new(a)
        }
        Scalar::Null(dt) => new_null_array(&arrow_type(dt)?, n),
        other => {
            return Err(LeafError::unsupported(format!(
                "literal {other:?} (only primitive literals are supported)"
            )))
        }
    })
}

/// Parses a Delta partition-value string (protocol "Partition Value Serialization") using the
/// kernel's parser. `None` is null; an empty string is empty for string/binary, null otherwise.
pub(crate) fn parse_partition_value(raw: Option<&str>, dt: &DataType) -> Result<Scalar> {
    let DataType::Primitive(p) = dt else {
        return Err(LeafError::unsupported(format!(
            "partition column of non-primitive type {dt:?}"
        )));
    };
    match raw {
        None => Ok(Scalar::Null(dt.clone())),
        Some("") => Ok(match p {
            PrimitiveType::String => Scalar::String(String::new()),
            PrimitiveType::Binary => Scalar::Binary(Vec::new()),
            _ => Scalar::Null(dt.clone()),
        }),
        Some(v) => p
            .parse_scalar(v)
            .map_err(|e| LeafError::corrupt(format!("invalid partition value {v:?}: {e}"))),
    }
}

/// Builds `n` rows of a struct from per-field arrays, named by the logical struct.
pub(crate) fn struct_array(
    fields: &StructType,
    columns: Vec<ArrayRef>,
    n: usize,
) -> Result<ArrayRef> {
    let arrow: Vec<Field> = fields
        .fields()
        .zip(&columns)
        .map(|(f, c)| Field::new(f.name(), c.data_type().clone(), f.is_nullable()))
        .collect();
    if columns.is_empty() {
        return Ok(Arc::new(StructArray::new_empty_fields(n, None)));
    }
    Ok(Arc::new(
        StructArray::try_new(Fields::from(arrow), columns, None)
            .map_err(|e| LeafError::invalid(format!("struct transform: {e}")))?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_values_follow_delta_rules() {
        let int = DataType::INTEGER;
        assert_eq!(
            parse_partition_value(Some("7"), &int).unwrap(),
            Scalar::Integer(7)
        );
        assert_eq!(
            parse_partition_value(None, &int).unwrap(),
            Scalar::Null(int.clone())
        );
        assert_eq!(
            parse_partition_value(Some(""), &int).unwrap(),
            Scalar::Null(int.clone())
        );
        assert_eq!(
            parse_partition_value(Some(""), &DataType::STRING).unwrap(),
            Scalar::String(String::new())
        );
        assert!(parse_partition_value(Some("x"), &int).is_err());
        assert_eq!(
            parse_partition_value(Some("2021-01-02"), &DataType::DATE).unwrap(),
            Scalar::Date(18629)
        );
    }

    fn micros(a: &ArrayRef) -> Vec<Option<i64>> {
        use arrow_array::cast::AsArray;
        a.as_primitive::<arrow_array::types::TimestampMicrosecondType>()
            .iter()
            .collect()
    }

    #[test]
    fn timestamps_convert_exactly_or_fail_closed() {
        use arrow_array::{
            TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
        };
        let ts = DataType::TIMESTAMP;
        let mode = ColumnMappingModeV1::None;
        // Exact nanosecond multiples, including negatives and nulls, divide exactly.
        let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
            Some(1_000),
            Some(-2_000),
            Some(0),
            None,
            Some(-1_000_000),
        ]));
        let out = conform(ns, &ts, &ts, &mode).unwrap();
        assert_eq!(
            out.data_type(),
            &ArrowType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
        );
        assert_eq!(
            micros(&out),
            vec![Some(1), Some(-2), Some(0), None, Some(-1_000)]
        );
        // Sub-microsecond values would truncate: rejected, positive and negative.
        for v in [1_001i64, 1, -1, -1_001, 999] {
            let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(2_000), Some(v)]));
            let e = conform(ns, &ts, &ts, &mode).unwrap_err();
            assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::Corrupt, "{v}");
        }
        // Arrow's own cast would have truncated 1_001 ns to 1 us even with safe: false.
        let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![1_001]));
        let truncated = cast_with_options(&ns, &arrow_type(&ts).unwrap(), &strict()).unwrap();
        assert_eq!(micros(&truncated), vec![Some(1)]);
        // Coarser units scale up, with overflow checked.
        let ms: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![
            Some(1),
            Some(-1),
            None,
        ]));
        assert_eq!(
            micros(&conform(ms, &ts, &ts, &mode).unwrap()),
            vec![Some(1_000), Some(-1_000), None]
        );
        let s: ArrayRef = Arc::new(TimestampSecondArray::from(vec![2]));
        assert_eq!(
            micros(&conform(s, &ts, &ts, &mode).unwrap()),
            vec![Some(2_000_000)]
        );
        let s: ArrayRef = Arc::new(TimestampSecondArray::from(vec![i64::MAX]));
        assert_eq!(
            conform(s, &ts, &ts, &mode).unwrap_err().kind,
            axon_scan_task::LeafErrorKindV1::Corrupt
        );
        // timestamp_ntz keeps no zone.
        let ntz = DataType::TIMESTAMP_NTZ;
        let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![3_000]));
        let out = conform(ns, &ntz, &ntz, &mode).unwrap();
        assert_eq!(
            out.data_type(),
            &ArrowType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(micros(&out), vec![Some(3)]);
    }

    #[test]
    fn casts_are_whitelisted() {
        use ArrowType::*;
        assert!(!castable(&Date64, &Date32));
        // Narrower-or-equal integer storage only; widening is type widening (unsupported).
        assert!(castable(&Int32, &Int8));
        assert!(!castable(&Int32, &Int64));
        assert!(!castable(&Float32, &Float64));
        assert!(!castable(&Decimal128(5, 2), &Decimal128(10, 2)));
        assert!(!castable(&Date32, &Timestamp(TimeUnit::Microsecond, None)));
        assert!(castable(&Decimal64(10, 2), &Decimal128(10, 2)));
        // Timestamps never use Arrow's (truncating) cast; see timestamp_to_micros.
        assert!(!castable(
            &Timestamp(TimeUnit::Nanosecond, None),
            &Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
        ));
        assert!(!castable(&Utf8, &Int64));
        assert!(!castable(&Int64, &Utf8));
        assert!(!castable(&Float64, &Int64));
    }
}
