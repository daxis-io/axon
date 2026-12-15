//! What the leaf still decides about schemas once kernel reads the file and builds the logical
//! rows (`ParquetReadPlan` and the transform evaluator, see `exec`):
//!
//! - the leaf's output types ([`arrow_type`]): the Arrow types of every result, export and
//!   exchange, kept identical to what reducers and goldens expect;
//! - column mapping names for tasks without a transform ([`physical_name`]) and the Delta
//!   partition value parser for them ([`parse_partition_value`], kernel's `parse_scalar`);
//! - id mode: refusing files and tasks without field ids ([`check_file_field_ids`],
//!   [`check_physical_field_ids`]). Kernel's strict `Id` matching would read an id-less file's
//!   nullable columns as nulls;
//! - restricted casts ([`read_schema`]): kernel's reader widens integers, floats, decimals
//!   and dates. Delta tables without `typeWidening` never hold such files and the leaf does not
//!   admit that feature, so a narrower file type is refused rather than widened;
//! - exact timestamps ([`check_exact_timestamps`], [`cast_storage`]): the leaf checks and
//!   normalizes decoded timestamps before kernel fixup. Arrow's cast can truncate nanoseconds
//!   or null a value when converting units or assigning a timezone;
//! - memory admission ([`missing_bytes`], [`visible`]): what kernel's null-filling of missing
//!   nested fields will allocate, counted before it does, and sliced lists and maps narrowed to
//!   their visible elements so kernel never rebuilds a whole parent batch for one slice.
//!
//! The admission and cast checks follow the file field each requested field reads under the
//! table's mode, exactly as kernel's strict matching does: by name (`name` and no column mapping)
//! or by Parquet field id (`id`), at every struct level; list elements and map keys and values by
//! position.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, MapArray, RecordBatch, StructArray};
use arrow_data::ArrayData;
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

/// The leaf's Arrow type for a Delta type: timestamps are microseconds (UTC for `timestamp`,
/// naive for `timestamp_ntz`), lists use an `element` item, maps use `key_value{key, value}`
/// entries, and no field carries metadata.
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

/// Match fixed-up Arrow arrays against Kernel's expected Arrow types before evaluation.
/// Kernel recurses by position into structs and map entries, and retains the list wrapper,
/// map ordering flag, and offsets. None of those annotations can require a leaf cast. But
/// every primitive type (including timestamp unit/timezone and decimal precision/scale)
/// must match exactly. The read plan and evaluator still enforce names/IDs and nullability.
pub(crate) fn same_transform_values(expected: &ArrowType, actual: &ArrowType) -> bool {
    match (expected, actual) {
        (ArrowType::List(e), ArrowType::List(a) | ArrowType::LargeList(a))
        | (ArrowType::Map(e, _), ArrowType::Map(a, _)) => {
            same_transform_values(e.data_type(), a.data_type())
        }
        (ArrowType::Struct(e), ArrowType::Struct(a)) => {
            e.len() == a.len()
                && e.iter()
                    .zip(a)
                    .all(|(e, a)| same_transform_values(e.data_type(), a.data_type()))
        }
        _ => expected == actual,
    }
}

/// Match Axon's IPC schema without converting values. Kernel retains list/map wrapper names
/// and can attach nested field IDs. Arrow's structural equality ignores those annotations
/// but requires identical value types, nullability, and offset layouts.
pub(crate) fn logical_column(column: &ArrayRef, field: &Field) -> Result<ArrayRef> {
    let expected = field.data_type();
    if column.data_type() == expected {
        return Ok(column.clone());
    }
    if !column.data_type().equals_datatype(expected) {
        return Err(LeafError::corrupt(format!(
            "logical column {} has type {}, expected {expected}",
            field.name(),
            column.data_type()
        )));
    }
    Ok(arrow_array::make_array(relabel(
        column.to_data(),
        expected,
    )?))
}

fn relabel(data: ArrayData, expected: &ArrowType) -> Result<ArrayData> {
    if data.data_type() == expected {
        return Ok(data);
    }
    let children = match expected {
        ArrowType::List(field) | ArrowType::Map(field, _) => {
            vec![relabel(data.child_data()[0].clone(), field.data_type())?]
        }
        ArrowType::Struct(fields) => data
            .child_data()
            .iter()
            .zip(fields)
            .map(|(child, field)| relabel(child.clone(), field.data_type()))
            .collect::<Result<_>>()?,
        _ => return Err(LeafError::internal("unexpected logical Arrow layout")),
    };
    Ok(data
        .into_builder()
        .data_type(expected.clone())
        .child_data(children)
        .build()?)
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

/// The `parquet.field.id` of a requested field: what kernel's strict `Id` matching reads.
fn parquet_field_id(f: &StructField) -> Option<i64> {
    match f.get_config_value(&ColumnMetadataKey::ParquetFieldId) {
        Some(MetadataValue::Number(n)) => Some(*n),
        _ => None,
    }
}

fn arrow_field_id(f: &Field) -> Option<i64> {
    f.metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|v| v.parse().ok())
}

/// Id mode, file side: every field that column matching can consult, each root and,
/// recursively, every struct child (including structs inside lists and maps), must carry a
/// parquet field id, else the file is `Corrupt` (Delta forbids falling back to names). List
/// element and map key/value wrapper fields are positional and exempt. Applied to every file
/// regardless of projection, so `COUNT(*)` cannot read an id-less file either (the coordinator
/// rejects such files at plan time).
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
/// carry a `parquet.field.id`, as kernel's strict matching requires, else the task is
/// `InvalidTask` before any read.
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
        if parquet_field_id(f).is_none() {
            return Err(LeafError::invalid(format!(
                "column mapping mode id: physical field {} has no parquet field id",
                f.name()
            )));
        }
        walk(f.data_type())?;
    }
    Ok(())
}

/// The file field `requested` reads under `mode`, among one struct level's `fields`.
fn file_child(
    fields: &Fields,
    requested: &StructField,
    mode: &ColumnMappingModeV1,
) -> Option<usize> {
    match mode {
        ColumnMappingModeV1::Id => {
            let id = parquet_field_id(requested)?;
            fields.iter().position(|f| arrow_field_id(f) == Some(id))
        }
        ColumnMappingModeV1::None | ColumnMappingModeV1::Name => {
            fields.iter().position(|f| f.name() == requested.name())
        }
    }
}

/// The Arrow fields kernel will see after Axon's checked storage casts. Keep the file's names,
/// IDs and shape so projection, reordering and schema evolution remain kernel's responsibility.
/// Kernel widens numbers, whereas these tables allow only their original storage conversions.
fn read_fields(
    file: &Fields,
    requested: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<Fields> {
    let mut fields = file.to_vec();
    for rf in requested.fields().filter(|rf| !rf.is_metadata_column()) {
        if let Some(i) = file_child(file, rf, mode) {
            fields[i] = read_field(&file[i], rf.data_type(), mode)?;
        }
    }
    Ok(fields.into())
}

fn read_field(
    field: &Arc<Field>,
    requested: &DataType,
    mode: &ColumnMappingModeV1,
) -> Result<Arc<Field>> {
    use ArrowType::{
        Binary, BinaryView, Decimal128, Decimal32, Decimal64, Dictionary, FixedSizeList,
        LargeBinary, LargeList, LargeUtf8, List, Map, Struct, Timestamp, Utf8, Utf8View,
    };
    let file = field.data_type();
    let want = arrow_type(requested)?;
    let refuse = || LeafError::unsupported(format!("cannot read parquet type {file} as {want}"));
    let ty = match (requested, file) {
        (DataType::Struct(rs), Struct(ff)) => Struct(read_fields(ff, rs, mode)?),
        (DataType::Array(ra), List(f)) => List(read_field(f, ra.element_type(), mode)?),
        (DataType::Array(ra), LargeList(f)) => LargeList(read_field(f, ra.element_type(), mode)?),
        (DataType::Array(ra), FixedSizeList(f, n)) => {
            FixedSizeList(read_field(f, ra.element_type(), mode)?, *n)
        }
        (DataType::Map(rm), Map(entries, sorted)) => {
            let Struct(kv) = entries.data_type() else {
                return Err(refuse());
            };
            if kv.len() != 2 {
                return Err(refuse());
            }
            let kv = vec![
                read_field(&kv[0], rm.key_type(), mode)?,
                read_field(&kv[1], rm.value_type(), mode)?,
            ];
            Map(
                Arc::new(entries.as_ref().clone().with_data_type(Struct(kv.into()))),
                *sorted,
            )
        }
        (DataType::Primitive(_), _) => {
            let plain = match file {
                Dictionary(_, v) => v.as_ref(),
                f => f,
            };
            match (plain, &want) {
                (f, t) if f == t => return Ok(field.clone()),
                (Timestamp(_, _), Timestamp(_, _)) => want,
                (f, t)
                    if f.is_integer()
                        && t.is_integer()
                        && f.primitive_width() >= t.primitive_width() =>
                {
                    want
                }
                (Decimal32(p, s) | Decimal64(p, s), Decimal128(r, t)) if p == r && s == t => want,
                (LargeUtf8 | Utf8View, Utf8) | (LargeBinary | BinaryView, Binary) => want,
                _ => return Err(refuse()),
            }
        }
        _ => return Err(refuse()),
    };
    Ok(if &ty == file {
        field.clone()
    } else {
        Arc::new(field.as_ref().clone().with_data_type(ty))
    })
}

pub(crate) fn read_schema(
    file: &arrow_schema::SchemaRef,
    requested: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<arrow_schema::SchemaRef> {
    let fields = read_fields(file.fields(), requested, mode)?;
    Ok(if &fields == file.fields() {
        file.clone()
    } else {
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            file.metadata().clone(),
        ))
    })
}

/// Apply only the conversions admitted for this projected schema, after DV masking. Overflow is
/// corrupt file data. Arrow's default safe cast would silently replace it with SQL NULL.
pub(crate) fn cast_storage(
    batch: RecordBatch,
    requested: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<RecordBatch> {
    let schema = read_schema(batch.schema_ref(), requested, mode)?;
    let strict = arrow_cast::CastOptions {
        safe: false,
        ..Default::default()
    };
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(array, field)| {
            cast_storage_array(array, field.data_type(), &strict)
                .map_err(|e| LeafError::corrupt(format!("column {}: {e}", field.name())))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

/// Rebuild the same storage containers with normalized children. An Arrow cast of the whole
/// container would also use Arrow casts for its timestamps, even with strict options.
fn cast_storage_array(
    array: &ArrayRef,
    expected: &ArrowType,
    strict: &arrow_cast::CastOptions<'_>,
) -> Result<ArrayRef, arrow_schema::ArrowError> {
    use arrow_array::types::{
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    };
    if array.data_type() == expected {
        return Ok(array.clone());
    }
    if let (ArrowType::Timestamp(unit, _), ArrowType::Timestamp(TimeUnit::Microsecond, tz)) =
        (array.data_type(), expected)
    {
        let convert = |v| {
            exact_micros(v, unit).ok_or_else(|| {
                arrow_schema::ArrowError::CastError(format!(
                    "timestamp {v} {unit:?} is not a whole number of microseconds or overflows microseconds"
                ))
            })
        };
        let micros = match unit {
            TimeUnit::Second => array
                .as_primitive::<TimestampSecondType>()
                .try_unary(convert)?,
            TimeUnit::Millisecond => array
                .as_primitive::<TimestampMillisecondType>()
                .try_unary(convert)?,
            TimeUnit::Microsecond => array.as_primitive::<TimestampMicrosecondType>().clone(),
            TimeUnit::Nanosecond => array
                .as_primitive::<TimestampNanosecondType>()
                .try_unary(convert)?,
        };
        // No calendar conversion even for naive -> UTC, and no change to the null mask.
        return Ok(Arc::new(micros.with_timezone_opt(tz.clone())));
    }
    let fields = match (array.data_type(), expected) {
        (ArrowType::Struct(_), ArrowType::Struct(fields)) => fields.clone(),
        (ArrowType::List(_), ArrowType::List(f))
        | (ArrowType::LargeList(_), ArrowType::LargeList(f))
        | (ArrowType::FixedSizeList(_, _), ArrowType::FixedSizeList(f, _))
        | (ArrowType::Map(_, _), ArrowType::Map(f, _)) => vec![f.clone()].into(),
        _ => return arrow_cast::cast_with_options(array, expected, strict),
    };
    let data = array.to_data();
    let children = data
        .child_data()
        .iter()
        .zip(&fields)
        .map(|(child, field)| {
            cast_storage_array(
                &arrow_array::make_array(child.clone()),
                field.data_type(),
                strict,
            )
            .map(|child| child.to_data())
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(arrow_array::make_array(
        data.into_builder()
            .data_type(expected.clone())
            .child_data(children)
            .build()?,
    ))
}

fn exact_micros(value: i64, unit: &TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond => (value % 1_000 == 0).then_some(value / 1_000),
    }
}

/// Timestamps of another unit than microseconds must convert to microseconds exactly:
/// nanoseconds must be whole microseconds (`v % 1000 == 0`, negatives
/// included) and milliseconds and seconds must scale without overflow. Anything else is
/// `Corrupt`: the file holds values a Delta `timestamp`/`timestamp_ntz` cannot represent, and
/// Arrow's cast would truncate them or turn them into nulls.
pub(crate) fn check_exact_timestamps(array: &dyn Array) -> Result<()> {
    use arrow_array::types::{
        TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
    };
    let check = |values: &mut dyn Iterator<Item = Option<i64>>,
                 unit: &TimeUnit,
                 label: &str|
     -> Result<()> {
        match values.flatten().find(|v| exact_micros(*v, unit).is_none()) {
            None => Ok(()),
            Some(v) => Err(LeafError::corrupt(format!(
                "timestamp column: timestamp {v} {label} is not a whole number of microseconds \
                 or overflows microseconds"
            ))),
        }
    };
    match array.data_type() {
        ArrowType::Timestamp(TimeUnit::Nanosecond, _) => check(
            &mut array.as_primitive::<TimestampNanosecondType>().iter(),
            &TimeUnit::Nanosecond,
            "ns",
        ),
        ArrowType::Timestamp(TimeUnit::Millisecond, _) => check(
            &mut array.as_primitive::<TimestampMillisecondType>().iter(),
            &TimeUnit::Millisecond,
            "ms",
        ),
        ArrowType::Timestamp(TimeUnit::Second, _) => check(
            &mut array.as_primitive::<TimestampSecondType>().iter(),
            &TimeUnit::Second,
            "s",
        ),
        ArrowType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .try_for_each(|c| check_exact_timestamps(c.as_ref())),
        ArrowType::List(_) => {
            let list = array.as_list::<i32>();
            let o = list.value_offsets();
            let (start, end) = (o[0] as usize, o[list.len()] as usize);
            check_exact_timestamps(list.values().slice(start, end - start).as_ref())
        }
        ArrowType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let o = list.value_offsets();
            let (start, end) = (o[0] as usize, o[list.len()] as usize);
            check_exact_timestamps(list.values().slice(start, end - start).as_ref())
        }
        ArrowType::Map(_, _) => {
            let map = array.as_map();
            let o = map.value_offsets();
            let (start, end) = (o[0] as usize, o[map.len()] as usize);
            let entries: &dyn Array = map.entries();
            check_exact_timestamps(entries.slice(start, end - start).as_ref())
        }
        _ => Ok(()),
    }
}

/// What kernel's fixup allocates to null-fill the requested fields missing from `batch` (a
/// decoded range of the file): top-level fields the file lacks and nested fields of structs,
/// list elements and map entries it lacks (schema evolution), counted without allocating.
pub(crate) fn missing_bytes(
    batch: &RecordBatch,
    requested: &StructType,
    mode: &ColumnMappingModeV1,
) -> u64 {
    let n = batch.num_rows() as u64;
    let fields = batch.schema_ref().fields().clone();
    requested
        .fields()
        .filter(|rf| !rf.is_metadata_column())
        .map(|rf| match file_child(&fields, rf, mode) {
            Some(i) => nested_missing_bytes(batch.column(i).as_ref(), rf.data_type(), mode),
            None => arrow_type(rf.data_type()).map_or(0, |t| crate::dictionary::null_bytes(&t, n)),
        })
        .sum()
}

fn nested_missing_bytes(
    array: &dyn Array,
    requested: &DataType,
    mode: &ColumnMappingModeV1,
) -> u64 {
    match (requested, array.data_type()) {
        (DataType::Struct(rs), ArrowType::Struct(_)) => {
            let sa = array.as_struct();
            rs.fields()
                .map(|rf| match file_child(sa.fields(), rf, mode) {
                    Some(i) => nested_missing_bytes(sa.column(i).as_ref(), rf.data_type(), mode),
                    None if rf.is_nullable() => arrow_type(rf.data_type())
                        .map_or(0, |t| crate::dictionary::null_bytes(&t, sa.len() as u64)),
                    None => 0,
                })
                .sum()
        }
        (DataType::Array(ra), ArrowType::List(_)) => {
            let list = array.as_list::<i32>();
            let o = list.value_offsets();
            let (start, end) = (o[0] as usize, o[list.len()] as usize);
            let values = list.values().slice(start, end - start);
            rebased_offsets_bytes(array)
                + nested_missing_bytes(values.as_ref(), ra.element_type(), mode)
        }
        (DataType::Map(rm), ArrowType::Map(_, _)) => {
            let map = array.as_map();
            let o = map.value_offsets();
            let (start, end) = (o[0] as usize, o[map.len()] as usize);
            let keys = map.keys().slice(start, end - start);
            let values = map.values().slice(start, end - start);
            rebased_offsets_bytes(array)
                + nested_missing_bytes(keys.as_ref(), rm.key_type(), mode)
                + nested_missing_bytes(values.as_ref(), rm.value_type(), mode)
        }
        _ => 0,
    }
}

/// The offsets [`visible`] rebuilds for a sliced list or map.
fn rebased_offsets_bytes(array: &dyn Array) -> u64 {
    let rebased = match array.data_type() {
        ArrowType::List(_) => array.as_list::<i32>().value_offsets()[0] != 0,
        ArrowType::Map(_, _) => array.as_map().value_offsets()[0] != 0,
        _ => false,
    };
    if rebased {
        (array.len() as u64 + 1) * 4 + 64
    } else {
        0
    }
}

/// `batch` with every list and map (at any depth) narrowed to the elements its rows reference.
/// A slice of a decoded batch keeps its parent's whole child arrays, and kernel's fixup rebuilds
/// a list's or map's whole child; narrowed first, it rebuilds only the slice's own elements.
/// The children are sliced (no copy); only offsets that do not start at 0 are rebuilt
/// (`(len + 1) * 4` bytes each, counted by [`missing_bytes`]). Unchanged when nothing is sliced.
pub(crate) fn visible(batch: RecordBatch) -> Result<RecordBatch> {
    if !batch.columns().iter().any(|c| sliced(c.as_ref())) {
        return Ok(batch);
    }
    let columns = batch
        .columns()
        .iter()
        .map(|c| visible_array(c.clone()))
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| LeafError::internal(format!("narrowing a sliced batch: {e}")))
}

fn sliced(array: &dyn Array) -> bool {
    match array.data_type() {
        ArrowType::List(_) => {
            let list = array.as_list::<i32>();
            let o = list.value_offsets();
            o[0] != 0
                || o[list.len()] as usize != list.values().len()
                || sliced(list.values().as_ref())
        }
        ArrowType::Map(_, _) => {
            let map = array.as_map();
            let o = map.value_offsets();
            o[0] != 0 || o[map.len()] as usize != map.entries().len() || sliced(map.entries())
        }
        ArrowType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .any(|c| sliced(c.as_ref())),
        _ => false,
    }
}

fn visible_array(array: ArrayRef) -> Result<ArrayRef> {
    let invalid = |what: &str, e: arrow_schema::ArrowError| {
        LeafError::internal(format!("narrowing a sliced {what}: {e}"))
    };
    Ok(match array.data_type() {
        ArrowType::List(field) => {
            let list = array.as_list::<i32>();
            let (offsets, values) = visible_elements(list.offsets(), list.values());
            Arc::new(
                ListArray::try_new(
                    field.clone(),
                    offsets,
                    visible_array(values)?,
                    list.nulls().cloned(),
                )
                .map_err(|e| invalid("list", e))?,
            )
        }
        ArrowType::Map(field, sorted) => {
            let map = array.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let (offsets, entries) = visible_elements(map.offsets(), &entries);
            let entries = visible_array(entries)?;
            Arc::new(
                MapArray::try_new(
                    field.clone(),
                    offsets,
                    entries.as_struct().clone(),
                    map.nulls().cloned(),
                    *sorted,
                )
                .map_err(|e| invalid("map", e))?,
            )
        }
        ArrowType::Struct(fields) if sliced(array.as_ref()) => {
            let sa = array.as_struct();
            let columns = sa
                .columns()
                .iter()
                .map(|c| visible_array(c.clone()))
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                StructArray::try_new(fields.clone(), columns, sa.nulls().cloned())
                    .map_err(|e| invalid("struct", e))?,
            )
        }
        _ => array,
    })
}

/// The offsets and the visible elements of a list or map: the child sliced to the referenced
/// range (no copy) and, when that range does not start at 0, the offsets rebased onto it.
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

/// A literal the task carries (in a transform or a residual filter) must be a valid value of its
/// own type: a decimal's precision 1..=38, its scale at most its precision and its value within
/// its precision (kernel deserializes a decimal literal's type field by field, unchecked).
pub(crate) fn check_literal(s: &Scalar) -> Result<()> {
    let Scalar::Decimal(d) = s else {
        return Ok(());
    };
    let (p, sc) = (d.precision(), d.scale());
    if !(1..=38).contains(&p) || sc > p {
        return Err(LeafError::invalid(format!(
            "decimal literal type ({p}, {sc})"
        )));
    }
    arrow_array::Decimal128Array::from_value(d.bits(), 1)
        .with_precision_and_scale(p, sc as i8)
        .and_then(|a| a.validate_decimal_precision(p))
        .map_err(|e| LeafError::invalid(format!("decimal literal: {e}")))
}

/// Parses a Delta partition-value string (protocol "Partition Value Serialization") using the
/// kernel's parser. `None` is null; an empty string is empty for string/binary, null otherwise.
/// Used only for tasks without a kernel transform.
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, TimestampNanosecondArray, TimestampSecondArray};

    #[test]
    fn logical_columns_relabel_nested_fields_without_casting() {
        let child = Arc::new(
            Field::new("writer_item", ArrowType::Int64, true).with_metadata(
                std::collections::HashMap::from([(PARQUET_FIELD_ID_META_KEY.into(), "1".into())]),
            ),
        );
        let values = Arc::new(Int64Array::from(vec![Some(9_007_199_254_740_993), None]));
        let list: ArrayRef = Arc::new(ListArray::new(
            child,
            arrow_buffer::OffsetBuffer::new(vec![0, 2].into()),
            values.clone(),
            None,
        ));
        let output = |ty| {
            Field::new(
                "x",
                ArrowType::List(Arc::new(Field::new(LIST_ITEM, ty, true))),
                true,
            )
        };
        let field = output(ArrowType::Int64);
        let canonical = logical_column(&list, &field).unwrap();
        assert_eq!(canonical.data_type(), field.data_type());
        assert_eq!(
            canonical.as_list::<i32>().values().as_ref(),
            values.as_ref() as &dyn Array
        );
        let e = logical_column(&list, &output(ArrowType::Float64)).unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::Corrupt);
    }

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

    #[test]
    fn timestamps_must_convert_exactly() {
        let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
            Some(1_000),
            Some(-2_000),
            None,
        ]));
        check_exact_timestamps(ns.as_ref()).unwrap();
        for v in [1_001i64, 1, -1, -1_001, 999] {
            let ns = TimestampNanosecondArray::from(vec![Some(2_000), Some(v)]);
            let e = check_exact_timestamps(&ns).unwrap_err();
            assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::Corrupt, "{v}");
        }
        let s = TimestampSecondArray::from(vec![i64::MAX]);
        assert_eq!(
            check_exact_timestamps(&s).unwrap_err().kind,
            axon_scan_task::LeafErrorKindV1::Corrupt
        );
    }

    fn requested(dt: &str) -> StructType {
        serde_json::from_value(serde_json::json!({"type": "struct", "fields": [
            {"name": "x", "type": dt, "nullable": true, "metadata": {}}]}))
        .unwrap()
    }

    #[test]
    fn casts_kernel_would_widen_are_refused() {
        use ArrowType::*;
        let none = ColumnMappingModeV1::None;
        let file = |t: ArrowType| Fields::from(vec![Field::new("x", t, true)]);
        let ok = |t: ArrowType, dt: &str| read_fields(&file(t), &requested(dt), &none);
        ok(Int64, "long").unwrap();
        ok(Dictionary(Box::new(Int32), Box::new(Utf8)), "string").unwrap();
        ok(
            Timestamp(TimeUnit::Nanosecond, Some(UTC.into())),
            "timestamp",
        )
        .unwrap();
        ok(Timestamp(TimeUnit::Millisecond, None), "timestamp_ntz").unwrap();
        for (t, dt) in [
            (Int32, "long"),
            (Float32, "double"),
            (Decimal128(5, 2), "decimal(10,2)"),
            (Date32, "timestamp_ntz"),
            (Int64, "timestamp"),
            (Utf8, "long"),
        ] {
            let e = ok(t.clone(), dt).unwrap_err();
            assert_eq!(
                e.kind,
                axon_scan_task::LeafErrorKindV1::UnsupportedFeature,
                "{t} {dt}"
            );
        }
        // Physical INT32 carrying a Delta byte is a checked narrowing, including in old tasks.
        for (value, valid) in [(127, true), (128, false)] {
            let schema = Arc::new(arrow_schema::Schema::new(file(Int32)));
            let batch = RecordBatch::try_new(
                schema,
                vec![Arc::new(arrow_array::Int32Array::from(vec![value]))],
            )
            .unwrap();
            let result = cast_storage(batch, &requested("byte"), &none);
            if valid {
                assert_eq!(result.unwrap().column(0).data_type(), &Int8);
            } else {
                assert_eq!(
                    result.unwrap_err().kind,
                    axon_scan_task::LeafErrorKindV1::Corrupt
                );
            }
        }
        // A column the file lacks is not a cast: kernel null-fills it.
        read_fields(&Fields::empty(), &requested("long"), &none).unwrap();
    }

    #[test]
    fn sliced_lists_are_narrowed_to_their_visible_elements() {
        let values = Int64Array::from_iter_values(0..10);
        let field = Arc::new(Field::new("element", ArrowType::Int64, true));
        let list = ListArray::new(
            field,
            arrow_buffer::OffsetBuffer::from_lengths([2, 3, 5]),
            Arc::new(values),
            None,
        );
        let batch = RecordBatch::try_from_iter([("l", Arc::new(list) as ArrayRef)]).unwrap();
        let slice = batch.slice(1, 1);
        let narrowed = visible(slice.clone()).unwrap();
        let l = narrowed.column(0).as_list::<i32>();
        assert_eq!(l.values().len(), 3);
        assert_eq!(l.value_offsets(), &[0, 3]);
        assert_eq!(
            narrowed
                .column(0)
                .as_list::<i32>()
                .value(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .values(),
            slice
                .column(0)
                .as_list::<i32>()
                .value(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .values()
        );
        // An unsliced batch is returned as is.
        assert_eq!(visible(batch.clone()).unwrap(), batch);
    }
}
