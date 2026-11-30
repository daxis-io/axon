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

fn conform_error(from: &ArrowType, to: &ArrowType) -> LeafError {
    LeafError::unsupported(format!("cannot read parquet type {from} as {to}"))
}

/// Physical encodings that differ from the Delta-derived Arrow type without changing values:
/// narrower-or-equal integer storage (e.g. a `byte` stored as unannotated INT32; checked, never
/// widening), timestamp unit/zone normalisation (e.g. INT96 nanoseconds), decimal storage width
/// at the same precision and scale, and string/binary/dictionary encodings. Type widening
/// (int to long, float to double, decimal precision, date to timestamp_ntz) is deliberately
/// absent: `typeWidening` is not a supported reader feature in Milestone 1.
fn castable(from: &ArrowType, to: &ArrowType) -> bool {
    use ArrowType::*;
    let width = |t: &ArrowType| t.primitive_width().unwrap_or(usize::MAX);
    match (from, to) {
        (Dictionary(_, v), _) => v.as_ref() == to || castable(v, to),
        (f, t) if f.is_integer() && t.is_integer() => width(f) >= width(t),
        (Decimal32(p1, s1) | Decimal64(p1, s1), Decimal128(p2, s2)) => p1 == p2 && s1 == s2,
        (Timestamp(..), Timestamp(TimeUnit::Microsecond, _)) => true,
        (Date64, Date32) => true,
        (LargeUtf8 | Utf8View, Utf8) => true,
        (LargeBinary | BinaryView, Binary) => true,
        _ => false,
    }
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
            let values = conform(
                list.values().clone(),
                pa.element_type(),
                la.element_type(),
                mode,
            )?;
            let field = Arc::new(Field::new(
                LIST_ITEM,
                values.data_type().clone(),
                la.contains_null(),
            ));
            let out =
                ListArray::try_new(field, list.offsets().clone(), values, list.nulls().cloned())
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
            let keys = conform(map.keys().clone(), pm.key_type(), lm.key_type(), mode)?;
            let values = conform(map.values().clone(), pm.value_type(), lm.value_type(), mode)?;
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
            let out = MapArray::try_new(
                field,
                map.offsets().clone(),
                entries,
                map.nulls().cloned(),
                false,
            )
            .map_err(|e| LeafError::corrupt(format!("map column: {e}")))?;
            Ok(Arc::new(out))
        }
        (DataType::Primitive(_), DataType::Primitive(_)) => {
            let expected = arrow_type(logical)?;
            if array.data_type() == &expected {
                Ok(array)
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

    #[test]
    fn casts_are_whitelisted() {
        use ArrowType::*;
        // Narrower-or-equal integer storage only; widening is type widening (unsupported).
        assert!(castable(&Int32, &Int8));
        assert!(!castable(&Int32, &Int64));
        assert!(!castable(&Float32, &Float64));
        assert!(!castable(&Decimal128(5, 2), &Decimal128(10, 2)));
        assert!(!castable(&Date32, &Timestamp(TimeUnit::Microsecond, None)));
        assert!(castable(&Decimal64(10, 2), &Decimal128(10, 2)));
        assert!(castable(
            &Timestamp(TimeUnit::Nanosecond, None),
            &Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
        ));
        assert!(!castable(&Utf8, &Int64));
        assert!(!castable(&Int64, &Utf8));
        assert!(!castable(&Float64, &Int64));
    }
}
