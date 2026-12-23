//! Parquet footer reads sized from the Delta log.
//!
//! The file size comes from `add.size`, so the footer is read with one suffix range request
//! (`[size - prefetch, size)`) and never needs a HEAD request. If the prefetch is too short the
//! push decoder asks for the exact missing range.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field, Fields};
use delta_kernel::schema::{ColumnMetadataKey, MetadataValue, SchemaRef, StructField};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::DecodeResult;
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, parquet_to_arrow_schema};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};

use crate::PlanError;

/// How a Parquet root field is matched to a projected physical column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnMatch {
    /// Column mapping `None` (logical name) or `Name` (physical name): match by name only;
    /// Parquet field ids are ignored.
    Name,
    /// Column mapping `Id`: match by Parquet field id only, never by name. Every file must carry
    /// field ids on all its columns, whatever the projection ([`FooterIssue::MissingFieldId`]);
    /// a projected id absent from the file (a column added later) is null-filled by leaves and
    /// sized as 0 bytes.
    FieldId,
}

/// The projected physical columns of a scan.
#[derive(Debug, Clone)]
pub(crate) struct ProjectedColumns {
    matching: ColumnMatch,
    /// Physical names (equal to logical names without column mapping).
    names: HashSet<String>,
    /// Field ids of the physical columns (`parquet.field.id`, else `delta.columnMapping.id`).
    field_ids: HashSet<i64>,
}

/// The field id of a physical-schema field, as leaves read it.
fn kernel_field_id(field: &StructField) -> Option<i64> {
    [
        ColumnMetadataKey::ParquetFieldId,
        ColumnMetadataKey::ColumnMappingId,
    ]
    .iter()
    .find_map(|key| match field.get_config_value(key) {
        Some(MetadataValue::Number(id)) => Some(*id),
        _ => None,
    })
}

fn arrow_field_id(field: &Field) -> Option<i64> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|id| id.parse().ok())
}

impl ProjectedColumns {
    pub(crate) fn new(matching: ColumnMatch, physical: SchemaRef) -> Self {
        let names = physical.fields().map(|f| f.name().clone()).collect();
        let field_ids = physical.fields().filter_map(kernel_field_id).collect();
        Self {
            matching,
            names,
            field_ids,
        }
    }

    fn matches(&self, name: &str, field_id: Option<i64>) -> bool {
        match self.matching {
            ColumnMatch::Name => self.names.contains(name),
            ColumnMatch::FieldId => field_id.is_some_and(|id| self.field_ids.contains(&id)),
        }
    }
}

/// Why a footer cannot be planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FooterIssue {
    Invalid(String),
    /// Column mapping `Id`: this file column has no Parquet field id.
    MissingFieldId(String),
}

impl From<String> for FooterIssue {
    fn from(message: String) -> Self {
        Self::Invalid(message)
    }
}

/// Column mapping `Id`, as the leaf requires of every file regardless of projection: every
/// top-level column and every nested struct field (struct children inside lists and maps
/// included) carries a Parquet field id. List-element and map entry/key/value wrapper fields
/// are exempt. Returns the first offending column, dotted from the root.
fn missing_field_id(columns: &Fields, path: &str) -> Option<String> {
    columns.iter().find_map(|column| {
        let name = if path.is_empty() {
            column.name().clone()
        } else {
            format!("{path}.{}", column.name())
        };
        if arrow_field_id(column).is_none() {
            return Some(name);
        }
        missing_in_type(column.data_type(), &name)
    })
}

fn missing_in_type(data_type: &ArrowType, path: &str) -> Option<String> {
    match data_type {
        ArrowType::Struct(columns) => missing_field_id(columns, path),
        ArrowType::List(item) | ArrowType::LargeList(item) | ArrowType::FixedSizeList(item, _) => {
            missing_in_type(item.data_type(), path)
        }
        ArrowType::Map(entries, _) => match entries.data_type() {
            ArrowType::Struct(kv) => kv
                .iter()
                .find_map(|part| missing_in_type(part.data_type(), path)),
            _ => None,
        },
        _ => None,
    }
}

/// Footer-derived facts about one row group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RowGroupInfo {
    pub index: u32,
    /// Position of the row group's first row in the original file.
    pub first_row_index: u64,
    pub num_rows: u64,
    pub projected_compressed_bytes: u64,
    pub projected_uncompressed_bytes: u64,
    pub worker_reads: usize,
}

/// Footer-derived facts about one file, plus the I/O spent reading them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FooterInfo {
    pub total_rows: u64,
    pub row_groups: Vec<RowGroupInfo>,
    pub requests: u64,
    pub bytes_fetched: u64,
}

/// Reads and summarizes the footer of `location`, whose length is `size` bytes.
pub(crate) async fn read_footer(
    store: Arc<dyn ObjectStore>,
    location: Path,
    display_path: String,
    size: u64,
    prefetch: u64,
    projected: Arc<ProjectedColumns>,
) -> Result<FooterInfo, PlanError> {
    let footer_err = |message: String| PlanError::Footer {
        path: display_path.clone(),
        message,
    };
    let mut decoder = ParquetMetaDataPushDecoder::try_new(size)
        .map_err(|e| footer_err(e.to_string()))?
        .with_page_index_policy(PageIndexPolicy::Skip);
    let mut requests = 0u64;
    let mut bytes_fetched = 0u64;
    let fetch = |range: std::ops::Range<u64>| {
        let store = store.clone();
        let location = location.clone();
        async move { store.get_range(&location, range).await }
    };

    let suffix = size.saturating_sub(prefetch)..size;
    let data = fetch(suffix.clone())
        .await
        .map_err(|source| PlanError::ObjectStore {
            path: display_path.clone(),
            source,
        })?;
    requests += 1;
    bytes_fetched += data.len() as u64;
    decoder
        .push_range(suffix, data)
        .map_err(|e| footer_err(e.to_string()))?;

    let metadata = loop {
        match decoder
            .try_decode()
            .map_err(|e| footer_err(e.to_string()))?
        {
            DecodeResult::Data(metadata) => break metadata,
            DecodeResult::NeedsData(ranges) => {
                for range in ranges {
                    let data =
                        fetch(range.clone())
                            .await
                            .map_err(|source| PlanError::ObjectStore {
                                path: display_path.clone(),
                                source,
                            })?;
                    requests += 1;
                    bytes_fetched += data.len() as u64;
                    decoder
                        .push_range(range, data)
                        .map_err(|e| footer_err(e.to_string()))?;
                }
            }
            DecodeResult::Finished => {
                return Err(footer_err("decoder finished without metadata".into()));
            }
        }
    };
    let (total_rows, row_groups) =
        summarize(&metadata, &projected).map_err(|issue| match issue {
            FooterIssue::Invalid(message) => footer_err(message),
            FooterIssue::MissingFieldId(column) => PlanError::MissingFieldId {
                path: display_path.clone(),
                column,
            },
        })?;
    Ok(FooterInfo {
        total_rows,
        row_groups,
        requests,
        bytes_fetched,
    })
}

/// Computes per-row-group row counts, file-relative first row indexes and projected sizes.
pub(crate) fn summarize(
    metadata: &ParquetMetaData,
    projected: &ProjectedColumns,
) -> Result<(u64, Vec<RowGroupInfo>), FooterIssue> {
    let schema = metadata.file_metadata().schema_descr();
    if projected.matching == ColumnMatch::FieldId {
        let arrow = parquet_to_arrow_schema(schema, metadata.file_metadata().key_value_metadata())
            .map_err(|e| FooterIssue::Invalid(format!("arrow schema: {e}")))?;
        if let Some(column) = missing_field_id(arrow.fields(), "") {
            return Err(FooterIssue::MissingFieldId(column));
        }
    }
    let projected_roots: Vec<bool> = schema
        .root_schema()
        .get_fields()
        .iter()
        .map(|field| {
            let info = field.get_basic_info();
            let id = info.has_id().then(|| i64::from(info.id()));
            projected.matches(field.name(), id)
        })
        .collect();
    let projected_leaves: Vec<bool> = (0..schema.num_columns())
        .map(|leaf| projected_roots[schema.get_column_root_idx(leaf)])
        .collect();

    let mut next_row = 0u64;
    let mut row_groups = Vec::with_capacity(metadata.num_row_groups());
    for (index, rg) in metadata.row_groups().iter().enumerate() {
        let index = u32::try_from(index).map_err(|_| "too many row groups".to_string())?;
        let num_rows = u64::try_from(rg.num_rows())
            .map_err(|_| format!("row group {index} has a negative row count"))?;
        if rg.columns().len() != projected_leaves.len() {
            return Err(FooterIssue::Invalid(format!(
                "row group {index} has {} column chunks, schema has {} leaves",
                rg.columns().len(),
                projected_leaves.len()
            )));
        }
        let mut compressed = 0u64;
        let mut uncompressed = 0u64;
        let mut worker_reads = 0;
        for (chunk, _) in rg
            .columns()
            .iter()
            .zip(&projected_leaves)
            .filter(|(_, projected)| **projected)
        {
            compressed += non_negative(chunk.compressed_size(), index)?;
            uncompressed += non_negative(chunk.uncompressed_size(), index)?;
            // Budget one range per column without assuming any coalescing.
            // A dictionary fallback can fetch the dictionary page separately.
            let dictionary_prefetch = chunk.dictionary_page_offset().is_some()
                && !chunk.page_encoding_stats_mask().is_some_and(|mask| {
                    mask.is_only(parquet::basic::Encoding::RLE_DICTIONARY)
                        || mask.is_only(parquet::basic::Encoding::PLAIN_DICTIONARY)
                });
            worker_reads += 1 + usize::from(dictionary_prefetch);
        }
        row_groups.push(RowGroupInfo {
            index,
            first_row_index: next_row,
            num_rows,
            projected_compressed_bytes: compressed,
            projected_uncompressed_bytes: uncompressed,
            worker_reads,
        });
        next_row = next_row
            .checked_add(num_rows)
            .ok_or_else(|| "row count overflow".to_string())?;
    }
    // The footer's own consistency, by the rule leaves apply to the same footer.
    let total = axon_scan_task::delta::footer_rows(
        metadata.file_metadata().num_rows(),
        metadata.row_groups().iter().map(|rg| rg.num_rows()),
    )
    .map_err(|e| FooterIssue::Invalid(e.to_string()))?;
    debug_assert_eq!(total, next_row);
    Ok((next_row, row_groups))
}

fn non_negative(value: i64, row_group: u32) -> Result<u64, String> {
    u64::try_from(value).map_err(|_| format!("row group {row_group} has a negative column size"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{ArrayRef, RecordBatch, StringArray, StructArray};
    use arrow_schema::{DataType as ArrowType, Field, Fields, Schema};
    use delta_kernel::schema::{DataType, MetadataValue, StructField, StructType};
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};

    use super::*;

    const ROWS: usize = 20;

    fn with_id(field: Field, id: Option<i32>) -> Field {
        match id {
            Some(id) => field.with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )])),
            None => field,
        }
    }

    fn strings(width: usize) -> ArrayRef {
        let values: Vec<String> = (0..ROWS).map(|i| format!("{i:0>width$}")).collect();
        Arc::new(StringArray::from(values))
    }

    fn write(fields: Vec<Field>, arrays: Vec<ArrayRef>) -> ParquetMetaData {
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let len = bytes.len() as u64;
        let mut decoder = ParquetMetaDataPushDecoder::try_new(len).unwrap();
        decoder.push_range(0..len, bytes.into()).unwrap();
        match decoder.try_decode().unwrap() {
            DecodeResult::Data(metadata) => metadata,
            other => panic!("{other:?}"),
        }
    }

    /// A one-row-group file whose string columns are `(name, field id, bytes per value)`.
    fn metadata(columns: &[(&str, Option<i32>, usize)]) -> ParquetMetaData {
        let fields = columns
            .iter()
            .map(|(name, id, _)| with_id(Field::new(*name, ArrowType::Utf8, true), *id))
            .collect();
        let arrays = columns
            .iter()
            .map(|(_, _, width)| strings(*width))
            .collect();
        write(fields, arrays)
    }

    /// A kernel physical field, with a `parquet.field.id` when `id` is set.
    fn physical(name: &str, data_type: DataType, id: Option<i64>) -> StructField {
        let field = StructField::nullable(name, data_type);
        match id {
            Some(id) => field.with_metadata([("parquet.field.id", MetadataValue::Number(id))]),
            None => field,
        }
    }

    fn projected(matching: ColumnMatch, fields: Vec<StructField>) -> ProjectedColumns {
        ProjectedColumns::new(matching, Arc::new(StructType::try_new(fields).unwrap()))
    }

    fn sized(metadata: &ParquetMetaData, projected: &ProjectedColumns) -> u64 {
        let (_, row_groups) = summarize(metadata, projected).unwrap();
        row_groups
            .iter()
            .map(|rg| rg.projected_uncompressed_bytes)
            .sum()
    }

    /// Uncompressed bytes of the column chunks under root column `root`.
    fn chunks(metadata: &ParquetMetaData, root: &str) -> u64 {
        metadata.row_groups()[0]
            .columns()
            .iter()
            .filter(|c| c.column_descr().path().parts()[0] == root)
            .map(|c| c.uncompressed_size() as u64)
            .sum()
    }

    #[test]
    fn id_mode_matches_field_ids_not_reused_names() {
        // `col-b` reuses the projected column's physical name but carries another id.
        let md = metadata(&[("col-a", Some(1), 500), ("col-b", Some(2), 5)]);
        let (a, b) = (chunks(&md, "col-a"), chunks(&md, "col-b"));
        assert!(a > 10 * b);
        let p = projected(
            ColumnMatch::FieldId,
            vec![physical("col-b", DataType::STRING, Some(1))],
        );
        assert_eq!(sized(&md, &p), a, "only the field with id 1 counts");
    }

    #[test]
    fn id_mode_sizes_an_id_absent_from_the_file_as_zero() {
        // A column added after the file was written: leaves null-fill it.
        let md = metadata(&[("col-a", Some(1), 500), ("col-b", Some(2), 5)]);
        let p = projected(
            ColumnMatch::FieldId,
            vec![physical("col-a", DataType::STRING, Some(3))],
        );
        assert_eq!(sized(&md, &p), 0, "a name match alone never counts");
    }

    #[test]
    fn name_mode_ignores_field_ids() {
        let md = metadata(&[("col-a", Some(1), 500), ("col-b", Some(2), 5)]);
        let p = projected(
            ColumnMatch::Name,
            vec![physical("col-b", DataType::STRING, Some(1))],
        );
        assert_eq!(sized(&md, &p), chunks(&md, "col-b"));
    }

    #[test]
    fn id_mode_files_without_field_ids_fail_closed() {
        let p = projected(
            ColumnMatch::FieldId,
            vec![physical("col-b", DataType::STRING, Some(2))],
        );
        // No field ids at all: never read by name.
        let without_ids = metadata(&[("col-a", None, 500), ("col-b", None, 5)]);
        assert_eq!(
            summarize(&without_ids, &p).unwrap_err(),
            FooterIssue::MissingFieldId("col-a".into())
        );
        // One root column without an id is enough, even when it is not projected.
        let mixed = metadata(&[("col-a", None, 500), ("col-b", Some(2), 5)]);
        assert_eq!(
            summarize(&mixed, &p).unwrap_err(),
            FooterIssue::MissingFieldId("col-a".into())
        );
        // Every file is checked, whatever the projection (COUNT(*) included).
        let empty = projected(ColumnMatch::FieldId, vec![]);
        assert_eq!(
            summarize(&without_ids, &empty).unwrap_err(),
            FooterIssue::MissingFieldId("col-a".into())
        );
        // Name mode never needs ids.
        let by_name = projected(
            ColumnMatch::Name,
            vec![physical("col-b", DataType::STRING, None)],
        );
        assert_eq!(sized(&without_ids, &by_name), chunks(&without_ids, "col-b"));
    }

    /// `s: struct<a: string (wide), b: string>` (ids 5, 6, 7 when `ids`) and `c: string` (id 8).
    fn nested_file(ids: bool, child_b_id: bool) -> ParquetMetaData {
        let id = |n: i32| ids.then_some(n);
        let children = Fields::from(vec![
            with_id(Field::new("a", ArrowType::Utf8, true), id(6)),
            with_id(
                Field::new("b", ArrowType::Utf8, true),
                id(7).filter(|_| child_b_id),
            ),
        ]);
        let s = StructArray::new(children.clone(), vec![strings(400), strings(3)], None);
        write(
            vec![
                with_id(Field::new("s", ArrowType::Struct(children), true), id(5)),
                with_id(Field::new("c", ArrowType::Utf8, true), id(8)),
            ],
            vec![Arc::new(s), strings(3)],
        )
    }

    fn nested_physical(ids: bool) -> StructField {
        let id = |n: i64| ids.then_some(n);
        let inner = StructType::try_new([
            physical("a", DataType::STRING, id(6)),
            physical("b", DataType::STRING, id(7)),
        ])
        .unwrap();
        physical("s", DataType::Struct(Box::new(inner)), id(5))
    }

    #[test]
    fn struct_columns_size_all_their_leaves_in_name_and_id_mode() {
        let by_name = nested_file(false, false);
        let p = projected(ColumnMatch::Name, vec![nested_physical(false)]);
        let s = chunks(&by_name, "s");
        assert!(s > 4 * chunks(&by_name, "c"));
        assert_eq!(sized(&by_name, &p), s, "both struct leaves, not `c`");

        let by_id = nested_file(true, true);
        let p = projected(ColumnMatch::FieldId, vec![nested_physical(true)]);
        assert_eq!(sized(&by_id, &p), chunks(&by_id, "s"));
    }

    #[test]
    fn id_mode_refuses_a_nested_column_without_a_field_id() {
        let file = nested_file(true, false);
        let p = projected(ColumnMatch::FieldId, vec![nested_physical(true)]);
        assert_eq!(
            summarize(&file, &p).unwrap_err(),
            FooterIssue::MissingFieldId("s.b".into())
        );
        // An unprojected nested field without an id fails the file too.
        let only_c = projected(
            ColumnMatch::FieldId,
            vec![physical("c", DataType::STRING, Some(8))],
        );
        assert_eq!(
            summarize(&file, &only_c).unwrap_err(),
            FooterIssue::MissingFieldId("s.b".into())
        );
        let none = projected(ColumnMatch::FieldId, vec![]);
        assert_eq!(
            summarize(&file, &none).unwrap_err(),
            FooterIssue::MissingFieldId("s.b".into())
        );
        // With ids everywhere, an unprojected struct is fine and sizes as 0 bytes.
        let complete = nested_file(true, true);
        assert_eq!(sized(&complete, &only_c), chunks(&complete, "c"));
    }

    fn id(field: Field, id: Option<i32>) -> Arc<Field> {
        Arc::new(with_id(field, id))
    }

    #[test]
    fn id_check_covers_structs_in_lists_and_maps_but_not_wrappers() {
        let item = |child_id: Option<i32>| {
            Field::new(
                "item",
                ArrowType::Struct(Fields::from(vec![id(
                    Field::new("x", ArrowType::Int64, true),
                    child_id,
                )])),
                true,
            )
        };
        // List element wrapper without an id: exempt; its struct child must carry one.
        let list = |child_id| {
            Fields::from(vec![id(
                Field::new("l", ArrowType::List(Arc::new(item(child_id))), true),
                Some(1),
            )])
        };
        assert_eq!(missing_field_id(&list(Some(2)), ""), None);
        assert_eq!(missing_field_id(&list(None), ""), Some("l.x".into()));
        // Map entries/key/value wrappers without ids: exempt; a struct value's children are not.
        let map = |child_id| {
            let entries = Field::new(
                "entries",
                ArrowType::Struct(Fields::from(vec![
                    Field::new("key", ArrowType::Utf8, false),
                    item(child_id).with_name("value"),
                ])),
                false,
            );
            Fields::from(vec![id(
                Field::new("m", ArrowType::Map(Arc::new(entries), false), true),
                Some(1),
            )])
        };
        assert_eq!(missing_field_id(&map(Some(2)), ""), None);
        assert_eq!(missing_field_id(&map(None), ""), Some("m.x".into()));
        // A top-level column without an id.
        let top = Fields::from(vec![id(Field::new("t", ArrowType::Int64, true), None)]);
        assert_eq!(missing_field_id(&top, ""), Some("t".into()));
    }
}
