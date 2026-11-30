//! Parquet footer reads sized from the Delta log.
//!
//! The file size comes from `add.size`, so the footer is read with one suffix range request
//! (`[size - prefetch, size)`) and never needs a HEAD request. If the prefetch is too short the
//! push decoder asks for the exact missing range.

use std::collections::HashSet;
use std::sync::Arc;

use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};
use parquet::DecodeResult;

use crate::PlanError;

/// How a Parquet root field is matched to a projected physical column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnMatch {
    /// Column mapping `None` (logical name) or `Name` (physical name): match by name only;
    /// Parquet field ids are ignored.
    Name,
    /// Column mapping `Id`: match by Parquet field id only. Only when the file carries no field
    /// id on any root field (a writer that omitted ids) does matching fall back to the physical
    /// name.
    FieldId,
}

/// The projected physical columns of a scan.
#[derive(Debug, Clone)]
pub(crate) struct ProjectedColumns {
    pub matching: ColumnMatch,
    /// Physical names (equal to logical names without column mapping).
    pub names: HashSet<String>,
    /// `parquet.field.id`s of the physical columns (column mapping `Id` only).
    pub field_ids: HashSet<i32>,
}

impl ProjectedColumns {
    fn matches(&self, name: &str, field_id: Option<i32>, file_has_field_ids: bool) -> bool {
        match self.matching {
            ColumnMatch::Name => self.names.contains(name),
            ColumnMatch::FieldId if file_has_field_ids => {
                field_id.is_some_and(|id| self.field_ids.contains(&id))
            }
            ColumnMatch::FieldId => self.names.contains(name),
        }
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
                return Err(footer_err("decoder finished without metadata".into()))
            }
        }
    };
    let (total_rows, row_groups) = summarize(&metadata, &projected).map_err(footer_err)?;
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
) -> Result<(u64, Vec<RowGroupInfo>), String> {
    let schema = metadata.file_metadata().schema_descr();
    let roots = schema.root_schema().get_fields();
    let file_has_field_ids = roots.iter().any(|f| f.get_basic_info().has_id());
    let projected_roots: Vec<bool> = roots
        .iter()
        .map(|field| {
            let info = field.get_basic_info();
            let id = info.has_id().then(|| info.id());
            projected.matches(field.name(), id, file_has_field_ids)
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
            return Err(format!(
                "row group {index} has {} column chunks, schema has {} leaves",
                rg.columns().len(),
                projected_leaves.len()
            ));
        }
        let mut compressed = 0u64;
        let mut uncompressed = 0u64;
        for (chunk, _) in rg
            .columns()
            .iter()
            .zip(&projected_leaves)
            .filter(|(_, projected)| **projected)
        {
            compressed += non_negative(chunk.compressed_size(), index)?;
            uncompressed += non_negative(chunk.uncompressed_size(), index)?;
        }
        row_groups.push(RowGroupInfo {
            index,
            first_row_index: next_row,
            num_rows,
            projected_compressed_bytes: compressed,
            projected_uncompressed_bytes: uncompressed,
        });
        next_row = next_row
            .checked_add(num_rows)
            .ok_or_else(|| "row count overflow".to_string())?;
    }
    let declared = u64::try_from(metadata.file_metadata().num_rows())
        .map_err(|_| "negative file row count".to_string())?;
    if declared != next_row {
        return Err(format!(
            "footer declares {declared} rows but its row groups hold {next_row}"
        ));
    }
    Ok((next_row, row_groups))
}

fn non_negative(value: i64, row_group: u32) -> Result<u64, String> {
    u64::try_from(value).map_err(|_| format!("row group {row_group} has a negative column size"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{ArrayRef, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};

    use super::*;

    /// A one-row-group file whose string columns are `(name, field id, bytes per value)`.
    fn metadata(columns: &[(&str, Option<i32>, usize)]) -> ParquetMetaData {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, id, _)| {
                let field = Field::new(*name, DataType::Utf8, true);
                match id {
                    Some(id) => field.with_metadata(HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_string(),
                        id.to_string(),
                    )])),
                    None => field,
                }
            })
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let arrays: Vec<ArrayRef> = columns
            .iter()
            .map(|(_, _, width)| {
                let values: Vec<String> = (0..20).map(|i| format!("{i:0>width$}")).collect();
                Arc::new(StringArray::from(values)) as ArrayRef
            })
            .collect();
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

    fn projected(matching: ColumnMatch, names: &[&str], ids: &[i32]) -> ProjectedColumns {
        ProjectedColumns {
            matching,
            names: names.iter().map(|s| s.to_string()).collect(),
            field_ids: ids.iter().copied().collect(),
        }
    }

    fn sized(metadata: &ParquetMetaData, projected: &ProjectedColumns) -> u64 {
        let (_, row_groups) = summarize(metadata, projected).unwrap();
        row_groups
            .iter()
            .map(|rg| rg.projected_uncompressed_bytes)
            .sum()
    }

    /// Uncompressed bytes of each column chunk, by column name.
    fn chunk(metadata: &ParquetMetaData, name: &str) -> u64 {
        let rg = &metadata.row_groups()[0];
        let chunk = rg
            .columns()
            .iter()
            .find(|c| c.column_descr().name() == name)
            .unwrap();
        chunk.uncompressed_size() as u64
    }

    #[test]
    fn id_mode_matches_field_ids_not_reused_names() {
        // `col-b` reuses the physical name of the projected column but carries another id.
        let md = metadata(&[("col-a", Some(1), 500), ("col-b", Some(2), 5)]);
        let (a, b) = (chunk(&md, "col-a"), chunk(&md, "col-b"));
        assert!(a > 10 * b);
        // Projected column: physical name `col-b`, field id 1.
        let p = projected(ColumnMatch::FieldId, &["col-b"], &[1]);
        assert_eq!(sized(&md, &p), a, "only the field with id 1 counts");
        let p = projected(ColumnMatch::FieldId, &["col-a"], &[3]);
        assert_eq!(sized(&md, &p), 0, "a name match alone never counts");
    }

    #[test]
    fn name_mode_ignores_field_ids() {
        let md = metadata(&[("col-a", Some(1), 500), ("col-b", Some(2), 5)]);
        let p = projected(ColumnMatch::Name, &["col-b"], &[1]);
        assert_eq!(sized(&md, &p), chunk(&md, "col-b"));
    }

    #[test]
    fn id_mode_falls_back_to_names_only_when_the_file_has_no_ids() {
        let without_ids = metadata(&[("col-a", None, 500), ("col-b", None, 5)]);
        let p = projected(ColumnMatch::FieldId, &["col-b"], &[1]);
        assert_eq!(sized(&without_ids, &p), chunk(&without_ids, "col-b"));
        // Once any root field carries an id, id-less fields no longer match by name.
        let mixed = metadata(&[("col-a", Some(1), 500), ("col-b", None, 5)]);
        let p = projected(ColumnMatch::FieldId, &["col-b"], &[7]);
        assert_eq!(sized(&mixed, &p), 0);
    }
}
