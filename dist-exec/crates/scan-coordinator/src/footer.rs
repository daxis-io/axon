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

/// The projected physical columns, matched against Parquet root fields by name or field id.
#[derive(Debug, Clone, Default)]
pub(crate) struct ProjectedColumns {
    pub names: HashSet<String>,
    pub field_ids: HashSet<i32>,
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
    let projected_leaves: Vec<bool> = (0..schema.num_columns())
        .map(|leaf| {
            let root = schema.get_column_root(leaf);
            let info = root.get_basic_info();
            projected.names.contains(root.name())
                || (info.has_id() && projected.field_ids.contains(&info.id()))
        })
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
