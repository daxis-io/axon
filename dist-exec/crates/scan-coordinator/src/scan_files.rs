//! Turns kernel `ScanMetadata` into per-file planning inputs.
//!
//! `ScanFile::dv_info` keeps its descriptor `pub(crate)` in kernel 0.30.1 and has no accessor, so
//! the exact deletion vector descriptor is read a second time, from the `deletionVector.*`
//! columns of `ScanMetadata::scan_files` (the scan-row projection of `add.deletionVector`, not a
//! second read of the log). Every visited row is then checked against the `ScanFile` the kernel
//! produced for the same row:
//!
//! * the descriptor must pass kernel's own `DeletionVectorDescriptor::try_new` validation, and
//! * `DvInfo::from(descriptor)` must **equal** the kernel's `DvInfo` (`DvInfo` is public,
//!   `PartialEq` and `From<DeletionVectorDescriptor>`), which compares all five fields — storage
//!   type, path or inline payload, offset, size and cardinality — not only the presence and
//!   cardinality its accessors expose. Equal `DvInfo`s read the same rows through kernel's
//!   `DvInfo::get_row_indexes`, so no plan-time DV read is needed for this check.
//!
//! The planner also compares kernel's `DeletionVectorDescriptor::absolute_path` with the location
//! Axon resolves (see `resolve_file`). When kernel gains a borrowed descriptor accessor this
//! module can drop its visitor and keep only those checks.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use axon_scan_task::{DeletionVectorDescriptorV1, DvStorageTypeV1};
use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::engine_data::{FilteredRowVisitor, GetData, RowIndexIterator, TypedGetData};
use delta_kernel::expressions::ColumnName;
use delta_kernel::scan::state::{DvInfo, ScanFile};
use delta_kernel::scan::ScanMetadata;
use delta_kernel::schema::DataType;
use delta_kernel::KernelResult;
use serde_json::Value;

use crate::PlanError;

/// One file selected by the kernel scan, with everything a leaf needs except row groups.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LogFile {
    /// `add.path` as written in the log until the planner resolves it to the file's absolute URL
    /// (see `resolve_file`).
    pub path: String,
    pub size: u64,
    pub modification_time: i64,
    pub num_records: Option<u64>,
    pub partition_values: BTreeMap<String, Option<String>>,
    pub deletion_vector: Option<DeletionVectorDescriptorV1>,
    /// `deletion_vector` as kernel's validated descriptor, equal to the kernel's own `DvInfo`
    /// for this file (always the descriptor as logged, before any root rebasing).
    pub kernel_deletion_vector: Option<DeletionVectorDescriptor>,
    pub transform: Option<Value>,
}

/// The `deletionVector.*` values of one selected scan row.
#[derive(Debug)]
struct RawDvRow {
    path: String,
    deletion_vector: Option<DeletionVectorDescriptorV1>,
}

static DV_COLUMNS: LazyLock<(Vec<ColumnName>, Vec<DataType>)> = LazyLock::new(|| {
    let dv = |leaf: &str| ColumnName::new(["deletionVector", leaf]);
    (
        vec![
            ColumnName::new(["path"]),
            dv("storageType"),
            dv("pathOrInlineDv"),
            dv("offset"),
            dv("sizeInBytes"),
            dv("cardinality"),
        ],
        vec![
            DataType::STRING,
            DataType::STRING,
            DataType::STRING,
            DataType::INTEGER,
            DataType::INTEGER,
            DataType::LONG,
        ],
    )
});

#[derive(Default)]
struct DvVisitor {
    rows: Vec<RawDvRow>,
}

impl FilteredRowVisitor for DvVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&DV_COLUMNS.0, &DV_COLUMNS.1)
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> KernelResult<()> {
        for row in rows {
            // Mirrors the kernel's ScanFileVisitor: a null path means "not an add".
            let Some(path) = getters[0].get_opt(row, "path")? else {
                continue;
            };
            let storage_type: Option<String> =
                getters[1].get_opt(row, "deletionVector.storageType")?;
            let deletion_vector = match storage_type {
                None => None,
                Some(storage_type) => Some(DeletionVectorDescriptorV1 {
                    storage_type: parse_storage_type(&storage_type)?,
                    path_or_inline_dv: getters[2].get(row, "deletionVector.pathOrInlineDv")?,
                    offset: getters[3].get_opt(row, "deletionVector.offset")?,
                    size_in_bytes: getters[4].get(row, "deletionVector.sizeInBytes")?,
                    cardinality: getters[5].get(row, "deletionVector.cardinality")?,
                }),
            };
            self.rows.push(RawDvRow {
                path,
                deletion_vector,
            });
        }
        Ok(())
    }
}

fn parse_storage_type(value: &str) -> KernelResult<DvStorageTypeV1> {
    match value {
        "u" => Ok(DvStorageTypeV1::Uuid),
        "i" => Ok(DvStorageTypeV1::Inline),
        "p" => Ok(DvStorageTypeV1::AbsolutePath),
        other => Err(delta_kernel::KernelError::DeletionVector(format!(
            "unsupported deletion vector storageType {other:?}"
        ))),
    }
}

fn push_scan_file(files: &mut Vec<ScanFile>, file: ScanFile) {
    files.push(file);
}

/// Partition columns of the table, as `(physical name used as the add.partitionValues key)`.
pub(crate) struct PartitionKeys(pub Vec<String>);

/// Extracts the selected files of one `ScanMetadata` batch.
pub(crate) fn collect_batch(
    metadata: &ScanMetadata,
    partition_keys: &PartitionKeys,
    out: &mut Vec<LogFile>,
) -> Result<(), PlanError> {
    let scan_files = metadata.visit_scan_files(Vec::new(), push_scan_file)?;
    let mut dv_visitor = DvVisitor::default();
    dv_visitor.visit_rows_of(&metadata.scan_files)?;
    if scan_files.len() != dv_visitor.rows.len() {
        return Err(PlanError::InvalidLog(format!(
            "kernel visited {} scan files but {} deletion-vector rows",
            scan_files.len(),
            dv_visitor.rows.len()
        )));
    }
    for (file, raw) in scan_files.into_iter().zip(dv_visitor.rows) {
        out.push(to_log_file(file, raw, partition_keys)?);
    }
    Ok(())
}

fn to_log_file(
    file: ScanFile,
    raw: RawDvRow,
    partition_keys: &PartitionKeys,
) -> Result<LogFile, PlanError> {
    if file.path != raw.path {
        return Err(PlanError::InvalidLog(format!(
            "scan row order mismatch: kernel file {} vs deletion-vector row {}",
            file.path, raw.path
        )));
    }
    // Cross-check our column read against the kernel's own descriptor for this row: validated
    // by kernel, then compared field by field through `DvInfo` equality.
    let kernel_deletion_vector = raw
        .deletion_vector
        .as_ref()
        .map(|dv| kernel_descriptor(&file.path, dv))
        .transpose()?;
    let ours = kernel_deletion_vector
        .clone()
        .map(DvInfo::from)
        .unwrap_or_default();
    if ours != file.dv_info {
        return Err(PlanError::InvalidLog(format!(
            "deletion vector of {} disagrees with the kernel's DvInfo: Axon read {ours:?}, \
             kernel holds {:?}",
            file.path, file.dv_info
        )));
    }
    let size = u64::try_from(file.size)
        .map_err(|_| PlanError::InvalidLog(format!("negative size for {}", file.path)))?;
    let transform = file
        .transform
        .as_deref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|source| PlanError::Serialize {
            what: format!("transform of {}", file.path),
            source,
        })?;
    // The kernel map omits null values; make every partition column explicit.
    let partition_values = partition_keys
        .0
        .iter()
        .map(|key| (key.clone(), file.partition_values.get(key).cloned()))
        .collect();
    Ok(LogFile {
        path: file.path,
        size,
        modification_time: file.modification_time,
        num_records: file.stats.map(|s| s.num_records),
        partition_values,
        deletion_vector: raw.deletion_vector,
        kernel_deletion_vector,
        transform,
    })
}

/// Axon's descriptor as kernel's [`DeletionVectorDescriptor`], validated by kernel's own
/// constructor (non-negative size, cardinality and offset; no offset on an inline vector; a
/// `u` path ending in a Z85 UUID; a `p` path that parses as a URL).
pub(crate) fn kernel_descriptor(
    path: &str,
    dv: &DeletionVectorDescriptorV1,
) -> Result<DeletionVectorDescriptor, PlanError> {
    let storage_type = match dv.storage_type {
        DvStorageTypeV1::Uuid => DeletionVectorStorageType::PersistedRelative,
        DvStorageTypeV1::Inline => DeletionVectorStorageType::Inline,
        DvStorageTypeV1::AbsolutePath => DeletionVectorStorageType::PersistedAbsolute,
    };
    DeletionVectorDescriptor::try_new(
        storage_type,
        dv.path_or_inline_dv.clone(),
        dv.offset,
        dv.size_in_bytes,
        dv.cardinality,
    )
    .map_err(|e| PlanError::InvalidLog(format!("deletion vector of {path}: {e}")))
}
