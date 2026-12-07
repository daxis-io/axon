//! Turns kernel `ScanMetadata` into per-file planning inputs.
//!
//! Each file's deletion vector descriptor is kernel's own, borrowed from the `ScanFile`
//! (`ScanFile::deletion_vector_descriptor`, a Daxis fork accessor): it fills Axon's
//! `DeletionVectorDescriptorV1` field by field, after kernel's `DeletionVectorDescriptor::try_new`
//! validates it (the log-replay visitor builds descriptors without that check). The planner then
//! compares kernel's `DeletionVectorDescriptor::absolute_path` with the location Axon resolves
//! (see `resolve_file`).
//!
//! The scan rows are still visited once more, for two columns: `path` and the raw `stats`
//! string. Kernel parses `numRecords` as `u64` and turns any failure into "no stats", so a
//! present but invalid count would otherwise read as absent; Axon refuses it as a corrupt log
//! (`raw_num_records`).

use std::collections::BTreeMap;
use std::sync::LazyLock;

use axon_scan_task::{DeletionVectorDescriptorV1, DvStorageTypeV1};
use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::engine_data::{FilteredRowVisitor, GetData, RowIndexIterator, TypedGetData};
use delta_kernel::expressions::ColumnName;
use delta_kernel::scan::state::ScanFile;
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
    /// Kernel's descriptor for this file, validated by `try_new` (always the descriptor as
    /// logged, before any root rebasing). `deletion_vector` is its field-by-field copy.
    pub kernel_deletion_vector: Option<DeletionVectorDescriptor>,
    pub transform: Option<Value>,
}

/// The `stats` value of one selected scan row.
#[derive(Debug)]
struct RawStatsRow {
    path: String,
    /// `add.stats` exactly as logged (a JSON string), or `None` when the action has none.
    stats: Option<String>,
}

static STATS_COLUMNS: LazyLock<(Vec<ColumnName>, Vec<DataType>)> = LazyLock::new(|| {
    (
        vec![ColumnName::new(["path"]), ColumnName::new(["stats"])],
        vec![DataType::STRING, DataType::STRING],
    )
});

#[derive(Default)]
struct StatsVisitor {
    rows: Vec<RawStatsRow>,
}

impl FilteredRowVisitor for StatsVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&STATS_COLUMNS.0, &STATS_COLUMNS.1)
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
            let stats: Option<String> = getters[1].get_opt(row, "stats")?;
            self.rows.push(RawStatsRow { path, stats });
        }
        Ok(())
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
    let mut stats_visitor = StatsVisitor::default();
    stats_visitor.visit_rows_of(&metadata.scan_files)?;
    if scan_files.len() != stats_visitor.rows.len() {
        return Err(PlanError::InvalidLog(format!(
            "kernel visited {} scan files but {} stats rows",
            scan_files.len(),
            stats_visitor.rows.len()
        )));
    }
    for (file, raw) in scan_files.into_iter().zip(stats_visitor.rows) {
        out.push(to_log_file(file, raw, partition_keys)?);
    }
    Ok(())
}

fn to_log_file(
    file: ScanFile,
    raw: RawStatsRow,
    partition_keys: &PartitionKeys,
) -> Result<LogFile, PlanError> {
    if file.path != raw.path {
        return Err(PlanError::InvalidLog(format!(
            "scan row order mismatch: kernel file {} vs stats row {}",
            file.path, raw.path
        )));
    }
    // Kernel's own descriptor, revalidated by kernel's constructor and copied into the task DTO.
    let kernel_deletion_vector = file
        .deletion_vector_descriptor()
        .map(|dv| validated_descriptor(&file.path, dv))
        .transpose()?;
    let deletion_vector = kernel_deletion_vector
        .as_ref()
        .map(|dv| task_descriptor(&file.path, dv))
        .transpose()?;
    // `numRecords` from the logged stats. Kernel parses it as `u64` and turns any failure into
    // "no stats", so a present but invalid count would otherwise read as absent.
    let num_records = raw_num_records(&file.path, raw.stats.as_deref())?;
    if num_records != file.stats.as_ref().map(|s| s.num_records) {
        return Err(PlanError::InvalidLog(format!(
            "stats.numRecords of {} reads as {num_records:?}, but kernel parsed {:?}",
            file.path,
            file.stats.as_ref().map(|s| s.num_records)
        )));
    }
    let size = u64::try_from(file.size)
        .map_err(|_| PlanError::InvalidLog(format!("negative size for {}", file.path)))?;
    // Decimal partition values wider than 64 bits travel as digit strings (`kernel_json`).
    let transform = file
        .transform
        .as_deref()
        .map(axon_scan_task::kernel_json::to_value)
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
        num_records,
        partition_values,
        deletion_vector,
        kernel_deletion_vector,
        transform,
    })
}

/// Kernel's descriptor for a file, rebuilt through kernel's validating constructor
/// (`DeletionVectorDescriptor::try_new`: non-negative size, cardinality and offset; no offset on
/// an inline vector; a `u` path ending in a Z85 UUID; a `p` path that parses as a URL).
fn validated_descriptor(
    path: &str,
    dv: &DeletionVectorDescriptor,
) -> Result<DeletionVectorDescriptor, PlanError> {
    DeletionVectorDescriptor::try_new(
        dv.storage_type,
        dv.path_or_inline_dv.clone(),
        dv.offset,
        dv.size_in_bytes,
        dv.cardinality,
    )
    .map_err(|e| PlanError::InvalidLog(format!("deletion vector of {path}: {e}")))
}

/// The task contract's copy of kernel's descriptor: the same five fields. The contract carries
/// only the protocol's `u`, `i` and `p` storage types; any other kernel storage type (the `r`
/// relative-path type of kernel's `adaptive-metadata-in-dev` feature) is refused.
fn task_descriptor(
    path: &str,
    dv: &DeletionVectorDescriptor,
) -> Result<DeletionVectorDescriptorV1, PlanError> {
    #[allow(unreachable_patterns)]
    let storage_type = match dv.storage_type {
        DeletionVectorStorageType::PersistedRelative => DvStorageTypeV1::Uuid,
        DeletionVectorStorageType::Inline => DvStorageTypeV1::Inline,
        DeletionVectorStorageType::PersistedAbsolute => DvStorageTypeV1::AbsolutePath,
        other => {
            return Err(PlanError::UnsupportedFeature {
                feature: format!("deletion vector storage type {other}"),
                reason: format!("{path}: leaves read only the u, i and p storage types"),
            })
        }
    };
    Ok(DeletionVectorDescriptorV1 {
        storage_type,
        path_or_inline_dv: dv.path_or_inline_dv.clone(),
        offset: dv.offset,
        size_in_bytes: dv.size_in_bytes,
        cardinality: dv.cardinality,
    })
}

/// `stats.numRecords` of one `add`: `None` when the action has no stats or its stats carry no
/// `numRecords` (or a JSON `null`), the count when it is a non-negative integer. A present count
/// that is negative, fractional or not a number, or stats that are not a JSON object, are a
/// corrupt log ([`PlanError::InvalidLog`]).
pub(crate) fn raw_num_records(path: &str, stats: Option<&str>) -> Result<Option<u64>, PlanError> {
    let Some(stats) = stats else {
        return Ok(None);
    };
    let invalid = |what: String| PlanError::InvalidLog(format!("stats of {path}: {what}"));
    let stats: serde_json::Map<String, Value> =
        serde_json::from_str(stats).map_err(|e| invalid(format!("not a JSON object ({e})")))?;
    match stats.get("numRecords") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n
            .as_u64()
            .map(Some)
            .ok_or_else(|| invalid(format!("numRecords {n} is not a non-negative integer"))),
        Some(other) => Err(invalid(format!("numRecords {other} is not a number"))),
    }
}

/// Axon's descriptor as kernel's [`DeletionVectorDescriptor`], validated by kernel's own
/// constructor (non-negative size, cardinality and offset; no offset on an inline vector; a
/// `u` path ending in a Z85 UUID; a `p` path that parses as a URL).
#[cfg(test)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use delta_kernel::scan::state::DvInfo;

    const UUID_Z85: &str = "vBn[lx{q8@P<9BNH/isA";

    fn dv(offset: Option<i32>, cardinality: i64) -> DeletionVectorDescriptorV1 {
        DeletionVectorDescriptorV1 {
            storage_type: DvStorageTypeV1::Uuid,
            path_or_inline_dv: UUID_Z85.into(),
            offset,
            size_in_bytes: 40,
            cardinality,
        }
    }

    /// A scan file whose `DvInfo` holds `kernel` exactly as given (no `try_new`), as kernel's
    /// log-replay visitor builds it.
    fn scan_file(kernel: Option<DeletionVectorDescriptor>) -> ScanFile {
        ScanFile {
            path: "f.parquet".into(),
            size: 10,
            modification_time: 0,
            stats: None,
            dv_info: kernel.map(DvInfo::from).unwrap_or_default(),
            transform: None,
            partition_values: Default::default(),
        }
    }

    fn log_file(kernel: Option<DeletionVectorDescriptor>) -> Result<LogFile, PlanError> {
        let raw = RawStatsRow {
            path: "f.parquet".into(),
            stats: None,
        };
        to_log_file(scan_file(kernel), raw, &PartitionKeys(Vec::new()))
    }

    fn raw(
        storage_type: DeletionVectorStorageType,
        path: &str,
        offset: Option<i32>,
        size: i32,
        cardinality: i64,
    ) -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type,
            path_or_inline_dv: path.into(),
            offset,
            size_in_bytes: size,
            cardinality,
        }
    }

    #[test]
    fn the_task_descriptor_is_kernels_field_by_field() {
        for (storage_type, ours, path, offset) in [
            (
                DeletionVectorStorageType::PersistedRelative,
                DvStorageTypeV1::Uuid,
                format!("ab{UUID_Z85}"),
                Some(7),
            ),
            (
                DeletionVectorStorageType::Inline,
                DvStorageTypeV1::Inline,
                "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L".to_string(),
                None,
            ),
            (
                DeletionVectorStorageType::PersistedAbsolute,
                DvStorageTypeV1::AbsolutePath,
                "s3://bucket/table/dv.bin".to_string(),
                Some(1),
            ),
        ] {
            let kernel = raw(storage_type, &path, offset, 40, 3);
            let file = log_file(Some(kernel.clone())).unwrap();
            assert_eq!(
                file.deletion_vector,
                Some(DeletionVectorDescriptorV1 {
                    storage_type: ours,
                    path_or_inline_dv: path.clone(),
                    offset,
                    size_in_bytes: 40,
                    cardinality: 3,
                }),
                "{storage_type:?}"
            );
            assert_eq!(
                file.kernel_deletion_vector,
                Some(kernel),
                "{storage_type:?}"
            );
        }
        let none = log_file(None).unwrap();
        assert_eq!(
            (none.deletion_vector, none.kernel_deletion_vector),
            (None, None)
        );
    }

    #[test]
    fn descriptors_are_validated_by_kernel() {
        use DeletionVectorStorageType::*;
        for (what, bad) in [
            ("inline with an offset", raw(Inline, "abcde", Some(1), 4, 0)),
            (
                "negative offset",
                raw(PersistedRelative, UUID_Z85, Some(-1), 40, 1),
            ),
            (
                "negative cardinality",
                raw(PersistedRelative, UUID_Z85, Some(1), 40, -1),
            ),
            (
                "negative size",
                raw(PersistedRelative, UUID_Z85, Some(1), -1, 1),
            ),
            (
                "short u path",
                raw(PersistedRelative, "abc", Some(1), 40, 1),
            ),
            (
                "relative p path",
                raw(PersistedAbsolute, "dv.bin", Some(1), 40, 1),
            ),
        ] {
            match log_file(Some(bad)) {
                Err(PlanError::InvalidLog(m)) => assert!(m.contains("f.parquet"), "{what}: {m}"),
                other => panic!("{what}: {other:?}"),
            }
        }
        for (what, bad) in [
            ("inline with an offset", {
                let mut d = dv(Some(1), 0);
                d.storage_type = DvStorageTypeV1::Inline;
                d
            }),
            ("negative offset", dv(Some(-1), 1)),
            ("negative cardinality", dv(Some(1), -1)),
        ] {
            assert!(
                matches!(kernel_descriptor("f", &bad), Err(PlanError::InvalidLog(_))),
                "{what}"
            );
        }
    }
}
