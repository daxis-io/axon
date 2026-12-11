//! Request-scoped bytes: a bounded, verified [`RangeReader`] over Parquet objects that the caller
//! has already read for exactly one `ScanTaskV1`.
//!
//! This is a private adapter, not a read authority. It never performs I/O, never resolves a
//! location outside the task, and never outlives the single execution it is bound to:
//!
//! * [`SuppliedBytesReader::bind`] runs before any read. It requires the supplied objects to be
//!   exactly the set of locations the task can read: each data file's canonical URL
//!   (`TableRoot::resolve_file(path).url`) and each external deletion vector's canonical URL
//!   (`TableRoot::resolve_deletion_vector`). Missing, extra, duplicate or differently spelled
//!   locations are refused, as are a length or SHA-256 that differs from the caller's frozen,
//!   verified binding, and totals over [`SuppliedLimits`].
//! * [`RangeReader::get_range`] serves only the bound objects, with checked bounds. Any other
//!   location is an I/O error, so the executor cannot reach an arbitrary path, URL or credential.
//! * The bytes live in the reader and nowhere else. The reader is dropped when the execution
//!   returns; nothing is cached, persisted or published.
//!
//! The leaf still enforces the task's own limits, deadline and identity through the shared
//! [`execute_task`] path. Lease, admission and output authority stay with the host.
use std::collections::BTreeMap;
use std::ops::Range;

use axon_scan_task::location::TableRoot;
use axon_scan_task::{DvStorageTypeV1, LeafResultV1, ScanTaskV1};
use sha2::{Digest, Sha256};

use crate::{execute_task, Bytes, Clock, IoError, RangeFuture, RangeReader, TaskRejected};

/// Default cap on the number of supplied objects per execution.
pub const MAX_SUPPLIED_FILES: usize = 32;
/// Default cap on the total supplied bytes per execution (16 MiB).
pub const MAX_SUPPLIED_BYTES: u64 = 16 * 1024 * 1024;

/// Caps on one supplied execution. Enforced before any byte is served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuppliedLimits {
    pub max_files: usize,
    pub max_total_bytes: u64,
}

impl Default for SuppliedLimits {
    fn default() -> Self {
        Self {
            max_files: MAX_SUPPLIED_FILES,
            max_total_bytes: MAX_SUPPLIED_BYTES,
        }
    }
}

/// One immutable object the caller read for the task, with its frozen binding.
#[derive(Debug, Clone)]
pub struct SuppliedFile {
    /// The canonical absolute URL the leaf requests for this object (see the module docs).
    pub location: String,
    /// The exact object length from the frozen binding.
    pub size: u64,
    /// SHA-256 of the whole object, from the frozen binding.
    pub sha256: [u8; 32],
    /// The object's bytes, moved into the execution and dropped with it.
    pub bytes: Bytes,
}

/// Why a supplied execution was refused. Refusals happen before any range is served, except
/// [`SuppliedError::Task`], which is the shared executor's own identity refusal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SuppliedError {
    /// The task or its table root cannot be bound (invalid task, unsupported root or shape).
    Unsupported(String),
    /// The supplied objects are not exactly the task's objects, or a length or digest differs.
    Mismatch(String),
    /// A supplied total exceeds [`SuppliedLimits`].
    Limit(String),
    /// The shared executor refused the task's identity.
    Task(TaskRejected),
}

impl std::fmt::Display for SuppliedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SuppliedError::Unsupported(m) => write!(f, "unsupported supplied task: {m}"),
            SuppliedError::Mismatch(m) => write!(f, "supplied bytes mismatch: {m}"),
            SuppliedError::Limit(m) => write!(f, "supplied bytes over limit: {m}"),
            SuppliedError::Task(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for SuppliedError {}

/// A [`RangeReader`] over the bound objects of one task. Construct with [`Self::bind`].
#[derive(Debug)]
pub struct SuppliedBytesReader {
    objects: BTreeMap<String, Bytes>,
}

impl SuppliedBytesReader {
    /// Binds `files` to exactly the objects `task` can read, verifying each one's length and
    /// SHA-256 against its frozen binding. Fails closed on any difference.
    pub fn bind(
        task: &ScanTaskV1,
        files: Vec<SuppliedFile>,
        limits: SuppliedLimits,
    ) -> Result<Self, SuppliedError> {
        task.validate()
            .map_err(|e| SuppliedError::Unsupported(format!("invalid task: {e}")))?;
        if files.len() > limits.max_files {
            return Err(SuppliedError::Limit(format!(
                "{} objects exceeds max_files {}",
                files.len(),
                limits.max_files
            )));
        }
        let mut total = 0u64;
        for f in &files {
            total = total
                .checked_add(f.bytes.len() as u64)
                .ok_or_else(|| SuppliedError::Limit("supplied byte total overflows".to_string()))?;
        }
        if total > limits.max_total_bytes {
            return Err(SuppliedError::Limit(format!(
                "{total} bytes exceeds max_total_bytes {}",
                limits.max_total_bytes
            )));
        }

        let expected = expected_objects(task)?;
        let mut supplied: BTreeMap<String, SuppliedFile> = BTreeMap::new();
        for f in files {
            if supplied.contains_key(&f.location) {
                return Err(SuppliedError::Mismatch(format!(
                    "duplicate location {}",
                    f.location
                )));
            }
            supplied.insert(f.location.clone(), f);
        }
        for location in expected.keys() {
            if !supplied.contains_key(location) {
                return Err(SuppliedError::Mismatch(format!("missing {location}")));
            }
        }
        if let Some(extra) = supplied.keys().find(|k| !expected.contains_key(*k)) {
            return Err(SuppliedError::Mismatch(format!(
                "location not read by this task: {extra}"
            )));
        }

        let mut objects = BTreeMap::new();
        for (location, f) in supplied {
            if let Some(Some(size)) = expected.get(&location) {
                if f.size != *size {
                    return Err(SuppliedError::Mismatch(format!(
                        "{location}: binding size {} differs from task size {size}",
                        f.size
                    )));
                }
            }
            if f.bytes.len() as u64 != f.size {
                return Err(SuppliedError::Mismatch(format!(
                    "{location}: {} bytes supplied, binding size {}",
                    f.bytes.len(),
                    f.size
                )));
            }
            let digest = Sha256::digest(&f.bytes);
            if digest.as_slice() != f.sha256.as_slice() {
                return Err(SuppliedError::Mismatch(format!(
                    "{location}: sha256 differs from the frozen binding"
                )));
            }
            objects.insert(location, f.bytes);
        }
        Ok(Self { objects })
    }

    /// Number of bound objects.
    pub fn len(&self) -> usize {
        self.objects.len()
    }

    /// Whether no objects are bound.
    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    fn read(&self, location: &str, range: Range<u64>) -> Result<Bytes, IoError> {
        let data = self.objects.get(location).ok_or_else(|| {
            IoError::new(format!("location not supplied for this task: {location}"))
        })?;
        if range.start > range.end || range.end > data.len() as u64 {
            return Err(IoError::new(format!(
                "range {range:?} out of bounds for {location} ({} bytes)",
                data.len()
            )));
        }
        Ok(data.slice(range.start as usize..range.end as usize))
    }
}

impl RangeReader for SuppliedBytesReader {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        let result = self.read(location, range);
        Box::pin(futures::future::ready(result))
    }
}

/// The objects a task can read, keyed by canonical URL. `Some(size)` for data files (whose size
/// the task states); `None` for deletion vectors (whose file length the task does not state, so
/// only the frozen binding's length and digest apply).
fn expected_objects(task: &ScanTaskV1) -> Result<BTreeMap<String, Option<u64>>, SuppliedError> {
    let root = TableRoot::parse(&task.table.root_uri)
        .map_err(|e| SuppliedError::Unsupported(format!("table root: {e}")))?;
    let mut out: BTreeMap<String, Option<u64>> = BTreeMap::new();
    for file in &task.files {
        let location = root
            .resolve_file(&file.path)
            .map_err(|e| SuppliedError::Unsupported(format!("file {:?}: {e}", file.path)))?
            .url;
        if out.insert(location.clone(), Some(file.size)).is_some() {
            return Err(SuppliedError::Unsupported(format!(
                "duplicate file location {location}"
            )));
        }
        let Some(dv) = &file.deletion_vector else {
            continue;
        };
        match dv.storage_type {
            DvStorageTypeV1::Inline => {}
            DvStorageTypeV1::Uuid | DvStorageTypeV1::AbsolutePath => {
                let location = match root.resolve_deletion_vector(dv) {
                    Ok(Some(location)) => location.url,
                    Ok(None) => {
                        return Err(SuppliedError::Unsupported(
                            "external deletion vector without a location".to_string(),
                        ))
                    }
                    Err(e) => {
                        return Err(SuppliedError::Unsupported(format!(
                            "deletion vector location: {e}"
                        )))
                    }
                };
                if out.insert(location.clone(), None).is_some() {
                    return Err(SuppliedError::Unsupported(format!(
                        "deletion vector shares a location with a data file: {location}"
                    )));
                }
            }
        }
    }
    Ok(out)
}

/// Runs a `ScanTaskV1` against exactly the supplied objects, through the shared
/// [`execute_task`] path (same budgets, deadline and result shape as the R2 leaf).
///
/// The bind check runs first, so a refused binding performs no reads.
pub async fn execute_supplied_task_v1(
    task: &ScanTaskV1,
    files: Vec<SuppliedFile>,
    limits: SuppliedLimits,
    clock: &dyn Clock,
) -> Result<LeafResultV1, SuppliedError> {
    let reader = SuppliedBytesReader::bind(task, files, limits)?;
    execute_task(task, &reader, clock)
        .await
        .map_err(SuppliedError::Task)
}
