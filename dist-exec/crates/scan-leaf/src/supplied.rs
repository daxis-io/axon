//! Request-scoped bytes: a bounded, verified [`RangeReader`] over Parquet and deletion-vector
//! objects that the caller has already read for exactly one `ScanTaskV1`.
//!
//! This is a private adapter, not a read authority. It never performs I/O, never resolves a
//! location outside the task, and never outlives the single execution it is bound to. The
//! binder and the reader are private: the only entry point is [`execute_supplied_task_v1`],
//! which binds, executes through the shared [`execute_task`] path, and drops the reader.
//!
//! * Binding runs before any read. The supplied set must be exactly the set of locations the
//!   task can read: each data file's canonical URL (`TableRoot::resolve_file(path).url`) and
//!   each external deletion-vector blob's canonical URL (`TableRoot::resolve_deletion_vector`).
//!   Several descriptors may point at one external blob (distinct offsets); that is one object.
//!   Refused: a missing, extra or duplicate supplied record; two data files at one location; a
//!   deletion vector that shares a location with a data file (either order); a root outside
//!   `s3`, `r2` or `file`; a length or SHA-256 that differs from the caller's binding; and any
//!   total over [`SuppliedLimits`].
//! * Serving answers only bound locations, with checked bounds. Any other location is an I/O
//!   error, so the executor cannot reach an arbitrary path, URL or credential.
//!
//! Trust boundary. This adapter checks consistency, not authenticity. The trusted host must have
//! verified, before calling, that:
//!
//! * each supplied object is an exact, immutable version of the snapshot the task names, and its
//!   `location` is the canonical URL of that version;
//! * `sha256` and `size` are the frozen binding's values for the whole object. For an external
//!   deletion-vector blob this is the whole blob, not one range: its ownership by the snapshot
//!   has been established, and every descriptor that uses it is bound to that same blob;
//! * ingress bounds (request length, chunking, object count, total bytes) were enforced before
//!   any payload was allocated. [`SuppliedLimits`] is a second, late check on the same totals.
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

/// Root schemes a supplied task may name. Serving never performs I/O, so the scheme only
/// rejects spellings the table contract does not use; `file` exists for native fixtures.
const ROOT_SCHEMES: &[&str] = &["s3", "r2", "file"];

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

/// A [`RangeReader`] over the bound objects of one task. Private: it can only be built by
/// [`SuppliedBytesReader::bind`] and only lives inside [`execute_supplied_task_v1`].
#[derive(Debug)]
struct SuppliedBytesReader {
    objects: BTreeMap<String, Bytes>,
}

impl SuppliedBytesReader {
    /// Binds `files` to exactly the objects `task` can read, verifying each one's length and
    /// SHA-256 against its frozen binding. Fails closed on any difference.
    fn bind(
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
            if let Some(Expected::DataFile(size)) = expected.get(&location) {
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
}

/// Serves `range` of the bound object at `location`, with checked bounds.
fn serve(
    objects: &BTreeMap<String, Bytes>,
    location: &str,
    range: Range<u64>,
) -> Result<Bytes, IoError> {
    let data = objects
        .get(location)
        .ok_or_else(|| IoError::new(format!("location not supplied for this task: {location}")))?;
    if range.start > range.end || range.end > data.len() as u64 {
        return Err(IoError::new(format!(
            "range {range:?} out of bounds for {location} ({} bytes)",
            data.len()
        )));
    }
    Ok(data.slice(range.start as usize..range.end as usize))
}

impl RangeReader for SuppliedBytesReader {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
        let result = serve(&self.objects, location, range);
        Box::pin(futures::future::ready(result))
    }
}

/// What the task can read at one canonical location.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expected {
    /// A Parquet data file; its length is stated by the task.
    DataFile(u64),
    /// An external deletion-vector blob. Several descriptors may share it; the blob's length is
    /// not stated by the task, so only the frozen binding's length and digest apply.
    ExternalDv,
}

/// Records that the task reads `location` as `kind`. One external blob may be referenced by many
/// descriptors (distinct offsets). Two data files at one location, or a data file and a blob at
/// one location, are refused.
fn claim(
    out: &mut BTreeMap<String, Expected>,
    location: String,
    kind: Expected,
) -> Result<(), SuppliedError> {
    match (out.get(&location).copied(), kind) {
        (None, _) => {
            out.insert(location, kind);
            Ok(())
        }
        (Some(Expected::ExternalDv), Expected::ExternalDv) => Ok(()),
        (Some(Expected::DataFile(_)), Expected::DataFile(_)) => Err(SuppliedError::Unsupported(
            format!("duplicate file location {location}"),
        )),
        _ => Err(SuppliedError::Unsupported(format!(
            "deletion vector shares a location with a data file: {location}"
        ))),
    }
}

/// The objects a task can read, keyed by canonical URL.
fn expected_objects(task: &ScanTaskV1) -> Result<BTreeMap<String, Expected>, SuppliedError> {
    let root = TableRoot::parse(&task.table.root_uri)
        .map_err(|e| SuppliedError::Unsupported(format!("table root: {e}")))?;
    let url = root.url();
    let scheme = url.split("://").next().unwrap_or_default();
    if !ROOT_SCHEMES.contains(&scheme) {
        return Err(SuppliedError::Unsupported(format!(
            "table root scheme {scheme:?} is not one of {ROOT_SCHEMES:?}"
        )));
    }
    let mut out = BTreeMap::new();
    for file in &task.files {
        let location = root
            .resolve_file(&file.path)
            .map_err(|e| SuppliedError::Unsupported(format!("file {:?}: {e}", file.path)))?
            .url;
        claim(&mut out, location, Expected::DataFile(file.size))?;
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
                claim(&mut out, location, Expected::ExternalDv)?;
            }
        }
    }
    Ok(out)
}

/// Runs a `ScanTaskV1` against exactly the supplied objects, through the shared
/// [`execute_task`] path (same budgets, deadline and result shape as the R2 leaf).
///
/// The bind check runs first, so a refused binding performs no reads. The reader is private and
/// is dropped when this returns.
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

/// One object the caller holds for a task, named by the path the task uses for it. The path is
/// resolved to its canonical location inside [`PreparedSuppliedTaskV1::prepare`], so callers never
/// compute locations or check digests themselves.
#[derive(Debug, Clone)]
pub struct SuppliedObject {
    /// The table-relative path (or canonical URL) of the object, as `files[].path` spells it.
    pub path: String,
    /// The exact object length from the frozen binding.
    pub size: u64,
    /// SHA-256 of the whole object, from the frozen binding.
    pub sha256: [u8; 32],
    /// The object's bytes, moved into the prepared execution.
    pub bytes: Bytes,
}

/// Recipient-owned ceilings applied to a prepared task. A cap only ever lowers a task's own limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitCaps {
    pub deadline_ms: u64,
    pub max_buffered_bytes: u64,
    pub max_groups: u64,
    pub max_output_bytes: u64,
}

/// A supplied execution whose binding has already passed the one shared validation,
/// [`SuppliedBytesReader::bind`] (exact object set, lengths, SHA-256, limits).
///
/// The reader is not returned and cannot be rebound: the only way to use it is [`Self::execute`],
/// which consumes the value. Callers may read the task and lower its limits, but the bytes and the
/// binding are fixed at `prepare`. The bind runs once, and the execution it authorizes is the one
/// that runs.
pub struct PreparedSuppliedTaskV1 {
    task: ScanTaskV1,
    reader: SuppliedBytesReader,
}

impl PreparedSuppliedTaskV1 {
    /// Resolves each object's path to its canonical location, then binds the set to `task`. Any
    /// refusal happens before a range is served.
    pub fn prepare(
        task: ScanTaskV1,
        objects: Vec<SuppliedObject>,
        limits: SuppliedLimits,
    ) -> Result<Self, SuppliedError> {
        let root = TableRoot::parse(&task.table.root_uri)
            .map_err(|e| SuppliedError::Unsupported(format!("table root: {e}")))?;
        let mut files = Vec::with_capacity(objects.len());
        for object in objects {
            let location = root
                .resolve_file(&object.path)
                .map_err(|e| {
                    SuppliedError::Mismatch(format!("object path {:?}: {e}", object.path))
                })?
                .url;
            files.push(SuppliedFile {
                location,
                size: object.size,
                sha256: object.sha256,
                bytes: object.bytes,
            });
        }
        let reader = SuppliedBytesReader::bind(&task, files, limits)?;
        Ok(Self { task, reader })
    }

    /// The task as bound. Read-only: the binding does not depend on the limits that
    /// [`Self::cap_limits`] may lower.
    pub fn task(&self) -> &ScanTaskV1 {
        &self.task
    }

    /// Lowers the task's own limits to the recipient's ceilings. Each field becomes the smaller of
    /// the task's value and the cap.
    pub fn cap_limits(&mut self, caps: LimitCaps) {
        let limits = &mut self.task.limits;
        limits.deadline_ms = limits.deadline_ms.min(caps.deadline_ms);
        limits.max_buffered_bytes = limits.max_buffered_bytes.min(caps.max_buffered_bytes);
        limits.max_groups = limits.max_groups.min(caps.max_groups);
        limits.max_output_bytes = limits.max_output_bytes.min(caps.max_output_bytes);
    }

    /// Runs the bound task through the shared [`execute_task`] path. Consumes the value, so the
    /// bytes are dropped with the execution.
    pub async fn execute(self, clock: &dyn Clock) -> Result<LeafResultV1, SuppliedError> {
        let Self { task, reader } = self;
        let result = execute_task(&task, &reader, clock)
            .await
            .map_err(SuppliedError::Task);
        drop(reader);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(map: &[(&str, &'static [u8])]) -> BTreeMap<String, Bytes> {
        map.iter()
            .map(|(k, v)| (k.to_string(), Bytes::from_static(v)))
            .collect()
    }

    #[test]
    fn serve_answers_only_bound_locations_within_bounds() {
        let objects = bytes(&[("s3://b/t/a.parquet", b"0123456789")]);
        let got = serve(&objects, "s3://b/t/a.parquet", 2..5).unwrap();
        assert_eq!(&got[..], b"234");
        // Empty and whole-object ranges are in bounds.
        assert_eq!(
            serve(&objects, "s3://b/t/a.parquet", 4..4).unwrap().len(),
            0
        );
        assert_eq!(
            serve(&objects, "s3://b/t/a.parquet", 0..10).unwrap().len(),
            10
        );
        // Past the end, reversed, and an unbound location are all I/O errors.
        assert!(serve(&objects, "s3://b/t/a.parquet", 0..11).is_err());
        let (lo, hi) = (std::hint::black_box(5u64), std::hint::black_box(4u64));
        assert!(serve(&objects, "s3://b/t/a.parquet", lo..hi).is_err());
        let err = serve(&objects, "s3://b/t/other.parquet", 0..1).unwrap_err();
        assert!(err.message().contains("not supplied"), "{err}");
    }

    #[test]
    fn claim_dedupes_only_external_blob_references() {
        let mut out = BTreeMap::new();
        claim(&mut out, "u".into(), Expected::ExternalDv).unwrap();
        claim(&mut out, "u".into(), Expected::ExternalDv).unwrap();
        assert_eq!(out.len(), 1);

        let mut out = BTreeMap::new();
        claim(&mut out, "f".into(), Expected::DataFile(1)).unwrap();
        assert!(matches!(
            claim(&mut out, "f".into(), Expected::DataFile(1)),
            Err(SuppliedError::Unsupported(m)) if m.contains("duplicate file location")
        ));
    }

    #[test]
    fn claim_refuses_collisions_in_both_orders() {
        for (first, second) in [
            (Expected::DataFile(1), Expected::ExternalDv),
            (Expected::ExternalDv, Expected::DataFile(1)),
        ] {
            let mut out = BTreeMap::new();
            claim(&mut out, "x".into(), first).unwrap();
            assert!(matches!(
                claim(&mut out, "x".into(), second),
                Err(SuppliedError::Unsupported(m)) if m.contains("shares a location")
            ));
        }
    }
}
