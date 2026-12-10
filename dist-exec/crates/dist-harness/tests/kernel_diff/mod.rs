//! Shared support for the kernel differential tests (`kernel_diff_*.rs`).
//!
//! Each test writes (or copies) a Delta table, plans it with the real coordinator, executes
//! every task with the real leaf, and compares the result with delta-kernel-rs reading the same
//! snapshot through its default engine: `DvInfo` selection vectors for deletion vectors,
//! `Scan::execute` (which applies `transform_to_logical`) for logical rows. Rows are compared as
//! typed values through `arrow-row`, never as display strings. Kernel is authoritative: any
//! difference is an Axon bug.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{make_array, Array, ArrayRef, RecordBatch};
use arrow_data::ArrayData;
use arrow_row::{OwnedRow, RowConverter, SortField};
use arrow_schema::{DataType, Field, Fields};
use axon_scan_coordinator::{PlanError, ScanCoordinator, ScanPlan, ScanRequest};
use axon_scan_leaf::{execute_task, ManualClock, ObjectStoreRangeReader};
use axon_scan_task::{LeafErrorV1, LeafPayloadV1, ScanTask, ScanTaskV1, TaskLimitsV2};
use base64::Engine as _;
use bytes::Bytes;
use delta_kernel::actions::deletion_vector_writer::{
    DeletionVector, DeletionVectorWriteResult, KernelDeletionVector, StreamingDeletionVectorWriter,
};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::scan::state::ScanFile;
use delta_kernel::{Engine, Predicate, Snapshot};
use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel_default_engine::DefaultEngineBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::{json, Value};

/// A fresh, canonical (symlink-free) scratch directory for one table. Every call gets its own
/// directory (process id plus a per-process counter), so tests running in parallel that build
/// the same table never remove each other's files.
pub fn scratch(name: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "axon-kernel-diff-{}-{n}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
    dir.canonicalize().unwrap()
}

/// `file:///…/` for a local table directory.
pub fn uri(dir: &Path) -> String {
    axon_scan_coordinator::table_root_uri(dir.to_str().unwrap()).unwrap()
}

/// A committed fixture table of the coordinator's or the leaf's test data.
pub fn fixture(crate_dir: &str, table: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(crate_dir)
        .join("tests/data")
        .join(table)
        .canonicalize()
        .unwrap()
}

// ---- writing tables ---------------------------------------------------------------------------

/// Writes `batch` as Parquet with at most `rows_per_group` rows per row group.
pub fn write_parquet(path: &Path, batch: &RecordBatch, rows_per_group: usize) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_group))
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

/// Rewrites the Parquet file at `path` in place so its footer declares `declared` rows while its
/// row groups (and everything else) stay as written. The footer's Thrift `FileMetaData.num_rows`
/// (field 3, an i64 right after the schema list: header byte `0x16`) is patched; both counts must
/// encode as one-byte zigzag varints, so the footer keeps its length. Of the candidate offsets,
/// only the one whose patch re-parses to the same metadata with `num_rows == declared` is kept.
pub fn contradict_footer_rows(path: &Path, declared: i64) {
    use parquet::file::metadata::ParquetMetaDataReader;
    let zigzag = |v: i64| ((v << 1) ^ (v >> 63)) as u64;
    let bytes = std::fs::read(path).unwrap();
    let original = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::from(bytes.clone()))
        .unwrap();
    let (from, to) = (
        zigzag(original.file_metadata().num_rows()),
        zigzag(declared),
    );
    assert!(from < 0x80 && to < 0x80, "one-byte varints only");
    let footer_len =
        u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap());
    let footer_start = bytes.len() - 8 - footer_len as usize;
    let mut patched = None;
    for at in footer_start..bytes.len() - 9 {
        if bytes[at] != 0x16 || u64::from(bytes[at + 1]) != from {
            continue;
        }
        let mut candidate = bytes.clone();
        candidate[at + 1] = to as u8;
        let Ok(parsed) =
            ParquetMetaDataReader::new().parse_and_finish(&Bytes::from(candidate.clone()))
        else {
            continue;
        };
        if parsed.file_metadata().num_rows() == declared
            && parsed.row_groups() == original.row_groups()
            && parsed.file_metadata().schema() == original.file_metadata().schema()
        {
            assert!(patched.is_none(), "ambiguous footer patch");
            patched = Some(candidate);
        }
    }
    std::fs::write(path, patched.expect("no footer offset holds num_rows")).unwrap();
}

/// Writes commit `version` (one action per line).
pub fn commit(dir: &Path, version: u64, actions: &[Value]) {
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(
        dir.join(format!("_delta_log/{version:020}.json")),
        lines.join("\n") + "\n",
    )
    .unwrap();
}

/// A reader-3 / writer-7 protocol listing `features` on both sides.
pub fn protocol(features: &[&str]) -> Value {
    json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": features, "writerFeatures": features,
    }})
}

pub fn metadata(id: &str, schema: &Value, partition_columns: &[&str], config: Value) -> Value {
    json!({"metaData": {
        "id": id,
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema.to_string(),
        "partitionColumns": partition_columns,
        "configuration": config,
        "createdTime": 1_700_000_000_000i64,
    }})
}

/// An `add` for a file below `dir` (size from disk; `numRecords` stats when given).
pub fn add(
    dir: &Path,
    path: &str,
    partition_values: Value,
    num_records: Option<u64>,
    deletion_vector: Option<Value>,
) -> Value {
    let size = std::fs::metadata(dir.join(path)).unwrap().len();
    let mut add = json!({
        "path": path,
        "partitionValues": partition_values,
        "size": size,
        "modificationTime": 1_700_000_000_000i64,
        "dataChange": true,
    });
    if let Some(n) = num_records {
        add["stats"] = Value::String(json!({ "numRecords": n }).to_string());
    }
    if let Some(dv) = deletion_vector {
        add["deletionVector"] = dv;
    }
    json!({ "add": add })
}

pub fn remove(path: &str) -> Value {
    json!({"remove": {"path": path, "deletionTimestamp": 1_700_000_001_000i64, "dataChange": true}})
}

pub fn commit_info() -> Value {
    json!({"commitInfo": {"timestamp": 1_700_000_000_000i64, "operation": "WRITE"}})
}

/// A DV whose treemap bytes are given verbatim; kernel's writer frames them.
pub struct RawDv {
    pub treemap: Vec<u8>,
    pub cardinality: u64,
}

impl DeletionVector for RawDv {
    type IndexIterator = std::vec::IntoIter<u64>;
    fn into_iter(self) -> Self::IndexIterator {
        unreachable!("serialize is overridden")
    }
    fn cardinality(&self) -> u64 {
        self.cardinality
    }
    fn serialize(self) -> delta_kernel::KernelResult<Bytes> {
        Ok(Bytes::from(self.treemap))
    }
}

/// How a DV's treemap is encoded.
#[derive(Debug, Clone, Copy)]
pub enum DvEncoding {
    /// Kernel's `KernelDeletionVector` (array and bitmap containers).
    Kernel,
    /// roaring after `optimize()` (run containers where smaller), framed by kernel.
    RunOptimized,
}

pub fn dv_treemap(positions: &[u64], encoding: DvEncoding) -> Vec<u8> {
    match encoding {
        DvEncoding::Kernel => {
            let mut dv = KernelDeletionVector::new();
            dv.add_deleted_row_indexes(positions);
            dv.serialize().unwrap().to_vec()
        }
        DvEncoding::RunOptimized => {
            let mut treemap: roaring::RoaringTreemap = positions.iter().copied().collect();
            treemap.optimize();
            let mut out = Vec::new();
            treemap.serialize_into(&mut out).unwrap();
            out
        }
    }
}

/// Writes several DVs into one file with kernel's `StreamingDeletionVectorWriter` (the first at
/// offset 1, the rest packed after it).
pub fn write_dv_file(path: &Path, dvs: Vec<RawDv>) -> Vec<DeletionVectorWriteResult> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let mut bytes = Vec::new();
    let mut writer = StreamingDeletionVectorWriter::new(&mut bytes);
    let written = dvs
        .into_iter()
        .map(|dv| writer.write_deletion_vector(dv).unwrap())
        .collect();
    writer.finalize().unwrap();
    std::fs::write(path, bytes).unwrap();
    written
}

pub fn raw_dv(positions: &[u64], encoding: DvEncoding) -> RawDv {
    RawDv {
        treemap: dv_treemap(positions, encoding),
        cardinality: positions.len() as u64,
    }
}

/// A `u` descriptor for `deletion_vector_<uuid>.bin` below `prefix` (may be empty).
pub fn uuid_dv(prefix: &str, uuid: [u8; 16], written: &DeletionVectorWriteResult) -> Value {
    json!({
        "storageType": "u",
        "pathOrInlineDv": format!("{prefix}{}", z85(&uuid)),
        "offset": written.offset,
        "sizeInBytes": written.size_in_bytes,
        "cardinality": written.cardinality,
    })
}

/// The file name a `u` descriptor with this UUID resolves to.
pub fn uuid_file(uuid: [u8; 16]) -> String {
    let hex: String = uuid.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "deletion_vector_{}-{}-{}-{}-{}.bin",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// A `p` descriptor naming `url` absolutely.
pub fn absolute_dv(url: &str, written: &DeletionVectorWriteResult) -> Value {
    json!({
        "storageType": "p",
        "pathOrInlineDv": url,
        "offset": written.offset,
        "sizeInBytes": written.size_in_bytes,
        "cardinality": written.cardinality,
    })
}

/// An `i` descriptor: kernel's treemap bytes behind the portable magic, as padded Z85.
pub fn inline_dv(positions: &[u64], encoding: DvEncoding) -> Value {
    let mut payload = 1_681_511_377u32.to_le_bytes().to_vec();
    payload.extend_from_slice(&dv_treemap(positions, encoding));
    json!({
        "storageType": "i",
        "pathOrInlineDv": z85(&payload),
        "sizeInBytes": payload.len(),
        "cardinality": positions.len(),
    })
}

/// Z85 of `bytes`, zero-padded to a multiple of four.
pub fn z85(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 85] =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    let mut padded = bytes.to_vec();
    padded.resize(bytes.len().div_ceil(4) * 4, 0);
    let mut out = String::new();
    for chunk in padded.chunks(4) {
        let mut value = u64::from(u32::from_be_bytes(chunk.try_into().unwrap()));
        let mut digits = [0u8; 5];
        for d in digits.iter_mut().rev() {
            *d = ALPHABET[(value % 85) as usize];
            value /= 85;
        }
        out.push_str(std::str::from_utf8(&digits).unwrap());
    }
    out
}

/// An Arrow field carrying a Parquet field id (column mapping `id` mode).
pub fn field_with_id(name: &str, data_type: DataType, id: i64) -> Field {
    Field::new(name, data_type, true).with_metadata(std::collections::HashMap::from([(
        "PARQUET:field_id".to_string(),
        id.to_string(),
    )]))
}

// ---- planning and executing with Axon --------------------------------------------------------

pub fn limits() -> TaskLimitsV2 {
    TaskLimitsV2 {
        max_buffered_bytes: 256 << 20,
        max_groups: 1_000,
        max_output_bytes: 256 << 20,
        deadline_ms: 600_000,
        max_distinct_values: 1 << 20,
    }
}

/// A row request (no aggregate) for `projection`; `target_task_bytes = 1` puts every row group
/// in its own task, so files with several groups are split across tasks.
pub fn request(
    query_id: &str,
    projection: &[&str],
    predicate: Option<Predicate>,
    target_task_bytes: u64,
) -> ScanRequest {
    ScanRequest {
        query_id: query_id.into(),
        snapshot_version: None,
        projection: projection.iter().map(|c| c.to_string()).collect(),
        predicate,
        aggregate: None,
        limits: limits(),
        output_partitions: None,
        target_task_bytes,
    }
}

pub async fn plan(dir: &Path, request: ScanRequest) -> Result<ScanPlan, PlanError> {
    // Differential execution uses the leaf built from this same checkout.
    ScanCoordinator::try_new(dir.to_str().unwrap())?
        .with_extended_leaf_json()
        .plan_scan(request)
        .await
}

pub fn v1_tasks(plan: &ScanPlan) -> Vec<&ScanTaskV1> {
    plan.tasks
        .iter()
        .map(|t| match &t.task {
            ScanTask::V1(task) => task,
            other => panic!("expected a version 1 task, got {other:?}"),
        })
        .collect()
}

/// Executes one task with the leaf over the local filesystem; rows or the leaf's typed error.
pub async fn run_leaf(task: &ScanTaskV1) -> Result<Vec<RecordBatch>, LeafErrorV1> {
    let reader = ObjectStoreRangeReader::local();
    let result = execute_task(task, &reader, &ManualClock::new(0))
        .await
        .expect("task identity rejected");
    result.validate().expect("leaf produced an invalid result");
    match result.outcome {
        Ok(LeafPayloadV1::ArrowIpc { base64 }) => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(base64)
                .unwrap();
            Ok(
                arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
                    .unwrap()
                    .map(Result::unwrap)
                    .collect(),
            )
        }
        Ok(other) => panic!("expected Arrow IPC rows, got {other:?}"),
        Err(e) => Err(e),
    }
}

/// Plans `request` and executes every task; the plan and each task's rows, in task order.
pub async fn plan_and_run(dir: &Path, request: ScanRequest) -> (ScanPlan, Vec<Vec<RecordBatch>>) {
    let plan = plan(dir, request).await.unwrap();
    let mut out = Vec::new();
    for task in v1_tasks(&plan) {
        match run_leaf(task).await {
            Ok(rows) => out.push(rows),
            Err(e) => panic!("{}: leaf failed: {e:?}", task.task_id),
        }
    }
    (plan, out)
}

// ---- reading with kernel ---------------------------------------------------------------------

pub fn kernel_engine(dir: &Path) -> (Arc<dyn Engine>, Arc<Snapshot>) {
    let url = delta_kernel::try_parse_uri(dir.to_str().unwrap()).unwrap();
    let engine: Arc<dyn Engine> =
        Arc::new(DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build());
    let snapshot = Snapshot::builder_for(url.as_str())
        .build(engine.as_ref())
        .unwrap();
    (engine, snapshot)
}

/// Kernel's `Scan::execute` rows (DVs applied, `transform_to_logical`), projected to `columns`
/// (all when `None`), with `predicate` used for kernel's own file skipping only.
pub fn kernel_rows(
    dir: &Path,
    columns: Option<&[&str]>,
    predicate: Option<Predicate>,
) -> Vec<RecordBatch> {
    try_kernel_rows(dir, columns, predicate).unwrap()
}

/// [`kernel_rows`], or kernel's error.
pub fn try_kernel_rows(
    dir: &Path,
    columns: Option<&[&str]>,
    predicate: Option<Predicate>,
) -> delta_kernel::KernelResult<Vec<RecordBatch>> {
    let (engine, snapshot) = kernel_engine(dir);
    let mut builder = snapshot.clone().scan_builder();
    if let Some(columns) = columns {
        builder = builder.with_schema(snapshot.schema().project(columns)?);
    }
    builder
        .with_predicate(predicate.map(Arc::new))
        .build()?
        .execute(engine)?
        .map(|data| {
            Ok(RecordBatch::from(*ArrowEngineData::try_from_engine_data(
                data?,
            )?))
        })
        .collect()
}

/// Kernel's scan files and, per file path, the rows kernel keeps: `None` when every row is kept,
/// otherwise kernel's `DvInfo::get_selection_vector` (rows past its end are kept).
pub fn kernel_selection(dir: &Path) -> BTreeMap<String, (ScanFile, Option<Vec<bool>>)> {
    let (engine, snapshot) = kernel_engine(dir);
    let scan = snapshot.clone().scan_builder().build().unwrap();
    fn collect(files: &mut Vec<ScanFile>, file: ScanFile) {
        files.push(file);
    }
    let mut out = BTreeMap::new();
    for metadata in scan.scan_metadata(engine.as_ref()).unwrap() {
        for file in metadata
            .unwrap()
            .visit_scan_files(Vec::new(), collect)
            .unwrap()
        {
            let selection = file
                .dv_info
                .get_selection_vector(engine.as_ref(), snapshot.table_root())
                .unwrap();
            // The row indexes kernel deletes agree with its selection vector.
            let deleted = file
                .dv_info
                .get_row_indexes(engine.as_ref(), snapshot.table_root())
                .unwrap();
            if let (Some(selection), Some(deleted)) = (&selection, &deleted) {
                let unselected: Vec<u64> = (0..selection.len() as u64)
                    .filter(|i| !selection[*i as usize])
                    .collect();
                assert_eq!(&unselected, deleted, "{}", file.path);
            }
            out.insert(file.path.clone(), (file, selection));
        }
    }
    out
}

/// Whether kernel keeps file row `position` under `selection`.
pub fn kept(selection: &Option<Vec<bool>>, position: u64) -> bool {
    selection
        .as_ref()
        .and_then(|s| s.get(position as usize).copied())
        .unwrap_or(true)
}

// ---- typed comparison ------------------------------------------------------------------------

/// `t` without field metadata at any depth (names, types and nullability kept).
pub fn strip_type(t: &DataType) -> DataType {
    let strip_field = |f: &Arc<Field>| {
        Arc::new(Field::new(
            f.name(),
            strip_type(f.data_type()),
            f.is_nullable(),
        ))
    };
    match t {
        DataType::Struct(fields) => DataType::Struct(Fields::from(
            fields.iter().map(strip_field).collect::<Vec<_>>(),
        )),
        DataType::List(f) => DataType::List(strip_field(f)),
        DataType::LargeList(f) => DataType::LargeList(strip_field(f)),
        DataType::Map(f, sorted) => DataType::Map(strip_field(f), *sorted),
        other => other.clone(),
    }
}

fn strip_data(data: ArrayData) -> ArrayData {
    let data_type = strip_type(data.data_type());
    let children: Vec<ArrayData> = data.child_data().iter().cloned().map(strip_data).collect();
    data.into_builder()
        .data_type(data_type)
        .child_data(children)
        .build()
        .unwrap()
}

fn strip_array(a: &ArrayRef) -> ArrayRef {
    make_array(strip_data(a.to_data()))
}

/// `(name, type without metadata, nullable)` per column.
pub fn shape(batch: &RecordBatch) -> Vec<(String, DataType, bool)> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| (f.name().clone(), strip_type(f.data_type()), f.is_nullable()))
        .collect()
}

fn owned_rows(batches: &[RecordBatch], converter: &RowConverter) -> Vec<OwnedRow> {
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<ArrayRef> = batch.columns().iter().map(strip_array).collect();
        let converted = converter.convert_columns(&columns).unwrap();
        rows.extend(converted.iter().map(|r| r.owned()));
    }
    rows.sort();
    rows
}

/// Every row as display text, sorted: diagnostics only.
pub fn display(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(
                batch
                    .columns()
                    .iter()
                    .map(|c| arrow_cast::display::array_value_to_string(c.as_ref(), row).unwrap())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    out.sort();
    out
}

/// Asserts `leaf` and `kernel` hold the same multiset of rows, compared as typed values
/// (`arrow-row` encodings), with the same column names, types and nullability.
pub fn assert_same_typed_rows(what: &str, leaf: &[RecordBatch], kernel: &[RecordBatch]) {
    if let Err(difference) = same_typed_rows(leaf, kernel) {
        panic!("{what}: {difference}");
    }
}

/// [`assert_same_typed_rows`] as a result: `Err` describes the first difference found.
pub fn same_typed_rows(leaf: &[RecordBatch], kernel: &[RecordBatch]) -> Result<(), String> {
    let leaf: Vec<RecordBatch> = leaf.iter().filter(|b| b.num_rows() > 0).cloned().collect();
    let kernel: Vec<RecordBatch> = kernel
        .iter()
        .filter(|b| b.num_rows() > 0)
        .cloned()
        .collect();
    let leaf_rows: usize = leaf.iter().map(RecordBatch::num_rows).sum();
    let kernel_rows: usize = kernel.iter().map(RecordBatch::num_rows).sum();
    if leaf_rows != kernel_rows {
        return Err(format!(
            "row counts: leaf {leaf_rows}, kernel {kernel_rows}"
        ));
    }
    let (Some(first_leaf), Some(first_kernel)) = (leaf.first(), kernel.first()) else {
        return Ok(());
    };
    let leaf_shape = shape(first_leaf);
    if leaf_shape != shape(first_kernel) {
        return Err(format!(
            "column names, types, nullability: leaf {leaf_shape:?}, kernel {:?}",
            shape(first_kernel)
        ));
    }
    if let Some(b) = leaf.iter().chain(&kernel).find(|b| shape(b) != leaf_shape) {
        return Err(format!("batches of two shapes: {:?}", shape(b)));
    }
    let converter = RowConverter::new(
        leaf_shape
            .iter()
            .map(|(_, t, _)| SortField::new(t.clone()))
            .collect(),
    )
    .unwrap();
    let (l, k) = (
        owned_rows(&leaf, &converter),
        owned_rows(&kernel, &converter),
    );
    if l != k {
        let (dl, dk) = (display(&leaf), display(&kernel));
        let only_leaf: Vec<_> = dl.iter().filter(|r| !dk.contains(r)).take(10).collect();
        let only_kernel: Vec<_> = dk.iter().filter(|r| !dl.contains(r)).take(10).collect();
        return Err(format!(
            "typed rows differ\n  only in leaf (display): {only_leaf:?}\n  only in kernel \
             (display): {only_kernel:?}"
        ));
    }
    Ok(())
}
