//! Shared test harness. Expected values come from delta_kernel's own `Scan::execute` (the
//! default engine, reading with its own Parquet and deletion-vector code) or are hand-computed;
//! tasks are hand-built from the `_delta_log`, the Parquet footer (read with parquet's own sync
//! reader) and the kernel's scan state, never from the leaf under test.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field};
use axon_scan_leaf::{execute_task, Clock, ManualClock, MemoryRangeReader, RangeReader};
use axon_scan_task::*;
use base64::Engine as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::scan::state::ScanFile;
use delta_kernel::Snapshot;
use delta_kernel_default_engine::DefaultEngine;
use object_store::local::LocalFileSystem;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::{json, Value};

pub fn data_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/data")
}

pub fn table_dir(name: &str) -> PathBuf {
    data_dir().join(name)
}

/// `file:///abs/dir/`
pub fn table_uri(dir: &Path) -> String {
    let abs = dir.canonicalize().expect("table dir");
    let encoded: Vec<String> = abs
        .to_string_lossy()
        .split('/')
        .filter(|s| !s.is_empty())
        .map(encode_segment)
        .collect();
    format!("file:///{}/", encoded.join("/"))
}

/// Percent-encodes one path segment (RFC 3986 `pchar`s stay literal).
pub fn encode_segment(segment: &str) -> String {
    let mut out = String::new();
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The canonical URL the leaf hands its `RangeReader` for a file below `dir`, computed by the
/// shared location contract from the file's (encoded) relative path.
pub fn canonical_url(dir: &Path, rel_fs_path: &str) -> String {
    let rel: Vec<String> = rel_fs_path.split('/').map(encode_segment).collect();
    axon_scan_task::location::TableRoot::parse(&table_uri(dir))
        .unwrap()
        .resolve_file(&rel.join("/"))
        .unwrap()
        .url
}

/// A unique scratch directory for generated tables.
pub fn scratch_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("axon-scan-leaf-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

pub struct DeltaLog {
    pub metadata: Value,
    pub protocol: Value,
    /// Active `add` actions by path.
    pub adds: BTreeMap<String, Value>,
}

/// Minimal JSON log replay (no checkpoints): later adds replace, removes delete.
pub fn read_log(dir: &Path) -> DeltaLog {
    let mut files: Vec<PathBuf> = fs::read_dir(dir.join("_delta_log"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    files.sort();
    let mut log = DeltaLog {
        metadata: Value::Null,
        protocol: Value::Null,
        adds: BTreeMap::new(),
    };
    for f in files {
        for line in fs::read_to_string(f)
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
        {
            let action: Value = serde_json::from_str(line).unwrap();
            if let Some(m) = action.get("metaData") {
                log.metadata = m.clone();
            }
            if let Some(p) = action.get("protocol") {
                log.protocol = p.clone();
            }
            if let Some(a) = action.get("add") {
                log.adds
                    .insert(a["path"].as_str().unwrap().to_string(), a.clone());
            }
            if let Some(r) = action.get("remove") {
                log.adds.remove(r["path"].as_str().unwrap());
            }
        }
    }
    log
}

/// Row groups straight from the Parquet footer, via parquet's synchronous reader.
pub fn row_groups(file: &Path) -> Vec<RowGroupRefV1> {
    let reader = SerializedFileReader::new(fs::File::open(file).unwrap()).unwrap();
    let mut first = 0u64;
    reader
        .metadata()
        .row_groups()
        .iter()
        .enumerate()
        .map(|(i, rg)| {
            let r = RowGroupRefV1 {
                index: i as u32,
                first_row_index: first,
                num_rows: rg.num_rows() as u64,
            };
            first += rg.num_rows() as u64;
            r
        })
        .collect()
}

pub fn engine() -> Arc<DefaultEngine<impl delta_kernel_default_engine::executor::TaskExecutor>> {
    Arc::new(DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build())
}

/// What the kernel would hand a coordinator for this table and projection, plus the rows its
/// own `Scan::execute` returns (deletion vectors applied, logical schema).
pub struct KernelScan {
    pub physical_schema: Value,
    pub logical_schema: Value,
    /// Per path: kernel transform JSON.
    pub transforms: HashMap<String, Option<Value>>,
    pub rows: Vec<RecordBatch>,
}

pub fn kernel_scan(dir: &Path, columns: Option<&[&str]>) -> KernelScan {
    let engine = engine();
    let snapshot = Snapshot::builder_for(table_uri(dir))
        .build(engine.as_ref())
        .unwrap();
    let mut builder = snapshot.clone().scan_builder();
    if let Some(cols) = columns {
        builder = builder.with_schema(snapshot.schema().project(cols).unwrap());
    }
    let scan = builder.build().unwrap();
    fn collect(acc: &mut Vec<ScanFile>, f: ScanFile) {
        acc.push(f);
    }
    let mut transforms = HashMap::new();
    for meta in scan.scan_metadata(engine.as_ref()).unwrap() {
        let files = meta.unwrap().visit_scan_files(Vec::new(), collect).unwrap();
        for f in files {
            let t = f
                .transform
                .map(|t| serde_json::to_value(t.as_ref()).unwrap());
            transforms.insert(f.path.clone(), t);
        }
    }
    let rows = scan
        .execute(engine.clone())
        .unwrap()
        .map(|d| {
            let data = ArrowEngineData::try_from_engine_data(d.unwrap()).unwrap();
            RecordBatch::from(*data)
        })
        .collect();
    KernelScan {
        physical_schema: serde_json::to_value(scan.physical_schema().as_ref()).unwrap(),
        logical_schema: serde_json::to_value(scan.logical_schema().as_ref()).unwrap(),
        transforms,
        rows,
    }
}

pub fn limits() -> TaskLimitsV1 {
    TaskLimitsV1 {
        max_buffered_bytes: 64 << 20,
        max_groups: 1_000,
        max_output_bytes: 64 << 20,
        deadline_ms: 60_000,
    }
}

pub fn column_mapping_mode(log: &DeltaLog) -> ColumnMappingModeV1 {
    match log.metadata["configuration"]["delta.columnMapping.mode"].as_str() {
        Some("name") => ColumnMappingModeV1::Name,
        Some("id") => ColumnMappingModeV1::Id,
        _ => ColumnMappingModeV1::None,
    }
}

pub fn reader_features(log: &DeltaLog) -> Vec<String> {
    log.protocol["readerFeatures"]
        .as_array()
        .map(|a| a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
        .unwrap_or_default()
}

pub fn dv_descriptor(add: &Value) -> Option<DeletionVectorDescriptorV1> {
    add.get("deletionVector").filter(|v| !v.is_null()).map(|v| {
        let mut v = v.clone();
        // The log omits `offset` for inline DVs; the contract requires the key.
        if v.get("offset").is_none() {
            v["offset"] = Value::Null;
        }
        serde_json::from_value(v).unwrap()
    })
}

/// A file entry built from its `add` action and Parquet footer.
pub fn file_task(dir: &Path, add: &Value, transform: Option<Value>) -> FileTaskV1 {
    let path = add["path"].as_str().unwrap().to_string();
    let stats: Option<Value> = add["stats"]
        .as_str()
        .map(|s| serde_json::from_str(s).unwrap());
    FileTaskV1 {
        size: add["size"].as_u64().unwrap(),
        modification_time: add["modificationTime"].as_i64().unwrap(),
        num_records: stats.and_then(|s| s["numRecords"].as_u64()),
        partition_values: serde_json::from_value(add["partitionValues"].clone()).unwrap(),
        deletion_vector: dv_descriptor(add),
        transform,
        row_groups: row_groups(&dir.join(percent_decode(&path))),
        non_finite_partitions: Vec::new(),
        path,
    }
}

/// Decodes a Delta `add.path` once into the relative filesystem path.
pub fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

/// A task over every active file of a table, using the kernel's schemas and transforms.
pub fn table_task(dir: &Path, projection: &[&str]) -> (ScanTaskV1, KernelScan) {
    let log = read_log(dir);
    let kernel = kernel_scan(dir, Some(projection));
    let files = log
        .adds
        .values()
        .map(|add| {
            let path = add["path"].as_str().unwrap();
            file_task(dir, add, kernel.transforms.get(path).cloned().flatten())
        })
        .collect();
    let task = ScanTaskV1 {
        contract_version: CONTRACT_VERSION,
        query_id: "q".into(),
        task_id: "t".into(),
        attempt: 0,
        table: TableRefV1 {
            root_uri: table_uri(dir),
            snapshot_version: 0,
            column_mapping_mode: column_mapping_mode(&log),
            reader_features: reader_features(&log),
        },
        physical_schema: kernel.physical_schema.clone(),
        logical_schema: kernel.logical_schema.clone(),
        physical_predicate: None,
        files,
        projection: projection.iter().map(|s| s.to_string()).collect(),
        residual_filter: None,
        aggregate: None,
        limits: limits(),
    };
    (task, kernel)
}

/// Loads every file below `dir` into a memory reader keyed by `file://` URI.
pub fn memory_reader(dir: &Path) -> MemoryRangeReader {
    let mut reader = MemoryRangeReader::new();
    load_into(&mut reader, dir);
    reader
}

pub fn load_into(reader: &mut MemoryRangeReader, dir: &Path) {
    let base = dir.canonicalize().unwrap();
    let mut stack = vec![base.clone()];
    while let Some(d) = stack.pop() {
        for e in fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                let rel = p.strip_prefix(&base).unwrap().to_string_lossy().to_string();
                reader.insert(canonical_url(dir, &rel), fs::read(&p).unwrap());
            }
        }
    }
}

pub fn run(task: &ScanTaskV1, io: &dyn RangeReader) -> LeafResultV1 {
    run_with_clock(task, io, &ManualClock::new(0))
}

pub fn run_with_clock(task: &ScanTaskV1, io: &dyn RangeReader, clock: &dyn Clock) -> LeafResultV1 {
    let result =
        futures::executor::block_on(execute_task(task, io, clock)).expect("task identity rejected");
    // Every result the leaf returns, success or error, must validate.
    result.validate().expect("leaf produced an invalid result");
    // Results must survive the wire format bit-exactly (compared as JSON: NaN != NaN).
    let json = serde_json::to_string(&result).unwrap();
    let back = LeafResultV1::from_json(&json).unwrap();
    assert_eq!(serde_json::to_string(&back).unwrap(), json);
    result
}

pub fn ok(result: &LeafResultV1) -> &LeafPayloadV1 {
    match &result.outcome {
        Ok(p) => p,
        Err(e) => panic!("leaf failed: {e:?}"),
    }
}

pub fn err(result: &LeafResultV1) -> &LeafErrorV1 {
    match &result.outcome {
        Ok(_) => panic!("expected an error, got {:?}", result.outcome),
        Err(e) => e,
    }
}

/// Decodes an `ArrowIpc` payload.
pub fn ipc_batches(payload: &LeafPayloadV1) -> Vec<RecordBatch> {
    let LeafPayloadV1::ArrowIpc { base64 } = payload else {
        panic!("expected Arrow IPC, got {payload:?}")
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(base64)
        .unwrap();
    arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .unwrap()
        .map(|b| b.unwrap())
        .collect()
}

pub fn groups(payload: &LeafPayloadV1) -> &Vec<GroupStateV1> {
    match payload {
        LeafPayloadV1::PartialAggregates { groups } => groups,
        other => panic!("expected partial aggregates, got {other:?}"),
    }
}

/// Rows rendered as sorted strings (one per row) for order-insensitive comparison.
pub fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        let formatters: Vec<_> = b
            .columns()
            .iter()
            .map(|c| {
                arrow_cast::display::ArrayFormatter::try_new(c.as_ref(), &Default::default())
                    .unwrap()
            })
            .collect();
        for r in 0..b.num_rows() {
            out.push(
                formatters
                    .iter()
                    .map(|f| f.value(r).to_string())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    out.sort();
    out
}

/// Asserts the leaf's IPC output equals the kernel's rows, including schema (names and types).
pub fn assert_same_rows(leaf: &[RecordBatch], kernel: &[RecordBatch]) {
    assert_eq!(rows(leaf), rows(kernel));
    if let (Some(l), Some(k)) = (leaf.first(), kernel.first()) {
        // Kernel batches carry Delta field metadata (column-mapping ids/names) on nested fields;
        // compare names, types and nullability only.
        let names = |b: &RecordBatch| {
            b.schema()
                .fields()
                .iter()
                .map(|f| (f.name().clone(), strip_metadata(f.data_type())))
                .collect::<Vec<_>>()
        };
        assert_eq!(names(l), names(k));
    }
}

pub fn strip_metadata(t: &DataType) -> DataType {
    let field = |f: &Field| {
        Arc::new(Field::new(
            f.name(),
            strip_metadata(f.data_type()),
            f.is_nullable(),
        ))
    };
    match t {
        DataType::Struct(fs) => DataType::Struct(fs.iter().map(|f| field(f)).collect()),
        DataType::List(f) => DataType::List(field(f)),
        DataType::LargeList(f) => DataType::LargeList(field(f)),
        DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
        other => other.clone(),
    }
}

pub fn total_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

pub fn agg(group_by: &[&str], aggs: &[(AggFuncV1, Option<&str>)]) -> PartialAggSpecV1 {
    PartialAggSpecV1 {
        group_by: group_by.iter().map(|s| s.to_string()).collect(),
        aggs: aggs
            .iter()
            .enumerate()
            .map(|(i, (func, col))| AggSpecV1 {
                func: *func,
                column: col.map(str::to_string),
                alias: format!("a{i}"),
            })
            .collect(),
    }
}

/// Kernel `Expression::Column` JSON (`ColumnName` serializes as `{"path": [...]}`).
pub fn col(name: &str) -> Value {
    json!({"Column": {"path": [name]}})
}

pub fn lit_long(v: i64) -> Value {
    json!({"Literal": {"Long": v}})
}

pub fn bin(op: &str, l: Value, r: Value) -> Value {
    json!({"Binary": {"op": op, "left": l, "right": r}})
}

pub fn null_count(batches: &[RecordBatch], column: &str) -> usize {
    batches
        .iter()
        .map(|b| b.column_by_name(column).unwrap().null_count())
        .sum()
}

// ---- Fixture construction -------------------------------------------------------------------

const Z85: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Z85 encoding (input length must be a multiple of 4).
pub fn z85_encode(bytes: &[u8]) -> String {
    assert!(bytes.len().is_multiple_of(4));
    let mut out = String::new();
    for chunk in bytes.chunks(4) {
        let mut v = u32::from_be_bytes(chunk.try_into().unwrap()) as u64;
        let mut digits = [0u8; 5];
        for d in digits.iter_mut().rev() {
            *d = Z85[(v % 85) as usize];
            v /= 85;
        }
        out.push_str(std::str::from_utf8(&digits).unwrap());
    }
    out
}

/// Standard zlib CRC-32, bitwise (deliberately not the leaf's table-driven code).
pub fn crc32_bitwise(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for b in data {
        crc ^= *b as u32;
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

pub const PORTABLE_MAGIC: u32 = 1681511377;

/// `magic || serialized treemap`, the inline/stored DV payload.
pub fn dv_payload(deleted: &[u64]) -> Vec<u8> {
    let mut bitmap = roaring::RoaringTreemap::new();
    bitmap.extend(deleted.iter().copied());
    let mut payload = PORTABLE_MAGIC.to_le_bytes().to_vec();
    bitmap.serialize_into(&mut payload).unwrap();
    payload
}

/// Writes a DV file `deletion_vector_<uuid>.bin` holding one DV at offset 1; returns the
/// descriptor fields `(pathOrInlineDv for 'u', offset, sizeInBytes)`.
pub fn write_dv_file(dir: &Path, uuid: [u8; 16], deleted: &[u64]) -> (String, i32, i32) {
    let payload = dv_payload(deleted);
    let mut file = vec![1u8]; // format version
    file.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    file.extend_from_slice(&payload);
    file.extend_from_slice(&crc32_bitwise(&payload).to_be_bytes());
    let hex: String = uuid.iter().map(|b| format!("{b:02x}")).collect();
    let name = format!(
        "deletion_vector_{}-{}-{}-{}-{}.bin",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    );
    fs::write(dir.join(name), file).unwrap();
    (z85_encode(&uuid), 1, payload.len() as i32)
}

/// Inline Z85 text for a DV (padded to a multiple of 4 bytes) and its unpadded size.
pub fn inline_dv(deleted: &[u64]) -> (String, i32) {
    let mut payload = dv_payload(deleted);
    let size = payload.len() as i32;
    while !payload.len().is_multiple_of(4) {
        payload.push(0);
    }
    (z85_encode(&payload), size)
}

/// Writes `_delta_log/00000000000000000000.json` for a DV-enabled, unpartitioned table.
pub fn write_log(dir: &Path, schema: &Value, adds: &[Value]) {
    write_partitioned_log(dir, schema, &[], adds)
}

/// [`write_log`] for a table partitioned by `partition_columns`.
pub fn write_partitioned_log(
    dir: &Path,
    schema: &Value,
    partition_columns: &[&str],
    adds: &[Value],
) {
    fs::create_dir_all(dir.join("_delta_log")).unwrap();
    let mut lines = vec![
        json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"]}}),
        json!({"metaData": {"id": "00000000-0000-0000-0000-000000000001",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(), "partitionColumns": partition_columns,
            "configuration": {"delta.enableDeletionVectors": "true"}, "createdTime": 0}}),
    ];
    lines.extend(adds.iter().map(|a| json!({ "add": a })));
    let text: Vec<String> = lines.iter().map(Value::to_string).collect();
    fs::write(
        dir.join("_delta_log/00000000000000000000.json"),
        text.join("\n") + "\n",
    )
    .unwrap();
}

pub fn array_len(a: &dyn Array) -> usize {
    a.len()
}

/// An older file whose struct `s` has one field, read under a schema that added `added`
/// nullable `long` fields to it.
pub fn evolved_table(name: &str, rows: usize, added: usize) -> std::path::PathBuf {
    use arrow_array::{Int64Array, StructArray};
    use arrow_schema::{Fields, Schema};
    let dir = scratch_dir(name);
    let inner = Fields::from(vec![Field::new("a", DataType::Int64, true)]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("s", DataType::Struct(inner.clone()), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(StructArray::new(
                inner,
                vec![Arc::new(Int64Array::from_iter_values(
                    (0..rows as i64).map(|i| i * 3),
                ))],
                None,
            )),
        ],
    )
    .unwrap();
    let file = dir.join("part-0.parquet");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&file).unwrap(), schema, None)
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut children = vec![serde_json::json!(
        {"name": "a", "type": "long", "nullable": true, "metadata": {}})];
    children.extend((0..added).map(|c| {
        serde_json::json!({"name": format!("c{c}"), "type": "long", "nullable": true,
            "metadata": {}})
    }));
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": rows}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "s", "type": {"type": "struct", "fields": children}, "nullable": true,
            "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}

/// An older file whose list column `l` holds `per_list` structs of one field (`a`) per row, read
/// under a schema that added `added` nullable `long` fields to the element struct.
pub fn list_evolved_table(name: &str, rows: usize, per_list: usize, added: usize) -> PathBuf {
    use arrow_array::{Int64Array, ListArray, StructArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{Fields, Schema};
    let dir = scratch_dir(name);
    let inner = Fields::from(vec![Field::new("a", DataType::Int64, true)]);
    let element = Arc::new(Field::new("element", DataType::Struct(inner.clone()), true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("l", DataType::List(element.clone()), true),
    ]));
    let values = StructArray::new(
        inner,
        vec![Arc::new(Int64Array::from_iter_values(
            (0..(rows * per_list) as i64).map(|i| i * 7),
        ))],
        None,
    );
    let list = ListArray::new(
        element,
        OffsetBuffer::from_lengths(std::iter::repeat_n(per_list, rows)),
        Arc::new(values),
        None,
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(list),
        ],
    )
    .unwrap();
    let file = dir.join("part-0.parquet");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(fs::File::create(&file).unwrap(), schema, None)
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut children = vec![json!({"name": "a", "type": "long", "nullable": true, "metadata": {}})];
    children.extend((0..added).map(
        |c| json!({"name": format!("c{c}"), "type": "long", "nullable": true, "metadata": {}}),
    ));
    let add = json!({
        "path": "part-0.parquet", "partitionValues": {},
        "size": fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": json!({"numRecords": rows}).to_string()});
    let delta_schema = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "l", "type": {"type": "array",
            "elementType": {"type": "struct", "fields": children}, "containsNull": true},
            "nullable": true, "metadata": {}}]});
    write_log(&dir, &delta_schema, &[add]);
    dir
}
