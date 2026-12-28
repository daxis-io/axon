//! Regression tests for the PR #152 review: strict column matching (B1/X2), table-root
//! containment and absolute paths (B2/X1), retained-buffer accounting (B3), bounded IPC output
//! (B4), malformed tasks (B5), deadline from entry (B7), identity rejection (B8), type widening
//! (N1) and malformed deletion vectors (N2).
mod common;

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_scan_leaf::{
    execute_task, ManualClock, MemoryRangeReader, ObjectStoreRangeReader, TaskRejected,
};
use axon_scan_task::*;
use common::*;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::{json, Value};

const PARQUET: &str = "part-00000.parquet";

fn field(name: &str, t: DataType, id: Option<i64>) -> Field {
    let f = Field::new(name, t, true);
    match id {
        Some(id) => f.with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )])),
        None => f,
    }
}

fn write_batch(path: &Path, batch: &RecordBatch, rows_per_group: Option<usize>) {
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(rows_per_group)
        .build();
    let mut w =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), Some(props)).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
}

fn delta_field(name: &str, t: &str, meta: Value) -> Value {
    json!({"name": name, "type": t, "nullable": true, "metadata": meta})
}

fn schema(fields: Vec<Value>) -> Value {
    json!({"type": "struct", "fields": fields})
}

/// A one-file task over `dir/PARQUET` built by hand (no transform).
fn hand_task(
    dir: &Path,
    mode: ColumnMappingModeV1,
    physical: Value,
    logical: Value,
    projection: &[&str],
) -> ScanTaskV1 {
    let file = dir.join(PARQUET);
    let row_groups = row_groups(&file);
    // The file's physical rows: required when a test adds a deletion vector (Delta protocol).
    let num_records = row_groups.iter().map(|rg| rg.num_rows).sum();
    ScanTaskV1 {
        contract_version: CONTRACT_VERSION,
        query_id: "q".into(),
        task_id: "t".into(),
        attempt: 0,
        table: TableRefV1 {
            root_uri: table_uri(dir),
            snapshot_version: 0,
            column_mapping_mode: mode,
            reader_features: vec![],
        },
        physical_schema: physical,
        logical_schema: logical,
        physical_predicate: None,
        files: vec![FileTaskV1 {
            path: PARQUET.into(),
            size: fs::metadata(&file).unwrap().len(),
            modification_time: 0,
            num_records: Some(num_records),
            partition_values: Default::default(),
            deletion_vector: None,
            transform: None,
            row_groups,
            non_finite_partitions: Vec::new(),
        }],
        projection: projection.iter().map(|s| s.to_string()).collect(),
        residual_filter: None,
        aggregate: None,
        limits: limits(),
    }
}

// ---- B1 / X2: strict per-mode column matching ---------------------------------------------

/// File columns: `col-a` (field id 2) = 1,2,3 and `col-b` (field id 1) = 10,20,30.
fn id_table(name: &str, with_ids: bool) -> std::path::PathBuf {
    let dir = scratch_dir(name);
    let schema = Arc::new(Schema::new(vec![
        field("col-a", DataType::Int64, with_ids.then_some(2)),
        field("col-b", DataType::Int64, with_ids.then_some(1)),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &batch, None);
    dir
}

/// Logical column `a` -> physical `col-a` carrying field id `id`.
fn mapped(mode: ColumnMappingModeV1, dir: &Path, id: i64) -> ScanTaskV1 {
    let meta = json!({"delta.columnMapping.id": id, "delta.columnMapping.physicalName": "col-a"});
    let mut pmeta = meta.clone();
    pmeta["parquet.field.id"] = json!(id);
    hand_task(
        dir,
        mode,
        schema(vec![delta_field("col-a", "long", pmeta)]),
        schema(vec![delta_field("a", "long", meta)]),
        &["a"],
    )
}

fn values(result: &LeafResultV1) -> Vec<String> {
    rows(&ipc_batches(ok(result)))
}

#[test]
fn id_mode_matches_by_field_id_not_by_name() {
    let dir = id_table("id-conflict", true);
    let reader = memory_reader(&dir);
    // Physical name says col-a, field id 1 says col-b: the id wins.
    let result = run(&mapped(ColumnMappingModeV1::Id, &dir, 1), &reader);
    assert_eq!(values(&result), ["10", "20", "30"]);
    // An id the file does not have is a column added later: nulls, not a name match.
    let result = run(&mapped(ColumnMappingModeV1::Id, &dir, 7), &reader);
    assert_eq!(values(&result), ["", "", ""]);
}

#[test]
fn id_mode_file_without_field_ids_fails_closed() {
    let dir = id_table("id-missing", false);
    let e = err(&run(
        &mapped(ColumnMappingModeV1::Id, &dir, 1),
        &memory_reader(&dir),
    ))
    .clone();
    assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{}", e.message);
    assert!(e.message.contains("no parquet field id"));
}

#[test]
fn id_mode_field_id_checks_apply_to_count_star() {
    // COUNT(*) reads no column, yet an id-mode file without field ids is still refused.
    for (with_ids, expect_ok) in [(false, false), (true, true)] {
        let dir = id_table(&format!("id-count-{with_ids}"), with_ids);
        let mut t = mapped(ColumnMappingModeV1::Id, &dir, 1);
        t.projection.clear();
        t.aggregate = Some(agg(&[], &[(AggFuncV1::CountStar, None)]));
        let result = run(&t, &memory_reader(&dir));
        if expect_ok {
            assert_eq!(groups(ok(&result))[0].states, vec![AggStateV1::Count(3)]);
        } else {
            assert_eq!(err(&result).kind, LeafErrorKindV1::Corrupt);
        }
    }
    // A physical schema without ids is rejected before I/O, even for COUNT(*).
    let dir = id_table("id-count-schema", true);
    let mut t = hand_task(
        &dir,
        ColumnMappingModeV1::Id,
        schema(vec![delta_field("col-a", "long", json!({}))]),
        schema(vec![delta_field(
            "a",
            "long",
            json!({"delta.columnMapping.physicalName": "col-a"}),
        )]),
        &[],
    );
    t.aggregate = Some(agg(&[], &[(AggFuncV1::CountStar, None)]));
    let reader = memory_reader(&dir);
    assert_eq!(err(&run(&t, &reader)).kind, LeafErrorKindV1::InvalidTask);
    assert!(reader.requests().is_empty());
}

#[test]
fn id_mode_physical_field_without_id_is_invalid() {
    let dir = id_table("id-no-physical-id", true);
    let task = hand_task(
        &dir,
        ColumnMappingModeV1::Id,
        schema(vec![delta_field("col-a", "long", json!({}))]),
        schema(vec![delta_field(
            "a",
            "long",
            json!({"delta.columnMapping.physicalName": "col-a"}),
        )]),
        &["a"],
    );
    assert_eq!(
        err(&run(&task, &memory_reader(&dir))).kind,
        LeafErrorKindV1::InvalidTask
    );
}

#[test]
fn name_and_none_modes_never_match_by_id() {
    let dir = id_table("name-mode", true);
    let reader = memory_reader(&dir);
    // Name mode: physical name col-a is read even though its id (2) differs from the schema's.
    assert_eq!(
        values(&run(&mapped(ColumnMappingModeV1::Name, &dir, 1), &reader)),
        ["1", "2", "3"]
    );
    // A physical name absent from the file reads nulls, even when an id would match.
    let meta = json!({"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-z"});
    let task = hand_task(
        &dir,
        ColumnMappingModeV1::Name,
        schema(vec![delta_field("col-z", "long", meta.clone())]),
        schema(vec![delta_field("a", "long", meta)]),
        &["a"],
    );
    assert_eq!(values(&run(&task, &reader)), ["", "", ""]);
    // None mode: the logical name is the file column name.
    let task = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        schema(vec![delta_field("col-b", "long", json!({}))]),
        schema(vec![delta_field("col-b", "long", json!({}))]),
        &["col-b"],
    );
    assert_eq!(values(&run(&task, &reader)), ["10", "20", "30"]);
}

// ---- B2 / X1: locations, containment, absolute paths ---------------------------------------

#[test]
fn absolute_file_paths_inside_the_root_read_like_relative_ones() {
    let dir = table_dir("table-with-dv-small");
    let (mut task, kernel) = table_task(&dir, &["value"]);
    let root = task.table.root_uri.clone();
    for f in &mut task.files {
        f.path = format!("{root}{}", f.path); // what the coordinator now emits
    }
    let reader = memory_reader(&dir);
    let result = run(&task, &reader);
    assert_same_rows(&ipc_batches(ok(&result)), &kernel.rows);
    // No double prefixing: every request names an object that exists.
    assert!(reader
        .requests()
        .iter()
        .all(|(l, _)| reader.object_size(l).is_some()));
}

#[test]
fn percent_encoded_partition_directories() {
    // Partition value "a:b" lives in directory `letter=a%3Ab` and "c d" in `letter=c d`;
    // Delta's add.path percent-encodes those directory names (`%25`, `%20`).
    let dir = scratch_dir("pct-partition");
    let parts = [
        ("letter=a%3Ab", "letter=a%253Ab", "a:b", 1),
        ("letter=c d", "letter=c%20d", "c d", 2),
    ];
    let mut adds = Vec::new();
    for (disk, encoded, value, n) in parts {
        let part_dir = dir.join(disk);
        fs::create_dir_all(&part_dir).unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "number",
                DataType::Int64,
                true,
            )])),
            vec![Arc::new(Int64Array::from(vec![n * 10, n * 10 + 1]))],
        )
        .unwrap();
        write_batch(&part_dir.join(PARQUET), &batch, None);
        let size = fs::metadata(part_dir.join(PARQUET)).unwrap().len();
        adds.push(json!({"add": {"path": format!("{encoded}/{PARQUET}"), "partitionValues": {"letter": value},
            "size": size, "modificationTime": 0, "dataChange": true}}));
    }
    let delta_schema = schema(vec![
        delta_field("letter", "string", json!({})),
        delta_field("number", "long", json!({})),
    ]);
    fs::create_dir_all(dir.join("_delta_log")).unwrap();
    let mut lines = vec![
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {"id": "x", "format": {"provider": "parquet", "options": {}},
            "schemaString": delta_schema.to_string(), "partitionColumns": ["letter"],
            "configuration": {}, "createdTime": 0}}),
    ];
    lines.extend(adds);
    fs::write(
        dir.join("_delta_log/00000000000000000000.json"),
        lines
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .unwrap();

    let (task, kernel) = table_task(&dir, &["letter", "number"]);
    let mut paths: Vec<&str> = task.files.iter().map(|f| f.path.as_str()).collect();
    paths.sort();
    assert_eq!(
        paths,
        [
            format!("letter=a%253Ab/{PARQUET}"),
            format!("letter=c%20d/{PARQUET}")
        ]
    );
    let mut absolute = task.clone();
    for f in &mut absolute.files {
        f.path = format!("{}{}", task.table.root_uri, f.path);
    }
    let expected = ["a:b|10", "a:b|11", "c d|20", "c d|21"];
    // Relative and absolute spellings resolve to the same canonical URLs; both the object store
    // (which decodes the URL path once: `letter=a%3Ab`, `letter=c d` on disk) and a memory store
    // keyed by those canonical URLs serve them.
    let local = ObjectStoreRangeReader::local();
    for t in [&task, &absolute] {
        let rows_out = ipc_batches(ok(&run(t, &local)));
        assert_same_rows(&rows_out, &kernel.rows);
        assert_eq!(rows(&rows_out), expected);
        let mem = memory_reader(&dir);
        assert_eq!(rows(&ipc_batches(ok(&run(t, &mem)))), expected);
        let urls: std::collections::BTreeSet<String> =
            mem.requests().into_iter().map(|(l, _)| l).collect();
        assert_eq!(
            urls.into_iter().collect::<Vec<_>>(),
            [
                canonical_url(&dir, &format!("letter=a%3Ab/{PARQUET}")),
                canonical_url(&dir, &format!("letter=c d/{PARQUET}"))
            ]
        );
    }
}

#[test]
fn bare_roots_resolve_through_execute_task() {
    // `file:///` root: the file path is the whole absolute path, relative or as a URL.
    let dir = table_dir("table-without-dv-small");
    let (task, kernel) = table_task(&dir, &["value"]);
    let abs_url = canonical_url(&dir, &task.files[0].path);
    let rel_from_fs_root = abs_url.strip_prefix("file:///").unwrap().to_string();
    let reader = memory_reader(&dir);
    for (root, path) in [
        ("file:///", rel_from_fs_root.clone()),
        ("file:///", abs_url.clone()),
        ("file://", rel_from_fs_root.clone()),
    ] {
        let mut t = task.clone();
        t.table.root_uri = root.into();
        t.files[0].path = path.clone();
        assert_same_rows(&ipc_batches(ok(&run(&t, &reader))), &kernel.rows);
        assert!(
            reader.requests().iter().all(|(l, _)| *l == abs_url),
            "{root} {path}"
        );
    }

    // Bucket root, with a 'u' deletion vector stored directly under it.
    let dir = table_dir("table-with-dv-small");
    let (task, kernel) = table_task(&dir, &["value"]);
    let dv_file = "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin";
    let mut mem = MemoryRangeReader::new();
    mem.insert(
        format!("s3://bucket/{}", task.files[0].path),
        fs::read(dir.join(&task.files[0].path)).unwrap(),
    );
    mem.insert(
        format!("s3://bucket/{dv_file}"),
        fs::read(dir.join(dv_file)).unwrap(),
    );
    for (root, path) in [
        ("s3://bucket", task.files[0].path.clone()),
        ("s3://bucket/", task.files[0].path.clone()),
        (
            "S3://bucket/",
            format!("s3://bucket/{}", task.files[0].path),
        ),
    ] {
        let mut t = task.clone();
        t.table.root_uri = root.into();
        t.files[0].path = path.clone();
        let result = run(&t, &mem);
        assert_same_rows(&ipc_batches(ok(&result)), &kernel.rows);
        assert_eq!(result.metrics.rows_after_dv, 8, "{root} {path}");
    }
    // Cross-store and outside-root spellings under a bucket root fail before any read.
    for bad in [
        "s3://other/x.parquet",
        "gs://bucket/x.parquet",
        "s3://bucket",
        "../x.parquet",
    ] {
        let mut t = task.clone();
        t.table.root_uri = "s3://bucket".into();
        t.files[0].path = bad.into();
        let fresh = MemoryRangeReader::new();
        assert_eq!(
            err(&run(&t, &fresh)).kind,
            LeafErrorKindV1::InvalidTask,
            "{bad}"
        );
        assert!(fresh.requests().is_empty());
    }
}

#[test]
fn deletion_vector_parsing_consults_the_task_clock_per_container() {
    // A 300,000-row file and two valid DVs that differ only in their number of dense bitmap
    // containers (1 vs 4). The run that parses 3 more containers reads the clock exactly 3 more
    // times: the executor wires the task deadline into DV parsing.
    let rows_n = 300_000i64;
    let dir = scratch_dir("dv-clock");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from(vec![7i64; rows_n as usize]))],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &batch, None);
    let fields = vec![delta_field("id", "long", json!({}))];
    let reads_with = |containers: u16| -> (u64, LeafResultV1) {
        let dense: Vec<u16> = (0..6000).collect();
        let body: Vec<(u16, u32, Body32)> = (0..containers)
            .map(|k| (k, 6000, Body32::Bits(bits32(dense.iter().copied()))))
            .collect();
        let payload = dv_payload32(&portable32(&body, false, Some(0)), &[]);
        fs::write(
            dir.join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"),
            stored_dv(&payload, crc32_bitwise(&payload)),
        )
        .unwrap();
        let mut t = hand_task(
            &dir,
            ColumnMappingModeV1::None,
            schema(fields.clone()),
            schema(fields.clone()),
            &[],
        );
        t.table.reader_features = vec!["deletionVectors".into()];
        t.aggregate = Some(agg(&[], &[(AggFuncV1::CountStar, None)]));
        t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
            storage_type: DvStorageTypeV1::Uuid,
            path_or_inline_dv: "vBn[lx{q8@P<9BNH/isA".into(),
            offset: Some(1),
            size_in_bytes: payload.len() as i32,
            cardinality: 6000 * i64::from(containers),
        });
        let clock = ManualClock::ticking(0, 1);
        let result = run_with_clock(&t, &memory_reader(&dir), &clock);
        (axon_scan_leaf::Clock::now_ms(&clock), result)
    };
    let (one, r1) = reads_with(1);
    let (four, r4) = reads_with(4);
    assert_eq!(
        groups(ok(&r1))[0].states,
        vec![AggStateV1::Count(rows_n as u64 - 6000)]
    );
    assert_eq!(
        groups(ok(&r4))[0].states,
        vec![AggStateV1::Count(rows_n as u64 - 24_000)]
    );
    assert_eq!(four - one, 3);
}

#[test]
fn locations_outside_the_table_root_are_rejected_before_io() {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let root = task.table.root_uri.clone();
    let sibling = format!("{}2/{}", root.trim_end_matches('/'), task.files[0].path);
    let bad_paths = [
        "s3://other-bucket/x.parquet".to_string(),
        "file://host/x.parquet".to_string(),
        "file:///etc/passwd".to_string(),
        sibling,
        "../x.parquet".to_string(),
        "%2e%2e/x.parquet".to_string(),
        "a%2F..%2F..%2Fx.parquet".to_string(),
        format!("{root}%2e%2e/x.parquet"),
    ];
    for bad in bad_paths {
        let mut t = task.clone();
        t.files[0].path = bad.clone();
        let reader = memory_reader(&dir);
        let e = err(&run(&t, &reader)).clone();
        assert_eq!(e.kind, LeafErrorKindV1::InvalidTask, "{bad}: {}", e.message);
        assert!(reader.requests().is_empty(), "{bad}");
    }
}

#[test]
fn deletion_vector_locations_must_stay_in_the_root() {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let uuid = "vBn[lx{q8@P<9BNH/isA";
    let cases: Vec<(DvStorageTypeV1, String)> = vec![
        // Crafted 'u' prefixes: absolute URL, traversal, separators, encodings.
        (DvStorageTypeV1::Uuid, format!("s3://other/{uuid}")),
        (DvStorageTypeV1::Uuid, format!("../{uuid}")),
        (DvStorageTypeV1::Uuid, format!("ab/../..{uuid}")),
        (DvStorageTypeV1::Uuid, format!("a//b{uuid}")),
        (DvStorageTypeV1::Uuid, format!("s3:{uuid}")),
        (DvStorageTypeV1::Uuid, format!("..{uuid}")),
        (DvStorageTypeV1::Uuid, format!("%2e%2e{uuid}")),
        (DvStorageTypeV1::Uuid, format!("x:{uuid}")),
        // The shared contract also rejects encoded separators and colons, and empty segments.
        (DvStorageTypeV1::Uuid, format!("a%2Fb{uuid}")),
        (DvStorageTypeV1::Uuid, format!("a%3Ab{uuid}")),
        (DvStorageTypeV1::Uuid, format!("ab/{uuid}")),
        // 'p' outside the root.
        (
            DvStorageTypeV1::AbsolutePath,
            "file:///tmp/deletion_vector.bin".into(),
        ),
        (DvStorageTypeV1::AbsolutePath, "s3://other/t/dv.bin".into()),
        (DvStorageTypeV1::AbsolutePath, "relative/dv.bin".into()),
    ];
    for (kind, path) in cases {
        let mut t = task.clone();
        let dv = t.files[0].deletion_vector.as_mut().unwrap();
        dv.storage_type = kind.clone();
        dv.path_or_inline_dv = path.clone();
        let reader = memory_reader(&dir);
        let e = err(&run(&t, &reader)).clone();
        assert_eq!(
            e.kind,
            LeafErrorKindV1::InvalidTask,
            "{kind:?} {path}: {}",
            e.message
        );
        assert!(reader.requests().is_empty());
    }
    // Safe relative prefixes (`/` included) are directories under the root: the DV is
    // requested there at its canonical URL (and is absent in this fixture, hence Io).
    for prefix in ["ab", "a_b", "ab/cd"] {
        let mut t = task.clone();
        t.files[0]
            .deletion_vector
            .as_mut()
            .unwrap()
            .path_or_inline_dv = format!("{prefix}{uuid}");
        let reader = memory_reader(&dir);
        assert_eq!(err(&run(&t, &reader)).kind, LeafErrorKindV1::Io, "{prefix}");
        let expected = format!("{}{prefix}/deletion_vector_61d16c75", task.table.root_uri);
        assert!(
            reader
                .requests()
                .iter()
                .any(|(l, _)| l.starts_with(&expected)),
            "{prefix}"
        );
    }
}

// ---- B3: coalesced reads account for what they retain -------------------------------------

#[test]
fn coalesced_reads_count_gap_bytes_and_copies() {
    let dir = scratch_dir("coalesce");
    let n = 256;
    let pad = |c: char| (0..n).map(|i| format!("{c}{i:0>48}")).collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("pad1", DataType::Utf8, true),
            Field::new("pad2", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from((0..3 * n as i64).collect::<Vec<_>>())),
            Arc::new(StringArray::from([pad('x'), pad('y'), pad('z')].concat())),
            Arc::new(StringArray::from([pad('p'), pad('q'), pad('r')].concat())),
            Arc::new(Int64Array::from(
                (0..3 * n as i64).map(|i| i * 2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &batch, Some(n));
    let fields = vec![
        delta_field("id", "long", json!({})),
        delta_field("pad1", "string", json!({})),
        delta_field("pad2", "string", json!({})),
        delta_field("v", "long", json!({})),
    ];
    let task = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        schema(fields.clone()),
        schema(fields),
        &["id", "v"],
    );
    assert_eq!(task.files[0].row_groups.len(), 3);

    // The id and v chunks of each row group are separated by the pad chunks (< 32 KiB).
    let reader = SerializedFileReader::new(fs::File::open(dir.join(PARQUET)).unwrap()).unwrap();
    let mut coalesced_ranges = Vec::new();
    let mut exact_ranges = Vec::new();
    let mut coalesced_peak = 0;
    let mut exact_peak = 0;
    let mut min_exact = u64::MAX;
    for rg in reader.metadata().row_groups() {
        let (id_start, id_len) = rg.column(0).byte_range();
        let (v_start, v_len) = rg.column(3).byte_range();
        let merged = id_start..v_start + v_len;
        let merged_len = merged.end - merged.start;
        let exact_len = id_len + v_len;
        assert!(merged_len - exact_len < 32 * 1024);
        // One coalesced GET (gaps included) plus the copied-out id and v chunks.
        coalesced_peak = coalesced_peak.max(merged_len + exact_len);
        exact_peak = exact_peak.max(exact_len);
        min_exact = min_exact.min(exact_len);
        coalesced_ranges.push(merged);
        exact_ranges.extend([id_start..id_start + id_len, v_start..v_start + v_len]);
    }

    let data_ranges = |mem: &MemoryRangeReader| {
        mem.requests()
            .into_iter()
            .map(|(_, r)| r)
            .filter(|r| r.end != task.files[0].size)
            .collect::<Vec<_>>()
    };
    let mut t = task.clone();
    let ample = memory_reader(&dir);
    t.limits.max_buffered_bytes = coalesced_peak;
    let result = run(&t, &ample);
    let expected = ipc_batches(ok(&result));
    assert_eq!(total_rows(&expected), 3 * n);
    assert_eq!(data_ranges(&ample), coalesced_ranges);
    assert_eq!(result.metrics.peak_buffered_bytes, coalesced_peak);

    let tight = memory_reader(&dir);
    t.limits.max_buffered_bytes = exact_peak;
    let result = run(&t, &tight);
    assert_eq!(ipc_batches(ok(&result)), expected);
    assert_eq!(data_ranges(&tight), exact_ranges);
    assert!(result.metrics.peak_buffered_bytes <= exact_peak);
    let fetched: u64 = tight.requests().iter().map(|(_, r)| r.end - r.start).sum();
    assert_eq!(result.metrics.bytes_fetched, fetched);

    let below = memory_reader(&dir);
    t.limits.max_buffered_bytes = min_exact - 1;
    assert!(exact_ranges
        .iter()
        .all(|r| r.end - r.start <= t.limits.max_buffered_bytes));
    let result = run(&t, &below);
    let e = err(&result);
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{}", e.message);
    assert!(e.message.contains("exact range bytes"), "{}", e.message);
    assert!(!below.requests().is_empty());
    assert!(data_ranges(&below).is_empty());
}

// ---- B4: Arrow IPC output is bounded while it is written ----------------------------------

#[test]
fn one_large_batch_is_bounded_including_end_of_stream() {
    let dir = scratch_dir("ipc-bound");
    let n = 5_000;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from((0..n).collect::<Vec<i64>>())),
            Arc::new(StringArray::from(
                (0..n).map(|i| format!("row-{i}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &batch, None);
    let fields = vec![
        delta_field("id", "long", json!({})),
        delta_field("s", "string", json!({})),
    ];
    let task = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        schema(fields.clone()),
        schema(fields),
        &["id", "s"],
    );
    let reader = memory_reader(&dir);
    let full = run(&task, &reader);
    let LeafPayloadV1::ArrowIpc { base64 } = ok(&full) else {
        panic!()
    };
    assert_eq!(ipc_batches(ok(&full)).len(), 1, "a single large batch");
    let size = base64.len() as u64;
    let b64 = |raw: u64| raw.div_ceil(3) * 4;

    let with = |max: u64| {
        let mut t = task.clone();
        t.limits.max_output_bytes = max;
        run(&t, &reader)
    };
    ok(&with(size)); // exactly enough
    for max in [size - 1, b64(base64_raw_len(base64) - 8), 1_000, 4] {
        // ...one byte less, room for everything but the 8-byte end-of-stream marker, room for the
        // schema but not the batch, and not even room for the schema.
        let e = err(&with(max)).clone();
        assert_eq!(
            e.kind,
            LeafErrorKindV1::LimitExceeded,
            "max {max}: {}",
            e.message
        );
        assert!(e.message.contains("max_output_bytes"));
    }
}

fn base64_raw_len(b64: &str) -> u64 {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(b64)
        .unwrap()
        .len() as u64
}

// ---- B5: malformed tasks are typed errors, never panics -----------------------------------

type Mutation = Box<dyn Fn(&mut ScanTaskV1)>;

#[test]
fn malformed_tasks_are_typed_errors() {
    let dir = table_dir("basic_partitioned");
    let (task, _) = table_task(&dir, &["letter", "number"]);
    let empty = json!({"Column": {"path": []}});
    let bad_decimal =
        json!({"Literal": {"Decimal": {"bits": 1, "ty": {"precision": 99, "scale": 2}}}});
    let cases: Vec<(&str, Mutation, LeafErrorKindV1)> = vec![
        (
            "empty boolean column",
            Box::new(|t| {
                t.residual_filter = Some(json!({"BooleanExpression": {"Column": {"path": []}}}))
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "empty IS NULL column",
            Box::new(move |t| {
                t.residual_filter = Some(json!({"Unary": {"op": "IsNull", "expr": empty.clone()}}))
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "empty transform column",
            Box::new(|t| {
                t.files[0].transform = Some(
                    json!({"StructPatch": {"input_path": null, "field_patches": {}, "prepended_fields": [{"Column": {"path": []}}], "appended_fields": []}}),
                )
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            // Kernel's own transform, plus an optional no-op patch on a present column and a
            // required patch on an absent one: counting every matched patch masked the absent
            // required patch and the task read 2 columns successfully.
            "optional patch masks a missing required patch",
            Box::new(|t| {
                let transform = t.files[0].transform.as_mut().expect("kernel transform");
                let patches = transform["StructPatch"]["field_patches"]
                    .as_object_mut()
                    .expect("a StructPatch transform");
                let no_op = |optional: bool| json!({"keep_input": true, "insertions": [], "optional": optional});
                assert!(patches.insert("number".into(), no_op(true)).is_none());
                patches.insert("ghost".into(), no_op(false));
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "invalid decimal literal",
            Box::new(move |t| {
                t.residual_filter = Some(bin("Equal", col("number"), bad_decimal.clone()))
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "schema not a struct",
            Box::new(|t| t.physical_schema = json!([1, 2])),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "bad decimal type in schema",
            Box::new(|t| {
                t.logical_schema = schema(vec![delta_field("letter", "decimal(99,2)", json!({}))])
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "bad root uri",
            Box::new(|t| t.table.root_uri = "not a uri".into()),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "bad percent escape",
            Box::new(|t| t.files[0].path = "letter=a/%zz.parquet".into()),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "z85 garbage inline DV",
            Box::new(|t| {
                t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
                    storage_type: DvStorageTypeV1::Inline,
                    path_or_inline_dv: "~~~~~".into(),
                    offset: None,
                    size_in_bytes: 4,
                    cardinality: 0,
                })
            }),
            LeafErrorKindV1::Corrupt,
        ),
        (
            "negative DV size",
            Box::new(|t| {
                t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
                    storage_type: DvStorageTypeV1::Inline,
                    path_or_inline_dv: String::new(),
                    offset: None,
                    size_in_bytes: -1,
                    cardinality: 0,
                })
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "negative DV cardinality",
            Box::new(|t| {
                t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
                    storage_type: DvStorageTypeV1::Inline,
                    path_or_inline_dv: String::new(),
                    offset: None,
                    size_in_bytes: 0,
                    cardinality: -1,
                })
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "negative DV offset",
            Box::new(|t| {
                t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
                    storage_type: DvStorageTypeV1::Uuid,
                    path_or_inline_dv: "vBn[lx{q8@P<9BNH/isA".into(),
                    offset: Some(-1),
                    size_in_bytes: 4,
                    cardinality: 1,
                })
            }),
            LeafErrorKindV1::InvalidTask,
        ),
        (
            "inline DV with an offset",
            Box::new(|t| {
                t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
                    storage_type: DvStorageTypeV1::Inline,
                    path_or_inline_dv: String::new(),
                    offset: Some(1),
                    size_in_bytes: 0,
                    cardinality: 0,
                })
            }),
            LeafErrorKindV1::InvalidTask,
        ),
    ];
    for (name, mutate, kind) in cases {
        let mut t = task.clone();
        mutate(&mut t);
        let reader = memory_reader(&dir);
        let e = err(&run(&t, &reader)).clone();
        assert_eq!(e.kind, kind, "{name}: {}", e.message);
        assert!(reader.requests().is_empty(), "{name}: I/O before rejecting");
    }
}

// ---- B7: the deadline budget starts at entry ------------------------------------------------

#[test]
fn deadline_starts_at_entry_and_is_checked_before_io() {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    // An invalid task still reads the clock exactly once, at entry, before validation.
    let mut invalid = task.clone();
    invalid.logical_schema = json!({});
    let clock = ManualClock::ticking(0, 1);
    err(&run_with_clock(&invalid, &memory_reader(&dir), &clock));
    assert_eq!(axon_scan_leaf::Clock::now_ms(&clock), 1);
    // A budget spent by the time validation finishes stops the task before any read.
    let mut t = task.clone();
    t.limits.deadline_ms = 5;
    let reader = memory_reader(&dir);
    let e = err(&run_with_clock(&t, &reader, &ManualClock::ticking(0, 10))).clone();
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded);
    assert!(e.message.contains("deadline"));
    assert!(reader.requests().is_empty());
}

// ---- B8: identities that cannot be echoed are rejected, everything else is a valid result --

#[test]
fn unechoable_identity_is_rejected_without_a_result() {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let reader = memory_reader(&dir);
    let clock = ManualClock::new(0);
    let reject = |t: &ScanTaskV1| futures::executor::block_on(execute_task(t, &reader, &clock));
    let mut t = task.clone();
    t.query_id.clear();
    assert_eq!(reject(&t).unwrap_err(), TaskRejected::EmptyQueryId);
    let mut t = task.clone();
    t.task_id.clear();
    assert_eq!(reject(&t).unwrap_err(), TaskRejected::EmptyTaskId);
    let mut t = task.clone();
    t.contract_version = 2;
    assert_eq!(reject(&t).unwrap_err(), TaskRejected::UnsupportedVersion(2));
    assert!(reader.requests().is_empty());
    // Any other invalid task (even one ScanTaskV1::validate rejects) is a valid InvalidTask result.
    let mut t = task.clone();
    t.files.clear();
    let result = reject(&t).unwrap();
    result.validate().unwrap();
    assert_eq!(err(&result).kind, LeafErrorKindV1::InvalidTask);
}

// ---- N1: type widening fails closed ---------------------------------------------------------

#[test]
fn type_widening_is_rejected() {
    let dir = table_dir("table-without-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    for feature in ["typeWidening", "typeWidening-preview"] {
        let mut t = task.clone();
        t.table.reader_features.push(feature.into());
        let reader = memory_reader(&dir);
        assert_eq!(
            err(&run(&t, &reader)).kind,
            LeafErrorKindV1::UnsupportedFeature,
            "{feature}"
        );
        assert!(reader.requests().is_empty());
    }
    // A file whose physical type is narrower than the schema's (a widened column) is not read.
    let dir = scratch_dir("widened");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, true)])),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &batch, None);
    let fields = vec![delta_field("x", "long", json!({}))];
    let t = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        schema(fields.clone()),
        schema(fields),
        &["x"],
    );
    let e = err(&run(&t, &memory_reader(&dir))).clone();
    assert_eq!(e.kind, LeafErrorKindV1::UnsupportedFeature, "{}", e.message);
}

// ---- N2: malformed and 64-bit deletion vectors ----------------------------------------------

/// A 3-row-group, 300-row table (ids 0..300) whose 'u' DV file is written from `stored` bytes.
fn dv_table(
    name: &str,
    stored: Vec<u8>,
    size: i32,
    cardinality: i64,
) -> (std::path::PathBuf, ScanTaskV1) {
    let dir = scratch_dir(name);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from((0..300).collect::<Vec<i64>>()))],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &batch, Some(100));
    fs::write(
        dir.join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"),
        stored,
    )
    .unwrap();
    let fields = vec![delta_field("id", "long", json!({}))];
    let mut t = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        schema(fields.clone()),
        schema(fields),
        &["id"],
    );
    t.table.reader_features = vec!["deletionVectors".into()];
    t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
        storage_type: DvStorageTypeV1::Uuid,
        path_or_inline_dv: "vBn[lx{q8@P<9BNH/isA".into(),
        offset: Some(1),
        size_in_bytes: size,
        cardinality,
    });
    (dir, t)
}

fn stored_dv(payload: &[u8], crc: u32) -> Vec<u8> {
    let mut file = vec![1u8];
    file.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    file.extend_from_slice(payload);
    file.extend_from_slice(&crc.to_be_bytes());
    file
}

#[test]
fn deletion_vector_with_high_32_bit_positions() {
    // Position 2^32 + 5 decodes exactly (treemap high key 1) and lies beyond a 300-row file.
    let deleted = [5u64, (1 << 32) + 5];
    let payload = dv_payload(&deleted);
    let (dir, t) = dv_table(
        "dv-high-bits",
        stored_dv(&payload, crc32_bitwise(&payload)),
        payload.len() as i32,
        2,
    );
    let e = err(&run(&t, &memory_reader(&dir))).clone();
    assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{}", e.message);
    assert!(
        e.message.contains(&((1u64 << 32) + 5).to_string()),
        "{}",
        e.message
    );
    // Low positions spanning row groups apply exactly.
    let deleted = [5u64, 99, 100, 299];
    let payload = dv_payload(&deleted);
    let (dir, t) = dv_table(
        "dv-low-bits",
        stored_dv(&payload, crc32_bitwise(&payload)),
        payload.len() as i32,
        4,
    );
    let result = run(&t, &memory_reader(&dir));
    let ids: Vec<u64> = rows(&ipc_batches(ok(&result)))
        .iter()
        .map(|r| r.parse().unwrap())
        .collect();
    assert_eq!(ids.len(), 296);
    assert!(deleted.iter().all(|d| !ids.contains(d)));
}

#[test]
fn malformed_deletion_vectors_fail_closed() {
    let payload = dv_payload(&[1, 2]);
    let crc = crc32_bitwise(&payload);
    let size = payload.len() as i32;
    let mut bad_magic = payload.clone();
    bad_magic[0] ^= 0xFF;
    let mut bad_bitmap = payload.clone();
    bad_bitmap.truncate(payload.len() - 3);
    let cases: Vec<(&str, Vec<u8>, i32, i64, LeafErrorKindV1)> = vec![
        (
            "bad magic",
            stored_dv(&bad_magic, crc32_bitwise(&bad_magic)),
            size,
            2,
            LeafErrorKindV1::Corrupt,
        ),
        (
            "bad CRC",
            stored_dv(&payload, crc ^ 1),
            size,
            2,
            LeafErrorKindV1::Corrupt,
        ),
        (
            "bad version",
            {
                let mut f = stored_dv(&payload, crc);
                f[0] = 2;
                f
            },
            size,
            2,
            LeafErrorKindV1::Corrupt,
        ),
        (
            "size mismatch",
            stored_dv(&payload, crc),
            size - 1,
            2,
            LeafErrorKindV1::Corrupt,
        ),
        (
            "truncated bitmap",
            stored_dv(&bad_bitmap, crc32_bitwise(&bad_bitmap)),
            bad_bitmap.len() as i32,
            2,
            LeafErrorKindV1::Corrupt,
        ),
        (
            "truncated file",
            stored_dv(&payload, crc)[..10].to_vec(),
            size,
            2,
            LeafErrorKindV1::Io,
        ),
        (
            "cardinality mismatch",
            stored_dv(&payload, crc),
            size,
            3,
            LeafErrorKindV1::Corrupt,
        ),
    ];
    for (name, file, size, cardinality, kind) in cases {
        let (dir, t) = dv_table(
            &format!("dv-bad-{}", name.replace(' ', "-")),
            file,
            size,
            cardinality,
        );
        let e = err(&run(&t, &memory_reader(&dir))).clone();
        assert_eq!(e.kind, kind, "{name}: {}", e.message);
    }
}

// ---- B9: the 64-bit bitmap array is parsed strictly --------------------------------------------

/// `magic || u64 count || (u32 key || 32-bit bitmap)*` with arbitrary (possibly invalid) buckets.
fn raw_bitmap_array(buckets: &[(u32, &[u32])], trailing: &[u8]) -> Vec<u8> {
    let mut out = PORTABLE_MAGIC.to_le_bytes().to_vec();
    out.extend_from_slice(&(buckets.len() as u64).to_le_bytes());
    for (key, values) in buckets {
        out.extend_from_slice(&key.to_le_bytes());
        let bitmap: roaring::RoaringBitmap = values.iter().copied().collect();
        bitmap.serialize_into(&mut out).unwrap();
    }
    out.extend_from_slice(trailing);
    out
}

#[test]
fn crafted_bitmap_arrays_cannot_resurrect_deleted_rows() {
    // Row 5 is deleted in the first bucket; a duplicate key-0 bucket would replace it with {7}
    // under a lenient decoder. The CRC is valid and cardinality 1 matches the surviving bucket,
    // so only the strict parse stops row 5 from coming back.
    let cases: [(&str, Vec<u8>, i64); 3] = [
        (
            "duplicate key",
            raw_bitmap_array(&[(0, &[5]), (0, &[7])], &[]),
            1,
        ),
        (
            "descending keys",
            raw_bitmap_array(&[(1, &[5]), (0, &[7])], &[]),
            2,
        ),
        (
            "trailing bytes",
            raw_bitmap_array(&[(0, &[5])], &[0, 0, 0, 0]),
            1,
        ),
    ];
    for (name, payload, cardinality) in cases {
        let file = stored_dv(&payload, crc32_bitwise(&payload));
        let (dir, t) = dv_table(
            &format!("dv-crafted-{}", name.replace(' ', "-")),
            file,
            payload.len() as i32,
            cardinality,
        );
        let e = err(&run(&t, &memory_reader(&dir))).clone();
        assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{name}: {}", e.message);
        assert!(e.message.contains("bitmap"), "{name}: {}", e.message);
    }
    // The same layout with distinct ascending keys is accepted.
    let payload = raw_bitmap_array(&[(0, &[5, 7])], &[]);
    let (dir, t) = dv_table(
        "dv-crafted-ok",
        stored_dv(&payload, crc32_bitwise(&payload)),
        payload.len() as i32,
        2,
    );
    let result = run(&t, &memory_reader(&dir));
    assert_eq!(result.metrics.rows_after_dv, 298);
}

// ---- B10: nanosecond timestamps convert exactly ---------------------------------------------

#[test]
fn nanosecond_parquet_timestamps_are_exact_or_rejected() {
    use arrow_array::{Array as _, TimestampNanosecondArray};
    let write = |name: &str, values: Vec<i64>| {
        let dir = scratch_dir(name);
        let array = TimestampNanosecondArray::from(values).with_timezone("UTC");
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "ts",
                array.data_type().clone(),
                true,
            )])),
            vec![Arc::new(array)],
        )
        .unwrap();
        write_batch(&dir.join(PARQUET), &batch, None);
        let fields = vec![delta_field("ts", "timestamp", json!({}))];
        let t = hand_task(
            &dir,
            ColumnMappingModeV1::None,
            schema(fields.clone()),
            schema(fields),
            &["ts"],
        );
        (dir, t)
    };
    let (dir, t) = write("ts-exact", vec![1_000, -2_000, 1_700_000_000_123_456_000]);
    let batches = ipc_batches(ok(&run(&t, &memory_reader(&dir))));
    let col = batches[0].column(0);
    assert_eq!(
        col.data_type(),
        &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()))
    );
    let micros: Vec<i64> = col
        .as_any()
        .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(micros, vec![1, -2, 1_700_000_000_123_456]);
    for (name, v) in [("ts-pos", 1_001i64), ("ts-neg", -1_001), ("ts-small", 1)] {
        let (dir, t) = write(name, vec![2_000, v]);
        let e = err(&run(&t, &memory_reader(&dir))).clone();
        assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{v}: {}", e.message);
    }
}

// ---- B14: the portable 32-bit format is validated completely (CRC-valid malformed DVs) -----

/// Container bodies for hand-built portable 32-bit bitmaps.
enum Body32 {
    Array(Vec<u16>),
    Bits(Vec<u64>),
    /// `(start, length - 1)` pairs.
    Run(Vec<(u16, u16)>),
}

fn bits32(values: impl IntoIterator<Item = u16>) -> Vec<u64> {
    let mut w = vec![0u64; 1024];
    values
        .into_iter()
        .for_each(|v| w[v as usize / 64] |= 1 << (v % 64));
    w
}

/// Serializes `(key, header cardinality, body)` containers per RoaringFormatSpec.
/// `offsets`: None = omit the offset header, Some(d) = add `d` to the last container's offset.
fn portable32(
    containers: &[(u16, u32, Body32)],
    run_cookie: bool,
    offsets: Option<i64>,
) -> Vec<u8> {
    let size = containers.len();
    let mut out = Vec::new();
    if run_cookie {
        out.extend_from_slice(&(12347u32 | ((size as u32 - 1) << 16)).to_le_bytes());
        let mut bits = vec![0u8; size.div_ceil(8)];
        for (i, (_, _, b)) in containers.iter().enumerate() {
            if matches!(b, Body32::Run(_)) {
                bits[i / 8] |= 1 << (i % 8);
            }
        }
        out.extend_from_slice(&bits);
    } else {
        out.extend_from_slice(&12346u32.to_le_bytes());
        out.extend_from_slice(&(size as u32).to_le_bytes());
    }
    for (k, c, _) in containers {
        out.extend_from_slice(&k.to_le_bytes());
        out.extend_from_slice(&((c - 1) as u16).to_le_bytes());
    }
    let bodies: Vec<Vec<u8>> = containers
        .iter()
        .map(|(_, _, b)| {
            let mut v = Vec::new();
            match b {
                Body32::Array(a) => a.iter().for_each(|x| v.extend_from_slice(&x.to_le_bytes())),
                Body32::Bits(w) => w.iter().for_each(|x| v.extend_from_slice(&x.to_le_bytes())),
                Body32::Run(r) => {
                    v.extend_from_slice(&(r.len() as u16).to_le_bytes());
                    r.iter().for_each(|(s, l)| {
                        v.extend_from_slice(&s.to_le_bytes());
                        v.extend_from_slice(&l.to_le_bytes());
                    });
                }
            }
            v
        })
        .collect();
    if let Some(delta) = offsets.filter(|_| !run_cookie || size >= 4) {
        let mut at = out.len() + 4 * size;
        for (i, b) in bodies.iter().enumerate() {
            let shift = if i + 1 == size { delta } else { 0 };
            out.extend_from_slice(&((at as i64 + shift) as u32).to_le_bytes());
            at += b.len();
        }
    }
    bodies.iter().for_each(|b| out.extend_from_slice(b));
    out
}

/// `magic || one bucket (key 0) || trailing`.
fn dv_payload32(bitmap32: &[u8], trailing: &[u8]) -> Vec<u8> {
    let mut out = PORTABLE_MAGIC.to_le_bytes().to_vec();
    out.extend_from_slice(&1u64.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(bitmap32);
    out.extend_from_slice(trailing);
    out
}

#[test]
fn crc_valid_malformed_portable_bitmaps_are_corrupt() {
    use Body32::*;
    let four = |first: Body32, card: u32| {
        vec![
            (0, card, first),
            (1, 1, Array(vec![1])),
            (2, 1, Array(vec![2])),
            (3, 1, Array(vec![3])),
        ]
    };
    // Each declares cardinality 2 in the descriptor where that is what the header claims.
    let cases: Vec<(&str, Vec<u8>, i64)> = vec![
        (
            "bad offset",
            dv_payload32(&portable32(&four(Array(vec![5]), 1), false, Some(1)), &[]),
            4,
        ),
        (
            "missing offsets (no-run cookie)",
            dv_payload32(&portable32(&four(Array(vec![5]), 1), false, None), &[]),
            4,
        ),
        (
            "missing offsets (run cookie, 4 containers)",
            dv_payload32(&portable32(&four(Run(vec![(5, 0)]), 1), true, None), &[]),
            4,
        ),
        (
            "run cardinality mismatch",
            dv_payload32(
                &portable32(&[(0, 2, Run(vec![(5, 2)]))], true, Some(0)),
                &[],
            ),
            2,
        ),
        (
            "unsorted array values",
            dv_payload32(
                &portable32(&[(0, 2, Array(vec![9, 5]))], false, Some(0)),
                &[],
            ),
            2,
        ),
        (
            "duplicate array values",
            dv_payload32(
                &portable32(&[(0, 2, Array(vec![5, 5]))], false, Some(0)),
                &[],
            ),
            2,
        ),
        (
            "overlapping runs",
            dv_payload32(
                &portable32(&[(0, 6, Run(vec![(5, 3), (7, 1)]))], true, Some(0)),
                &[],
            ),
            6,
        ),
        (
            "wrong container kind",
            dv_payload32(
                &portable32(&[(0, 2, Bits(bits32([5, 6])))], false, Some(0)),
                &[],
            ),
            2,
        ),
        (
            "trailing bytes",
            dv_payload32(
                &portable32(&[(0, 2, Array(vec![5, 6]))], false, Some(0)),
                &[0, 0],
            ),
            2,
        ),
    ];
    for (name, payload, cardinality) in cases {
        let file = stored_dv(&payload, crc32_bitwise(&payload));
        let (dir, t) = dv_table(
            &format!("dv32-{}", name.replace([' ', '(', ')', ','], "-")),
            file,
            payload.len() as i32,
            cardinality,
        );
        let e = err(&run(&t, &memory_reader(&dir))).clone();
        assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{name}: {}", e.message);
    }
    // The same builder produces a DV the leaf accepts when nothing is broken.
    let payload = dv_payload32(
        &portable32(&[(0, 3, Run(vec![(5, 1), (99, 0)]))], true, Some(0)),
        &[],
    );
    let (dir, t) = dv_table(
        "dv32-ok",
        stored_dv(&payload, crc32_bitwise(&payload)),
        payload.len() as i32,
        3,
    );
    let result = run(&t, &memory_reader(&dir));
    let ids: Vec<u64> = rows(&ipc_batches(ok(&result)))
        .iter()
        .map(|r| r.parse().unwrap())
        .collect();
    assert_eq!(ids.len(), 297);
    assert!([5, 6, 99].iter().all(|d| !ids.contains(d)));
}

// ---- Id mode: nested list/map field ids are checked for COUNT(*) too --------------------------

fn with_id(f: Field, id: Option<i64>) -> Field {
    match id {
        Some(id) => f.with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )])),
        None => f,
    }
}

/// Roots `l: list<struct<x>>` (id 1, x id 2) and `m: map<int, struct<y>>` (id 3, y id 4);
/// `drop` removes one nested id.
fn nested_id_table(name: &str, drop: Option<&str>) -> std::path::PathBuf {
    use arrow_array::builder::{
        Int32Builder, Int64Builder, ListBuilder, MapBuilder, StructBuilder,
    };
    use arrow_array::Array as _;
    let id = |n: &str, v: i64| if drop == Some(n) { None } else { Some(v) };
    let x = with_id(Field::new("x", DataType::Int64, true), id("x", 2));
    let y = with_id(Field::new("y", DataType::Int64, true), id("y", 4));
    let mut l = ListBuilder::new(StructBuilder::new(
        vec![x.clone()],
        vec![Box::new(Int64Builder::new())],
    ))
    .with_field(Field::new(
        "element",
        DataType::Struct(vec![x.clone()].into()),
        true,
    ));
    let mut m = MapBuilder::new(
        None,
        Int32Builder::new(),
        StructBuilder::new(vec![y.clone()], vec![Box::new(Int64Builder::new())]),
    )
    .with_values_field(Field::new(
        "value",
        DataType::Struct(vec![y.clone()].into()),
        true,
    ));
    for i in 0..3i64 {
        let s = l.values();
        s.field_builder::<Int64Builder>(0).unwrap().append_value(i);
        s.append(true);
        l.append(true);
        m.keys().append_value(i as i32);
        let v = m.values();
        v.field_builder::<Int64Builder>(0)
            .unwrap()
            .append_value(i * 10);
        v.append(true);
        m.append(true).unwrap();
    }
    let (l, m) = (l.finish(), m.finish());
    let schema = Arc::new(Schema::new(vec![
        with_id(Field::new("l", l.data_type().clone(), true), Some(1)),
        with_id(Field::new("m", m.data_type().clone(), true), Some(3)),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(l), Arc::new(m)]).unwrap();
    let dir = scratch_dir(name);
    write_batch(&dir.join(PARQUET), &batch, None);
    dir
}

#[test]
fn id_mode_count_star_checks_nested_list_and_map_field_ids() {
    let meta = |id: i64, name: &str| json!({"delta.columnMapping.id": id, "parquet.field.id": id, "delta.columnMapping.physicalName": name});
    let physical = schema(vec![
        json!({"name": "l", "nullable": true, "metadata": meta(1, "l"), "type": {"type": "array", "containsNull": true,
            "elementType": {"type": "struct", "fields": [delta_field("x", "long", meta(2, "x"))]}}}),
        json!({"name": "m", "nullable": true, "metadata": meta(3, "m"), "type": {"type": "map", "keyType": "integer", "valueContainsNull": true,
            "valueType": {"type": "struct", "fields": [delta_field("y", "long", meta(4, "y"))]}}}),
    ]);
    for (drop, expect_ok) in [(None, true), (Some("x"), false), (Some("y"), false)] {
        let dir = nested_id_table(&format!("nested-ids-{drop:?}"), drop);
        let mut t = hand_task(
            &dir,
            ColumnMappingModeV1::Id,
            physical.clone(),
            physical.clone(),
            &[],
        );
        t.aggregate = Some(agg(&[], &[(AggFuncV1::CountStar, None)]));
        let result = run(&t, &memory_reader(&dir));
        if expect_ok {
            assert_eq!(
                groups(ok(&result))[0].states,
                vec![AggStateV1::Count(3)],
                "{drop:?}"
            );
        } else {
            let e = err(&result).clone();
            assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{drop:?}: {}", e.message);
            assert!(e.message.contains("no parquet field id"));
        }
    }
    // With ids everywhere, the nested columns also read and match by id.
    let dir = nested_id_table("nested-ids-read", None);
    let t = hand_task(
        &dir,
        ColumnMappingModeV1::Id,
        physical.clone(),
        physical,
        &["l", "m"],
    );
    let out = rows(&ipc_batches(ok(&run(&t, &memory_reader(&dir)))));
    assert_eq!(out.len(), 3);
}

// ---- B17b: DV memory is reserved before it is fetched or parsed --------------------------------

#[test]
fn deletion_vector_memory_is_reserved_before_fetch_and_parse() {
    // A 300,000-row file and a DV of 4 dense bitmap containers (24,000 positions).
    let rows_n = 300_000u64;
    let dir = scratch_dir("dv-reserve");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from(vec![7i64; rows_n as usize]))],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &batch, None);
    let dense: Vec<u16> = (0..6000).collect();
    let body: Vec<(u16, u32, Body32)> = (0..4u16)
        .map(|k| (k, 6000, Body32::Bits(bits32(dense.iter().copied()))))
        .collect();
    let payload = dv_payload32(&portable32(&body, false, Some(0)), &[]);
    fs::write(
        dir.join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"),
        stored_dv(&payload, crc32_bitwise(&payload)),
    )
    .unwrap();
    let mut padded = payload.clone();
    while !padded.len().is_multiple_of(4) {
        padded.push(0);
    }
    let fields = vec![delta_field("id", "long", json!({}))];
    let task = |inline: bool| {
        let mut t = hand_task(
            &dir,
            ColumnMappingModeV1::None,
            schema(fields.clone()),
            schema(fields.clone()),
            &[],
        );
        t.table.reader_features = vec!["deletionVectors".into()];
        t.aggregate = Some(agg(&[], &[(AggFuncV1::CountStar, None)]));
        t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
            storage_type: if inline {
                DvStorageTypeV1::Inline
            } else {
                DvStorageTypeV1::Uuid
            },
            path_or_inline_dv: if inline {
                z85_encode(&padded)
            } else {
                "vBn[lx{q8@P<9BNH/isA".into()
            },
            offset: if inline { None } else { Some(1) },
            size_in_bytes: payload.len() as i32,
            cardinality: 24_000,
        });
        t
    };
    // Documented bound: 8 + 12*B + 11*K + 4*n with n = 24,000, K = min(n, ceil(rows / 2^16)) = 5,
    // B = 1.
    let bound = 8 + 12 + 11 * 5 + 4 * 24_000u64;
    // The actual retained bitmap (serialized size), for the coexistence check.
    let actual = {
        let mut t = roaring::RoaringTreemap::new();
        for k in 0..4u64 {
            t.extend(dense.iter().map(|v| (k << 16) | u64::from(*v)));
        }
        t.serialized_size() as u64
    };
    let stored_input = 1 + 4 + payload.len() as u64 + 4; // version byte .. CRC, one GET
                                                         // An inline DV charges its padded decoded length.
    for (inline, input) in [(false, stored_input), (true, padded.len() as u64)] {
        let reader = memory_reader(&dir);
        let full = run(&task(inline), &reader);
        assert_eq!(
            groups(ok(&full))[0].states,
            vec![AggStateV1::Count(rows_n - 24_000)],
            "inline {inline}"
        );
        // The reservation (input + decoded bound) is the peak, and covers input + bitmap.
        let peak = full.metrics.peak_buffered_bytes;
        assert_eq!(peak, input + bound, "inline {inline}");
        assert!(input + actual <= peak && actual <= bound, "inline {inline}");

        // One byte short: refused before the DV is fetched or decoded.
        let mut t = task(inline);
        t.limits.max_buffered_bytes = peak - 1;
        let tight = memory_reader(&dir);
        let e = err(&run(&t, &tight)).clone();
        assert_eq!(
            e.kind,
            LeafErrorKindV1::LimitExceeded,
            "inline {inline}: {}",
            e.message
        );
        assert!(e.message.contains("deletion vector needs"), "{}", e.message);
        assert!(
            tight.requests().iter().all(|(l, _)| !l.ends_with(".bin")),
            "inline {inline}"
        );
        // Exactly enough succeeds.
        t.limits.max_buffered_bytes = peak;
        ok(&run(&t, &memory_reader(&dir)));
    }
    // An inline payload larger than the whole budget is refused before it is even decoded,
    // with no I/O at all.
    let mut t = task(true);
    t.limits.max_buffered_bytes = payload.len() as u64 - 1;
    let none = memory_reader(&dir);
    let e = err(&run(&t, &none)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{}", e.message);
    assert!(none.requests().is_empty());
}

// ---- I1: every contract-accepted location form is usable by the object-store reader ----------

#[test]
fn contract_accepted_locations_are_readable_through_the_object_store() {
    use axon_scan_leaf::RangeReader;
    use axon_scan_task::location::TableRoot;
    let dir = scratch_dir("i1-forms");
    let root_uri = table_uri(&dir);
    let root = TableRoot::parse(&root_uri).unwrap();
    let base_key = dir
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .trim_start_matches('/')
        .to_string();
    // (directory name on disk, how a Delta path spells it)
    let forms = [
        ("a b", "a%20b"),
        ("100%", "100%25"),
        ("x:y", "x%3Ay"),
        ("ünï", "%C3%BCn%C3%AF"),
        ("日本", "%E6%97%A5%E6%9C%AC"),
        ("k=v", "k=v"),
        ("a+b", "a+b"),
        ("letter=a%3Ab", "letter=a%253Ab"),
        ("p q=r+s:t%u~", "p%20q=r+s%3At%25u~"),
    ];
    let local = ObjectStoreRangeReader::local();
    // `hand_task` sizes the root-level file; each task below replaces that entry.
    let placeholder = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from(vec![0i64]))],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &placeholder, None);
    for (i, (disk, spelled)) in forms.iter().enumerate() {
        let part = dir.join(disk);
        fs::create_dir_all(&part).unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![i as i64]))],
        )
        .unwrap();
        write_batch(&part.join(PARQUET), &batch, None);
        let bytes = fs::read(part.join(PARQUET)).unwrap();
        for path in [
            format!("{spelled}/{PARQUET}"),
            format!("{root_uri}{spelled}/{PARQUET}"),
        ] {
            // The contract decodes once to the on-disk key...
            let loc = root
                .resolve_file(&path)
                .unwrap_or_else(|e| panic!("{path}: {e}"));
            assert_eq!(
                loc.object_key,
                format!("{base_key}/{disk}/{PARQUET}"),
                "{path}"
            );
            // ...and the object-store reader maps the canonical URL back to that same object.
            let got = futures::executor::block_on(local.get_range(&loc.url, 0..bytes.len() as u64))
                .unwrap_or_else(|e| panic!("{path} -> {}: {e}", loc.url));
            assert_eq!(got.as_ref(), bytes.as_slice(), "{path}");
            // End to end through execute_task.
            let mut t = hand_task(
                &dir,
                ColumnMappingModeV1::None,
                schema(vec![delta_field("v", "long", json!({}))]),
                schema(vec![delta_field("v", "long", json!({}))]),
                &["v"],
            );
            t.files[0].path = path.clone();
            t.files[0].size = bytes.len() as u64;
            t.files[0].row_groups = row_groups(&part.join(PARQUET));
            assert_eq!(
                rows(&ipc_batches(ok(&run(&t, &local)))),
                [i.to_string()],
                "{path}"
            );
        }
    }
}

// ---- B18: inline DVs are decoded per file at scan time, never all at once ----------------------

#[test]
fn many_inline_dvs_are_decoded_one_file_at_a_time() {
    // Ten 300,000-row files, each with an inline DV of 4 dense containers. One file's
    // reservation (decoded payload + bitmap bound) fits the budget; all ten payloads together
    // do not, so the task only succeeds if the payloads are decoded lazily and released per
    // file.
    let files_n = 10usize;
    let rows_n = 300_000u64;
    let dir = scratch_dir("many-inline");
    let dense: Vec<u16> = (0..6000).collect();
    let body: Vec<(u16, u32, Body32)> = (0..4u16)
        .map(|k| (k, 6000, Body32::Bits(bits32(dense.iter().copied()))))
        .collect();
    let payload = dv_payload32(&portable32(&body, false, Some(0)), &[]);
    let mut padded = payload.clone();
    while !padded.len().is_multiple_of(4) {
        padded.push(0);
    }
    let text = z85_encode(&padded);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from(vec![7i64; rows_n as usize]))],
    )
    .unwrap();
    write_batch(&dir.join(PARQUET), &batch, None);
    let fields = vec![delta_field("id", "long", json!({}))];
    let mut t = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        schema(fields.clone()),
        schema(fields),
        &[],
    );
    t.table.reader_features = vec!["deletionVectors".into()];
    t.aggregate = Some(agg(&[], &[(AggFuncV1::CountStar, None)]));
    let template = t.files[0].clone();
    t.files = (0..files_n)
        .map(|i| {
            let name = format!("file-{i:02}.parquet");
            fs::copy(dir.join(PARQUET), dir.join(&name)).unwrap();
            let mut f = template.clone();
            f.path = name;
            f.deletion_vector = Some(DeletionVectorDescriptorV1 {
                storage_type: DvStorageTypeV1::Inline,
                path_or_inline_dv: text.clone(),
                offset: None,
                size_in_bytes: payload.len() as i32,
                cardinality: 24_000,
            });
            f
        })
        .collect();
    let per_file = padded.len() as u64 + (8 + 12 + 11 * 5 + 4 * 24_000);
    let limit = per_file + 16 * 1024;
    assert!(
        files_n as u64 * payload.len() as u64 > limit,
        "the payloads together exceed the budget"
    );
    t.limits.max_buffered_bytes = limit;
    let result = run(&t, &memory_reader(&dir));
    assert_eq!(
        groups(ok(&result))[0].states,
        vec![AggStateV1::Count(files_n as u64 * (rows_n - 24_000))]
    );
    assert!(
        result.metrics.peak_buffered_bytes <= limit,
        "{} > {limit}",
        result.metrics.peak_buffered_bytes
    );
    assert_eq!(result.metrics.peak_buffered_bytes, per_file);

    // A single inline DV over the whole budget is refused at compile time: no I/O at all.
    t.limits.max_buffered_bytes = payload.len() as u64 - 1;
    let none = memory_reader(&dir);
    let e = err(&run(&t, &none)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{}", e.message);
    assert!(none.requests().is_empty());
}

// ---- B19b: inline Z85 is validated at scan time, before any read of the file ------------------

#[test]
fn invalid_inline_alphabet_is_corrupt_before_any_data_read() {
    // A well-formed length and size (so compilation accepts it) with an invalid character near
    // the end: Corrupt, found while the text is decoded, before the data file is touched.
    let dir = table_dir("table-without-dv-small");
    let (mut task, _) = table_task(&dir, &["value"]);
    let payload = dv_payload(&[1, 2]);
    let mut padded = payload.clone();
    while !padded.len().is_multiple_of(4) {
        padded.push(0);
    }
    let mut text = z85_encode(&padded).into_bytes();
    let late = text.len() - 2;
    text[late] = b'~';
    task.table.reader_features = vec!["deletionVectors".into()];
    task.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
        storage_type: DvStorageTypeV1::Inline,
        path_or_inline_dv: String::from_utf8(text).unwrap(),
        offset: None,
        size_in_bytes: payload.len() as i32,
        cardinality: 2,
    });
    let reader = memory_reader(&dir);
    let e = err(&run(&task, &reader)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{}", e.message);
    assert!(e.message.contains("invalid z85 character"), "{}", e.message);
    assert!(
        reader.requests().is_empty(),
        "read before validating: {:?}",
        reader.requests()
    );
}

// ---- R8: the footer read fits beside a retained inline DV --------------------------------------

#[test]
fn inline_dv_with_a_data_file_larger_than_the_budget() {
    // Four row groups of 5,000 plain-encoded int64s (about 40 KiB each, 160 KiB in all) and a
    // small inline DV. The minimal budget is the largest of three moments:
    // - inline payload + exact footer;
    // - inline payload + decoded-bitmap bound;
    // - retained bitmap + one row group's column chunk.
    // It is well under both the file size and 64 KiB + payload, so a speculative footer suffix
    // sized against the whole budget would have been refused.
    let dir = scratch_dir("inline-big-file");
    let rows_n = 20_000i64;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from((0..rows_n).collect::<Vec<_>>()))],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(5_000))
        .build();
    let mut w = ArrowWriter::try_new(
        fs::File::create(dir.join(PARQUET)).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let file_bytes = fs::read(dir.join(PARQUET)).unwrap();
    let n = file_bytes.len();
    let footer_len = u64::from(u32::from_le_bytes(
        file_bytes[n - 8..n - 4].try_into().unwrap(),
    )) + 8;
    let reader = SerializedFileReader::new(fs::File::open(dir.join(PARQUET)).unwrap()).unwrap();
    let max_chunk = reader
        .metadata()
        .row_groups()
        .iter()
        .map(|rg| rg.column(0).byte_range().1)
        .max()
        .unwrap();
    assert_eq!(reader.metadata().num_row_groups(), 4);

    let deleted = [1u64, 5, 15_000];
    let payload = dv_payload(&deleted);
    let mut padded = payload.clone();
    while !padded.len().is_multiple_of(4) {
        padded.push(0);
    }
    let actual = deleted
        .iter()
        .copied()
        .collect::<roaring::RoaringTreemap>()
        .serialized_size() as u64;
    // 8 + 12*B + 11*K + 4*n with n = 3, K = 1, B = 1.
    let bound = 8 + 12 + 11 + 4 * 3u64;
    let held = padded.len() as u64;
    let needed = actual + max_chunk;
    assert!(needed > (held + footer_len).max(held + bound));
    assert!(
        (n as u64) > needed,
        "the data file is larger than the budget"
    );
    assert!(
        needed < 65_536 + held,
        "a whole-budget speculative suffix would not fit"
    );

    let fields = vec![delta_field("id", "long", json!({}))];
    // SUM(id) reads the column, one row group at a time.
    let mut t = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        schema(fields.clone()),
        schema(fields),
        &["id"],
    );
    t.table.reader_features = vec!["deletionVectors".into()];
    t.aggregate = Some(agg(
        &[],
        &[(AggFuncV1::CountStar, None), (AggFuncV1::Sum, Some("id"))],
    ));
    t.files[0].deletion_vector = Some(DeletionVectorDescriptorV1 {
        storage_type: DvStorageTypeV1::Inline,
        path_or_inline_dv: z85_encode(&padded),
        offset: None,
        size_in_bytes: payload.len() as i32,
        cardinality: deleted.len() as i64,
    });

    t.limits.max_buffered_bytes = needed;
    let result = run(&t, &memory_reader(&dir));
    let sum: i64 = (0..rows_n).sum::<i64>() - (1 + 5 + 15_000);
    assert_eq!(
        groups(ok(&result))[0].states,
        vec![
            AggStateV1::Count(rows_n as u64 - 3),
            AggStateV1::Sum(Some(ScalarV1::Int64(sum)))
        ]
    );
    assert!(result.metrics.peak_buffered_bytes <= needed);
    assert_eq!(result.metrics.row_groups_read, 4);

    t.limits.max_buffered_bytes = needed - 1;
    let reader = memory_reader(&dir);
    let result = run(&t, &reader);
    let e = err(&result);
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{}", e.message);
    assert!(e.message.contains("exact range bytes"), "{}", e.message);
    let reads = reader.requests();
    assert!(!reads.is_empty());
    assert!(reads
        .iter()
        .all(|(_, r)| r.end == n as u64 || r.end - r.start < max_chunk));
}

// ---- R9: a footer larger than the speculative suffix -----------------------------------------

#[test]
fn footer_larger_than_the_speculative_suffix_falls_back_to_one_exact_read() {
    use parquet::file::metadata::KeyValue;
    // A 96 KiB key-value entry makes the footer larger than the 64 KiB speculative suffix.
    let dir = scratch_dir("big-footer");
    let rows_n = 1_000i64;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from((0..rows_n).collect::<Vec<_>>()))],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "pad".into(),
            "x".repeat(96 * 1024),
        )]))
        .build();
    let mut w = ArrowWriter::try_new(
        fs::File::create(dir.join(PARQUET)).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let file_bytes = fs::read(dir.join(PARQUET)).unwrap();
    let size = file_bytes.len() as u64;
    let n = file_bytes.len();
    let footer_len = u64::from(u32::from_le_bytes(
        file_bytes[n - 8..n - 4].try_into().unwrap(),
    )) + 8;
    let prefetch = axon_scan_leaf::FOOTER_PREFETCH;
    assert!(footer_len > prefetch && footer_len < size, "{footer_len}");

    let fields = vec![delta_field("id", "long", json!({}))];
    let mut t = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        schema(fields.clone()),
        schema(fields),
        &["id"],
    );
    t.aggregate = Some(agg(
        &[],
        &[(AggFuncV1::CountStar, None), (AggFuncV1::Sum, Some("id"))],
    ));
    // The exact footer fits the budget, but not beside the speculative suffix: the suffix must
    // be released before the exact read.
    t.limits.max_buffered_bytes = footer_len;
    let reader = memory_reader(&dir);
    let result = run(&t, &reader);
    assert_eq!(
        groups(ok(&result))[0].states,
        vec![
            AggStateV1::Count(rows_n as u64),
            AggStateV1::Sum(Some(ScalarV1::Int64((0..rows_n).sum())))
        ]
    );
    assert!(result.metrics.peak_buffered_bytes <= footer_len);
    let reads: Vec<_> = reader.requests().into_iter().map(|(_, r)| r).collect();
    assert_eq!(
        reads[..2],
        [size - prefetch..size, size - footer_len..size],
        "one speculative suffix, then one exact footer read: {reads:?}"
    );
    assert!(
        reads[2..].iter().all(|r| r.end <= size - footer_len),
        "no further footer reads: {reads:?}"
    );

    // A budget below the footer itself is refused before the exact read is fetched.
    t.limits.max_buffered_bytes = footer_len - 1;
    let reader = memory_reader(&dir);
    let e = err(&run(&t, &reader)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::LimitExceeded, "{}", e.message);
    let reads: Vec<_> = reader.requests().into_iter().map(|(_, r)| r).collect();
    assert_eq!(reads.len(), 1, "only the speculative suffix: {reads:?}");
    assert_eq!(reads[0], size - prefetch..size);
}

// Compressed input size alone says little about the live buffers of a scan.
// Keep the file small enough that the first suffix read contains the whole footer.
fn compressed_strings(
    name: &str,
    rows: usize,
    width: usize,
    dictionary: bool,
) -> (ScanTaskV1, MemoryRangeReader) {
    let dir = scratch_dir(name);
    let value = "x".repeat(width);
    let values = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
        value.as_str(),
        rows,
    )));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            field("id", DataType::Int64, None),
            field("a", DataType::Utf8, None),
            field("b", DataType::Utf8, None),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            values.clone(),
            values,
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(dictionary)
        .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
        .build();
    let mut writer = ArrowWriter::try_new(
        fs::File::create(dir.join(PARQUET)).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let fields = schema(vec![
        delta_field("id", "long", json!({})),
        delta_field("a", "string", json!({})),
        delta_field("b", "string", json!({})),
    ]);
    let mut task = hand_task(
        &dir,
        ColumnMappingModeV1::None,
        fields.clone(),
        fields,
        &["a"],
    );
    task.limits.max_buffered_bytes = 1 << 20;
    assert!(task.files[0].size < 64 << 10);
    (task, memory_reader(&dir))
}

#[test]
fn refuses_oversized_plain_column_before_data_reads_for_rows_and_aggregates() {
    let (mut task, reader) = compressed_strings("decode-oversized", 1, 2 << 20, false);
    for aggregate in [None, Some(agg(&[], &[(AggFuncV1::Count, Some("a"))]))] {
        task.aggregate = aggregate;
        let before = reader.requests().len();
        let result = run(&task, &reader);
        assert_eq!(err(&result).kind, LeafErrorKindV1::LimitExceeded);
        assert!(err(&result).message.contains("decompressing"));
        assert_eq!(result.metrics.rows_read, 0);
        assert!(result.metrics.peak_buffered_bytes <= task.limits.max_buffered_bytes);
        assert_eq!(reader.requests().len() - before, 1, "footer only");
    }
    // An unprojected column must not be charged.
    task.projection = vec!["id".into()];
    task.aggregate = None;
    assert_eq!(values(&run(&task, &reader)), ["0"]);
}

#[test]
fn charges_projected_columns_together_before_decompression() {
    let (mut task, reader) = compressed_strings("decode-projected", 1, 300 << 10, false);
    let result = run(&task, &reader);
    assert_eq!(total_rows(&ipc_batches(ok(&result))), 1);
    assert!(result.metrics.peak_buffered_bytes >= 600 << 10);
    task.projection.push("b".into());
    let result = run(&task, &reader);
    assert_eq!(err(&result).kind, LeafErrorKindV1::LimitExceeded);
    assert_eq!(result.metrics.rows_read, 0);
}

#[test]
fn inline_count_expands_repeated_dictionary_values_in_bounded_ranges() {
    // A plain decode would expand a few KiB to 4 MiB under a 1 MiB budget.
    let (mut task, reader) = compressed_strings("decode-dictionary", 1024, 4096, true);
    task.aggregate = Some(agg(&[], &[(AggFuncV1::Count, Some("a"))]));
    let result = run(&task, &reader);
    let LeafPayloadV1::PartialAggregates { groups } = ok(&result) else {
        panic!("expected count");
    };
    assert_eq!(groups[0].states, [AggStateV1::Count(1024)]);
    assert!(result.metrics.peak_buffered_bytes > task.files[0].size);
    assert!(result.metrics.peak_buffered_bytes <= task.limits.max_buffered_bytes);
}

#[test]
fn refuses_oversized_partition_strings_before_planning_or_io() {
    let dir = table_dir("basic_partitioned");
    let (task, _) = table_task(&dir, &["letter", "number"]);
    let io = memory_reader(&dir);
    for transform in [false, true] {
        let mut scan = task.clone();
        scan.limits.max_buffered_bytes = 1 << 20;
        let value = "é".repeat((1 << 19) + 1);
        let file = &mut scan.files[0];
        if transform {
            file.transform = Some(json!({"StructPatch": {
                "input_path": null, "field_patches": {},
                "prepended_fields": [{"Literal": {"String": value}}],
                "appended_fields": []
            }}));
        } else {
            file.transform = None;
            file.partition_values.insert("letter".into(), Some(value));
        }
        let result = run(&scan, &io);
        assert_eq!(err(&result).kind, LeafErrorKindV1::LimitExceeded);
        assert!(err(&result).message.contains("partition literal"));
        assert!(io.requests().is_empty());
    }
}
