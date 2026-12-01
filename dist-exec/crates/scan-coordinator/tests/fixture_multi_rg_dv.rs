//! The `multi-rg-dv` fixture: a small synthetic Delta table whose main data file has several row
//! groups and a real on-disk (`storageType = "u"`) deletion vector spanning them.
//!
//! The committed files are produced by the ignored `generate_multi_rg_dv_table` test:
//!
//! ```sh
//! cargo test -p axon-scan-coordinator --test fixture_multi_rg_dv -- --ignored generate
//! ```
//!
//! Layout (see `tests/data/README.md`):
//! * `part-00000-multi-rg.snappy.parquet`: `id` 0..=99, four row groups of 25 rows. Rows 50..=74
//!   (row group 2) carry 1000-byte distinct strings in `value`, so that row group is much wider.
//! * `part-00001-single-rg.snappy.parquet`: `id` 100..=109, one row group.
//! * Version 0 adds both files. Version 1 deletes rows at file positions 3, 30, 31, 77 and 99 of
//!   the first file through `deletion_vector_00010203-0405-0607-0809-0a0b0c0d0e0f.bin`.

mod common;

use std::fs::File;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use delta_kernel::actions::deletion_vector_writer::{
    KernelDeletionVector, StreamingDeletionVectorWriter,
};
use delta_kernel::scan::state::ScanFile;
use delta_kernel::Snapshot;
use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel_default_engine::DefaultEngineBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde_json::json;

pub const TABLE: &str = "multi-rg-dv";
pub const DELETED_ROWS: [u64; 5] = [3, 30, 31, 77, 99];
const DV_UUID: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
const DV_UUID_STR: &str = "00010203-0405-0607-0809-0a0b0c0d0e0f";

/// Z85 (ZeroMQ base-85), as used by Delta for UUID-based DV paths.
fn z85_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    assert_eq!(bytes.len() % 4, 0);
    let mut out = String::new();
    for chunk in bytes.chunks(4) {
        let mut value = u32::from_be_bytes(chunk.try_into().unwrap()) as u64;
        let mut digits = [0u8; 5];
        for d in digits.iter_mut().rev() {
            *d = ALPHABET[(value % 85) as usize];
            value /= 85;
        }
        out.push_str(std::str::from_utf8(&digits).unwrap());
    }
    out
}

#[test]
fn z85_matches_delta_reference_encoding() {
    // From delta-kernel-rs: "vBn[lx{q8@P<9BNH/isA" -> 61d16c75-6994-46b7-a15b-8b538852e50e.
    let uuid = [
        0x61, 0xd1, 0x6c, 0x75, 0x69, 0x94, 0x46, 0xb7, 0xa1, 0x5b, 0x8b, 0x53, 0x88, 0x52, 0xe5,
        0x0e,
    ];
    assert_eq!(z85_encode(&uuid), "vBn[lx{q8@P<9BNH/isA");
}

fn write_parquet(path: &std::path::Path, ids: std::ops::Range<i64>, wide: std::ops::Range<i64>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("value", DataType::Utf8, true),
    ]));
    let values: Vec<String> = ids
        .clone()
        .map(|i| {
            if wide.contains(&i) {
                format!("{i:0>1000}")
            } else {
                format!("v{i}")
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(values)),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(25))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
#[ignore = "regenerates the committed tests/data/multi-rg-dv fixture"]
fn generate_multi_rg_dv_table() {
    let root = std::path::PathBuf::from(common::table_path(TABLE));
    if root.exists() {
        std::fs::remove_dir_all(&root).unwrap();
    }
    std::fs::create_dir_all(root.join("_delta_log")).unwrap();

    let file_a = "part-00000-multi-rg.snappy.parquet";
    let file_b = "part-00001-single-rg.snappy.parquet";
    write_parquet(&root.join(file_a), 0..100, 50..75);
    write_parquet(&root.join(file_b), 100..110, 0..0);
    let size = |name: &str| std::fs::metadata(root.join(name)).unwrap().len();

    let mut dv_bytes = Vec::new();
    let mut writer = StreamingDeletionVectorWriter::new(&mut dv_bytes);
    let mut dv = KernelDeletionVector::new();
    dv.add_deleted_row_indexes(DELETED_ROWS);
    let written = writer.write_deletion_vector(dv).unwrap();
    writer.finalize().unwrap();
    std::fs::write(
        root.join(format!("deletion_vector_{DV_UUID_STR}.bin")),
        &dv_bytes,
    )
    .unwrap();

    let schema_string = json!({
        "type": "struct",
        "fields": [
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "value", "type": "string", "nullable": true, "metadata": {}},
        ]
    })
    .to_string();
    let add = |path: &str, records: u64, dv: Option<serde_json::Value>| {
        let mut add = json!({
            "path": path,
            "partitionValues": {},
            "size": size(path),
            "modificationTime": 1_700_000_000_000i64,
            "dataChange": true,
            "stats": json!({"numRecords": records}).to_string(),
        });
        if let Some(dv) = dv {
            add["deletionVector"] = dv;
        }
        json!({ "add": add })
    };
    let commit0 = [
        json!({"commitInfo": {"timestamp": 1_700_000_000_000i64, "operation": "WRITE"}}),
        json!({"protocol": {
            "minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"]
        }}),
        json!({"metaData": {
            "id": "multi-rg-dv", "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string, "partitionColumns": [],
            "configuration": {"delta.enableDeletionVectors": "true"},
            "createdTime": 1_700_000_000_000i64
        }}),
        add(file_a, 100, None),
        add(file_b, 10, None),
    ];
    let dv_json = json!({
        "storageType": "u",
        "pathOrInlineDv": z85_encode(&DV_UUID),
        "offset": written.offset,
        "sizeInBytes": written.size_in_bytes,
        "cardinality": written.cardinality,
    });
    let commit1 = [
        json!({"commitInfo": {"timestamp": 1_700_000_001_000i64, "operation": "DELETE"}}),
        json!({"remove": {
            "path": file_a, "deletionTimestamp": 1_700_000_001_000i64, "dataChange": true,
            "extendedFileMetadata": true, "partitionValues": {}, "size": size(file_a)
        }}),
        add(file_a, 100, Some(dv_json)),
    ];
    for (version, actions) in [(0, &commit0[..]), (1, &commit1[..])] {
        let lines: Vec<String> = actions.iter().map(|a| a.to_string()).collect();
        std::fs::write(
            root.join(format!("_delta_log/{version:020}.json")),
            lines.join("\n") + "\n",
        )
        .unwrap();
    }
}

fn record_file(files: &mut Vec<ScanFile>, file: ScanFile) {
    files.push(file);
}

/// The committed fixture must read back through the kernel exactly as documented.
#[test]
fn committed_fixture_reads_back_through_the_kernel() {
    let url = delta_kernel::try_parse_uri(common::table_path(TABLE)).unwrap();
    let engine = DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build();
    let snapshot = Snapshot::builder_for(url.as_str()).build(&engine).unwrap();
    assert_eq!(snapshot.version(), 1);
    let scan = snapshot.clone().scan_builder().build().unwrap();
    let mut files = Vec::new();
    for metadata in scan.scan_metadata(&engine).unwrap() {
        files = metadata
            .unwrap()
            .visit_scan_files(files, record_file)
            .unwrap();
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    assert_eq!(files.len(), 2);
    let deleted = files[0]
        .dv_info
        .get_row_indexes(&engine, snapshot.table_root())
        .unwrap()
        .expect("first file has a DV");
    assert_eq!(deleted, DELETED_ROWS);
    assert!(!files[1].dv_info.has_vector());
}
