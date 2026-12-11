//! Request-scoped supplied bytes, through the public entry point only. Positive equivalence with
//! the R2-shaped reader (including a shared external deletion-vector blob), and fail-closed
//! negatives for identity, length, digest, scope, shape and limit rules.
mod common;

use std::fs;

use axon_scan_leaf::{
    execute_supplied_task_v1, execute_task, ManualClock, MemoryRangeReader, SuppliedError,
    SuppliedFile, SuppliedLimits,
};
use axon_scan_task::location::TableRoot;
use axon_scan_task::{DeletionVectorDescriptorV1, DvStorageTypeV1, FileTaskV1, ScanTaskV1};
use common::*;
use futures::executor::block_on;
use sha2::{Digest, Sha256};

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// The canonical locations `task` can read, as the frozen binding a caller would supply them:
/// data files, then each distinct external deletion-vector blob.
fn locations(task: &ScanTaskV1) -> Vec<String> {
    let root = TableRoot::parse(&task.table.root_uri).unwrap();
    let mut out: Vec<String> = task
        .files
        .iter()
        .map(|f| root.resolve_file(&f.path).unwrap().url)
        .collect();
    for f in &task.files {
        if let Some(dv) = &f.deletion_vector {
            if dv.storage_type != DvStorageTypeV1::Inline {
                let url = root.resolve_deletion_vector(dv).unwrap().unwrap().url;
                if !out.contains(&url) {
                    out.push(url);
                }
            }
        }
    }
    out
}

/// A binding for `objects` (location, bytes): exact length and SHA-256 of each.
fn binding_of(objects: &[(String, Vec<u8>)]) -> Vec<SuppliedFile> {
    objects
        .iter()
        .map(|(location, bytes)| SuppliedFile {
            location: location.clone(),
            size: bytes.len() as u64,
            sha256: sha(bytes),
            bytes: bytes.clone().into(),
        })
        .collect()
}

/// Every object `task` reads, from the fixture directory.
fn fixture_objects(dir: &std::path::Path, task: &ScanTaskV1) -> Vec<(String, Vec<u8>)> {
    let io = memory_reader(dir);
    locations(task)
        .into_iter()
        .map(|location| {
            let size = io.object_size(&location).expect("fixture object");
            let bytes = block_on(io_get(&io, &location, size));
            (location, bytes)
        })
        .collect()
}

async fn io_get(io: &MemoryRangeReader, location: &str, size: u64) -> Vec<u8> {
    use axon_scan_leaf::RangeReader;
    io.get_range(location, 0..size).await.unwrap().to_vec()
}

fn oracle_reader(objects: &[(String, Vec<u8>)]) -> MemoryRangeReader {
    let mut io = MemoryRangeReader::new();
    for (location, bytes) in objects {
        io.insert(location.clone(), bytes.clone());
    }
    io
}

fn run_supplied(
    task: &ScanTaskV1,
    objects: &[(String, Vec<u8>)],
) -> Result<axon_scan_task::LeafResultV1, SuppliedError> {
    block_on(execute_supplied_task_v1(
        task,
        binding_of(objects),
        SuppliedLimits::default(),
        &ManualClock::new(0),
    ))
}

fn refuse(task: &ScanTaskV1, files: Vec<SuppliedFile>) -> SuppliedError {
    match block_on(execute_supplied_task_v1(
        task,
        files,
        SuppliedLimits::default(),
        &ManualClock::new(0),
    )) {
        Ok(_) => panic!("binding was accepted but must be refused"),
        Err(e) => e,
    }
}

fn is_mismatch(e: &SuppliedError, needle: &str) -> bool {
    matches!(e, SuppliedError::Mismatch(m) if m.contains(needle))
}

fn dv_fixture() -> (std::path::PathBuf, ScanTaskV1) {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    (dir, task)
}

#[test]
fn positive_execution_matches_the_range_reader_including_the_external_dv() {
    let (dir, task) = dv_fixture();
    let objects = fixture_objects(&dir, &task);
    let expected = block_on(execute_task(
        &task,
        &oracle_reader(&objects),
        &ManualClock::new(0),
    ))
    .unwrap();
    let got = run_supplied(&task, &objects).expect("bound execution");
    assert_eq!(got, expected);
    got.validate().unwrap();
    // The fixture's deletion vector removes rows; the equal result proves it was applied.
    assert!(got.metrics.rows_after_dv < got.metrics.rows_read);
}

#[test]
fn positive_execution_matches_a_table_without_a_deletion_vector() {
    let dir = table_dir("table-without-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let objects = fixture_objects(&dir, &task);
    let expected = block_on(execute_task(
        &task,
        &oracle_reader(&objects),
        &ManualClock::new(0),
    ))
    .unwrap();
    assert_eq!(run_supplied(&task, &objects).unwrap(), expected);
}

/// Two distinct Parquet descriptors whose deletion vectors are two distinct ranges of ONE
/// external blob (same UUID, offsets 1 and `second`). The blob is one immutable object, so it is
/// supplied once; the two descriptors must dedupe to it and not collide.
///
/// Data: `value` 0..=9 in each copy. Blob entry 1 deletes {0, 9} (8 rows survive); entry 2
/// deletes {1, 2, 3} (7 rows survive). Filter `value > 4`: copy A keeps 5,6,7,8 (4 rows); copy B
/// keeps 5,6,7,8,9 (5 rows). Known outcome: 20 read, 15 after DV, 9 after the filter.
#[test]
fn two_descriptors_sharing_one_external_blob_read_their_own_ranges() {
    let (dir, base) = dv_fixture();
    let root = TableRoot::parse(&base.table.root_uri).unwrap();
    let parquet = fs::read(dir.join(percent_decode(&base.files[0].path))).unwrap();

    let first = dv_payload(&[0, 9]);
    let second = dv_payload(&[1, 2, 3]);
    let mut blob = vec![1u8];
    blob.extend_from_slice(&(first.len() as u32).to_be_bytes());
    blob.extend_from_slice(&first);
    blob.extend_from_slice(&crc32_bitwise(&first).to_be_bytes());
    let second_offset = blob.len() as i32;
    blob.extend_from_slice(&(second.len() as u32).to_be_bytes());
    blob.extend_from_slice(&second);
    blob.extend_from_slice(&crc32_bitwise(&second).to_be_bytes());

    let base_desc = base.files[0].deletion_vector.clone().unwrap();
    let blob_name = root
        .resolve_deletion_vector(&base_desc)
        .unwrap()
        .unwrap()
        .url;
    let desc = |offset: i32, size: i32, cardinality: i64| DeletionVectorDescriptorV1 {
        storage_type: DvStorageTypeV1::Uuid,
        path_or_inline_dv: base_desc.path_or_inline_dv.clone(),
        offset: Some(offset),
        size_in_bytes: size,
        cardinality,
    };
    let copy_of = |path: &str, dv: DeletionVectorDescriptorV1| FileTaskV1 {
        path: path.to_string(),
        deletion_vector: Some(dv),
        ..base.files[0].clone()
    };

    let mut task = base.clone();
    task.files = vec![
        copy_of(&base.files[0].path, desc(1, first.len() as i32, 2)),
        copy_of(
            "copy-b.parquet",
            desc(second_offset, second.len() as i32, 3),
        ),
    ];
    task.residual_filter = Some(bin("GreaterThan", col("value"), lit_long(4)));

    let copy_b = root.resolve_file("copy-b.parquet").unwrap().url;
    let objects = vec![
        (
            root.resolve_file(&base.files[0].path).unwrap().url,
            parquet.clone(),
        ),
        (copy_b, parquet),
        (blob_name, blob),
    ];

    let expected = block_on(execute_task(
        &task,
        &oracle_reader(&objects),
        &ManualClock::new(0),
    ))
    .unwrap();
    let got = run_supplied(&task, &objects).expect("two descriptors on one blob are one object");
    assert_eq!(got, expected);
    assert_eq!(got.metrics.rows_read, 20);
    assert_eq!(got.metrics.rows_after_dv, 15);
    assert_eq!(got.metrics.rows_after_filter, 9);
}

#[test]
fn missing_data_or_dv_object_is_refused() {
    let (dir, task) = dv_fixture();
    let all = binding_of(&fixture_objects(&dir, &task));
    for drop_index in 0..all.len() {
        let mut files = all.clone();
        files.remove(drop_index);
        assert!(is_mismatch(&refuse(&task, files), "missing"));
    }
    assert!(matches!(
        refuse(&task, Vec::new()),
        SuppliedError::Mismatch(_)
    ));
}

#[test]
fn extra_duplicate_and_respelled_objects_are_refused() {
    let (dir, task) = dv_fixture();
    let base = binding_of(&fixture_objects(&dir, &task));

    let mut extra = base.clone();
    let mut stray = base[0].clone();
    stray.location = format!("{}x", base[0].location);
    extra.push(stray);
    assert!(is_mismatch(&refuse(&task, extra), "not read by this task"));

    let mut dup = base.clone();
    dup.push(base[0].clone());
    assert!(is_mismatch(&refuse(&task, dup), "duplicate location"));

    // The same object under another spelling is a different location: refused, not normalized.
    let mut respelled = base.clone();
    respelled[0].location = respelled[0]
        .location
        .replacen("file:///", "file://localhost/", 1);
    assert!(is_mismatch(&refuse(&task, respelled), "missing"));
}

#[test]
fn length_and_digest_must_match_the_frozen_binding() {
    let (dir, task) = dv_fixture();

    let mut flipped = binding_of(&fixture_objects(&dir, &task));
    let mut bytes = flipped[0].bytes.to_vec();
    bytes[10] ^= 0x01;
    flipped[0].bytes = bytes.into();
    assert!(is_mismatch(&refuse(&task, flipped), "sha256"));

    // A truncated object with a self-consistent binding still fails the task's declared size.
    let mut short = binding_of(&fixture_objects(&dir, &task));
    let truncated = short[0].bytes.slice(0..short[0].bytes.len() - 1);
    short[0].size = truncated.len() as u64;
    short[0].sha256 = sha(&truncated);
    short[0].bytes = truncated;
    assert!(is_mismatch(&refuse(&task, short), "differs from task size"));

    // The binding's length must equal the bytes actually supplied.
    let mut lying = binding_of(&fixture_objects(&dir, &task));
    lying[1].size += 1;
    assert!(is_mismatch(&refuse(&task, lying), "bytes supplied"));
}

#[test]
fn oversized_inputs_are_refused_before_execution() {
    let (dir, task) = dv_fixture();
    let files = binding_of(&fixture_objects(&dir, &task));
    let total: u64 = files.iter().map(|f| f.bytes.len() as u64).sum();
    let by_bytes = SuppliedLimits {
        max_files: 32,
        max_total_bytes: total - 1,
    };
    assert!(matches!(
        block_on(execute_supplied_task_v1(
            &task,
            files.clone(),
            by_bytes,
            &ManualClock::new(0)
        )),
        Err(SuppliedError::Limit(_))
    ));
    let by_count = SuppliedLimits {
        max_files: 1,
        max_total_bytes: u64::MAX,
    };
    assert!(matches!(
        block_on(execute_supplied_task_v1(
            &task,
            files,
            by_count,
            &ManualClock::new(0)
        )),
        Err(SuppliedError::Limit(_))
    ));
}

#[test]
fn a_data_file_may_not_share_a_location_with_a_deletion_vector_in_either_order() {
    let (dir, task) = dv_fixture();
    let root = TableRoot::parse(&task.table.root_uri).unwrap();
    let dv = task.files[0].deletion_vector.clone().unwrap();
    let blob_url = root.resolve_deletion_vector(&dv).unwrap().unwrap().url;
    // The blob's path relative to the root, as a Parquet file would name it.
    let blob_rel = blob_url.strip_prefix(&root.url()).unwrap().to_string();
    let colliding = FileTaskV1 {
        path: blob_rel,
        deletion_vector: None,
        ..task.files[0].clone()
    };
    let mut objects = fixture_objects(&dir, &task);
    let blob = objects.pop().unwrap();
    let parquet = objects.pop().unwrap();
    // Both orders: the Parquet record sits before or after the DV-bearing file.
    for files in [
        vec![colliding.clone(), task.files[0].clone()],
        vec![task.files[0].clone(), colliding.clone()],
    ] {
        let mut t = task.clone();
        t.files = files;
        let supplied = binding_of(&[parquet.clone(), blob.clone()]);
        let e = refuse(&t, supplied);
        assert!(
            matches!(&e, SuppliedError::Unsupported(m) if m.contains("shares a location")),
            "{e}"
        );
    }
}

#[test]
fn unsupported_shapes_and_invalid_tasks_are_refused() {
    let (dir, task) = dv_fixture();
    let objects = binding_of(&fixture_objects(&dir, &task));

    // A root whose scheme is not a table scheme. It parses, so the scheme check must refuse it.
    let mut bad_root = task.clone();
    bad_root.table.root_uri = "http://example.invalid/table/".into();
    assert!(matches!(
        &refuse(&bad_root, objects.clone()),
        SuppliedError::Unsupported(m) if m.contains("scheme")
    ));

    // An external deletion vector pointing outside the table root is not in scope.
    let mut outside = task.clone();
    let dv = outside.files[0].deletion_vector.as_mut().unwrap();
    dv.storage_type = DvStorageTypeV1::AbsolutePath;
    dv.path_or_inline_dv = "file:///etc/not-this-table.bin".into();
    assert!(matches!(
        refuse(&outside, objects.clone()),
        SuppliedError::Unsupported(_)
    ));

    // An empty identity is refused by the task's own validation, before any binding.
    let mut no_identity = task.clone();
    no_identity.query_id.clear();
    assert!(matches!(
        refuse(&no_identity, objects),
        SuppliedError::Unsupported(_)
    ));
}

#[test]
fn execution_refuses_a_bad_binding_before_any_read() {
    let (dir, task) = dv_fixture();
    let mut files = binding_of(&fixture_objects(&dir, &task));
    files[0].sha256[0] ^= 0xff;
    let got = block_on(execute_supplied_task_v1(
        &task,
        files,
        SuppliedLimits::default(),
        &ManualClock::new(0),
    ));
    assert!(matches!(got, Err(SuppliedError::Mismatch(_))), "{got:?}");
}
