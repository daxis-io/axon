//! Request-scoped supplied bytes: positive equivalence with the R2-shaped reader, and fail-closed
//! negatives for every identity, length, digest, scope and limit rule of `SuppliedBytesReader`.
mod common;

use axon_scan_leaf::{
    execute_supplied_task_v1, execute_task, IoError, ManualClock, RangeReader, SuppliedBytesReader,
    SuppliedError, SuppliedFile, SuppliedLimits,
};
use axon_scan_task::location::TableRoot;
use axon_scan_task::{DvStorageTypeV1, ScanTaskV1};
use common::*;
use futures::executor::block_on;
use sha2::{Digest, Sha256};

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Every object `task` can read, as the frozen binding a caller would supply: canonical URL,
/// exact length, SHA-256 and the bytes read from the fixture.
fn binding(dir: &std::path::Path, task: &ScanTaskV1) -> Vec<SuppliedFile> {
    let io = memory_reader(dir);
    let root = TableRoot::parse(&task.table.root_uri).unwrap();
    let mut locations: Vec<String> = task
        .files
        .iter()
        .map(|f| root.resolve_file(&f.path).unwrap().url)
        .collect();
    for f in &task.files {
        if let Some(dv) = &f.deletion_vector {
            if dv.storage_type != DvStorageTypeV1::Inline {
                locations.push(root.resolve_deletion_vector(dv).unwrap().unwrap().url);
            }
        }
    }
    locations
        .into_iter()
        .map(|location| {
            let size = io.object_size(&location).expect("fixture object");
            let bytes = block_on(io.get_range(&location, 0..size)).unwrap();
            SuppliedFile {
                location,
                size,
                sha256: sha(&bytes),
                bytes,
            }
        })
        .collect()
}

fn dv_fixture() -> (std::path::PathBuf, ScanTaskV1) {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    (dir, task)
}

fn expect_err(
    task: &ScanTaskV1,
    files: Vec<SuppliedFile>,
    limits: SuppliedLimits,
) -> SuppliedError {
    match SuppliedBytesReader::bind(task, files, limits) {
        Ok(_) => panic!("binding was accepted but must be refused"),
        Err(e) => e,
    }
}

fn is_mismatch(e: &SuppliedError, needle: &str) -> bool {
    matches!(e, SuppliedError::Mismatch(m) if m.contains(needle))
}

#[test]
fn positive_supplied_execution_matches_the_range_reader_including_the_external_dv() {
    let (dir, task) = dv_fixture();
    let expected = {
        let io = memory_reader(&dir);
        block_on(execute_task(&task, &io, &ManualClock::new(0))).unwrap()
    };
    let got = block_on(execute_supplied_task_v1(
        &task,
        binding(&dir, &task),
        SuppliedLimits::default(),
        &ManualClock::new(0),
    ))
    .expect("bound execution");
    assert_eq!(got, expected);
    got.validate().unwrap();
    // The fixture's deletion vector removes rows; the equal result proves it was applied.
    assert!(got.metrics.rows_after_dv < got.metrics.rows_read);
}

#[test]
fn positive_supplied_execution_matches_a_table_without_a_deletion_vector() {
    let dir = table_dir("table-without-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let expected = {
        let io = memory_reader(&dir);
        block_on(execute_task(&task, &io, &ManualClock::new(0))).unwrap()
    };
    let got = block_on(execute_supplied_task_v1(
        &task,
        binding(&dir, &task),
        SuppliedLimits::default(),
        &ManualClock::new(0),
    ))
    .unwrap();
    assert_eq!(got, expected);
}

#[test]
fn bound_reader_serves_only_bound_objects_with_checked_ranges() {
    let (dir, task) = dv_fixture();
    let files = binding(&dir, &task);
    let data = files[0].location.clone();
    let size = files[0].size;
    let reader = SuppliedBytesReader::bind(&task, files, SuppliedLimits::default()).unwrap();
    assert_eq!(reader.len(), 2);
    let head = block_on(reader.get_range(&data, 0..4)).unwrap();
    assert_eq!(&head[..], b"PAR1");
    assert!(block_on(reader.get_range(&data, size..size + 1)).is_err());
    // A reversed range is built from runtime values: the literal form trips `reversed_empty_ranges`.
    let (lo, hi) = (std::hint::black_box(4u64), std::hint::black_box(2u64));
    assert!(block_on(reader.get_range(&data, lo..hi)).is_err());
    // An object the task never names is not reachable, even though the fixture holds it.
    let outside = format!(
        "{}_delta_log/00000000000000000000.json",
        task.table.root_uri
    );
    let err: IoError = block_on(reader.get_range(&outside, 0..1)).unwrap_err();
    assert!(err.message().contains("not supplied"), "{err}");
}

#[test]
fn missing_data_or_dv_object_is_refused() {
    let (dir, task) = dv_fixture();
    for drop_index in 0..2 {
        let mut files = binding(&dir, &task);
        files.remove(drop_index);
        let e = expect_err(&task, files, SuppliedLimits::default());
        assert!(is_mismatch(&e, "missing"), "{e}");
    }
    assert!(matches!(
        expect_err(&task, Vec::new(), SuppliedLimits::default()),
        SuppliedError::Mismatch(_)
    ));
}

#[test]
fn extra_or_duplicate_or_differently_spelled_objects_are_refused() {
    let (dir, task) = dv_fixture();
    let base = binding(&dir, &task);

    let mut extra = base.clone();
    let mut stray = base[0].clone();
    stray.location = format!("{}x", base[0].location);
    extra.push(stray);
    assert!(is_mismatch(
        &expect_err(&task, extra, SuppliedLimits::default()),
        "not read by this task"
    ));

    let mut dup = base.clone();
    dup.push(base[0].clone());
    assert!(is_mismatch(
        &expect_err(&task, dup, SuppliedLimits::default()),
        "duplicate location"
    ));

    // The same object under another spelling is a different location: refused, not normalized.
    // The canonical location is then missing and the respelled one is not read by the task.
    let mut respelled = base.clone();
    respelled[0].location = respelled[0]
        .location
        .replacen("file:///", "file://localhost/", 1);
    assert!(is_mismatch(
        &expect_err(&task, respelled, SuppliedLimits::default()),
        "missing"
    ));
}

#[test]
fn length_and_digest_must_match_the_frozen_binding() {
    let (dir, task) = dv_fixture();

    // One flipped bit: same length, different SHA-256.
    let mut flipped = binding(&dir, &task);
    let mut bytes = flipped[0].bytes.to_vec();
    bytes[10] ^= 0x01;
    flipped[0].bytes = bytes.into();
    assert!(is_mismatch(
        &expect_err(&task, flipped, SuppliedLimits::default()),
        "sha256"
    ));

    // A truncated object with a self-consistent binding still fails the task's declared size.
    let mut short = binding(&dir, &task);
    let truncated = short[0].bytes.slice(0..short[0].bytes.len() - 1);
    short[0].size = truncated.len() as u64;
    short[0].sha256 = sha(&truncated);
    short[0].bytes = truncated;
    assert!(is_mismatch(
        &expect_err(&task, short, SuppliedLimits::default()),
        "differs from task size"
    ));

    // The binding's length must equal the bytes actually supplied.
    let mut lying = binding(&dir, &task);
    lying[1].size += 1;
    assert!(is_mismatch(
        &expect_err(&task, lying, SuppliedLimits::default()),
        "bytes supplied"
    ));
}

#[test]
fn oversized_inputs_are_refused_before_binding() {
    let (dir, task) = dv_fixture();
    let files = binding(&dir, &task);
    let total: u64 = files.iter().map(|f| f.bytes.len() as u64).sum();
    let by_bytes = SuppliedLimits {
        max_files: 32,
        max_total_bytes: total - 1,
    };
    assert!(matches!(
        expect_err(&task, files.clone(), by_bytes),
        SuppliedError::Limit(_)
    ));
    let by_count = SuppliedLimits {
        max_files: 1,
        max_total_bytes: u64::MAX,
    };
    assert!(matches!(
        expect_err(&task, files, by_count),
        SuppliedError::Limit(_)
    ));
}

#[test]
fn unsupported_shapes_and_invalid_tasks_are_refused() {
    let (dir, task) = dv_fixture();

    // A non-table root. Either the root is refused outright, or it resolves to other canonical
    // URLs, which the bytes bound for the real table do not match. Both fail closed.
    let mut bad_root = task.clone();
    bad_root.table.root_uri = "http://example.invalid/table/".into();
    assert!(matches!(
        expect_err(&bad_root, binding(&dir, &task), SuppliedLimits::default()),
        SuppliedError::Unsupported(_) | SuppliedError::Mismatch(_)
    ));

    // An external deletion vector pointing outside the table root is not in scope.
    let mut outside = task.clone();
    let dv = outside.files[0].deletion_vector.as_mut().unwrap();
    dv.storage_type = DvStorageTypeV1::AbsolutePath;
    dv.path_or_inline_dv = "file:///etc/not-this-table.bin".into();
    assert!(matches!(
        expect_err(&outside, binding(&dir, &task), SuppliedLimits::default()),
        SuppliedError::Unsupported(_)
    ));

    // An empty identity is refused by the task's own validation, before any binding.
    let mut no_identity = task.clone();
    no_identity.query_id.clear();
    assert!(matches!(
        expect_err(
            &no_identity,
            binding(&dir, &task),
            SuppliedLimits::default()
        ),
        SuppliedError::Unsupported(_)
    ));
}

#[test]
fn execution_refuses_a_bad_binding_without_reading() {
    let (dir, task) = dv_fixture();
    let mut files = binding(&dir, &task);
    files[0].sha256[0] ^= 0xff;
    let got = block_on(execute_supplied_task_v1(
        &task,
        files,
        SuppliedLimits::default(),
        &ManualClock::new(0),
    ));
    assert!(matches!(got, Err(SuppliedError::Mismatch(_))), "{got:?}");
}
