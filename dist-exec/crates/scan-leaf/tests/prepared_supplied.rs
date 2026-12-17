//! The prepared supplied-bytes path: one shared validation, then the same execution. Positive
//! equivalence with the public wrapper, and refusals that happen before any range is served.
mod common;

use axon_scan_leaf::{
    execute_supplied_task_v1, LimitCaps, ManualClock, PreparedSuppliedTaskV1, RangeReader,
    SuppliedError, SuppliedLimits, SuppliedObject,
};
use axon_scan_task::location::TableRoot;
use axon_scan_task::ScanTaskV1;
use common::*;
use futures::executor::block_on;
use sha2::{Digest, Sha256};

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Every object `task` can read (data files and external deletion-vector blobs), by the path the
/// task names it with, read from the fixture.
fn objects(dir: &std::path::Path, task: &ScanTaskV1) -> Vec<SuppliedObject> {
    let io = memory_reader(dir);
    let root = TableRoot::parse(&task.table.root_uri).unwrap();
    let mut paths: Vec<String> = task.files.iter().map(|f| f.path.clone()).collect();
    for f in &task.files {
        if let Some(dv) = &f.deletion_vector {
            if dv.storage_type != axon_scan_task::DvStorageTypeV1::Inline {
                paths.push(root.resolve_deletion_vector(dv).unwrap().unwrap().url);
            }
        }
    }
    paths
        .into_iter()
        .map(|path| {
            let location = root.resolve_file(&path).unwrap().url;
            let size = io.object_size(&location).expect("fixture object");
            let bytes = block_on(io.get_range(&location, 0..size)).unwrap();
            SuppliedObject {
                path,
                size,
                sha256: sha(&bytes),
                bytes,
            }
        })
        .collect()
}

fn fixture(name: &str) -> (std::path::PathBuf, ScanTaskV1) {
    let dir = table_dir(name);
    let (task, _) = table_task(&dir, &["value"]);
    (dir, task)
}

#[test]
fn prepared_execution_matches_the_public_wrapper() {
    for name in ["table-without-dv-small", "table-with-dv-small"] {
        let (dir, task) = fixture(name);
        let clock = ManualClock::new(0);
        let wrapper = block_on(execute_supplied_task_v1(
            &task,
            objects_as_files(&dir, &task),
            SuppliedLimits::default(),
            &clock,
        ))
        .unwrap();
        let prepared = PreparedSuppliedTaskV1::prepare(
            task.clone(),
            objects(&dir, &task),
            SuppliedLimits::default(),
        )
        .unwrap();
        assert_eq!(
            prepared.task(),
            &task,
            "{name}: the bound task is unchanged"
        );
        let got = block_on(prepared.execute(&clock)).unwrap();
        assert_eq!(got, wrapper, "{name}: prepared and wrapper results differ");
    }
}

/// The wrapper's own input for the same bytes (its `SuppliedFile` shape).
fn objects_as_files(dir: &std::path::Path, task: &ScanTaskV1) -> Vec<axon_scan_leaf::SuppliedFile> {
    let root = TableRoot::parse(&task.table.root_uri).unwrap();
    objects(dir, task)
        .into_iter()
        .map(|o| axon_scan_leaf::SuppliedFile {
            location: root.resolve_file(&o.path).unwrap().url,
            size: o.size,
            sha256: o.sha256,
            bytes: o.bytes,
        })
        .collect()
}

fn refused(result: Result<PreparedSuppliedTaskV1, SuppliedError>) -> SuppliedError {
    match result {
        Ok(_) => panic!("binding was accepted but must be refused"),
        Err(e) => e,
    }
}

#[test]
fn a_corrupt_last_byte_is_refused_before_any_range_is_served() {
    let (dir, task) = fixture("table-without-dv-small");
    let mut objs = objects(&dir, &task);
    let mut bytes = objs[0].bytes.to_vec();
    *bytes.last_mut().unwrap() ^= 0x80;
    objs[0].bytes = bytes.into();
    let err = refused(PreparedSuppliedTaskV1::prepare(
        task,
        objs,
        SuppliedLimits::default(),
    ));
    assert!(
        matches!(&err, SuppliedError::Mismatch(m) if m.contains("sha256")),
        "{err}"
    );
}

#[test]
fn a_missing_or_foreign_object_path_is_refused() {
    let (dir, task) = fixture("table-without-dv-small");
    let err = refused(PreparedSuppliedTaskV1::prepare(
        task.clone(),
        Vec::new(),
        SuppliedLimits::default(),
    ));
    assert!(
        matches!(&err, SuppliedError::Mismatch(m) if m.contains("missing")),
        "{err}"
    );

    let mut objs = objects(&dir, &task);
    objs[0].path = "../escape.parquet".into();
    let err = refused(PreparedSuppliedTaskV1::prepare(
        task,
        objs,
        SuppliedLimits::default(),
    ));
    assert!(matches!(err, SuppliedError::Mismatch(_)), "{err}");
}

#[test]
fn the_budget_is_authoritative_at_prepare() {
    let (dir, task) = fixture("table-without-dv-small");
    let tight = SuppliedLimits {
        max_files: 32,
        max_total_bytes: 1,
    };
    let err = refused(PreparedSuppliedTaskV1::prepare(
        task.clone(),
        objects(&dir, &task),
        tight,
    ));
    assert!(matches!(err, SuppliedError::Limit(_)), "{err}");
}

#[test]
fn caps_only_lower_the_task_limits() {
    let (dir, task) = fixture("table-without-dv-small");
    let original = task.limits.clone();
    let mut prepared = PreparedSuppliedTaskV1::prepare(
        task,
        objects(
            &dir,
            &ScanTaskV1 {
                ..fixture("table-without-dv-small").1
            },
        ),
        SuppliedLimits::default(),
    )
    .unwrap();
    prepared.cap_limits(LimitCaps {
        deadline_ms: u64::MAX,
        max_buffered_bytes: u64::MAX,
        max_groups: u64::MAX,
        max_output_bytes: u64::MAX,
    });
    assert_eq!(
        prepared.task().limits,
        original,
        "a cap above the task changes nothing"
    );
    prepared.cap_limits(LimitCaps {
        deadline_ms: 1,
        max_buffered_bytes: 2,
        max_groups: 3,
        max_output_bytes: 4,
    });
    let l = &prepared.task().limits;
    assert_eq!(
        (
            l.deadline_ms,
            l.max_buffered_bytes,
            l.max_groups,
            l.max_output_bytes
        ),
        (1, 2, 3, 4)
    );
}
