//! Deletion vectors on delta-kernel-rs fixtures, checked against hand-computed values and the
//! kernel's own `Scan::execute`.
mod common;

use axon_scan_leaf::{MemoryRangeReader, ObjectStoreRangeReader};
use axon_scan_task::*;
use common::*;

fn count_sum(task: &mut ScanTaskV1, column: &str) {
    task.aggregate = Some(agg(
        &[],
        &[(AggFuncV1::CountStar, None), (AggFuncV1::Sum, Some(column))],
    ));
}

#[test]
fn table_with_dv_small_drops_deleted_rows() {
    let dir = table_dir("table-with-dv-small");
    let (mut task, kernel) = table_task(&dir, &["value"]);
    assert!(task.files[0].deletion_vector.is_some());
    let reader = memory_reader(&dir);

    // Rows match the kernel's own DV-applying scan.
    let result = run(&task, &reader);
    let leaf_rows = ipc_batches(ok(&result));
    assert_same_rows(&leaf_rows, &kernel.rows);
    // Hand-checked: the table holds 0..=9 and its DV deletes 0 and 9.
    assert_eq!(rows(&leaf_rows), ["1", "2", "3", "4", "5", "6", "7", "8"]);

    count_sum(&mut task, "value");
    let result = run(&task, &reader);
    let m = &result.metrics;
    assert_eq!(
        (m.rows_read, m.rows_after_dv, m.rows_after_filter),
        (10, 8, 8)
    );
    assert_eq!(m.row_groups_read, 1);
    assert!(m.peak_buffered_bytes > 0 && m.bytes_fetched > 0);
    assert_eq!(
        groups(ok(&result))[0].states,
        vec![
            AggStateV1::Count(8),
            AggStateV1::Sum(Some(ScalarV1::Int64(36)))
        ]
    );
}

#[test]
fn table_without_dv_small_keeps_all_rows() {
    let dir = table_dir("table-without-dv-small");
    let (mut task, kernel) = table_task(&dir, &["value"]);
    assert!(task.files[0].deletion_vector.is_none());
    let reader = memory_reader(&dir);
    assert_same_rows(&ipc_batches(ok(&run(&task, &reader))), &kernel.rows);
    count_sum(&mut task, "value");
    let result = run(&task, &reader);
    assert_eq!(
        (result.metrics.rows_read, result.metrics.rows_after_dv),
        (10, 10)
    );
    assert_eq!(
        groups(ok(&result))[0].states,
        vec![
            AggStateV1::Count(10),
            AggStateV1::Sum(Some(ScalarV1::Int64(45)))
        ]
    );
}

#[test]
fn only_ranged_reads_within_object_bounds() {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let reader = memory_reader(&dir);
    let result = run(&task, &reader);
    ok(&result);
    let requests = reader.requests();
    let mut fetched = 0;
    for (location, range) in &requests {
        let size = reader.object_size(location).unwrap();
        assert!(
            range.start < range.end && range.end <= size,
            "{location} {range:?}"
        );
        fetched += range.end - range.start;
    }
    assert_eq!(fetched, result.metrics.bytes_fetched);
    // The DV is read once, as exactly version byte + size + payload + CRC (offset 1).
    let desc = task.files[0].deletion_vector.as_ref().unwrap();
    let dv: Vec<_> = requests
        .iter()
        .filter(|(l, _)| l.ends_with(".bin"))
        .collect();
    assert_eq!(dv.len(), 1);
    assert_eq!(dv[0].1, 0..(1 + 4 + desc.size_in_bytes as u64 + 4));
    // Nothing touches the log.
    assert!(requests.iter().all(|(l, _)| !l.contains("_delta_log")));
}

#[test]
fn with_short_dv_two_files_one_dv() {
    let dir = table_dir("with-short-dv");
    let (mut task, kernel) = table_task(&dir, &["id", "value"]);
    let reader = memory_reader(&dir);
    let result = run(&task, &reader);
    let leaf = ipc_batches(ok(&result));
    assert_same_rows(&leaf, &kernel.rows);
    assert_eq!(total_rows(&leaf), 7);
    assert_eq!(
        (result.metrics.rows_read, result.metrics.rows_after_dv),
        (10, 7)
    );
    count_sum(&mut task, "id");
    let expected: i64 = rows(&kernel.rows)
        .iter()
        .map(|r| r.split('|').next().unwrap().parse::<i64>().unwrap())
        .sum();
    assert_eq!(
        groups(ok(&run(&task, &reader)))[0].states[1],
        AggStateV1::Sum(Some(ScalarV1::Int64(expected)))
    );
}

#[test]
fn object_store_reader_matches_memory_reader() {
    let dir = table_dir("table-with-dv-small");
    let (task, kernel) = table_task(&dir, &["value"]);
    let local = ObjectStoreRangeReader::local();
    let result = run(&task, &local);
    assert_same_rows(&ipc_batches(ok(&result)), &kernel.rows);
    assert_eq!(result.metrics, run(&task, &memory_reader(&dir)).metrics);
}

#[test]
fn corrupt_or_mismatched_dv_fails_closed() {
    let dir = table_dir("table-with-dv-small");
    let (task, _) = table_task(&dir, &["value"]);
    let reader = memory_reader(&dir);

    let mut wrong_cardinality = task.clone();
    wrong_cardinality.files[0]
        .deletion_vector
        .as_mut()
        .unwrap()
        .cardinality = 3;
    assert_eq!(
        err(&run(&wrong_cardinality, &reader)).kind,
        LeafErrorKindV1::Corrupt
    );

    // A smaller size still reads in bounds; the stored size field disagrees.
    let mut wrong_size = task.clone();
    wrong_size.files[0]
        .deletion_vector
        .as_mut()
        .unwrap()
        .size_in_bytes -= 1;
    assert_eq!(
        err(&run(&wrong_size, &reader)).kind,
        LeafErrorKindV1::Corrupt
    );
    // A larger size reads past the end of the DV file: an I/O error (sizes are never probed).
    let mut past_end = task.clone();
    past_end.files[0]
        .deletion_vector
        .as_mut()
        .unwrap()
        .size_in_bytes += 1;
    assert_eq!(err(&run(&past_end, &reader)).kind, LeafErrorKindV1::Io);

    // Flip one payload byte: the CRC check must catch it.
    let mut bad = MemoryRangeReader::new();
    load_into(&mut bad, &dir);
    let dv_location = format!(
        "{}deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin",
        table_uri(&dir)
    );
    let mut bytes =
        std::fs::read(dir.join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"))
            .unwrap();
    bytes[12] ^= 0x01;
    bad.insert(dv_location, bytes);
    let e = err(&run(&task, &bad)).clone();
    assert_eq!(e.kind, LeafErrorKindV1::Corrupt);
    assert!(e.message.contains("CRC"), "{}", e.message);

    // A missing DV object is an I/O error, never "no deletions".
    let mut no_dv = MemoryRangeReader::new();
    let path = &task.files[0].path;
    no_dv.insert(
        format!("{}{path}", table_uri(&dir)),
        std::fs::read(dir.join(path)).unwrap(),
    );
    assert_eq!(err(&run(&task, &no_dv)).kind, LeafErrorKindV1::Io);
}
