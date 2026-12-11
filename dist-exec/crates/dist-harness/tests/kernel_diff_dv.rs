//! Differential tests of deletion vectors: Axon (coordinator plan, then the leaf per task)
//! against delta-kernel-rs (`DvInfo::get_selection_vector` / `get_row_indexes` and
//! `Scan::execute` through the default engine) on the same snapshot.
//!
//! Every data file's `id` is `file * 1_000_000 + row position`, so each leaf row names the file
//! position it came from. For every task, the rows the leaf returns must be exactly the positions
//! of that task's row groups that kernel's selection vector keeps; the per-task masks must
//! reassemble to kernel's selection vector for the whole file, with every row group in exactly
//! one task; and the union must equal kernel's `Scan::execute` rows.
mod kernel_diff;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use axon_scan_coordinator::PlanError;
use axon_scan_task::LeafErrorKindV1;
use kernel_diff::*;
use serde_json::{json, Value};

const POSITION_BASE: i64 = 1_000_000;

fn id_schema() -> Value {
    json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
    ]})
}

/// Writes `f{n}.parquet` with ids `n * 1_000_000 + 0..rows`.
fn id_file(dir: &std::path::Path, n: i64, rows: i64, rows_per_group: usize) -> String {
    let name = format!("f{n}.parquet");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from_iter_values(
            (0..rows).map(|p| n * POSITION_BASE + p),
        ))],
    )
    .unwrap();
    write_parquet(&dir.join(&name), &batch, rows_per_group);
    name
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    let mut out: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(Option::unwrap)
                .collect::<Vec<_>>()
        })
        .collect();
    out.sort_unstable();
    out
}

/// The file number of a task file (`…/f{n}.parquet`) or a kernel scan-file path.
fn file_number(path: &str) -> i64 {
    let name = path.rsplit('/').next().unwrap();
    name.strip_prefix('f')
        .and_then(|n| n.strip_suffix(".parquet"))
        .unwrap()
        .parse()
        .unwrap()
}

/// The RoaringFormatSpec positions (Java-written run and non-run containers).
fn roaring_spec_positions() -> Vec<u64> {
    (0..100_000)
        .step_by(1_000)
        .chain((300_000..600_000).step_by(3))
        .chain(700_000..800_000)
        .collect()
}

fn roaring_spec_treemap(file: &str) -> Vec<u8> {
    let bitmap = std::fs::read(fixture("scan-leaf", "roaring-format-spec").join(file)).unwrap();
    let mut treemap = 1u64.to_le_bytes().to_vec();
    treemap.extend_from_slice(&0u32.to_le_bytes());
    treemap.extend_from_slice(&bitmap);
    treemap
}

/// One table covering every storage type, container kind and split shape:
///
/// | file | rows / group | DV |
/// |---|---|---|
/// | f0 | 1000 / 100 | `u` below prefix `ab`, kernel encoding, group boundaries and a range across groups |
/// | f1 | 500 / 50 | `u` sharing one DV file with f2 (offset 1) |
/// | f2 | 300 / 30 | `u` packed after f1's DV, run-optimized |
/// | f3 | 10000 / 2000 | `u`, 8000 positions in one container (bitmap container) |
/// | f4 | 400 / 100 | `p` absolute URL below the root |
/// | f5 | 200 / 64 | `i` inline, kernel encoding |
/// | f6 | 200 / 64 | `i` inline, run-optimized |
/// | f7 | 120 / 40 | none |
/// | f8 | 90 / 30 | `u` deleting every row |
/// | f9 | 800000 / 100000 | `u`, the Java RoaringFormatSpec bitmap with run containers |
/// | f10 | 800000 / 100000 | `u`, the same positions without run containers |
fn dv_table() -> std::path::PathBuf {
    let dir = scratch("dv-splits");
    let shapes: [(i64, i64, usize); 11] = [
        (0, 1000, 100),
        (1, 500, 50),
        (2, 300, 30),
        (3, 10_000, 2_000),
        (4, 400, 100),
        (5, 200, 64),
        (6, 200, 64),
        (7, 120, 40),
        (8, 90, 30),
        (9, 800_000, 100_000),
        (10, 800_000, 100_000),
    ];
    let mut names = BTreeMap::new();
    for (n, rows, group) in shapes {
        names.insert(n, (id_file(&dir, n, rows, group), rows as u64));
    }
    let uuid = |b: u8| [b, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    let f0: Vec<u64> = [0, 1, 99, 100, 101, 199]
        .into_iter()
        .chain(250..450)
        .chain([777, 999])
        .collect();
    let f1: Vec<u64> = (0..500).step_by(7).collect();
    let f2: Vec<u64> = (30..120).chain([299]).collect();
    let f3: Vec<u64> = (0..10_000).filter(|i| i % 5 != 0).collect();
    let f4: Vec<u64> = vec![3, 150, 151, 152, 399];
    let f5: Vec<u64> = vec![1, 2, 3, 50, 63, 64, 65, 199];
    let f6: Vec<u64> = (10..150).collect();
    let f8: Vec<u64> = (0..90).collect();

    let w0 = write_dv_file(
        &dir.join("ab").join(uuid_file(uuid(0))),
        vec![raw_dv(&f0, DvEncoding::Kernel)],
    );
    let w12 = write_dv_file(
        &dir.join(uuid_file(uuid(1))),
        vec![
            raw_dv(&f1, DvEncoding::Kernel),
            raw_dv(&f2, DvEncoding::RunOptimized),
        ],
    );
    assert!(w12[1].offset > 1, "packed offset");
    let w3 = write_dv_file(
        &dir.join(uuid_file(uuid(3))),
        vec![raw_dv(&f3, DvEncoding::Kernel)],
    );
    let w4 = write_dv_file(
        &dir.join("dvs").join(uuid_file(uuid(4))),
        vec![raw_dv(&f4, DvEncoding::Kernel)],
    );
    let w8 = write_dv_file(
        &dir.join(uuid_file(uuid(8))),
        vec![raw_dv(&f8, DvEncoding::Kernel)],
    );
    let spec = roaring_spec_positions();
    let w910 = write_dv_file(
        &dir.join(uuid_file(uuid(9))),
        vec![
            RawDv {
                treemap: roaring_spec_treemap("bitmapwithruns.bin"),
                cardinality: spec.len() as u64,
            },
            RawDv {
                treemap: roaring_spec_treemap("bitmapwithoutruns.bin"),
                cardinality: spec.len() as u64,
            },
        ],
    );
    let absolute = format!("{}dvs/{}", uri(&dir), uuid_file(uuid(4)));
    let dvs: BTreeMap<i64, Value> = [
        (0, uuid_dv("ab", uuid(0), &w0[0])),
        (1, uuid_dv("", uuid(1), &w12[0])),
        (2, uuid_dv("", uuid(1), &w12[1])),
        (3, uuid_dv("", uuid(3), &w3[0])),
        (4, absolute_dv(&absolute, &w4[0])),
        (5, inline_dv(&f5, DvEncoding::Kernel)),
        (6, inline_dv(&f6, DvEncoding::RunOptimized)),
        (8, uuid_dv("", uuid(8), &w8[0])),
        (9, uuid_dv("", uuid(9), &w910[0])),
        (10, uuid_dv("", uuid(9), &w910[1])),
    ]
    .into_iter()
    .collect();

    let mut v0 = vec![
        commit_info(),
        protocol(&["deletionVectors"]),
        metadata(
            "dv-splits",
            &id_schema(),
            &[],
            json!({"delta.enableDeletionVectors": "true"}),
        ),
    ];
    let mut v1 = vec![commit_info()];
    for (n, (name, rows)) in &names {
        v0.push(add(&dir, name, json!({}), Some(*rows), None));
        if let Some(dv) = dvs.get(n) {
            v1.push(remove(name));
            v1.push(add(&dir, name, json!({}), Some(*rows), Some(dv.clone())));
        }
    }
    commit(&dir, 0, &v0);
    commit(&dir, 1, &v1);
    dir
}

#[tokio::test(flavor = "multi_thread")]
async fn split_deletion_vector_masks_reassemble_to_kernels_selection_vectors() {
    let dir = dv_table();
    let kernel = kernel_selection(&dir);
    assert_eq!(kernel.len(), 11);
    let kernel_by_number: BTreeMap<i64, &(_, Option<Vec<bool>>)> = kernel
        .iter()
        .map(|(path, entry)| (file_number(path), entry))
        .collect();
    let all_kernel_rows = kernel_rows(&dir, None, None);

    // One task per row group; a few groups per task; whole files per task.
    for target in [1, 256 * 1024, u64::MAX] {
        let (plan, results) = plan_and_run(
            &dir,
            request(&format!("dv-{target}"), &["id"], None, target),
        )
        .await;
        if target == 1 {
            assert!(plan.stats.split_files >= 8, "{:?}", plan.stats);
        }
        // Per file: the row groups covered so far, and the positions the leaf kept.
        let mut covered: BTreeMap<i64, BTreeSet<u64>> = BTreeMap::new();
        let mut kept_by_leaf: BTreeMap<i64, Vec<u64>> = BTreeMap::new();
        for (task, rows) in v1_tasks(&plan).into_iter().zip(&results) {
            let mut expected = Vec::new();
            for file in &task.files {
                let n = file_number(&file.path);
                let (_, selection) = kernel_by_number[&n];
                for rg in &file.row_groups {
                    assert!(
                        covered.entry(n).or_default().insert(rg.first_row_index),
                        "f{n}: row group at {} planned twice",
                        rg.first_row_index
                    );
                    let range = rg.first_row_index..rg.first_row_index + rg.num_rows;
                    expected.extend(
                        range
                            .filter(|p| kept(selection, *p))
                            .map(|p| n * POSITION_BASE + p as i64),
                    );
                }
            }
            expected.sort_unstable();
            let got = ids(rows);
            assert_eq!(
                got.len(),
                expected.len(),
                "target {target}, task {}: row count",
                task.task_id
            );
            assert_eq!(got, expected, "target {target}, task {}", task.task_id);
            for id in got {
                kept_by_leaf
                    .entry(id / POSITION_BASE)
                    .or_default()
                    .push((id % POSITION_BASE) as u64);
            }
        }
        // The split masks reassemble to kernel's selection vector for every whole file.
        for (path, (file, selection)) in &kernel {
            let n = file_number(path);
            let rows = file.stats.as_ref().unwrap().num_records;
            let mut leaf = kept_by_leaf.remove(&n).unwrap_or_default();
            leaf.sort_unstable();
            let kernel_kept: Vec<u64> = (0..rows).filter(|p| kept(selection, *p)).collect();
            assert_eq!(leaf, kernel_kept, "target {target}, f{n}: reassembled mask");
            let deleted = rows - kernel_kept.len() as u64;
            assert_eq!(
                Some(deleted),
                file.dv_info.cardinality().unwrap().or(Some(0)),
                "f{n}: kernel's DV cardinality"
            );
        }
        let leaf_rows: Vec<RecordBatch> = results.into_iter().flatten().collect();
        assert_same_typed_rows(&format!("dv target {target}"), &leaf_rows, &all_kernel_rows);
    }
}

/// Spark- and kernel-written fixtures with deletion vectors (bytes Axon did not produce): the
/// leaf's rows equal kernel's `Scan::execute`, split by row group and whole.
#[tokio::test(flavor = "multi_thread")]
async fn written_dv_fixtures_match_kernel_rows() {
    for (krate, table) in [
        ("scan-leaf", "table-with-dv-small"),
        ("scan-leaf", "with-short-dv"),
        ("scan-coordinator", "dv-with-columnmapping"),
        ("scan-coordinator", "multi-rg-dv"),
    ] {
        let dir = fixture(krate, table);
        let (_, snapshot) = kernel_engine(&dir);
        let columns: Vec<String> = snapshot
            .schema()
            .fields()
            .map(|f| f.name().clone())
            .collect();
        let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
        let expected = kernel_rows(&dir, Some(&columns), None);
        for target in [1, u64::MAX] {
            let (_, results) = plan_and_run(
                &dir,
                request(&format!("{table}-{target}"), &columns, None, target),
            )
            .await;
            let rows: Vec<RecordBatch> = results.into_iter().flatten().collect();
            assert_same_typed_rows(&format!("{table} target {target}"), &rows, &expected);
        }
    }
}

// ---- one row-count rule for DV-bearing files, at planning and in the leaf --------------------

/// A 300-row file (three groups) whose `u` DV deletes 30 rows. Version 0 records the correct
/// `numRecords`; version 1 re-adds the same file and DV with `num_records` (absent when `None`).
fn row_count_table(name: &str, num_records: Option<u64>) -> std::path::PathBuf {
    let dir = scratch(name);
    let file = id_file(&dir, 0, 300, 100);
    let uuid = [7u8; 16];
    let deleted: Vec<u64> = (0..300).step_by(10).collect();
    let written = write_dv_file(
        &dir.join(uuid_file(uuid)),
        vec![raw_dv(&deleted, DvEncoding::Kernel)],
    );
    let dv = uuid_dv("", uuid, &written[0]);
    commit(
        &dir,
        0,
        &[
            commit_info(),
            protocol(&["deletionVectors"]),
            metadata(name, &id_schema(), &[], json!({})),
            add(&dir, &file, json!({}), Some(300), Some(dv.clone())),
        ],
    );
    commit(
        &dir,
        1,
        &[
            commit_info(),
            remove(&file),
            add(&dir, &file, json!({}), num_records, Some(dv)),
        ],
    );
    dir
}

/// The coordinator and the leaf apply `axon_scan_task::delta::check_file_rows` to the same
/// snapshot and reach the same verdict. The leaf's task for version 1 is the coordinator's
/// version 0 task (same file, DV and row groups) carrying version 1's `numRecords` as kernel
/// reports it, which is exactly what planning version 1 would emit without the check.
#[tokio::test(flavor = "multi_thread")]
async fn dv_file_row_count_rule_is_the_same_at_planning_and_in_the_leaf() {
    for (name, num_records, valid) in [
        // numRecords counts physical rows, DV deletes included (Delta protocol).
        ("rows-physical", Some(300), true),
        // An absent count falls back to the footer's rows at both ends (a checkpoint written
        // without stats drops it; see `a_checkpoint_without_stats_plans_and_reads_like_its_commits`).
        ("rows-absent", None, true),
        // numRecords counting only the rows the DV keeps: the coordinator used to accept this
        // and every leaf then failed it as corrupt.
        ("rows-logical", Some(270), false),
        ("rows-too-many", Some(301), false),
    ] {
        let dir = row_count_table(name, num_records);
        let (engine, snapshot) = kernel_engine(&dir);
        assert_eq!(snapshot.version(), 1);
        drop(engine);
        // Kernel reads version 1 as written.
        let kernel = kernel_selection(&dir);
        let (file, _) = kernel.values().next().unwrap();
        assert_eq!(
            file.stats.as_ref().map(|s| s.num_records),
            num_records,
            "{name}"
        );
        assert_eq!(file.dv_info.cardinality().unwrap(), Some(30), "{name}");

        // Planning version 1.
        let planned = plan(&dir, request(name, &["id"], None, 1)).await;
        // The leaf on version 1.
        let mut base = request(name, &["id"], None, 1);
        base.snapshot_version = Some(0);
        let v0 = plan(&dir, base).await.unwrap();
        let mut leaf_errors = Vec::new();
        let mut leaf_rows = 0;
        for task in v1_tasks(&v0) {
            let mut task = task.clone();
            task.table.snapshot_version = 1;
            task.files[0].num_records = num_records;
            match run_leaf(&task).await {
                Ok(rows) => leaf_rows += rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
                Err(e) => leaf_errors.push(e),
            }
        }
        let rule = axon_scan_task::delta::check_file_rows(num_records, Some(30), 300);
        assert_eq!(rule.is_ok(), valid, "{name}");
        if valid {
            let plan = planned.unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(plan.snapshot_version, 1);
            assert!(leaf_errors.is_empty(), "{name}: {leaf_errors:?}");
            assert_eq!(leaf_rows, 270, "{name}");
        } else {
            let message = rule.unwrap_err().to_string();
            match planned {
                Err(PlanError::FileMismatch { message: m, .. }) => {
                    assert_eq!(m, message, "{name}")
                }
                other => panic!("{name}: planning should fail with FileMismatch: {other:?}"),
            }
            assert_eq!(leaf_errors.len(), 3, "{name}: every split task fails");
            for e in leaf_errors {
                assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{name}");
                assert!(e.message.ends_with(&message), "{name}: {}", e.message);
            }
        }
    }
}

/// Group offsets and decoded DV positions are still checked against the file itself.
#[tokio::test(flavor = "multi_thread")]
async fn group_offsets_and_dv_positions_are_still_checked_against_the_file() {
    let dir = row_count_table("rows-offsets", Some(300));
    let (plan, _) = plan_and_run(&dir, request("offsets", &["id"], None, 1)).await;
    let tasks = v1_tasks(&plan);
    // A shifted group start.
    let mut task = tasks[1].clone();
    task.files[0].row_groups[0].first_row_index += 1;
    let e = run_leaf(&task).await.unwrap_err();
    assert_eq!(e.kind, LeafErrorKindV1::InvalidTask, "{}", e.message);
    // A DV deleting a position past the file's rows (cardinality within the rule).
    let mut task = tasks[0].clone();
    let deleted: Vec<u64> = vec![5, 300];
    task.files[0].deletion_vector = Some(
        serde_json::from_value(inline_dv(&deleted, DvEncoding::Kernel))
            .map(|mut d: axon_scan_task::DeletionVectorDescriptorV1| {
                d.offset = None;
                d
            })
            .unwrap(),
    );
    let e = run_leaf(&task).await.unwrap_err();
    assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{}", e.message);
    assert!(e.message.contains("deletes row 300"), "{}", e.message);
}

/// A footer that contradicts itself (it declares 11 rows, its row groups hold 10) is refused by
/// the coordinator and by every leaf, by the same rule (`axon_scan_task::delta::footer_rows`).
/// The leaf's tasks are the coordinator's tasks for the consistent file, run after the footer is
/// rewritten (same length, same row groups).
#[tokio::test(flavor = "multi_thread")]
async fn a_footer_contradicting_itself_is_refused_at_planning_and_in_the_leaf() {
    let dir = scratch("footer-rows");
    let file = id_file(&dir, 0, 10, 5);
    commit(
        &dir,
        0,
        &[
            commit_info(),
            protocol(&[]),
            metadata("footer-rows", &id_schema(), &[], json!({})),
            add(&dir, &file, json!({}), Some(10), None),
        ],
    );
    let consistent = plan(&dir, request("footer", &["id"], None, 1))
        .await
        .unwrap();
    let tasks: Vec<_> = v1_tasks(&consistent).into_iter().cloned().collect();
    assert_eq!(tasks.len(), 2);
    for task in &tasks {
        run_leaf(task).await.expect("the consistent file reads");
    }

    let size = std::fs::metadata(dir.join(&file)).unwrap().len();
    contradict_footer_rows(&dir.join(&file), 11);
    assert_eq!(std::fs::metadata(dir.join(&file)).unwrap().len(), size);
    let rule = axon_scan_task::delta::footer_rows(11, [5, 5])
        .unwrap_err()
        .to_string();
    match plan(&dir, request("footer", &["id"], None, 1)).await {
        Err(e) => assert!(e.to_string().contains(&rule), "{e}"),
        Ok(plan) => panic!(
            "planned {} tasks over a contradictory footer",
            plan.tasks.len()
        ),
    }
    for task in &tasks {
        let e = run_leaf(task).await.unwrap_err();
        assert_eq!(e.kind, LeafErrorKindV1::Corrupt, "{}", e.message);
        assert!(e.message.ends_with(&rule), "{}", e.message);
    }
}

/// Two identical tables: version 0 adds a 300-row file with `numRecords`, version 1 re-adds it
/// with a kernel-written DV and the same count, under `delta.checkpoint.writeStatsAsJson=false`
/// and `writeStatsAsStruct=false`.
fn stats_free_checkpoint_table(name: &str) -> std::path::PathBuf {
    let dir = scratch(name);
    let file = id_file(&dir, 0, 300, 100);
    let uuid = [3u8; 16];
    let deleted: Vec<u64> = (0..300).step_by(7).collect();
    let written = write_dv_file(
        &dir.join(uuid_file(uuid)),
        vec![raw_dv(&deleted, DvEncoding::Kernel)],
    );
    let config = json!({
        "delta.enableDeletionVectors": "true",
        "delta.checkpoint.writeStatsAsJson": "false",
        "delta.checkpoint.writeStatsAsStruct": "false",
    });
    commit(
        &dir,
        0,
        &[
            commit_info(),
            protocol(&["deletionVectors"]),
            metadata(name, &id_schema(), &[], config),
            add(&dir, &file, json!({}), Some(300), None),
        ],
    );
    commit(
        &dir,
        1,
        &[
            commit_info(),
            remove(&file),
            add(
                &dir,
                &file,
                json!({}),
                Some(300),
                Some(uuid_dv("", uuid, &written[0])),
            ),
        ],
    );
    dir
}

/// A valid checkpoint written with both stats flags false drops every add's stats, the DV-bearing
/// add's `numRecords` included, and kernel gives no signal that a scan row came from such a
/// checkpoint. The snapshot read through it must plan and read exactly like the same snapshot read
/// from its commits: the same tasks (only `num_records` is absent, so the footer's rows are used),
/// the same DV, and the same rows as kernel.
#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_without_stats_plans_and_reads_like_its_commits() {
    let commits = stats_free_checkpoint_table("ckpt-commits");
    let checkpointed = stats_free_checkpoint_table("ckpt-checkpoint");
    // Kernel writes the checkpoint itself (`Snapshot::checkpoint`, which honours both flags). It
    // needs the default engine on the multi-threaded executor.
    let url = delta_kernel::try_parse_uri(checkpointed.to_str().unwrap()).unwrap();
    let handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
        let engine = delta_kernel_default_engine::DefaultEngineBuilder::new(
            delta_kernel_default_engine::storage::store_from_url(&url).unwrap(),
        )
        .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(handle)))
        .build();
        let snapshot = delta_kernel::Snapshot::builder_for(url.as_str())
            .build(&engine)
            .unwrap();
        snapshot.checkpoint(&engine, None).map(|_| ())
    })
    .await
    .unwrap()
    .expect("kernel writes the checkpoint");
    // Only the checkpoint describes the table now.
    for version in [0, 1] {
        std::fs::remove_file(checkpointed.join(format!("_delta_log/{version:020}.json"))).unwrap();
    }
    assert!(checkpointed
        .join("_delta_log/00000000000000000001.checkpoint.parquet")
        .exists());
    let (from_commits, from_checkpoint) =
        (kernel_selection(&commits), kernel_selection(&checkpointed));
    let (commit_file, _) = from_commits.values().next().unwrap();
    let (checkpoint_file, _) = from_checkpoint.values().next().unwrap();
    assert_eq!(commit_file.stats.as_ref().map(|s| s.num_records), Some(300));
    assert_eq!(
        checkpoint_file.stats, None,
        "the checkpoint dropped the stats"
    );
    assert_eq!(
        checkpoint_file.dv_info, commit_file.dv_info,
        "but kept the DV"
    );

    let (plan_c, rows_c) = plan_and_run(&commits, request("ckpt", &["id"], None, 1)).await;
    let (plan_k, rows_k) = plan_and_run(&checkpointed, request("ckpt", &["id"], None, 1)).await;
    assert_eq!((plan_c.snapshot_version, plan_k.snapshot_version), (1, 1));
    let (tasks_c, tasks_k) = (v1_tasks(&plan_c), v1_tasks(&plan_k));
    assert_eq!(tasks_c.len(), 3);
    assert_eq!(tasks_c.len(), tasks_k.len());
    let relative = |task: &axon_scan_task::ScanTaskV1| {
        let mut files = task.files.clone();
        for file in &mut files {
            file.path = file.path.rsplit('/').next().unwrap().to_string();
        }
        files
    };
    for (c, k) in tasks_c.iter().zip(&tasks_k) {
        let (mut fc, fk) = (relative(c), relative(k));
        assert!(fc.iter().all(|f| f.num_records == Some(300)));
        assert!(fk.iter().all(|f| f.num_records.is_none()));
        fc.iter_mut().for_each(|f| f.num_records = None);
        assert_eq!(fc, fk, "same files, row groups, DV and transform");
    }
    let expected = kernel_rows(&commits, None, None);
    let (rows_c, rows_k): (Vec<RecordBatch>, Vec<RecordBatch>) = (
        rows_c.into_iter().flatten().collect(),
        rows_k.into_iter().flatten().collect(),
    );
    assert_same_typed_rows("commits", &rows_c, &expected);
    assert_same_typed_rows("checkpoint", &rows_k, &expected);
    assert_eq!(ids(&rows_k).len(), 300 - 43);
}
