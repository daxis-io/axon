// Installed as one integration test in an isolated copy of the pinned Kernel.
use std::{fs, path::PathBuf};

use delta_kernel::Snapshot;

#[test]
fn snapshot_from_log_objects_only() {
    let root = PathBuf::from(std::env::var_os("DAT_ROOT").expect("extracted DAT release"));
    let crc = "00000000000000000000.crc";
    let v0 = "00000000000000000000.json";
    let v1 = "00000000000000000001.json";
    let v2 = "00000000000000000002.json";
    let cp = "00000000000000000002.checkpoint.parquet";
    let hint = "_last_checkpoint";
    let cases: &[(&str, &[&str], Result<u64, &str>)] = &[
        ("log_replay_log_err_missing_protocol", &[v0, v1, crc], Ok(1)),
        (
            "log_replay_log_err_missing_protocol",
            &[v0, v1],
            Err("No protocol found"),
        ),
        ("log_replay_log_err_missing_metadata", &[v0, v1, crc], Ok(1)),
        (
            "log_replay_log_err_missing_metadata",
            &[v0, v1],
            Err("No table metadata found"),
        ),
        ("checkpoints_checkpoint_only_table", &[cp], Ok(2)),
        (
            "corruption_wrong_last_checkpoint",
            &[v0, v1, hint],
            Err("didn't find any checkpoints"),
        ),
        ("corruption_wrong_last_checkpoint", &[v0, v1], Ok(1)),
        (
            "checkpoints_missing_checkpoint_file",
            &[v0, v1, v2, hint],
            Err("didn't find any checkpoints"),
        ),
        ("checkpoints_missing_checkpoint_file", &[v0, v1, v2], Ok(2)),
        (
            "checkpoints_incomplete_multipart",
            &[
                v0,
                v1,
                v2,
                "00000000000000000003.json",
                "00000000000000000004.json",
                "00000000000000000004.checkpoint.0000000002.0000000003.parquet",
                "00000000000000000004.checkpoint.0000000003.0000000003.parquet",
                hint,
            ],
            Err("didn't find any checkpoints"),
        ),
    ];
    for &(table, files, expected) in cases {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("_delta_log");
        fs::create_dir(&log).unwrap();
        for file in files {
            fs::copy(
                root.join(table).join("delta/_delta_log").join(file),
                log.join(file),
            )
            .unwrap();
        }
        let url = url::Url::from_directory_path(dir.path()).unwrap();
        let engine = test_utils::create_default_engine(&url).unwrap();
        let actual = Snapshot::builder_for(url)
            .build(engine.as_ref())
            .map(|s| s.version())
            .map_err(|e| e.to_string());
        println!("{table} {files:?} => {actual:?}");
        match expected {
            Ok(version) => assert_eq!(actual, Ok(version)),
            Err(reason) => assert!(actual.unwrap_err().contains(reason)),
        }
    }
}

#[test]
fn missing_genesis_scan() {
    use delta_kernel::arrow::array::Int64Array;

    let root = PathBuf::from(std::env::var_os("DAT_ROOT").expect("extracted DAT release"))
        .join("corruption_err_missing_version_0/delta");
    let genesis = PathBuf::from(std::env::var_os("CONTROL_V0").expect("runner's control-v0.json"));
    for (layout, expected) in [
        ("full-history", 0..20),
        ("shipped", 0..20),
        ("reduced", 10..20),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("_delta_log");
        fs::create_dir(&log).unwrap();
        for entry in fs::read_dir(root.join("_delta_log")).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            let include = layout != "reduced"
                || name == "00000000000000000001.crc"
                || name == "00000000000000000002.json";
            if entry.file_type().unwrap().is_file() && include {
                fs::copy(entry.path(), log.join(name)).unwrap();
            }
        }
        if layout == "full-history" {
            fs::copy(&genesis, log.join("00000000000000000000.json")).unwrap();
        }
        for entry in fs::read_dir(&root).unwrap() {
            let entry = entry.unwrap();
            if entry.path().extension().is_some_and(|ext| ext == "parquet") {
                fs::copy(entry.path(), dir.path().join(entry.file_name())).unwrap();
            }
        }
        let url = url::Url::from_directory_path(dir.path()).unwrap();
        let engine = test_utils::create_default_engine(&url).unwrap();
        let snapshot = Snapshot::builder_for(url).build(engine.as_ref()).unwrap();
        assert_eq!(snapshot.version(), 2);
        let scan = snapshot.scan_builder().build().unwrap();
        let mut ids = Vec::new();
        for batch in test_utils::read_scan(&scan, engine).unwrap() {
            let column = batch.column_by_name("id").unwrap();
            let values = column.as_any().downcast_ref::<Int64Array>().unwrap();
            ids.extend(values.iter().map(Option::unwrap));
        }
        ids.sort_unstable();
        println!("missing_genesis_scan {layout} v2 => {ids:?}");
        assert_eq!(ids, expected.collect::<Vec<_>>());
    }
}
