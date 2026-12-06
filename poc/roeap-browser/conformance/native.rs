// Installed as one integration test in an isolated copy of the pinned Kernel.
use std::{fs, path::PathBuf};

use delta_kernel::Snapshot;

#[test]
fn snapshot_from_log_objects_only() {
    let root = PathBuf::from(std::env::var_os("DAT_ROOT").expect("extracted DAT release"));
    let crc = "00000000000000000000.crc";
    let v0 = "00000000000000000000.json";
    let v1 = "00000000000000000001.json";
    let cp = "00000000000000000002.checkpoint.parquet";
    let hint = "_last_checkpoint";
    let cases: &[(&str, &[&str], Result<u64, &str>)] = &[
        ("log_replay_log_err_missing_protocol", &[v0, v1, crc], Ok(1)),
        (
            "log_replay_log_err_missing_protocol",
            &[v0, v1],
            Err("No protocol found"),
        ),
        ("checkpoints_checkpoint_only_table", &[cp], Ok(2)),
        (
            "corruption_wrong_last_checkpoint",
            &[v0, v1, hint],
            Err("didn't find any checkpoints"),
        ),
        ("corruption_wrong_last_checkpoint", &[v0, v1], Ok(1)),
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
