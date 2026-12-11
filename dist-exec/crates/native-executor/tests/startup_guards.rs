//! The binary's startup guards: an executor without an output configuration must say it is
//! scan-only (`SCAN_ONLY=1`), and a STOP cache longer than `MAX_STOP_CHECK` is refused.
use std::process::Command;

fn executor(work: &std::path::Path) -> Command {
    let tables = work.join("tables");
    std::fs::create_dir_all(&tables).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_axon-native-executor"));
    command
        .env_clear()
        .env("TMPDIR", work)
        .env("LEAF_SHARED_SECRET", "startup-secret")
        .env("TABLE_URI_PREFIX", "s3://tables/")
        .env("ALLOW_ROOT_PREFIX", "1")
        .env("ENABLE_TEST_LOCAL_STORE", "1")
        .env("LOCAL_STORE_ROOT", &tables)
        .env("SCRATCH_DIR", work.join("scratch"))
        .env("LISTEN_ADDR", "127.0.0.1:0");
    command
}

#[test]
fn an_executor_without_output_must_be_explicitly_scan_only() {
    let work = tempfile::tempdir().unwrap();
    let output = executor(work.path()).output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("SCAN_ONLY=1"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn a_stop_cache_over_the_cap_is_refused() {
    let work = tempfile::tempdir().unwrap();
    let output = executor(work.path())
        .env("SCAN_ONLY", "1")
        .env("STOP_CHECK_MS", "5000")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("STOP_CHECK_MS"));
}
