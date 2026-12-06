//! At startup the executor reclaims sort scratch directories left by a killed executor (no live
//! attempt holds their lock) and leaves a live attempt's alone (O2, P2).
use std::time::{Duration, Instant};

use axon_scan_task::v3::TaskIdentityV3;
use axon_sort_task::scratch::SCRATCH_PREFIX;
use axon_sort_task::ScratchOwner;

fn identity(task: &str) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: "exec".into(),
        plan_digest: "0".repeat(64),
        stage_id: "sort".into(),
        task_id: task.into(),
        fence: 1,
        invocation_id: "i".into(),
    }
}

#[test]
fn startup_reclaims_dead_owners_scratch_and_keeps_live_ones() {
    let work = tempfile::tempdir().unwrap();
    let scratch = work.path().join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    // A dead owner: a process that has exited and been reaped.
    let mut gone = std::process::Command::new("true").spawn().unwrap();
    let dead_pid = gone.id();
    gone.wait().unwrap();
    // A killed attempt's directory: its lock file is no longer locked (the kernel released it).
    let dead = scratch.join(format!("{SCRATCH_PREFIX}dead"));
    std::fs::create_dir_all(dead.join("datafusion-x")).unwrap();
    std::fs::write(dead.join("datafusion-x").join("spill"), vec![0u8; 4096]).unwrap();
    std::fs::write(dead.join(axon_sort_task::scratch::LOCK_FILE), "").unwrap();
    ScratchOwner {
        pid: dead_pid,
        ..ScratchOwner::current(&identity("killed"))
    }
    .write_to(&dead)
    .unwrap();
    // A live attempt: this test process holds its lock.
    let held = axon_sort_task::scratch::create(&scratch, &identity("running")).unwrap();
    let live = held.dir.path().to_path_buf();
    let tables = work.path().join("tables");
    std::fs::create_dir_all(&tables).unwrap();
    let mut executor = std::process::Command::new(env!("CARGO_BIN_EXE_axon-native-executor"))
        .env("LEAF_SHARED_SECRET", "scratch-secret")
        .env("TABLE_URI_PREFIX", "s3://tables/")
        .env("ALLOW_ROOT_PREFIX", "1")
        .env("ENABLE_TEST_LOCAL_STORE", "1")
        .env("LOCAL_STORE_ROOT", &tables)
        .env("SCRATCH_DIR", &scratch)
        .env("LISTEN_ADDR", "127.0.0.1:0")
        .env_remove("OUTPUT_URI_PREFIX")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let started = Instant::now();
    while dead.exists() {
        if let Some(status) = executor.try_wait().unwrap() {
            panic!("the executor exited: {status}");
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the executor did not reclaim the dead owner's directory"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    executor.kill().unwrap();
    executor.wait().unwrap();
    assert!(live.exists(), "a live owner's directory is untouched");
}
