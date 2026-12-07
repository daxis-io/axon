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
        .env("SCAN_ONLY", "1")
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

/// The executor with its environment for these tests (no `SCRATCH_DIR` unless `scratch`).
fn executor(work: &std::path::Path, scratch: Option<&std::path::Path>) -> std::process::Command {
    let tables = work.join("tables");
    std::fs::create_dir_all(&tables).unwrap();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_axon-native-executor"));
    command
        .env("LEAF_SHARED_SECRET", "scratch-secret")
        .env("TABLE_URI_PREFIX", "s3://tables/")
        .env("ALLOW_ROOT_PREFIX", "1")
        .env("ENABLE_TEST_LOCAL_STORE", "1")
        .env("LOCAL_STORE_ROOT", &tables)
        .env("LISTEN_ADDR", "127.0.0.1:0")
        .env_remove("OUTPUT_URI_PREFIX")
        .env("SCAN_ONLY", "1")
        .env_remove("SCRATCH_DIR")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    if let Some(scratch) = scratch {
        command.env("SCRATCH_DIR", scratch);
    }
    command
}

/// R1: without `SCRATCH_DIR`, the scratch root is `<OS temporary directory>/axon-scratch-<uid>`,
/// a directory dedicated to Axon: created mode 0700 at startup (a wider mode is narrowed). When
/// that path is a symbolic link, the executor refuses to start (and never follows it).
#[cfg(unix)]
#[test]
fn the_default_scratch_root_is_dedicated_and_never_a_link() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let work = tempfile::tempdir().unwrap();
    let uid = std::fs::metadata(work.path()).unwrap().uid();
    // A symbolic link at the default root: refused at startup.
    let linked_tmp = work.path().join("linked-tmp");
    let elsewhere = work.path().join("elsewhere");
    std::fs::create_dir_all(&linked_tmp).unwrap();
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, linked_tmp.join(format!("axon-scratch-{uid}"))).unwrap();
    let output = executor(work.path(), None)
        .env("TMPDIR", &linked_tmp)
        .output()
        .unwrap();
    assert!(!output.status.success(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("the default scratch root"), "{stderr}");
    assert_eq!(
        std::fs::read_dir(&elsewhere).unwrap().count(),
        0,
        "never followed"
    );
    // A plain temporary directory: the root is created, mode 0700, and the executor serves.
    let tmp = work.path().join("tmp");
    std::fs::create_dir_all(&tmp).unwrap();
    let root = tmp.join(format!("axon-scratch-{uid}"));
    let mut child = executor(work.path(), None)
        .env("TMPDIR", &tmp)
        .spawn()
        .unwrap();
    let started = Instant::now();
    while !root.exists() {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("the executor exited: {status}");
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "no default root"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(200));
    assert!(child.try_wait().unwrap().is_none(), "the executor serves");
    child.kill().unwrap();
    child.wait().unwrap();
    let metadata = std::fs::symlink_metadata(&root).unwrap();
    assert!(metadata.is_dir());
    assert_eq!(metadata.uid(), uid);
    assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
    // A wider mode is narrowed at the next startup.
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut child = executor(work.path(), None)
        .env("TMPDIR", &tmp)
        .spawn()
        .unwrap();
    let started = Instant::now();
    while std::fs::metadata(&root).unwrap().permissions().mode() & 0o777 != 0o700 {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("the executor exited: {status}");
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "mode not narrowed"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    child.kill().unwrap();
    child.wait().unwrap();
}
