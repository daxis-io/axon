//! Scratch reclaim after a hard kill (O2). A child process (this test binary re-executed) runs a
//! spilling sort and is SIGKILLed while its spill files are on disk, leaving its owned scratch
//! directory behind. A retry of the task at a higher fence removes it before it runs; the
//! executor-startup sweep removes the directory of another killed attempt (its owner process is
//! gone); a concurrent live attempt's directory (this task at the retry's fence, owned by this
//! live process) is untouched by both. A lower-fence directory that cannot be removed counts
//! against the retry's scratch quota.
mod common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use arrow_array::{Float64Array, Int64Array, RecordBatch};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_leaf::export::run_schema;
use axon_scan_task::v3::*;
use axon_scan_task::LeafErrorKindV1;
use axon_sort_task::scratch::{LOCK_FILE, OWNER_FILE, SCRATCH_PREFIX};
use axon_sort_task::{sweep_abandoned_scratch, ScratchOwner, SortFault, SortOptions};
use common::*;

/// The child's instructions (a JSON file named by this variable).
const CHILD: &str = "AXON_SORT_RECLAIM_CHILD";

fn fields() -> Vec<RowFieldV3> {
    vec![
        field("id", RowTypeV3::Int64),
        field("v", RowTypeV3::Float64),
    ]
}

fn run() -> SortedRunSpecV3 {
    SortedRunSpecV3 {
        fields: fields(),
        order: vec![asc("v"), asc("id")],
    }
}

fn rows(first: i64, n: i64) -> RecordBatch {
    let ids: Vec<i64> = (first..first + n).collect();
    RecordBatch::try_new(
        run_schema(&run()),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Float64Array::from(
                ids.iter()
                    .map(|i| ((i * 7919) % 1000) as f64)
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn local_store(dir: &Path) -> Arc<dyn CommitStore> {
    Arc::new(ObjectStoreCommitStore::new(Arc::new(
        object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap(),
    )))
}

/// The child: runs the envelope against the shared local store with a 64 KiB pool (it spills),
/// and hangs at its first output batch, its spill files on disk, until it is killed. A no-op
/// unless the parent set [`CHILD`].
#[tokio::test(flavor = "multi_thread")]
async fn child_spills_then_hangs() {
    let Ok(path) = std::env::var(CHILD) else {
        return;
    };
    let config: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let store = local_store(Path::new(config["store"].as_str().unwrap()));
    let envelope = TaskEnvelopeV3::from_json(config["envelope"].as_str().unwrap()).unwrap();
    let _ = axon_sort_task::execute_run_partition(
        &envelope,
        store.as_ref(),
        &OutputRootV3::parse(ROOT).unwrap(),
        &axon_scan_leaf::ManualClock::new(1),
        SortOptions {
            scratch_root: Some(PathBuf::from(config["scratch"].as_str().unwrap())),
            fault: Some(SortFault::HangAfterOutputBatches(0)),
            ..SortOptions::default()
        },
    )
    .await;
    panic!("the child must be killed while it hangs");
}

/// The scratch directories under `root`.
fn scratch_dirs(root: &Path) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(root)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(SCRATCH_PREFIX))
        })
        .collect();
    dirs.sort();
    dirs
}

/// Whether `dir` holds at least one spill file (in DataFusion's own directory inside it).
fn spilling(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|entries| {
        entries.filter_map(Result::ok).any(|e| {
            e.file_type().is_ok_and(|t| t.is_dir())
                && std::fs::read_dir(e.path()).is_ok_and(|mut files| files.next().is_some())
        })
    })
}

/// Spawning a child copies this process's descriptors into it until it executes its image, so
/// for that moment the child also holds every scratch lock a test here has open: a lock a test
/// has just released can still read as held (by "another reclaimer"). A spawn takes this
/// exclusively; a test that releases a lock and then needs it to read free takes it shared.
static SPAWNS: RwLock<()> = RwLock::new(());

fn spawn(command: &mut std::process::Command) -> std::process::Child {
    let _spawning = SPAWNS.write().unwrap_or_else(PoisonError::into_inner);
    command.spawn().unwrap()
}

/// Spawns the child on `envelope`, waits until its scratch directory (with its owner marker)
/// holds spill files, SIGKILLs it and reaps it. Returns its directory and process id.
fn spill_and_kill(
    store_dir: &Path,
    scratch: &Path,
    envelope: &TaskEnvelopeV3,
    work: &Path,
) -> (PathBuf, u32) {
    let before = scratch_dirs(scratch);
    let config = work.join(format!("child-{}.json", before.len()));
    std::fs::write(
        &config,
        serde_json::json!({
            "store": store_dir.display().to_string(),
            "scratch": scratch.display().to_string(),
            "envelope": serde_json::to_string(envelope).unwrap(),
        })
        .to_string(),
    )
    .unwrap();
    let mut child = spawn(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["child_spills_then_hangs", "--exact", "--nocapture"])
            .env(CHILD, &config)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit()),
    );
    let pid = child.id();
    let started = Instant::now();
    let dir = loop {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("the child exited before it was killed: {status}");
        }
        let found = scratch_dirs(scratch).into_iter().find(|d| {
            !before.contains(d)
                && ScratchOwner::read_from(d).is_some_and(|o| o.pid == pid)
                && spilling(d)
        });
        if let Some(dir) = found {
            break dir;
        }
        assert!(
            started.elapsed() < Duration::from_secs(180),
            "the child never spilled"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    // A hard kill: SIGKILL, no cleanup runs.
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(
        dir.join(OWNER_FILE).exists() && spilling(&dir),
        "the spill is left behind"
    );
    (dir, pid)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_spill_is_reclaimed_by_a_retry_and_at_startup() {
    let work = tempfile::tempdir().unwrap();
    let store_dir = work.path().join("store");
    let scratch = work.path().join("scratch");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::create_dir_all(&scratch).unwrap();
    let env = Env::new("reclaim").await;
    let input = exchange(fields(), "id", 1);
    let parts: Vec<Part> = (0..40)
        .map(|p| exchange_part(&input, 0, rows(p * 1000, 1000)))
        .collect();
    let seal = env.seal_exchange(&input, vec![("t0".into(), parts)]).await;
    let first = env
        .sort_envelope(
            &input,
            &seal,
            &["t0"],
            &run(),
            None,
            limits(64 << 10, 8 << 20),
        )
        .await;
    // The child reads the sealed input from a local copy of the store (it only reads its input
    // and would write create-only parts).
    let local = local_store(&store_dir);
    for object in env.store.list("run/").await.unwrap() {
        let stored = env.store.get(&object.key, 1 << 30).await.unwrap().unwrap();
        local
            .put_if_absent(&object.key, stored.bytes)
            .await
            .unwrap();
    }
    // Attempt 1 (fence 1) is killed mid-spill.
    let (killed, killed_pid) = spill_and_kill(&store_dir, &scratch, &first, work.path());
    assert_eq!(ScratchOwner::read_from(&killed).unwrap().fence, 1);
    // A concurrent live attempt: this task at fence 2 (another invocation), owned by this live
    // process, with a file of its own.
    let mut retry = first.clone();
    retry.identity.fence = 2;
    let mut concurrent = retry.identity.clone();
    concurrent.invocation_id = "i2".into();
    let live = axon_sort_task::scratch::create(&scratch, &concurrent).unwrap();
    std::fs::write(live.dir.path().join("spill.arrows"), vec![7u8; 4096]).unwrap();
    // The retry (fence 2) removes the killed fence-1 directory before it runs, and succeeds.
    let (result, metrics) = run_with(
        &env.store,
        &retry,
        SortOptions {
            scratch_root: Some(scratch.clone()),
            ..SortOptions::default()
        },
    )
    .await;
    assert_eq!(result.unwrap(), 40_000);
    assert!(metrics.spill_count > 0);
    assert!(
        !killed.exists(),
        "the retry reclaimed the killed attempt's directory"
    );
    assert!(
        live.dir.path().join("spill.arrows").exists(),
        "the live attempt's directory is untouched"
    );
    // Another attempt killed mid-spill (its owner process gone): the startup sweep reclaims
    // it, and leaves the live attempt's directory alone.
    let (abandoned, pid) = spill_and_kill(&store_dir, &scratch, &first, work.path());
    assert_ne!(pid, killed_pid);
    let report = sweep_abandoned_scratch(&scratch).unwrap();
    assert_eq!(report.removed, vec![abandoned.clone()]);
    assert!(!abandoned.exists());
    assert_eq!(report.live, 1);
    assert!(live.dir.path().join("spill.arrows").exists());
    assert_eq!(scratch_dirs(&scratch), vec![live.dir.path().to_path_buf()]);
}

/// A lower-fence directory of the task that cannot be removed still counts against the retry's
/// scratch quota: a retry whose quota it exhausts is a typed `LimitExceeded`.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_unremovable_leftover_counts_against_the_quota() {
    use std::os::unix::fs::PermissionsExt;
    let scratch = tempfile::tempdir().unwrap();
    let env = Env::new("leftover").await;
    let input = exchange(fields(), "id", 1);
    let seal = env
        .seal_exchange(
            &input,
            vec![("t0".into(), vec![exchange_part(&input, 0, rows(0, 100))])],
        )
        .await;
    let retry = {
        let mut envelope = env
            .sort_envelope(
                &input,
                &seal,
                &["t0"],
                &run(),
                None,
                SortLimitsV3 {
                    max_scratch_bytes: 32 << 10,
                    ..limits(1 << 20, 8 << 20)
                },
            )
            .await;
        envelope.identity.fence = 2;
        envelope
    };
    let mut old = retry.identity.clone();
    old.fence = 1;
    let leftover = scratch.path().join(format!("{SCRATCH_PREFIX}leftover"));
    let locked = leftover.join("datafusion-x");
    std::fs::create_dir_all(&locked).unwrap();
    ScratchOwner::current(&old).write_to(&leftover).unwrap();
    std::fs::write(locked.join("spill"), vec![1u8; 64 << 10]).unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();
    let (result, _) = run_with(
        &env.store,
        &retry,
        SortOptions {
            scratch_root: Some(scratch.path().to_path_buf()),
            ..SortOptions::default()
        },
    )
    .await;
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    let (kind, message) = result.unwrap_err();
    assert_eq!(kind, LeafErrorKindV1::LimitExceeded, "{message}");
    assert!(message.contains("scratch quota"), "{message}");
    assert!(leftover.exists(), "it could not be removed");
}

/// The second child: holds a live scratch directory (its lock held for its whole life) for the
/// identity it is given, with its marker's process id rewritten to the one it is given (two
/// containers both running as PID 1 would share it), reports the directory, then on a signal
/// file sweeps the shared root and reports what it removed, and waits to be killed. A no-op
/// unless the parent set [`HOLDER`].
const HOLDER: &str = "AXON_SORT_SCRATCH_HOLDER";

#[test]
fn child_holds_scratch() {
    let Ok(path) = std::env::var(HOLDER) else {
        return;
    };
    let config: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let root = PathBuf::from(config["root"].as_str().unwrap());
    let work = PathBuf::from(config["work"].as_str().unwrap());
    let identity = identity(
        config["task"].as_str().unwrap(),
        config["fence"].as_u64().unwrap(),
    );
    let held = axon_sort_task::scratch::create(&root, &identity).unwrap();
    std::fs::write(held.dir.path().join("spill.arrows"), vec![3u8; 8192]).unwrap();
    ScratchOwner {
        pid: u32::try_from(config["marker_pid"].as_u64().unwrap()).unwrap(),
        instance: "container-b".into(),
        ..ScratchOwner::current(&identity)
    }
    .write_to(held.dir.path())
    .unwrap();
    std::fs::write(work.join("ready"), held.dir.path().display().to_string()).unwrap();
    while !work.join("go").exists() {
        std::thread::sleep(Duration::from_millis(10));
    }
    let report = sweep_abandoned_scratch(&root).unwrap();
    let removed: Vec<String> = report
        .removed
        .iter()
        .map(|p| p.display().to_string())
        .collect();
    // Written beside, then renamed: the parent reads all of it or none.
    std::fs::write(work.join("swept.partial"), removed.join("\n")).unwrap();
    std::fs::rename(work.join("swept.partial"), work.join("swept")).unwrap();
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Waits for `path` (written by the child) and returns its text.
fn wait_for(path: &Path, child: &mut std::process::Child) -> String {
    let started = Instant::now();
    loop {
        if let Ok(text) = std::fs::read_to_string(path) {
            if path.file_name().is_some_and(|n| n == "swept") || !text.is_empty() {
                return text;
            }
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("the child exited: {status}");
        }
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "{}",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn identity(task: &str, fence: u64) -> TaskIdentityV3 {
    TaskIdentityV3 {
        execution_id: "shared".into(),
        plan_digest: "0".repeat(64),
        stage_id: "sort".into(),
        task_id: task.into(),
        fence,
        invocation_id: "i".into(),
    }
}

/// P2: liveness is the lock, never the process id. Two executors share one scratch root and
/// their markers carry the *same* process id (the parent's marker says the child's pid and the
/// child's says the parent's, as PID 1 in two containers would): neither's sweep removes the
/// other's live directory. A higher-fence retry while the lower-fence attempt is alive leaves
/// its directory (counted against the retry's quota). Once the child is SIGKILLed its lock is
/// gone, and its directory is reclaimed. On 3cbb0ac the sweep removed a live directory whose
/// marker carried its own pid under another instance, and a retry removed every lower fence.
#[test]
fn live_attempts_keep_their_directories_whatever_their_markers_say() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("scratch");
    std::fs::create_dir_all(&root).unwrap();
    // The parent's live attempt.
    let mine = axon_sort_task::scratch::create(&root, &identity("parent-task", 1)).unwrap();
    let config = work.path().join("holder.json");
    std::fs::write(
        &config,
        serde_json::json!({
            "root": root.display().to_string(),
            "work": work.path().display().to_string(),
            "task": "t",
            "fence": 1,
            "marker_pid": std::process::id(),
        })
        .to_string(),
    )
    .unwrap();
    let mut child = spawn(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["child_holds_scratch", "--exact", "--nocapture"])
            .env(HOLDER, &config)
            .stdout(std::process::Stdio::null()),
    );
    let theirs = PathBuf::from(wait_for(&work.path().join("ready"), &mut child));
    // The parent's marker now carries the child's process id under another instance.
    ScratchOwner {
        pid: child.id(),
        instance: "container-a".into(),
        ..ScratchOwner::current(&identity("parent-task", 1))
    }
    .write_to(mine.dir.path())
    .unwrap();
    // The parent's sweep: the child's directory claims the parent's pid, but its lock is held.
    let report = sweep_abandoned_scratch(&root).unwrap();
    assert!(report.removed.is_empty(), "{report:?}");
    assert!(theirs.join("spill.arrows").exists());
    // The child's sweep: the parent's directory claims the child's pid, its lock is held.
    std::fs::write(work.path().join("go"), "").unwrap();
    let swept = wait_for(&work.path().join("swept"), &mut child);
    assert!(swept.is_empty(), "the child removed {swept}");
    assert!(mine
        .dir
        .path()
        .join(axon_sort_task::scratch::LOCK_FILE)
        .exists());
    // A higher-fence retry of the child's task while it lives: its directory stays and counts.
    let retry = axon_sort_task::scratch::create(&root, &identity("t", 2)).unwrap();
    assert!(
        theirs.join("spill.arrows").exists(),
        "a live lower fence is not removed"
    );
    assert!(retry.leftover_bytes >= 8192, "{}", retry.leftover_bytes);
    drop(retry);
    // Killed: the kernel releases its lock, and the next retry reclaims its directory.
    child.kill().unwrap();
    child.wait().unwrap();
    let retry = axon_sort_task::scratch::create(&root, &identity("t", 3)).unwrap();
    assert!(
        !theirs.exists(),
        "the dead attempt's directory is reclaimed"
    );
    assert_eq!(retry.leftover_bytes, 0);
    assert!(mine.dir.path().exists());
}

/// P2, Q2: nothing is followed through a symbolic link. A marker that is a link to a file
/// outside the root (claiming a lower fence of this task) is not read: its directory (its lock
/// free, so dead) is reclaimed, the link removed itself, its target untouched. A lock file that
/// is a link is not opened: left alone. An entry that is a link to a directory outside the root
/// is never a candidate: the outside directory is untouched.
#[cfg(unix)]
#[test]
fn symbolic_links_are_never_followed() {
    use std::os::unix::fs::symlink;
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("scratch");
    let outside = work.path().join("outside");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    // An outside marker claiming fence 1 of task "t", and an outside lock file.
    ScratchOwner::current(&identity("t", 1))
        .write_to(&outside)
        .unwrap();
    std::fs::write(outside.join(axon_sort_task::scratch::LOCK_FILE), "").unwrap();
    std::fs::write(outside.join("precious"), vec![9u8; 1024]).unwrap();
    // A directory whose marker is a link outside.
    let linked_marker = root.join(format!("{SCRATCH_PREFIX}marker-link"));
    std::fs::create_dir_all(&linked_marker).unwrap();
    std::fs::write(linked_marker.join(axon_sort_task::scratch::LOCK_FILE), "").unwrap();
    symlink(outside.join(OWNER_FILE), linked_marker.join(OWNER_FILE)).unwrap();
    // A directory with a real marker whose lock file is a link outside.
    let linked_lock = root.join(format!("{SCRATCH_PREFIX}lock-link"));
    std::fs::create_dir_all(&linked_lock).unwrap();
    ScratchOwner::current(&identity("t", 1))
        .write_to(&linked_lock)
        .unwrap();
    symlink(
        outside.join(axon_sort_task::scratch::LOCK_FILE),
        linked_lock.join(axon_sort_task::scratch::LOCK_FILE),
    )
    .unwrap();
    // An entry that is a link to the outside directory.
    let linked_entry = root.join(format!("{SCRATCH_PREFIX}entry-link"));
    symlink(&outside, &linked_entry).unwrap();
    // A retry of "t" at fence 2 and a startup sweep follow none of them.
    let retry = axon_sort_task::scratch::create(&root, &identity("t", 2)).unwrap();
    let report = sweep_abandoned_scratch(&root).unwrap();
    assert!(
        !linked_marker.exists(),
        "a dead directory whose marker is a link is reclaimed (the link, not its target)"
    );
    assert!(linked_lock.exists(), "a linked lock file is not opened");
    assert!(std::fs::symlink_metadata(&linked_entry).is_ok());
    assert!(outside.join("precious").exists());
    assert!(outside.join(OWNER_FILE).exists() && outside.join(LOCK_FILE).exists());
    assert_eq!(
        ScratchOwner::read_from(&outside),
        Some(ScratchOwner::current(&identity("t", 1))),
        "the linked marker's target is unchanged"
    );
    assert!(
        !report.removed.iter().any(|p| p == &linked_lock),
        "{report:?}"
    );
    assert_eq!(retry.leftover_unknown, None);
    drop(retry);
}

/// Q2: a directory is never visible unlocked. An attempt paused after creating its (staging)
/// directory and before taking its lock: neither a startup sweep nor a retry of another task
/// removes it, or counts it; resumed, the attempt locks it, marks it and renames it to its
/// final name, and a sweep still leaves it alone. bfb9312 created the directory under its final
/// name before its lock, and a reclaimer could judge it by age alone.
#[test]
fn a_starting_attempt_is_never_reclaimed() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("scratch");
    std::fs::create_dir_all(&root).unwrap();
    let (paused_tx, paused_rx) = std::sync::mpsc::channel::<PathBuf>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    std::thread::scope(|scope| {
        let root_dir = root.as_path();
        let starting = scope.spawn(move || {
            let starting = identity("starting", 1);
            let budget = axon_sort_task::scratch::DEFAULT_LISTING_BYTES;
            axon_sort_task::scratch::create_pausing(root_dir, &starting, budget, &|dir| {
                paused_tx.send(dir.to_path_buf()).unwrap();
                go_rx.recv().unwrap();
            })
        });
        let staging = paused_rx.recv().unwrap();
        assert!(staging.is_dir());
        assert!(!staging.join(LOCK_FILE).exists(), "paused before its lock");
        let report = sweep_abandoned_scratch(&root).unwrap();
        assert!(report.removed.is_empty(), "{report:?}");
        let other = axon_sort_task::scratch::create(&root, &identity("other", 2)).unwrap();
        assert_eq!(other.leftover_bytes, 0);
        assert_eq!(other.leftover_unknown, None);
        assert!(
            staging.is_dir(),
            "the starting attempt's directory survives"
        );
        drop(other);
        go_tx.send(()).unwrap();
        let held = starting.join().unwrap().unwrap();
        assert!(!staging.exists(), "renamed to its final name");
        assert!(held
            .dir
            .path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with(SCRATCH_PREFIX));
        assert!(held.dir.path().join(LOCK_FILE).exists());
        let report = sweep_abandoned_scratch(&root).unwrap();
        assert!(report.removed.is_empty(), "{report:?}");
        assert!(held.dir.path().exists());
        held.dir.close().unwrap();
    });
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
}

/// Q2: removal is confined to the inode that was claimed. A dead attempt's directory is claimed
/// (its lock taken), then, before the reclaimer renames it away, it is moved aside and a
/// replacement is created at the same name: the reclaimer renames the replacement, sees it is
/// not what it claimed, renames it back, and removes nothing. The replacement survives, at its
/// name, untouched. bfb9312 removed whatever was at the name (`remove_dir_all(path)`).
#[cfg(unix)]
#[test]
fn a_replacement_at_the_claimed_name_survives() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("scratch");
    std::fs::create_dir_all(&root).unwrap();
    let dead = root.join(format!("{SCRATCH_PREFIX}dead"));
    std::fs::create_dir_all(dead.join("datafusion-x")).unwrap();
    std::fs::write(dead.join("datafusion-x").join("spill"), vec![1u8; 4096]).unwrap();
    std::fs::write(dead.join(LOCK_FILE), "").unwrap();
    ScratchOwner::current(&identity("t", 1))
        .write_to(&dead)
        .unwrap();
    let aside = work.path().join("moved-aside");
    let report = axon_sort_task::scratch::sweep_abandoned_pausing(&root, &|claimed| {
        assert_eq!(claimed, dead.as_path());
        std::fs::rename(&dead, &aside).unwrap();
        std::fs::create_dir(&dead).unwrap();
        std::fs::write(dead.join("precious"), b"a replacement").unwrap();
    })
    .unwrap();
    assert!(report.removed.is_empty(), "{report:?}");
    assert_eq!(report.live, 1, "{report:?}");
    assert_eq!(
        std::fs::read(dead.join("precious")).unwrap(),
        b"a replacement",
        "the replacement survives at its name"
    );
    assert!(aside.join("datafusion-x").join("spill").exists());
    assert_eq!(
        std::fs::read_dir(&root).unwrap().count(),
        1,
        "nothing else under the root"
    );
}

/// Q3: a directory whose identity cannot be read (no marker), whose lock is free but whose tree
/// cannot be removed (an unreadable subtree), blocks the scratch quota of every task under that
/// root until it is removed: a typed refusal (`leftover_unknown`), however many attempts ask.
/// bfb9312 skipped every directory without a readable marker.
#[cfg(unix)]
#[test]
fn an_unidentified_leftover_blocks_the_scratch_root() {
    use std::os::unix::fs::PermissionsExt;
    // Each attempt's reclaimer locks and releases the leftover's lock, which the next attempt
    // must find free (else it skips the leftover as another reclaimer's): no spawn meanwhile.
    let _no_spawns = SPAWNS.read().unwrap_or_else(PoisonError::into_inner);
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("scratch");
    let nameless = root.join(format!("{SCRATCH_PREFIX}nameless"));
    let hidden = nameless.join("datafusion-a");
    std::fs::create_dir_all(&hidden).unwrap();
    std::fs::write(hidden.join("spill"), vec![1u8; 4096]).unwrap();
    std::fs::write(nameless.join(LOCK_FILE), "").unwrap();
    std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o000)).unwrap();
    let attempts: Vec<_> = [("a", 1), ("b", 5), ("a", 2)]
        .into_iter()
        .map(|(task, fence)| axon_sort_task::scratch::create(&root, &identity(task, fence)))
        .collect();
    let remaining: Vec<PathBuf> = std::fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.join("datafusion-a").exists())
        .collect();
    for dir in &remaining {
        std::fs::set_permissions(
            dir.join("datafusion-a"),
            std::fs::Permissions::from_mode(0o700),
        )
        .unwrap();
    }
    for attempt in attempts {
        let attempt = attempt.unwrap();
        assert!(
            attempt.leftover_unknown.is_some(),
            "refused while it remains: {attempt:?}"
        );
        assert_eq!(attempt.leftover_bytes, u64::MAX);
    }
    assert_eq!(remaining.len(), 1, "it remains: {remaining:?}");
    // Readable again: the next attempt reclaims it and is granted its quota.
    let next = axon_sort_task::scratch::create(&root, &identity("c", 1)).unwrap();
    assert_eq!(next.leftover_unknown, None);
    assert_eq!(next.leftover_bytes, 0);
    assert!(!remaining[0].exists());
}

/// S3: a directory its own attempt is removing never refuses another attempt its quota. A
/// scanner that opened it under its final name, then inspects it after its marker is gone and
/// while its lock is still held (between the two identity unlinks), finds the name no longer
/// binds what it opened (the attempt moved it to a reclaim name first), lists the root again and
/// skips it there (a held reclaim directory): no refusal.
#[cfg(unix)]
#[test]
fn a_directory_being_removed_never_refuses_a_scanner_its_quota() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Barrier;
    let _no_spawns = SPAWNS.read().unwrap_or_else(PoisonError::into_inner);
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("scratch");
    let leaving = axon_sort_task::scratch::create(&root, &identity("a", 1))
        .unwrap()
        .dir;
    let leaving_at = leaving.path().to_path_buf();
    let (opened, inspect) = (Barrier::new(2), Barrier::new(2));
    let (between, finish) = (Barrier::new(2), Barrier::new(2));
    let first = AtomicBool::new(true);
    let (scanned, closed) = std::thread::scope(|s| {
        let scanner = s.spawn(|| {
            axon_sort_task::scratch::create_scan_pausing(
                &root,
                &identity("b", 5),
                axon_sort_task::scratch::DEFAULT_LISTING_BYTES,
                &|at| {
                    if at == leaving_at && first.swap(false, Ordering::SeqCst) {
                        opened.wait();
                        inspect.wait();
                    }
                },
            )
        });
        // The scanner holds the directory open under its final name.
        opened.wait();
        let (between, finish) = (&between, &finish);
        let cleanup = s.spawn(move || {
            leaving.close_pausing(&|_| {
                between.wait();
                finish.wait();
            })
        });
        // Its marker is gone; its lock is still held. The scanner inspects it now.
        between.wait();
        inspect.wait();
        let scanned = scanner.join().unwrap();
        finish.wait();
        (scanned, cleanup.join().unwrap())
    });
    closed.unwrap();
    let scanned = scanned.unwrap();
    assert_eq!(scanned.leftover_unknown, None, "refused: {scanned:?}");
    assert_eq!(scanned.leftover_bytes, 0);
    let ours = scanned.dir.path().to_path_buf();
    let left: Vec<PathBuf> = std::fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(left, vec![ours], "only the scanner's own directory remains");
}

/// S3, Q3: the scanner's second look never lets a genuine unidentified leftover through. A
/// scanner opens the leftover under its final name; meanwhile another attempt reclaims it (moving
/// it to a reclaim name), cannot remove it, and is refused. The first scanner, finding the name
/// moved, lists the root again and still refuses its quota for the leftover where it is now.
#[cfg(unix)]
#[test]
fn a_genuine_leftover_moved_while_a_scanner_looks_still_refuses_its_quota() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Barrier;
    let _no_spawns = SPAWNS.read().unwrap_or_else(PoisonError::into_inner);
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("scratch");
    let nameless = root.join(format!("{SCRATCH_PREFIX}nameless"));
    let hidden = nameless.join("datafusion-a");
    std::fs::create_dir_all(&hidden).unwrap();
    std::fs::write(hidden.join("spill"), vec![1u8; 4096]).unwrap();
    std::fs::write(nameless.join(LOCK_FILE), "").unwrap();
    std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o000)).unwrap();
    let (opened, inspect) = (Barrier::new(2), Barrier::new(2));
    let first = AtomicBool::new(true);
    let (scanned, other) = std::thread::scope(|s| {
        let scanner = s.spawn(|| {
            axon_sort_task::scratch::create_scan_pausing(
                &root,
                &identity("a", 1),
                axon_sort_task::scratch::DEFAULT_LISTING_BYTES,
                &|at| {
                    if at == nameless && first.swap(false, Ordering::SeqCst) {
                        opened.wait();
                        inspect.wait();
                    }
                },
            )
        });
        opened.wait();
        let other = axon_sort_task::scratch::create(&root, &identity("b", 5)).unwrap();
        inspect.wait();
        (scanner.join().unwrap(), other)
    });
    let scanned = scanned.unwrap();
    assert!(!nameless.exists(), "the other attempt moved it");
    assert!(other.leftover_unknown.is_some(), "{other:?}");
    assert!(
        scanned.leftover_unknown.is_some(),
        "refused while it remains, wherever it moved: {scanned:?}"
    );
    assert_eq!(scanned.leftover_bytes, u64::MAX);
    // Readable again (for the temporary directory's removal).
    for dir in std::fs::read_dir(&root).unwrap() {
        let below = dir.unwrap().path().join("datafusion-a");
        if below.exists() {
            std::fs::set_permissions(&below, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
}

/// P3, Q3: a lower-fence leftover whose size cannot be established (an unreadable spill
/// subtree) is not counted as empty, and its identity survives the failed cleanup (its marker
/// and lock are removed last, after the rest of its tree): **two retries in a row** (fences 2
/// and 3) are both refused their quota (typed `LimitExceeded`), and the directory still carries
/// its marker. bfb9312's cleanup (`remove_dir_all`) could delete the marker before failing on
/// the subtree, so the second retry no longer recognized the leftover and got its full quota.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_leftover_fails_the_quota_closed() {
    use std::os::unix::fs::PermissionsExt;
    let scratch = tempfile::tempdir().unwrap();
    let env = Env::new("unreadable").await;
    let input = exchange(fields(), "id", 1);
    let seal = env
        .seal_exchange(
            &input,
            vec![("t0".into(), vec![exchange_part(&input, 0, rows(0, 100))])],
        )
        .await;
    let envelope = env
        .sort_envelope(
            &input,
            &seal,
            &["t0"],
            &run(),
            None,
            limits(1 << 20, 8 << 20),
        )
        .await;
    let mut old = envelope.identity.clone();
    old.fence = 1;
    // An abandoned fence-1 directory (its lock file free) with an unreadable subtree: it can
    // neither be removed nor measured. Named so that a cleanup in directory order meets the
    // marker before the subtree on APFS (directory order is filesystem-specific): one that does
    // not remove the marker last loses the leftover's identity.
    let leftover = scratch.path().join(format!("{SCRATCH_PREFIX}unreadable"));
    let hidden = leftover.join("datafusion-a");
    std::fs::create_dir_all(&hidden).unwrap();
    std::fs::write(leftover.join(axon_sort_task::scratch::LOCK_FILE), "").unwrap();
    ScratchOwner::current(&old).write_to(&leftover).unwrap();
    for name in ["0-spill", "z-spill"] {
        std::fs::write(leftover.join(name), vec![2u8; 1024]).unwrap();
    }
    std::fs::write(hidden.join("spill"), vec![1u8; 64 << 10]).unwrap();
    std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o000)).unwrap();
    let mut outcomes = Vec::new();
    for fence in [2, 3] {
        let mut retry = envelope.clone();
        retry.identity.fence = fence;
        let (result, _) = run_with(
            &env.store,
            &retry,
            SortOptions {
                scratch_root: Some(scratch.path().to_path_buf()),
                ..SortOptions::default()
            },
        )
        .await;
        outcomes.push((fence, result));
    }
    // The identity of what remains: every directory left still has its marker.
    let remaining: Vec<PathBuf> = std::fs::read_dir(scratch.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    let marked = remaining
        .iter()
        .filter(|d| d.join(OWNER_FILE).exists())
        .count();
    std::fs::set_permissions(
        remaining
            .iter()
            .map(|d| d.join("datafusion-a"))
            .find(|d| d.exists())
            .unwrap_or(hidden),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    for (fence, result) in outcomes {
        let (kind, message) = result.expect_err("refused its quota");
        assert_eq!(
            kind,
            LeafErrorKindV1::LimitExceeded,
            "fence {fence}: {message}"
        );
        assert!(
            message.contains("cannot be established"),
            "fence {fence}: {message}"
        );
    }
    assert_eq!(remaining.len(), 1, "{remaining:?}");
    assert_eq!(marked, 1, "the leftover keeps its identity: {remaining:?}");
}

/// FU1: a final or reclaim directory that exists but cannot be opened (permission denied) is
/// neither a symbolic link nor gone: its owner and size cannot be established, so it blocks
/// every attempt's quota (`leftover_unknown`, as Q3) and a sweep reports it as failed. An
/// inaccessible staging directory blocks as well: its contents cannot be checked, so there is no
/// positive evidence that it is empty (a staging name alone is not evidence). Once it can be
/// opened again and holds nothing (no lock file, no payload) it no longer blocks.
#[cfg(unix)]
#[test]
fn an_inaccessible_scratch_dir_blocks_the_quota() {
    use std::os::unix::fs::PermissionsExt;
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("scratch");
    std::fs::create_dir_all(&root).unwrap();
    let staging = root.join(format!("{}closed", axon_sort_task::scratch::STAGING_PREFIX));
    std::fs::create_dir(&staging).unwrap();
    std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o000)).unwrap();
    let refused = axon_sort_task::scratch::create(&root, &identity("a", 1)).unwrap();
    let why = refused.leftover_unknown.clone().expect("blocked");
    assert!(why.contains("cannot be opened"), "{why}");
    assert_eq!(refused.leftover_bytes, u64::MAX);
    drop(refused);
    std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o700)).unwrap();
    let granted = axon_sort_task::scratch::create(&root, &identity("a", 1)).unwrap();
    assert_eq!(
        granted.leftover_unknown, None,
        "an openable, empty staging directory does not block"
    );
    drop(granted);
    for prefix in [SCRATCH_PREFIX, axon_sort_task::scratch::RECLAIM_PREFIX] {
        let closed = root.join(format!("{prefix}closed"));
        std::fs::create_dir(&closed).unwrap();
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
        let refused = axon_sort_task::scratch::create(&root, &identity("b", 2));
        let report = sweep_abandoned_scratch(&root);
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o700)).unwrap();
        let refused = refused.unwrap();
        let unknown = refused.leftover_unknown.clone().expect("blocked");
        assert!(unknown.contains("cannot be opened"), "{unknown}");
        assert_eq!(refused.leftover_bytes, u64::MAX);
        drop(refused);
        let report = report.unwrap();
        assert!(
            report
                .failed
                .iter()
                .any(|(p, why)| p == &closed && why.contains("cannot be opened")),
            "{report:?}"
        );
        // Accessible again (empty, no lock file): it no longer blocks.
        let granted = axon_sort_task::scratch::create(&root, &identity("b", 3)).unwrap();
        assert_eq!(granted.leftover_unknown, None);
        drop(granted);
        std::fs::remove_dir(&closed).unwrap();
    }
    std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o700)).unwrap();
}
