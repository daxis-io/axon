//! Scratch reclaim after a hard kill (O2). A child process (this test binary re-executed) runs a
//! spilling sort and is SIGKILLed while its spill files are on disk, leaving its owned scratch
//! directory behind. A retry of the task at a higher fence removes it before it runs; the
//! executor-startup sweep removes the directory of another killed attempt (its owner process is
//! gone); a concurrent live attempt's directory (this task at the retry's fence, owned by this
//! live process) is untouched by both. A lower-fence directory that cannot be removed counts
//! against the retry's scratch quota.
mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Float64Array, Int64Array, RecordBatch};
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_leaf::export::run_schema;
use axon_scan_task::v3::*;
use axon_scan_task::LeafErrorKindV1;
use axon_sort_task::scratch::{OWNER_FILE, SCRATCH_PREFIX};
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
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["child_spills_then_hangs", "--exact", "--nocapture"])
        .env(CHILD, &config)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::inherit())
        .spawn()
        .unwrap();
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
    let live = tempfile::Builder::new()
        .prefix(SCRATCH_PREFIX)
        .tempdir_in(&scratch)
        .unwrap();
    ScratchOwner::current(&concurrent)
        .write_to(live.path())
        .unwrap();
    std::fs::write(live.path().join("spill.arrows"), vec![7u8; 4096]).unwrap();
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
        live.path().join("spill.arrows").exists(),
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
    assert!(live.path().join("spill.arrows").exists());
    assert_eq!(scratch_dirs(&scratch), vec![live.path().to_path_buf()]);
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
