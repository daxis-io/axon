//! Per-task scratch (spill) directories that can be reclaimed after a hard kill, and never while
//! their attempt lives.
//!
//! Every invocation spills into a fresh directory `axon-sort-*` directly under its scratch root.
//! **Liveness is an OS advisory lock**: the attempt creates `axon.lock` in its directory and
//! holds an exclusive `flock` on it for its whole lifetime; the kernel releases it when the
//! process dies, however it dies. Only then does it write its owner marker ([`ScratchOwner`]:
//! process id, a random instance id, execution, stage, task and fence), so a directory with a
//! marker has had its lock taken. Markers are informational (they select which directories a
//! retry looks at and help an operator); process ids decide nothing, so two executors sharing a
//! scratch root with the same process id (PID 1 in two containers) cannot mistake each other's
//! live directories for abandoned ones.
//!
//! A directory is **reclaimed** only by a reclaimer that acquires its lock without blocking
//! (no live attempt holds it) and removes it while holding the lock:
//!
//! - **Before a higher-fence retry**, an invocation reclaims its own task's lower-fence
//!   directories (the protocol never accepts a lower fence again). A lower-fence attempt that is
//!   still alive keeps its directory, which counts against the retry's scratch quota, as does a
//!   directory that cannot be removed. When a leftover's size cannot be established (an
//!   unreadable subtree), the retry is refused (fail closed) rather than counting it as empty.
//! - **At executor startup** ([`sweep_abandoned`]) every unlocked directory is reclaimed.
//!
//! A directory without a marker (or without its lock file) has not finished starting, or its
//! attempt died while starting; it is reclaimed only once it is older than [`MARKERLESS_GRACE`].
//! Nothing is followed through a symbolic link: entries are classified without following them
//! (only real directories directly under the root are candidates), and the marker and lock file
//! are opened with `O_NOFOLLOW`, so a link cannot point a reclaimer outside the root; a lock file
//! that cannot be opened that way leaves its directory alone.
use std::fs::File;
use std::hash::{BuildHasher, Hasher};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use axon_scan_task::v3::TaskIdentityV3;

/// The name prefix of every per-task scratch directory.
pub const SCRATCH_PREFIX: &str = "axon-sort-";
/// The owner marker inside each directory.
pub const OWNER_FILE: &str = "axon-owner.json";
/// The lock file inside each directory: its attempt holds an exclusive `flock` on it.
pub const LOCK_FILE: &str = "axon.lock";
/// A directory without a marker or lock file is abandoned once it is this old.
pub const MARKERLESS_GRACE: Duration = Duration::from_secs(60);

/// This process instance: its process id and a random id drawn once (informational).
pub fn instance_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| {
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u32(std::process::id());
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        hasher.write_u128(nanos);
        format!("{}-{:016x}", std::process::id(), hasher.finish())
    })
}

/// Opens `path` for reading and writing without following a symbolic link in its last
/// component (`O_NOFOLLOW`); `create` makes a new file (never an existing one).
fn open_no_follow(path: &Path, create: bool) -> std::io::Result<File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true);
    if create {
        options.create_new(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    options.open(path)
}

/// Takes an exclusive `flock` on `file` without blocking: `Ok(true)` when taken, `Ok(false)`
/// when another open file description holds it.
#[cfg(unix)]
fn try_lock(file: &File) -> std::io::Result<bool> {
    use std::os::unix::io::AsRawFd;
    // SAFETY: flock on a file descriptor this `File` owns for the call's duration.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(true);
    }
    let e = std::io::Error::last_os_error();
    if e.raw_os_error() == Some(libc::EWOULDBLOCK) {
        Ok(false)
    } else {
        Err(e)
    }
}

/// Without advisory locks no directory can be proven unused: nothing is ever reclaimed.
#[cfg(not(unix))]
fn try_lock(_file: &File) -> std::io::Result<bool> {
    Ok(false)
}

/// Who owns a scratch directory (informational: liveness is the lock).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchOwner {
    pub pid: u32,
    pub instance: String,
    pub execution_id: String,
    pub stage_id: String,
    pub task_id: String,
    pub fence: u64,
}

impl ScratchOwner {
    /// This process instance running `identity`.
    pub fn current(identity: &TaskIdentityV3) -> Self {
        Self {
            pid: std::process::id(),
            instance: instance_id().into(),
            execution_id: identity.execution_id.clone(),
            stage_id: identity.stage_id.clone(),
            task_id: identity.task_id.clone(),
            fence: identity.fence,
        }
    }

    /// Writes the marker into `dir` (beside, then renamed: a reader sees all of it or none).
    pub fn write_to(&self, dir: &Path) -> std::io::Result<()> {
        use std::io::Write as _;
        let text = serde_json::json!({
            "pid": self.pid,
            "instance": self.instance,
            "execution_id": self.execution_id,
            "stage_id": self.stage_id,
            "task_id": self.task_id,
            "fence": self.fence,
        })
        .to_string();
        let partial = dir.join(format!("{OWNER_FILE}.partial"));
        let _ = std::fs::remove_file(&partial);
        let mut file = open_no_follow(&partial, true)?;
        file.write_all(text.as_bytes())?;
        drop(file);
        std::fs::rename(partial, dir.join(OWNER_FILE))
    }

    /// Reads the marker of `dir` (never through a symbolic link), if it has a readable one.
    pub fn read_from(dir: &Path) -> Option<Self> {
        use std::io::Read as _;
        let mut file = open_no_follow(&dir.join(OWNER_FILE), false).ok()?;
        let mut text = String::new();
        file.by_ref()
            .take(64 << 10)
            .read_to_string(&mut text)
            .ok()?;
        let value: serde_json::Value = serde_json::from_str(&text).ok()?;
        let string = |k: &str| value.get(k)?.as_str().map(str::to_string);
        Some(Self {
            pid: u32::try_from(value.get("pid")?.as_u64()?).ok()?,
            instance: string("instance")?,
            execution_id: string("execution_id")?,
            stage_id: string("stage_id")?,
            task_id: string("task_id")?,
            fence: value.get("fence")?.as_u64()?,
        })
    }

    fn same_task(&self, identity: &TaskIdentityV3) -> bool {
        self.execution_id == identity.execution_id
            && self.stage_id == identity.stage_id
            && self.task_id == identity.task_id
    }
}

/// The real scratch directories directly under `root` (named [`SCRATCH_PREFIX`]`*`; a symbolic
/// link is never a candidate).
fn scratch_dirs(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut dirs = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        // `DirEntry::file_type` does not follow a symbolic link.
        if name.to_string_lossy().starts_with(SCRATCH_PREFIX) && entry.file_type()?.is_dir() {
            dirs.push(entry.path());
        }
    }
    Ok(dirs)
}

/// The bytes of the files below `dir` (symbolic links not followed), or an error when any part
/// of it cannot be read.
fn dir_bytes(dir: &Path) -> std::io::Result<u64> {
    let mut bytes = 0u64;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            bytes = bytes.saturating_add(dir_bytes(&entry.path())?);
        } else if kind.is_file() {
            // `DirEntry::metadata` does not follow a symbolic link.
            bytes = bytes.saturating_add(entry.metadata()?.len());
        }
    }
    Ok(bytes)
}

fn older_than_grace(dir: &Path) -> bool {
    std::fs::symlink_metadata(dir)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.elapsed().ok())
        .is_some_and(|age| age > MARKERLESS_GRACE)
}

/// What an attempt to reclaim one directory found.
#[derive(Debug)]
enum Reclaim {
    Removed,
    /// A live attempt holds its lock (or it may still be starting, or its lock file cannot be
    /// opened safely): left alone.
    Live,
    /// Unlocked, but it could not be removed.
    Failed(std::io::Error),
}

/// Reclaims `dir` only if no live attempt holds it: a directory with a marker must have its
/// lock acquired without blocking (and is removed while it is held); one without a marker or
/// lock file must be older than [`MARKERLESS_GRACE`].
fn try_reclaim(dir: &Path, marked: bool) -> Reclaim {
    let lock = match open_no_follow(&dir.join(LOCK_FILE), false) {
        Ok(lock) => Some(lock),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        // A symbolic link or an unreadable lock file: liveness cannot be established.
        Err(_) => return Reclaim::Live,
    };
    let lock = match (lock, marked) {
        (Some(lock), true) => match try_lock(&lock) {
            Ok(true) => Some(lock),
            _ => return Reclaim::Live,
        },
        // Not finished starting (no marker, or no lock file): only once it is old.
        (lock, _) => {
            if !older_than_grace(dir) {
                return Reclaim::Live;
            }
            match lock {
                Some(lock) => match try_lock(&lock) {
                    Ok(true) => Some(lock),
                    _ => return Reclaim::Live,
                },
                None => None,
            }
        }
    };
    // Removed while the lock (if any) is held: no other reclaimer or attempt can take it.
    let removed = std::fs::remove_dir_all(dir);
    drop(lock);
    match removed {
        Ok(()) => Reclaim::Removed,
        Err(e) => Reclaim::Failed(e),
    }
}

/// What [`sweep_abandoned`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    /// Abandoned directories removed.
    pub removed: Vec<PathBuf>,
    /// Directories held by a live attempt (or too recent to judge) left alone.
    pub live: usize,
    /// Abandoned directories that could not be removed.
    pub failed: Vec<(PathBuf, String)>,
}

/// Removes the scratch directories under `root` that no live attempt holds (see the module
/// docs): what an executor runs at startup.
pub fn sweep_abandoned(root: &Path) -> std::io::Result<SweepReport> {
    let mut report = SweepReport::default();
    for dir in scratch_dirs(root)? {
        let marked = ScratchOwner::read_from(&dir).is_some();
        match try_reclaim(&dir, marked) {
            Reclaim::Removed => report.removed.push(dir),
            Reclaim::Live => report.live += 1,
            Reclaim::Failed(e) => report.failed.push((dir, e.to_string())),
        }
    }
    Ok(report)
}

/// One invocation's scratch directory: removed by [`tempfile::TempDir`], its lock held by
/// `lock` until the invocation ends.
pub struct TaskScratch {
    pub dir: tempfile::TempDir,
    /// Bytes still held by this task's lower-fence directories (a live attempt's, or one that
    /// could not be removed): they count against the scratch quota.
    pub leftover_bytes: u64,
    /// A lower-fence directory whose size could not be established (it fails the quota closed).
    pub leftover_unknown: Option<String>,
    /// The attempt's exclusive lock on its directory: dropped after the directory.
    pub lock: File,
}

/// Creates (and locks) the scratch directory of `identity` under `root`, after reclaiming the
/// lower-fence directories of the same task that no live attempt holds.
pub fn create(root: &Path, identity: &TaskIdentityV3) -> std::io::Result<TaskScratch> {
    std::fs::create_dir_all(root)?;
    let mut leftover_bytes = 0u64;
    let mut leftover_unknown = None;
    for dir in scratch_dirs(root)? {
        let Some(owner) = ScratchOwner::read_from(&dir) else {
            continue;
        };
        if !owner.same_task(identity) || owner.fence >= identity.fence {
            continue;
        }
        if let Reclaim::Removed = try_reclaim(&dir, true) {
            continue;
        }
        // Still there (alive, or not removable): it counts against the quota, and only a size
        // that can be established is granted.
        match dir_bytes(&dir) {
            Ok(bytes) => leftover_bytes = leftover_bytes.saturating_add(bytes),
            Err(e) => {
                leftover_unknown = Some(format!("{}: {e}", dir.display()));
                leftover_bytes = u64::MAX;
            }
        }
    }
    let dir = tempfile::Builder::new()
        .prefix(SCRATCH_PREFIX)
        .tempdir_in(root)?;
    let lock = open_no_follow(&dir.path().join(LOCK_FILE), true)?;
    #[cfg(unix)]
    if !try_lock(&lock)? {
        return Err(std::io::Error::other(
            "a fresh scratch directory's lock is held by another process",
        ));
    }
    // The marker last: a directory with a marker has had its lock taken.
    ScratchOwner::current(identity).write_to(dir.path())?;
    Ok(TaskScratch {
        dir,
        leftover_bytes,
        leftover_unknown,
        lock,
    })
}
