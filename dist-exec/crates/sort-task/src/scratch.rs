//! Per-task scratch (spill) directories that can be reclaimed after a hard kill.
//!
//! Every invocation spills into a fresh directory `axon-sort-*` under its scratch root, with an
//! owner marker ([`ScratchOwner`]: the executor process id, a random id of this process
//! instance, and the task's execution, stage, task and fence). A clean exit removes the
//! directory; a killed process cannot, so its directory is reclaimed later:
//!
//! - **Before a higher-fence retry.** An invocation first removes every directory of the *same
//!   task* (execution, stage, task) at a **lower fence**: the protocol never accepts a lower fence
//!   once a higher one is granted, so that work is abandoned whatever process holds it. Other
//!   tasks' directories, and this task's at its own fence (a concurrent duplicate invocation),
//!   are untouched. A lower-fence directory that cannot be removed still counts against this
//!   invocation's scratch quota.
//! - **At executor startup** ([`sweep_abandoned`]). Every directory whose owner process is no
//!   longer alive, or whose owner is this process id under another instance (a restarted
//!   container reusing its process id), is removed; a directory without a readable marker is
//!   removed once it is older than [`MARKERLESS_GRACE`] (a kill between creating it and writing
//!   its marker). Directories of live owners are never touched.
use std::hash::{BuildHasher, Hasher};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use axon_scan_task::v3::TaskIdentityV3;

/// The name prefix of every per-task scratch directory.
pub const SCRATCH_PREFIX: &str = "axon-sort-";
/// The owner marker inside each directory.
pub const OWNER_FILE: &str = "axon-owner.json";
/// A directory without a readable marker is abandoned once it is this old.
pub const MARKERLESS_GRACE: Duration = Duration::from_secs(60);

/// This process instance: its process id and a random id drawn once.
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

/// Who owns a scratch directory.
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

    /// Writes the marker into `dir`.
    pub fn write_to(&self, dir: &Path) -> std::io::Result<()> {
        let text = serde_json::json!({
            "pid": self.pid,
            "instance": self.instance,
            "execution_id": self.execution_id,
            "stage_id": self.stage_id,
            "task_id": self.task_id,
            "fence": self.fence,
        })
        .to_string();
        // Written beside, then renamed: a reader sees the whole marker or none.
        let partial = dir.join(format!("{OWNER_FILE}.partial"));
        std::fs::write(&partial, text)?;
        std::fs::rename(partial, dir.join(OWNER_FILE))
    }

    /// Reads the marker of `dir`, if it has a readable one.
    pub fn read_from(dir: &Path) -> Option<Self> {
        let text = std::fs::read_to_string(dir.join(OWNER_FILE)).ok()?;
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

    /// Whether the owning process instance may still be using the directory.
    fn live(&self) -> bool {
        if self.pid == std::process::id() {
            return self.instance == instance_id();
        }
        process_alive(self.pid)
    }
}

/// Whether process `pid` exists (signal 0). Elsewhere than Unix, assumed alive (never swept).
#[cfg(unix)]
fn process_alive(pid: u32) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    // SAFETY: kill with signal 0 only checks that the process exists and may be signalled.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(not(unix))]
fn process_alive(_pid: u32) -> bool {
    true
}

/// The scratch directories under `root` (named [`SCRATCH_PREFIX`]`*`).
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
        if name.to_string_lossy().starts_with(SCRATCH_PREFIX) && entry.file_type()?.is_dir() {
            dirs.push(entry.path());
        }
    }
    Ok(dirs)
}

/// The bytes of the files below `dir` (symbolic links not followed).
fn dir_bytes(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .map(|e| match e.file_type() {
            Ok(t) if t.is_dir() => dir_bytes(&e.path()),
            Ok(t) if t.is_file() => e.metadata().map_or(0, |m| m.len()),
            _ => 0,
        })
        .sum()
}

/// What [`sweep_abandoned`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    /// Abandoned directories removed.
    pub removed: Vec<PathBuf>,
    /// Directories of live owners (or too recent to judge) left alone.
    pub live: usize,
    /// Abandoned directories that could not be removed.
    pub failed: Vec<(PathBuf, String)>,
}

/// Removes the abandoned scratch directories under `root` (see the module docs): what an
/// executor runs at startup.
pub fn sweep_abandoned(root: &Path) -> std::io::Result<SweepReport> {
    let mut report = SweepReport::default();
    for dir in scratch_dirs(root)? {
        let abandoned = match ScratchOwner::read_from(&dir) {
            Some(owner) => !owner.live(),
            None => std::fs::metadata(&dir)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age > MARKERLESS_GRACE),
        };
        if !abandoned {
            report.live += 1;
            continue;
        }
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => report.removed.push(dir),
            Err(e) => report.failed.push((dir, e.to_string())),
        }
    }
    Ok(report)
}

/// One invocation's scratch directory, and what lower-fence leftovers of its task still hold.
pub(crate) struct TaskScratch {
    pub dir: tempfile::TempDir,
    /// Bytes of lower-fence directories of this task that could not be removed.
    pub leftover_bytes: u64,
}

/// Creates the scratch directory of `identity` under `root`, after removing the lower-fence
/// directories of the same task.
pub(crate) fn create(root: &Path, identity: &TaskIdentityV3) -> std::io::Result<TaskScratch> {
    std::fs::create_dir_all(root)?;
    let mut leftover_bytes = 0u64;
    for dir in scratch_dirs(root)? {
        let Some(owner) = ScratchOwner::read_from(&dir) else {
            continue;
        };
        if owner.same_task(identity)
            && owner.fence < identity.fence
            && std::fs::remove_dir_all(&dir).is_err()
        {
            leftover_bytes = leftover_bytes.saturating_add(dir_bytes(&dir));
        }
    }
    let dir = tempfile::Builder::new()
        .prefix(SCRATCH_PREFIX)
        .tempdir_in(root)?;
    ScratchOwner::current(identity).write_to(dir.path())?;
    Ok(TaskScratch {
        dir,
        leftover_bytes,
    })
}
