//! Per-task scratch (spill) directories that can be reclaimed after a hard kill, and never while
//! their attempt lives.
//!
//! **Liveness is an OS advisory lock.** Every attempt holds an exclusive `flock` on the lock file
//! `axon.lock` in its directory for its whole lifetime; the kernel releases it when the process
//! dies, however it dies. Process ids decide nothing: the owner marker ([`ScratchOwner`]: process
//! id, a random instance id, execution, stage, task and fence) is informational (it selects the
//! directories a retry counts, and helps an operator), so two executors sharing a scratch root
//! with the same process id (PID 1 in two containers) cannot mistake each other's directories.
//! No age is ever taken as proof of death.
//!
//! **Creation never shows an unlocked directory.** An attempt creates its directory under a
//! private staging name (`axon-stage-*`), creates its lock file there as `axon.lock.new`, takes
//! the lock, renames it to `axon.lock` (so `axon.lock` is never visible unlocked while its attempt
//! lives), writes its marker, and only then renames the directory to its final name
//! (`axon-sort-*`, [`SCRATCH_PREFIX`]). A final-named directory always had its lock taken first.
//!
//! **Reclaiming claims an inode, not a name.** A reclaimer opens the directory and its lock file
//! without following links, takes the lock without blocking (else a live attempt holds it: left
//! alone), checks that the name and the lock file still refer to what it locked, renames the
//! directory to a unique `axon-reclaim-*` name while holding the lock, checks again that it renamed
//! the inode it claimed (a replacement renamed by mistake is renamed back, untouched), and removes
//! the tree through the directory's own file descriptor, so a replacement created at the original
//! name can never be removed. Its owner marker and lock file are removed **last**, after the rest
//! of the tree: a cleanup that fails partway leaves a directory that still says whose it is (and
//! is counted against that task's quota, or blocks the root's quota when it cannot be read).
//!
//! **An attempt removes its own directory the same way.** Still holding its lock, it renames the
//! directory to a unique `axon-reclaim-*` name, then removes its tree (marker and lock last).
//! A scanner skips a reclaim directory whose lock is held, so it never meets a directory being
//! removed under a final name without its marker. A scanner that opened a directory under its
//! old name refuses the quota only if that name still binds the inode it inspected; otherwise it
//! lists the root again (a bounded number of times, then fails closed) and judges the directory
//! where it is now.
//!
//! - **Before a higher-fence retry**, an invocation reclaims its own task's lower-fence
//!   directories (the protocol never accepts a lower fence again) and any unlocked directory
//!   whose identity cannot be read. A lower-fence directory that remains (alive, or not
//!   removable) counts its size against the retry's scratch quota; one whose size cannot be
//!   established refuses the quota (fail closed, until it is removed). A directory whose identity
//!   cannot be read counts its measured bytes only when it holds nothing but validated, bounded
//!   metadata (see `metadata_usage`); anything else in it refuses the quota.
//! - **At executor startup** ([`sweep_abandoned`]) every unlocked directory is reclaimed.
//!
//! **The root is dedicated to Axon** (an executor's `SCRATCH_DIR`; by default [`default_root`],
//! `<OS temporary directory>/axon-scratch-<uid>`, mode 0700, owned by this user). Listing it
//! streams its entries and retains only scratch candidates' names, within a budget (a task's:
//! [`create_within`]); the root is never modified while it is read. A candidate name that is a
//! symbolic link is never followed and is not a candidate: it holds no payload under the root,
//! and removal unlinks it, so it neither counts nor blocks the quota. A candidate that exists but
//! cannot be opened (permission denied) or is not a directory (a regular file, a FIFO, a device)
//! blocks the quota like an unreadable one; only a name gone meanwhile is skipped. Where the
//! filesystem has no atomic no-replace rename, each rename falls back to check-then-rename (a
//! directory created at the target name in between could be replaced or fail the rename).
//!
//! A staging directory is reclaimed only through a free lock, as any directory is. Its
//! protocol never publishes spill under a staging name (the attempt returns only after its
//! final rename), but that is no evidence on its own: a staging, reclaiming or unowned directory
//! whose lock is held or missing, or that has no readable marker, is measured like any unowned
//! directory. It counts its bytes only when it holds nothing but validated, bounded metadata (a
//! starting attempt's lock and marker files); anything else refuses the quota. Nothing is
//! followed through a symbolic link: every
//! directory and file below the root is opened relative to its parent's descriptor with
//! `O_NOFOLLOW` and classified with `AT_SYMLINK_NOFOLLOW`, so no link can point a reclaimer, or a
//! size count, outside the root.
#[cfg(not(unix))]
compile_error!("axon-sort-task's scratch directories need Unix advisory locks (flock)");

use std::ffi::{CStr, CString, OsStr};
use std::fs::File;
use std::hash::{BuildHasher, Hasher};
use std::io::{Read as _, Write as _};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

use axon_scan_task::v3::TaskIdentityV3;
use rustix::fs::{AtFlags, Dir, FileType, FlockOperation, Mode, OFlags, RenameFlags, Stat};
use rustix::io::Errno;

/// The default scratch root: `<OS temporary directory>/axon-scratch-<uid>`, dedicated to Axon
/// and to this user. Created mode `0700` if missing; it must be a real directory (not a symbolic
/// link) owned by this process's uid, else an error (an executor refuses to start). Its mode is
/// narrowed to `0700` if wider.
pub fn default_root() -> std::io::Result<PathBuf> {
    let uid = rustix::process::getuid().as_raw();
    let root = std::env::temp_dir().join(format!("axon-scratch-{uid}"));
    match rustix::fs::mkdir(&root, Mode::RWXU) {
        Ok(()) | Err(Errno::EXIST) => {}
        Err(e) => return Err(e.into()),
    }
    let dir = rustix::fs::open(
        &root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|e| {
        std::io::Error::new(
            std::io::Error::from(e).kind(),
            format!(
                "the scratch root {} is not a directory (a symbolic link?): {e}",
                root.display()
            ),
        )
    })?;
    let stat = rustix::fs::fstat(&dir)?;
    if stat.st_uid != uid {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!(
                "the scratch root {} is owned by uid {}, not this process's uid {uid}",
                root.display(),
                stat.st_uid
            ),
        ));
    }
    if stat.st_mode & 0o077 != 0 {
        rustix::fs::fchmod(&dir, Mode::RWXU)?;
    }
    Ok(root)
}

/// The name prefix of every final (spilling) scratch directory.
pub const SCRATCH_PREFIX: &str = "axon-sort-";
/// The name prefix of a scratch directory being created (not yet locked and marked).
pub const STAGING_PREFIX: &str = "axon-stage-";
/// The name prefix of a scratch directory claimed by a reclaimer (being removed, or left by a
/// removal that failed: it keeps its marker and lock file).
pub const RECLAIM_PREFIX: &str = "axon-reclaim-";
/// The owner marker inside each directory.
pub const OWNER_FILE: &str = "axon-owner.json";
/// The lock file inside each directory: its attempt holds an exclusive `flock` on it.
pub const LOCK_FILE: &str = "axon.lock";
/// The lock file before it is locked (never looked at by a reclaimer).
const LOCK_STAGING: &str = "axon.lock.new";
/// The marker while it is written.
const OWNER_PARTIAL: &str = "axon-owner.json.partial";
/// The longest marker read.
const MARKER_LIMIT: u64 = 64 << 10;

/// This process instance: its process id and a random id drawn once (informational).
pub fn instance_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| {
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u32(std::process::id());
        hasher.write_u128(nanos());
        format!("{}-{:016x}", std::process::id(), hasher.finish())
    })
}

fn nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

/// A fresh name under `prefix` (random; every rename onto it refuses an existing name anyway).
fn unique_name(prefix: &str) -> CString {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write(instance_id().as_bytes());
    hasher.write_u64(NEXT.fetch_add(1, Ordering::Relaxed));
    hasher.write_u128(nanos());
    CString::new(format!("{prefix}{:016x}", hasher.finish())).expect("no NUL in a scratch name")
}

fn not_found(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::NotFound
}

/// Opens the scratch root (configuration: followed if it is a link).
fn open_root(root: &Path) -> std::io::Result<OwnedFd> {
    Ok(rustix::fs::open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?)
}

/// Opens the directory `name` of `parent`, never through a symbolic link.
fn open_dir_at<P: rustix::path::Arg>(parent: impl AsFd, name: P) -> std::io::Result<OwnedFd> {
    Ok(rustix::fs::openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?)
}

/// Opens the directory at `path`, never through a symbolic link in its last component.
fn open_dir_path(path: &Path) -> std::io::Result<OwnedFd> {
    Ok(rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?)
}

/// Opens (or with `OFlags::CREATE | OFlags::EXCL` creates) the file `name` of `parent`, never
/// through a symbolic link.
fn open_file_at<P: rustix::path::Arg>(
    parent: impl AsFd,
    name: P,
    flags: OFlags,
) -> std::io::Result<File> {
    let fd = rustix::fs::openat(
        parent,
        name,
        flags | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?;
    Ok(File::from(fd))
}

/// `name` of `parent`, not following a symbolic link.
fn stat_at<P: rustix::path::Arg>(parent: impl AsFd, name: P) -> std::io::Result<Stat> {
    Ok(rustix::fs::statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?)
}

/// Device and inode (their integer types differ by platform).
#[allow(clippy::unnecessary_cast)]
fn inode(stat: &Stat) -> (u64, u64) {
    (stat.st_dev as u64, stat.st_ino as u64)
}

/// A regular file's size (its integer type differs by platform).
#[allow(clippy::unnecessary_cast)]
fn size(stat: &Stat) -> u64 {
    (stat.st_size as i64).max(0) as u64
}

/// Whether `name` of `parent` is (still) the inode `claimed`.
fn is_at<P: rustix::path::Arg>(parent: impl AsFd, name: P, claimed: &Stat) -> bool {
    stat_at(parent, name).is_ok_and(|stat| inode(&stat) == inode(claimed))
}

/// Takes an exclusive `flock` on `file` without blocking: `Ok(true)` when taken, `Ok(false)`
/// when another open file description holds it.
fn try_lock(file: &File) -> std::io::Result<bool> {
    match rustix::fs::flock(file, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(true),
        Err(Errno::WOULDBLOCK) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Renames `from` to `to` in `dir`, never replacing an existing `to`.
fn rename_noreplace(dir: &OwnedFd, from: &CStr, to: &CStr) -> std::io::Result<()> {
    match rustix::fs::renameat_with(dir, from, dir, to, RenameFlags::NOREPLACE) {
        Ok(()) => Ok(()),
        // A filesystem without no-replace renames: only onto a name that does not exist (the
        // names are random; the check closes all but a vanishing race).
        Err(e) if [Errno::INVAL, Errno::NOSYS, Errno::NOTSUP, Errno::OPNOTSUPP].contains(&e) => {
            match stat_at(dir, to) {
                Err(e) if not_found(&e) => Ok(rustix::fs::renameat(dir, from, dir, to)?),
                Ok(_) => Err(std::io::ErrorKind::AlreadyExists.into()),
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e.into()),
    }
}

/// Calls `visit` with each entry name of the directory `dir` (but `.` and `..`) as it is read,
/// retaining none of them; `visit` returns `false` to stop.
fn for_each_entry(
    dir: impl AsFd,
    mut visit: impl FnMut(&CStr) -> std::io::Result<bool>,
) -> std::io::Result<()> {
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name != c"." && name != c".." && !visit(name)? {
            break;
        }
    }
    Ok(())
}

/// At most this many names are held while a directory's entries are removed.
const REMOVE_BATCH: usize = 256;

/// Removes the entries of the directory `dir` but those named in `keep`, in batches of at most
/// [`REMOVE_BATCH`] names (each batch read afresh: a directory is never read while it shrinks).
fn remove_children(dir: &OwnedFd, keep: &[&str]) -> std::io::Result<()> {
    loop {
        let mut batch = Vec::with_capacity(REMOVE_BATCH);
        for_each_entry(dir, |name| {
            if !keep.iter().any(|k| k.as_bytes() == name.to_bytes()) {
                batch.push(name.to_owned());
            }
            Ok(batch.len() < REMOVE_BATCH)
        })?;
        if batch.is_empty() {
            return Ok(());
        }
        for name in &batch {
            remove_entry(dir, name)?;
        }
    }
}

/// Removes the entry `name` of `parent` and, for a directory, everything below it, never
/// through a symbolic link (a link is removed itself). An entry deleted by someone else while
/// it is removed (DataFusion deleting its own spill file or working directory) is removed.
fn remove_entry(parent: &OwnedFd, name: &CStr) -> std::io::Result<()> {
    let stat = match stat_at(parent, name) {
        Ok(stat) => stat,
        Err(e) if not_found(&e) => return Ok(()),
        Err(e) => return Err(e),
    };
    let removed = if FileType::from_raw_mode(stat.st_mode).is_dir() {
        before_step(name);
        let dir = match open_dir_at(parent, name) {
            Ok(dir) => dir,
            Err(e) if not_found(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        remove_children(&dir, &[])?;
        drop(dir);
        before_step(name);
        rustix::fs::unlinkat(parent, name, AtFlags::REMOVEDIR)
    } else {
        before_step(name);
        rustix::fs::unlinkat(parent, name, AtFlags::empty())
    };
    match removed {
        Ok(()) | Err(Errno::NOENT) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Runs before each step that removes an entry already looked at: tests delete it there, as a
/// concurrent owner would. Nothing outside tests.
#[cfg(not(test))]
fn before_step(_name: &CStr) {}

#[cfg(test)]
type Step = Box<dyn FnMut(&CStr)>;

#[cfg(test)]
thread_local! {
    static BEFORE_STEP: std::cell::RefCell<Option<Step>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn before_step(name: &CStr) {
    BEFORE_STEP.with_borrow_mut(|step| {
        if let Some(step) = step {
            step(name)
        }
    });
}

/// Removes everything in the directory `dir` (through its descriptor: only that inode's tree),
/// its owner marker and then its lock file **last**: a removal that fails partway leaves the
/// directory's identity.
fn remove_tree(dir: &OwnedFd) -> std::io::Result<()> {
    remove_tree_pausing(dir, &|| {})
}

/// [`remove_tree`], running `between` after the owner marker is unlinked and before the lock
/// file is (tests inject races there).
fn remove_tree_pausing(dir: &OwnedFd, between: &dyn Fn()) -> std::io::Result<()> {
    remove_children(dir, &[OWNER_FILE, LOCK_FILE])?;
    for last in [OWNER_FILE, LOCK_FILE] {
        if last == LOCK_FILE {
            between();
        }
        match rustix::fs::unlinkat(dir, last, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// The bytes of the regular files below the directory `dir` (symbolic links not followed, no
/// name retained), or an error when any part of it cannot be read. An entry deleted while it is
/// counted (DataFusion deleting a spill file or its working directory) holds nothing. A symbolic
/// link is not followed and holds nothing under the root. An entry of any other kind (a FIFO, a
/// socket, a device) is unknown: it fails the count rather than adding zero bytes.
fn tree_bytes(dir: &OwnedFd) -> std::io::Result<u64> {
    let mut bytes = 0u64;
    for_each_entry(dir, |name| {
        let stat = match stat_at(dir, name) {
            Ok(stat) => stat,
            Err(e) if not_found(&e) => return Ok(true),
            Err(e) => return Err(e),
        };
        let kind = FileType::from_raw_mode(stat.st_mode);
        if kind.is_dir() {
            let below = match open_dir_at(dir, name) {
                Ok(below) => below,
                Err(e) if not_found(&e) => return Ok(true),
                Err(e) => return Err(e),
            };
            bytes = bytes.saturating_add(tree_bytes(&below)?);
        } else if kind.is_file() {
            bytes = bytes.saturating_add(size(&stat));
        } else if kind.is_symlink() {
            // Never followed, and removal unlinks it: positively identified as no payload.
        } else {
            return Err(std::io::Error::other(format!(
                "entry {:?} is neither a file nor a directory",
                name.to_string_lossy()
            )));
        }
        Ok(true)
    })?;
    Ok(bytes)
}

/// The names this scratch writes for its own metadata: its owner markers and its lock files.
const METADATA_NAMES: [&str; 4] = [OWNER_FILE, OWNER_PARTIAL, LOCK_FILE, LOCK_STAGING];

/// The largest metadata file accepted as ordinary residue (a marker is read up to this bound
/// too). With [`METADATA_NAMES`] at most four entries, a directory's residue is bounded by four
/// times this.
const METADATA_LIMIT: u64 = MARKER_LIMIT;

/// The measured bytes of `dir` when it holds nothing but this scratch's own bounded metadata:
/// every entry is a regular file named in [`METADATA_NAMES`] and no larger than
/// [`METADATA_LIMIT`]. `None` for anything else (an unknown name, a link, a FIFO, an oversized
/// file): the caller refuses the quota. Only this validated state is exempt from refusal, and
/// its bytes are still counted, so the exemption never turns measured usage into zero.
fn metadata_usage(dir: &OwnedFd) -> std::io::Result<Option<u64>> {
    let mut total = 0u64;
    let mut only = true;
    for_each_entry(dir, |name| {
        if !METADATA_NAMES
            .iter()
            .any(|known| known.as_bytes() == name.to_bytes())
        {
            only = false;
            return Ok(false);
        }
        match stat_at(dir, name) {
            Ok(stat) => {
                let regular = FileType::from_raw_mode(stat.st_mode).is_file();
                if !regular || size(&stat) > METADATA_LIMIT {
                    only = false;
                    return Ok(false);
                }
                total = total.saturating_add(size(&stat));
            }
            // Gone meanwhile: nothing held.
            Err(e) if not_found(&e) => {}
            Err(e) => return Err(e),
        }
        Ok(true)
    })?;
    Ok(only.then_some(total))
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

    /// Writes the marker into the directory at `dir` (not through a symbolic link).
    pub fn write_to(&self, dir: &Path) -> std::io::Result<()> {
        self.write_at(&open_dir_path(dir)?)
    }

    /// Writes the marker into the directory `dir` (beside, then renamed: a reader sees all of
    /// it or none).
    fn write_at(&self, dir: &OwnedFd) -> std::io::Result<()> {
        let text = serde_json::json!({
            "pid": self.pid,
            "instance": self.instance,
            "execution_id": self.execution_id,
            "stage_id": self.stage_id,
            "task_id": self.task_id,
            "fence": self.fence,
        })
        .to_string();
        match rustix::fs::unlinkat(dir, OWNER_PARTIAL, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(e) => return Err(e.into()),
        }
        let mut file = open_file_at(
            dir,
            OWNER_PARTIAL,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
        )?;
        file.write_all(text.as_bytes())?;
        drop(file);
        Ok(rustix::fs::renameat(dir, OWNER_PARTIAL, dir, OWNER_FILE)?)
    }

    /// Reads the marker of the directory at `dir` (never through a symbolic link), if it has a
    /// readable one.
    pub fn read_from(dir: &Path) -> Option<Self> {
        Self::read_at(&open_dir_path(dir).ok()?)
    }

    fn read_at(dir: &OwnedFd) -> Option<Self> {
        let file = open_file_at(dir, OWNER_FILE, OFlags::RDONLY).ok()?;
        let mut text = String::new();
        file.take(MARKER_LIMIT).read_to_string(&mut text).ok()?;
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

/// What a name under the root is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Final,
    Staging,
    Reclaiming,
}

fn kind_of(name: &CStr) -> Option<Kind> {
    let name = name.to_bytes();
    [
        (SCRATCH_PREFIX, Kind::Final),
        (STAGING_PREFIX, Kind::Staging),
        (RECLAIM_PREFIX, Kind::Reclaiming),
    ]
    .into_iter()
    .find_map(|(prefix, kind)| name.starts_with(prefix.as_bytes()).then_some(kind))
}

/// What one retained candidate name costs at most while the root is listed (its name's
/// allocation and its slot in a growing list): charged against the listing's budget.
const CANDIDATE_OVERHEAD: u64 = 128;
/// The listing budget of [`create`] (callers with a task budget use [`create_within`]).
pub const DEFAULT_LISTING_BYTES: u64 = 4 << 20;

/// The root's scratch candidates by name (`axon-stage-`, `axon-sort-`, `axon-reclaim-`), its
/// entries streamed and filtered as they are read: no other name is ever retained. Each kept
/// name is charged its length plus [`CANDIDATE_OVERHEAD`]; beyond `max_bytes`, `None` (the
/// caller fails closed). The root is only read here: candidates are opened and reclaimed
/// afterwards, so no entry is renamed while the listing runs.
fn candidate_names(
    root: &OwnedFd,
    max_bytes: u64,
) -> std::io::Result<Option<Vec<(Kind, CString)>>> {
    let mut names = Vec::new();
    let mut charged = 0u64;
    let mut within = true;
    for_each_entry(root, |name| {
        let Some(kind) = kind_of(name) else {
            return Ok(true);
        };
        charged = charged.saturating_add(name.to_bytes().len() as u64 + CANDIDATE_OVERHEAD);
        within = charged <= max_bytes;
        if within {
            names.push((kind, name.to_owned()));
        }
        Ok(within)
    })?;
    Ok(within.then_some(names))
}

/// One scratch directory under the root, opened (its descriptor pins its inode).
struct Candidate {
    name: CString,
    kind: Kind,
    dir: OwnedFd,
}

impl Candidate {
    /// Whether its name under `root` still binds the inode it was opened as (a directory's own
    /// cleanup, or a reclaimer, renames it to a reclaim name before removing it).
    fn still_named(&self, root: &OwnedFd) -> bool {
        rustix::fs::fstat(&self.dir).is_ok_and(|opened| is_at(root, self.name.as_c_str(), &opened))
    }
}

/// What opening a candidate name found.
enum Opened {
    Dir(Candidate),
    /// A symbolic link (never followed) or a name gone meanwhile: not a candidate. Any other
    /// kind of entry is [`Opened::Inaccessible`].
    NotCandidate,
    /// It exists but cannot be opened (permissions, or another error): neither its owner nor
    /// its size can be established.
    Inaccessible(std::io::Error),
}

fn open_candidate(root: &OwnedFd, kind: Kind, name: CString) -> Opened {
    match rustix::fs::openat(
        root,
        name.as_c_str(),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(dir) => Opened::Dir(Candidate { name, kind, dir }),
        // Gone meanwhile (moved or removed by its own cleanup): nothing left to count.
        Err(Errno::NOENT) => Opened::NotCandidate,
        // A symbolic link is never followed and holds no payload under the root.
        Err(e @ (Errno::LOOP | Errno::NOTDIR)) => match stat_at(root, name.as_c_str()) {
            Ok(stat) if FileType::from_raw_mode(stat.st_mode).is_symlink() => Opened::NotCandidate,
            Err(gone) if not_found(&gone) => Opened::NotCandidate,
            // Anything else under a scratch name (a regular file, a device) is not a directory
            // whose payload can be counted: it is unknown, never zero.
            _ => Opened::Inaccessible(e.into()),
        },
        Err(e) => Opened::Inaccessible(e.into()),
    }
}

/// A directory's lock, as a reclaimer finds it.
enum Lock {
    /// The reclaimer now holds it: no live attempt does.
    Free(File),
    /// A live attempt holds it.
    Held,
    /// No lock file.
    Missing,
    /// The lock file cannot be opened safely (a symbolic link, permissions): liveness unknown.
    Unknown,
}

fn lock_of(dir: &OwnedFd) -> Lock {
    match open_file_at(dir, LOCK_FILE, OFlags::RDWR) {
        Ok(file) => match try_lock(&file) {
            Ok(true) => Lock::Free(file),
            Ok(false) => Lock::Held,
            Err(_) => Lock::Unknown,
        },
        Err(e) if not_found(&e) => Lock::Missing,
        Err(_) => Lock::Unknown,
    }
}

/// What reclaiming one directory did.
#[derive(Debug)]
enum Reclaim {
    Removed,
    /// Not claimed (it moved or was replaced meanwhile): left alone.
    Kept,
    /// Claimed, but its tree could not be removed: it stays under its reclaim name with its
    /// marker and lock file.
    Failed(PathBuf, std::io::Error),
}

/// Reclaims `candidate`, whose lock `lock` the reclaimer holds: checks it is still the claimed
/// inode, renames it to a unique reclaim name (checking the rename moved that inode; the
/// candidate then carries that name), and removes its tree through its descriptor, marker and
/// lock last. `pause` runs after the claim is checked, before the rename (tests).
fn reclaim(
    root: &OwnedFd,
    root_path: &Path,
    candidate: &mut Candidate,
    lock: File,
    pause: &dyn Fn(&Path),
) -> Reclaim {
    let (Ok(claimed), Ok(locked)) = (rustix::fs::fstat(&candidate.dir), rustix::fs::fstat(&lock))
    else {
        return Reclaim::Kept;
    };
    if !is_at(root, candidate.name.as_c_str(), &claimed)
        || !is_at(&candidate.dir, LOCK_FILE, &locked)
    {
        return Reclaim::Kept;
    }
    pause(&root_path.join(OsStr::from_bytes(candidate.name.to_bytes())));
    let target = if candidate.kind == Kind::Reclaiming {
        candidate.name.clone()
    } else {
        let target = unique_name(RECLAIM_PREFIX);
        if rename_noreplace(root, &candidate.name, &target).is_err() {
            return Reclaim::Kept;
        }
        if !is_at(root, target.as_c_str(), &claimed) {
            // The name was replaced between the check and the rename: put the replacement
            // back, untouched.
            let _ = rename_noreplace(root, &target, &candidate.name);
            return Reclaim::Kept;
        }
        candidate.name = target.clone();
        candidate.kind = Kind::Reclaiming;
        target
    };
    let removed = remove_tree(&candidate.dir).and_then(|()| {
        rustix::fs::unlinkat(root, target.as_c_str(), AtFlags::REMOVEDIR).map_err(Into::into)
    });
    drop(lock);
    match removed {
        Ok(()) => Reclaim::Removed,
        Err(e) => Reclaim::Failed(root_path.join(OsStr::from_bytes(target.to_bytes())), e),
    }
}

/// What [`sweep_abandoned`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    /// Abandoned directories removed (by the name they were found under).
    pub removed: Vec<PathBuf>,
    /// Directories left alone: held by a live attempt, without a lock file, or replaced while
    /// they were claimed.
    pub live: usize,
    /// Abandoned directories that could not be removed, or directories that cannot be opened
    /// (where they are now, and why).
    pub failed: Vec<(PathBuf, String)>,
}

/// Removes the scratch directories under `root` that no live attempt holds (see the module
/// docs): what an executor runs at startup.
pub fn sweep_abandoned(root: &Path) -> std::io::Result<SweepReport> {
    sweep_abandoned_pausing(root, &|_| {})
}

/// [`sweep_abandoned`], running `pause` after each claim is checked and before its rename
/// (tests inject races there).
#[doc(hidden)]
pub fn sweep_abandoned_pausing(root: &Path, pause: &dyn Fn(&Path)) -> std::io::Result<SweepReport> {
    let mut report = SweepReport::default();
    let root_fd = match open_root(root) {
        Ok(fd) => fd,
        Err(e) if not_found(&e) => return Ok(report),
        Err(e) => return Err(e),
    };
    // Startup (no task budget): every candidate name is listed.
    let names = candidate_names(&root_fd, u64::MAX)?.unwrap_or_default();
    for (kind, name) in names {
        let path = root.join(OsStr::from_bytes(name.to_bytes()));
        let mut candidate = match open_candidate(&root_fd, kind, name) {
            Opened::Dir(candidate) => candidate,
            Opened::NotCandidate => continue,
            Opened::Inaccessible(e) => {
                report.failed.push((path, format!("cannot be opened: {e}")));
                continue;
            }
        };
        let Lock::Free(lock) = lock_of(&candidate.dir) else {
            report.live += 1;
            continue;
        };
        match reclaim(&root_fd, root, &mut candidate, lock, pause) {
            Reclaim::Removed => report.removed.push(path),
            Reclaim::Kept => report.live += 1,
            Reclaim::Failed(now, e) => report.failed.push((now, e.to_string())),
        }
    }
    Ok(report)
}

/// One invocation's scratch directory, locked for the invocation's lifetime: removed (moved to a
/// reclaim name first, then its tree, marker and lock last) by [`ScratchDir::close`] or when
/// dropped, its lock released after.
pub struct ScratchDir {
    root: OwnedFd,
    name: CString,
    path: PathBuf,
    dir: OwnedFd,
    lock: Option<File>,
}

impl ScratchDir {
    /// The directory's path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Removes the directory now (marker and lock last), then releases its lock.
    pub fn close(mut self) -> std::io::Result<()> {
        self.remove(&|_| {})
    }

    /// [`ScratchDir::close`], running `between` (with the directory's path then) after its
    /// owner marker is unlinked and before its lock file is (tests inject races there).
    #[doc(hidden)]
    pub fn close_pausing(mut self, between: &dyn Fn(&Path)) -> std::io::Result<()> {
        self.remove(between)
    }

    /// Moves the directory, still locked, to a unique reclaim name, then removes its tree
    /// (marker and lock last) and the directory. A scanner skips a reclaim directory whose lock
    /// is held, so no scanner meets this one under a final name without its marker.
    fn remove(&mut self, between: &dyn Fn(&Path)) -> std::io::Result<()> {
        if self.lock.is_none() {
            return Ok(());
        }
        let removed = self.move_to_reclaim_name().and_then(|()| {
            let now = self
                .path
                .with_file_name(OsStr::from_bytes(self.name.to_bytes()));
            remove_tree_pausing(&self.dir, &|| between(&now))?;
            Ok(rustix::fs::unlinkat(
                &self.root,
                self.name.as_c_str(),
                AtFlags::REMOVEDIR,
            )?)
        });
        // Released after the removal (or its failure: the directory keeps its identity).
        self.lock = None;
        removed
    }

    /// Renames the directory (its lock held) from its final name to a unique reclaim name, as a
    /// reclaimer does before removing one; checks the rename moved this directory's inode.
    fn move_to_reclaim_name(&mut self) -> std::io::Result<()> {
        if kind_of(&self.name) == Some(Kind::Reclaiming) {
            return Ok(());
        }
        let own = rustix::fs::fstat(&self.dir)?;
        let target = unique_name(RECLAIM_PREFIX);
        rename_noreplace(&self.root, &self.name, &target)?;
        if !is_at(&self.root, target.as_c_str(), &own) {
            // Not this directory (never expected: a locked directory is renamed by its owner
            // alone): put it back, untouched.
            let _ = rename_noreplace(&self.root, &target, &self.name);
            return Err(std::io::Error::other(format!(
                "{}: another directory was at its name",
                self.path.display()
            )));
        }
        self.name = target;
        Ok(())
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = self.remove(&|_| {});
    }
}

impl std::fmt::Debug for ScratchDir {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScratchDir")
            .field("path", &self.path)
            .finish()
    }
}

/// One invocation's scratch directory and what its task's leftovers hold.
#[derive(Debug)]
pub struct TaskScratch {
    pub dir: ScratchDir,
    /// Bytes still held by this task's lower-fence directories (a live attempt's, or one that
    /// could not be removed): they count against the scratch quota.
    pub leftover_bytes: u64,
    /// A leftover that fails the quota closed: a lower-fence directory of this task whose size
    /// could not be established, or a non-empty directory whose identity cannot be read.
    pub leftover_unknown: Option<String>,
}

/// Creates (and locks) the scratch directory of `identity` under `root`, after reclaiming the
/// unlocked lower-fence directories of the same task and the unlocked directories whose
/// identity cannot be read; the root's listing within [`DEFAULT_LISTING_BYTES`].
pub fn create(root: &Path, identity: &TaskIdentityV3) -> std::io::Result<TaskScratch> {
    create_within(root, identity, DEFAULT_LISTING_BYTES)
}

/// [`create`], retaining at most `max_listing_bytes` of candidate names while it lists the root
/// (a task's budget): beyond it, the quota fails closed (`leftover_unknown`).
pub fn create_within(
    root: &Path,
    identity: &TaskIdentityV3,
    max_listing_bytes: u64,
) -> std::io::Result<TaskScratch> {
    create_pausing(root, identity, max_listing_bytes, &|_| {})
}

/// [`create_within`], running `pause` after the staging directory is created and before its
/// lock is (tests inject races there).
#[doc(hidden)]
pub fn create_pausing(
    root: &Path,
    identity: &TaskIdentityV3,
    max_listing_bytes: u64,
    pause: &dyn Fn(&Path),
) -> std::io::Result<TaskScratch> {
    create_with(root, identity, max_listing_bytes, pause, &|_| {})
}

/// [`create_within`], running `opened` (with the path it was listed at) after each scratch
/// directory under the root is opened and before it is inspected (tests inject races there).
#[doc(hidden)]
pub fn create_scan_pausing(
    root: &Path,
    identity: &TaskIdentityV3,
    max_listing_bytes: u64,
    opened: &dyn Fn(&Path),
) -> std::io::Result<TaskScratch> {
    create_with(root, identity, max_listing_bytes, &|_| {}, opened)
}

fn create_with(
    root: &Path,
    identity: &TaskIdentityV3,
    max_listing_bytes: u64,
    pause: &dyn Fn(&Path),
    opened: &dyn Fn(&Path),
) -> std::io::Result<TaskScratch> {
    std::fs::create_dir_all(root)?;
    let root_fd = open_root(root)?;
    let (leftover_bytes, leftover_unknown) =
        leftovers(&root_fd, root, identity, max_listing_bytes, opened)?;
    let staging = unique_name(STAGING_PREFIX);
    rustix::fs::mkdirat(&root_fd, staging.as_c_str(), Mode::RWXU)?;
    let dir = open_dir_at(&root_fd, staging.as_c_str())?;
    let staging_path = root.join(OsStr::from_bytes(staging.to_bytes()));
    pause(&staging_path);
    match stage(&root_fd, &dir, &staging, identity) {
        Ok((name, lock)) => Ok(TaskScratch {
            dir: ScratchDir {
                path: root.join(OsStr::from_bytes(name.to_bytes())),
                root: root_fd,
                name,
                dir,
                lock: Some(lock),
            },
            leftover_bytes,
            leftover_unknown,
        }),
        Err(e) => {
            let _ = remove_tree(&dir).and_then(|()| {
                Ok(rustix::fs::unlinkat(
                    &root_fd,
                    &staging,
                    AtFlags::REMOVEDIR,
                )?)
            });
            Err(e)
        }
    }
}

/// Locks, marks and publishes the staging directory `dir` (named `staging` under `root`):
/// returns its final name and its held lock.
fn stage(
    root: &OwnedFd,
    dir: &OwnedFd,
    staging: &CStr,
    identity: &TaskIdentityV3,
) -> std::io::Result<(CString, File)> {
    // The lock file is created under a name no reclaimer opens, locked, then renamed into
    // place: `axon.lock` is never visible unlocked while this attempt lives.
    let lock = open_file_at(
        dir,
        LOCK_STAGING,
        OFlags::RDWR | OFlags::CREATE | OFlags::EXCL,
    )?;
    if !try_lock(&lock)? {
        return Err(std::io::Error::other(
            "a fresh scratch directory's lock is held by another process",
        ));
    }
    rustix::fs::renameat(dir, LOCK_STAGING, dir, LOCK_FILE)?;
    ScratchOwner::current(identity).write_at(dir)?;
    // Only a locked, marked directory gets a final name.
    let name = unique_name(SCRATCH_PREFIX);
    rename_noreplace(root, staging, &name)?;
    Ok((name, lock))
}

/// How many times [`leftovers`] lists the root again because a directory it was about to refuse
/// the quota for had moved; beyond, the quota fails closed.
const MAX_RESCANS: usize = 8;

/// Reclaims what a new attempt of `identity` may, and returns what remains against its quota:
/// the bytes of its task's lower-fence directories that remain, and why the quota fails closed.
/// Every directory is either reclaimed (free lock), judged out of scope by a validated marker
/// (another task, or a fence not below this one), or measured: owned directories count their
/// bytes, and unowned ones count only validated bounded metadata. Anything unmeasurable refuses.
///
/// A refusal stands only for a directory still at the name it was inspected under: a directory
/// being removed by its own attempt, or by a reclaimer, is first moved to a reclaim name (and
/// loses its marker only there), so one that moved is not refused as it was seen; the root is
/// listed again, and the directory judged where it is now.
fn leftovers(
    root: &OwnedFd,
    root_path: &Path,
    identity: &TaskIdentityV3,
    max_listing_bytes: u64,
    opened: &dyn Fn(&Path),
) -> std::io::Result<(u64, Option<String>)> {
    'scan: for _ in 0..=MAX_RESCANS {
        let Some(names) = candidate_names(root, max_listing_bytes)? else {
            return Ok((
                u64::MAX,
                Some(format!(
                    "{}: listing its scratch directories needs more than {max_listing_bytes} \
                     bytes (is SCRATCH_DIR dedicated to Axon?)",
                    root_path.display()
                )),
            ));
        };
        let mut bytes = 0u64;
        let mut unknown = None;
        for (kind, name) in names {
            let path = root_path.join(OsStr::from_bytes(name.to_bytes()));
            let mut candidate = match open_candidate(root, kind, name) {
                Opened::Dir(candidate) => candidate,
                Opened::NotCandidate => continue,
                // Neither its owner nor its size can be established (a staging name too: its
                // contents cannot be checked, so it is no positive evidence of an empty state).
                Opened::Inaccessible(e) => {
                    unknown = Some(format!("{}: cannot be opened: {e}", path.display()));
                    break;
                }
            };
            opened(&path);
            let owner = ScratchOwner::read_at(&candidate.dir);
            let mine = match &owner {
                // Another task's, or a fence not below this one: not this attempt's to count.
                Some(owner) if !owner.same_task(identity) || owner.fence >= identity.fence => {
                    continue;
                }
                Some(_) => true,
                None => false,
            };
            // A held lock is not evidence that no payload remains: an unowned directory whose
            // lock is held (a starting attempt's staging, another reclaimer's removal) is measured
            // below like any other unowned directory. Only a free lock lets this scanner reclaim it.
            let lock = lock_of(&candidate.dir);
            if let Lock::Free(lock) = lock {
                match reclaim(root, root_path, &mut candidate, lock, &|_| {}) {
                    Reclaim::Removed => continue,
                    Reclaim::Kept | Reclaim::Failed(..) => {}
                }
            }
            // Still there: a lower-fence directory of this task counts its size; a directory
            // whose identity cannot be read blocks the quota unless it holds only its metadata.
            let refused = match tree_bytes(&candidate.dir) {
                Ok(held) if mine => {
                    bytes = bytes.saturating_add(held);
                    None
                }
                Ok(held) => match metadata_usage(&candidate.dir) {
                    // Validated bounded residue (or nothing): counted at its measured size.
                    Ok(Some(residue)) => {
                        bytes = bytes.saturating_add(residue);
                        None
                    }
                    Ok(None) => Some(format!(
                        "its owner cannot be read and it holds {held} bytes"
                    )),
                    Err(e) => Some(e.to_string()),
                },
                Err(e) => Some(e.to_string()),
            };
            if let Some(why) = refused {
                if !candidate.still_named(root) {
                    // Moved since it was opened (being removed): judge it where it is now.
                    continue 'scan;
                }
                let now = root_path.join(OsStr::from_bytes(candidate.name.to_bytes()));
                unknown = Some(format!("{}: {why}", now.display()));
            }
        }
        if unknown.is_some() {
            bytes = u64::MAX;
        }
        return Ok((bytes, unknown));
    }
    Ok((
        u64::MAX,
        Some(format!(
            "{}: its scratch directories kept moving while it was listed ({} times)",
            root_path.display(),
            MAX_RESCANS + 1
        )),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// DataFusion deletes its spill files and working directories from its own tasks, which an
    /// aborted plan drops later, on a runtime worker. An entry it deletes while the scratch
    /// directory is removed (between the removal's look at it and its unlink, open or rmdir) is
    /// removed, and the directory goes: no error, nothing left behind.
    #[test]
    fn entries_deleted_under_a_removal_are_removed() {
        let root = tempfile::tempdir().unwrap();
        let identity = TaskIdentityV3 {
            execution_id: "e".into(),
            plan_digest: "0".repeat(64),
            stage_id: "sort".into(),
            task_id: "t".into(),
            fence: 1,
            invocation_id: "i".into(),
        };
        let scratch = create(root.path(), &identity).unwrap().dir;
        let dir = scratch.path().to_path_buf();
        for (working, spill) in [("datafusion-a", "spill-1"), ("datafusion-b", "spill-2")] {
            std::fs::create_dir(dir.join(working)).unwrap();
            std::fs::write(dir.join(working).join(spill), b"spilled").unwrap();
        }
        let mut steps = std::collections::HashMap::<String, usize>::new();
        let under = root.path().to_path_buf();
        BEFORE_STEP.set(Some(Box::new(move |name: &CStr| {
            let name = name.to_str().unwrap().to_owned();
            let step = steps.entry(name.clone()).or_default();
            *step += 1;
            // The directory is removed under the reclaim name it was moved to first.
            let dir = std::fs::read_dir(&under)
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.to_string_lossy().contains(RECLAIM_PREFIX))
                .unwrap();
            match (name.as_str(), *step) {
                // A spill file deleted before its unlink.
                ("spill-1", 1) => std::fs::remove_file(dir.join("datafusion-a/spill-1")).unwrap(),
                // A working directory deleted once emptied, before its rmdir.
                ("datafusion-a", 2) => std::fs::remove_dir(dir.join("datafusion-a")).unwrap(),
                // A working directory deleted (with its file) before it is opened.
                ("datafusion-b", 1) => std::fs::remove_dir_all(dir.join("datafusion-b")).unwrap(),
                _ => {}
            }
        })));
        let closed = scratch.close();
        BEFORE_STEP.set(None);
        closed.unwrap();
        let left: Vec<_> = std::fs::read_dir(root.path()).unwrap().collect();
        assert!(left.is_empty(), "scratch left behind: {left:?}");
    }

    fn quota_identity(fence: u64) -> TaskIdentityV3 {
        TaskIdentityV3 {
            execution_id: "e".into(),
            plan_digest: "0".repeat(64),
            stage_id: "sort".into(),
            task_id: "t".into(),
            fence,
            invocation_id: "i".into(),
        }
    }

    /// Entries the scanner cannot account for under a scratch name must refuse the quota (the
    /// scratch grant fails closed, `leftover_unknown`, `leftover_bytes` unbounded), never count
    /// as zero bytes.
    #[cfg(unix)]
    #[test]
    fn unknown_entries_are_never_zero_usage() {
        /// A case's setup: the scratch root, and a directory outside it.
        type Setup = fn(&Path, &Path);
        let elsewhere = tempfile::tempdir().unwrap();
        let cases: [(&str, Setup); 5] = [
            // A regular file under a scratch name: not a directory, so its size is unknown.
            // (A symbolic link under a scratch name is not payload: `symbolic_links_are_never_followed`.)
            ("file-named-as-scratch", |root, _| {
                std::fs::write(root.join(format!("{SCRATCH_PREFIX}file")), vec![1u8; 512]).unwrap();
            }),
            // A FIFO under a scratch name: not a directory and not a file, so unknown.
            ("fifo-named-as-scratch", |root, _| {
                mkfifo(&root.join(format!("{SCRATCH_PREFIX}fifo")));
            }),
            // An owner-less directory holding a FIFO: a non-metadata entry, its size unknown.
            ("fifo-in-unowned-directory", |root, _| {
                let dir = root.join(format!("{SCRATCH_PREFIX}unowned"));
                std::fs::create_dir(&dir).unwrap();
                mkfifo(&dir.join("pipe"));
            }),
            // An owner-less directory holding a symbolic link: not its metadata, so no payload is
            // affirmed for it (its owner cannot be read: refused, as before).
            ("link-in-unowned-directory", |root, elsewhere| {
                let dir = root.join(format!("{SCRATCH_PREFIX}linked"));
                std::fs::create_dir(&dir).unwrap();
                std::os::unix::fs::symlink(elsewhere, dir.join("payload")).unwrap();
            }),
            // An owner-less directory holding a spill: its owner cannot be read.
            ("spill-in-unowned-directory", |root, _| {
                let dir = root.join(format!("{SCRATCH_PREFIX}spilled"));
                std::fs::create_dir_all(dir.join("datafusion-a")).unwrap();
                std::fs::write(dir.join("datafusion-a").join("spill"), vec![1u8; 512]).unwrap();
            }),
        ];
        for (case, make) in cases {
            let root = tempfile::tempdir().unwrap();
            make(root.path(), elsewhere.path());
            let attempt = create(root.path(), &quota_identity(2)).unwrap();
            assert!(
                attempt.leftover_unknown.is_some(),
                "{case}: granted {attempt:?}"
            );
            assert_eq!(attempt.leftover_bytes, u64::MAX, "{case}");
        }
    }

    /// A same-task, lower-fence directory (its owner positively identified, live) whose tree
    /// holds a FIFO refuses the quota: its entry is unknown, not zero bytes. (Its spill is still
    /// counted; the refusal is the whole grant, so no partial count is trusted.)
    #[cfg(unix)]
    #[test]
    fn unknown_entry_in_an_owned_leftover_is_never_zero_usage() {
        let root = tempfile::tempdir().unwrap();
        let first = create(root.path(), &quota_identity(1)).unwrap();
        std::fs::write(first.dir.path().join("spill"), vec![1u8; 512]).unwrap();
        mkfifo(&first.dir.path().join("pipe"));
        let retry = create(root.path(), &quota_identity(2)).unwrap();
        assert!(retry.leftover_unknown.is_some(), "granted {retry:?}");
        assert_eq!(retry.leftover_bytes, u64::MAX);
    }

    /// Creates a FIFO at `path` (an entry that is neither a file nor a directory), with the
    /// system's `mkfifo` (rustix has no `mknodat` on macOS).
    #[cfg(unix)]
    fn mkfifo(path: &Path) {
        let status = std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .unwrap();
        assert!(status.success(), "mkfifo {}: {status}", path.display());
    }

    /// Owner-less directories, by their files: ordinary small metadata residue is counted at
    /// its measured size (never zero, never refused); metadata at the bound is still accepted;
    /// anything over the bound, or any name that is not this scratch's metadata, refuses the
    /// quota (`leftover_unknown`, the consumer's typed refusal).
    #[cfg(unix)]
    #[test]
    fn metadata_residue_is_bounded_and_counted() {
        // (case, the directory's files as (name, length), the counted bytes or `None`: refused)
        /// A directory's files, as (name, length).
        type Files = &'static [(&'static str, u64)];
        let cases: [(&str, Files, Option<u64>); 5] = [
            (
                "small-residue",
                &[(OWNER_FILE, 12), (OWNER_PARTIAL, 5)],
                Some(17),
            ),
            (
                "at-the-limit",
                &[(OWNER_FILE, METADATA_LIMIT)],
                Some(METADATA_LIMIT),
            ),
            ("over-the-limit", &[(OWNER_FILE, METADATA_LIMIT + 1)], None),
            ("unknown-name", &[("notes", 10)], None),
            (
                "unknown-name-with-residue",
                &[(OWNER_FILE, 12), ("notes", 10)],
                None,
            ),
        ];
        for (case, files, expected) in cases {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join(format!("{SCRATCH_PREFIX}{case}"));
            std::fs::create_dir(&dir).unwrap();
            for (name, len) in files {
                std::fs::write(dir.join(name), vec![7u8; *len as usize]).unwrap();
            }
            let attempt = create(root.path(), &quota_identity(2)).unwrap();
            match expected {
                Some(bytes) => {
                    assert_eq!(attempt.leftover_unknown, None, "{case}: refused");
                    assert_eq!(attempt.leftover_bytes, bytes, "{case}: counted");
                }
                None => {
                    assert!(
                        attempt.leftover_unknown.is_some(),
                        "{case}: granted {attempt:?}"
                    );
                    assert_eq!(attempt.leftover_bytes, u64::MAX, "{case}");
                }
            }
        }
    }

    /// A held lock is no evidence that a directory holds no payload. An unowned staging or
    /// reclaiming directory whose lock is held (the test holds a real `flock` on it, as a live
    /// attempt or reclaimer would) is measured: validated metadata residue is counted at its
    /// size, and anything else under it refuses the quota.
    #[cfg(unix)]
    #[test]
    fn held_unowned_directories_are_measured_not_skipped() {
        /// A directory's files, as (path under it, length); parents are created.
        type Files = &'static [(&'static str, u64)];
        // (directory name, its files, the counted bytes or `None`: refused)
        let cases: [(&str, Files, Option<u64>); 5] = [
            ("axon-stage-held", &[], Some(0)),
            ("axon-stage-held-residue", &[(OWNER_PARTIAL, 5)], Some(5)),
            (
                "axon-stage-held-spill",
                &[("datafusion-a/spill", 512)],
                None,
            ),
            (
                "axon-reclaim-held-spill",
                &[("datafusion-a/spill", 512)],
                None,
            ),
            ("axon-reclaim-held-residue", &[(OWNER_PARTIAL, 5)], Some(5)),
        ];
        for (name, files, expected) in cases {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join(name);
            std::fs::create_dir(&dir).unwrap();
            let held = std::fs::File::create(dir.join(LOCK_FILE)).unwrap();
            assert!(try_lock(&held).unwrap(), "{name}: the test holds the lock");
            for (path, len) in files {
                std::fs::create_dir_all(dir.join(path).parent().unwrap()).unwrap();
                std::fs::write(dir.join(path), vec![7u8; *len as usize]).unwrap();
            }
            let attempt = create(root.path(), &quota_identity(2)).unwrap();
            match expected {
                Some(bytes) => {
                    assert_eq!(attempt.leftover_unknown, None, "{name}: refused");
                    assert_eq!(attempt.leftover_bytes, bytes, "{name}: counted");
                }
                None => {
                    assert!(
                        attempt.leftover_unknown.is_some(),
                        "{name}: granted {attempt:?}"
                    );
                    assert_eq!(attempt.leftover_bytes, u64::MAX, "{name}");
                }
            }
            drop(held);
        }
    }
}
