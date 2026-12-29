//! Opt-in local receipt journal. Each invocation has exactly one immutable binding.
//! A durable pending record is never a reason to start the computation again.
//! A lock protects short file operations, never the two-table execution.
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{ErrorKind, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    time::{Duration, Instant},
};

use axon_object_commit::checksum::sha256_hex;
use axon_scan_leaf::{Clock, EpochClock, SystemClock};
use rustix::process::geteuid;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{canonical, execute_bound, input::digest, Refusal, Request};

const MAX_RECORD: u64 = 4096;
const MAX_RECORDS: usize = 4096;
const MAX_AGE_MS: u64 = 86_401_000;
const TEMP: &str = ".writing";

type Result<T> = std::result::Result<T, Refusal>;

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Binding {
    version: u8,
    invocation: String,
    request_sha256: String,
    scope: String,
    branch: String,
    publication_sha256: String,
    deadline_ms: u64,
    expires_ms: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
enum Status {
    Pending,
    Committed { completed_ms: u64, receipt: Value },
    Rejected(Refusal),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    binding: Binding,
    status: Status,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Record {
    entry: Entry,
    sha256: String,
}

fn now() -> Result<u64> {
    match EpochClock.now_ms() {
        0 => Err(Refusal::Unavailable),
        ms => Ok(ms),
    }
}

impl Entry {
    fn pending(request: &Request, approved: &str) -> Self {
        Self {
            binding: Binding {
                version: 1,
                invocation: request.invocation.clone(),
                request_sha256: approved.into(),
                scope: request.scope.clone(),
                branch: request.branch.clone(),
                publication_sha256: request.publication_sha256.clone(),
                deadline_ms: request.deadline_ms,
                expires_ms: request.publication.expires_ms,
            },
            status: Status::Pending,
        }
    }

    fn answer(self, approved: &str) -> Result<Vec<u8>> {
        let b = self.binding;
        if b.request_sha256 != approved {
            return Err(Refusal::Integrity);
        }
        if now()? >= b.expires_ms {
            return Err(Refusal::Expired);
        }
        match self.status {
            Status::Pending => Err(Refusal::Unknown),
            Status::Rejected(reason) => Err(reason),
            Status::Committed {
                completed_ms,
                receipt,
            } => {
                let mut body = receipt.clone();
                let checksum = body
                    .as_object_mut()
                    .and_then(|v| v.remove("receipt_sha256"));
                if completed_ms == 0
                    || completed_ms >= b.expires_ms.min(b.deadline_ms)
                    || receipt["invocation"] != b.invocation
                    || receipt["publication_sha256"] != b.publication_sha256
                    || checksum != Some(json!(sha256_hex(&canonical(&body)?)))
                {
                    return Err(Refusal::Integrity);
                }
                canonical(&receipt)
            }
        }
    }
}

fn unavailable(_: std::io::Error) -> Refusal {
    Refusal::Unavailable
}

// All participants use the same operator-owned, dedicated directory. It and its
// ancestors must not be renamed, restored or modified outside this protocol.
struct Directory<'a> {
    root: &'a Path,
    guard: File,
}

impl<'a> Directory<'a> {
    fn lock(root: &'a Path) -> Result<Self> {
        if !root.is_absolute() || root.canonicalize().map_err(unavailable)? != root {
            return Err(Refusal::Invalid);
        }
        let guard = File::open(root).map_err(unavailable)?;
        let meta = guard.metadata().map_err(unavailable)?;
        if !meta.is_dir() || meta.mode() & 0o777 != 0o700 || meta.uid() != geteuid().as_raw() {
            return Err(Refusal::Invalid);
        }
        let start = Instant::now();
        loop {
            match guard.try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) if start.elapsed() < Duration::from_millis(500) => {
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(_) => return Err(Refusal::Unavailable),
            }
        }
        // A previous writer may have died just after rename and before syncing
        // the directory. Never acknowledge its now-visible record before this sync.
        guard.sync_all().map_err(unavailable)?;
        Ok(Self { root, guard })
    }

    fn regular(&self, name: &str) -> Result<bool> {
        match fs::symlink_metadata(self.root.join(name)) {
            Ok(meta)
                if meta.is_file()
                    && meta.nlink() == 1
                    && meta.uid() == geteuid().as_raw()
                    && meta.mode() & 0o077 == 0
                    && meta.len() <= MAX_RECORD =>
            {
                Ok(true)
            }
            Ok(_) => Err(Refusal::Integrity),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(_) => Err(Refusal::Unavailable),
        }
    }

    fn read(&self, id: &str) -> Result<Option<Entry>> {
        if !digest(id) {
            return Err(Refusal::Invalid);
        }
        if !self.regular(id)? {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        File::open(self.root.join(id))
            .map_err(unavailable)?
            .take(MAX_RECORD + 1)
            .read_to_end(&mut bytes)
            .map_err(unavailable)?;
        let record: Record = serde_json::from_slice(&bytes).map_err(|_| Refusal::Integrity)?;
        let b = &record.entry.binding;
        if b.version != 1
            || b.invocation != id
            || !digest(&b.request_sha256)
            || !digest(&b.scope)
            || !digest(&b.branch)
            || !digest(&b.publication_sha256)
            || record.sha256 != sha256_hex(&canonical(&record.entry)?)
            || bytes != canonical(&record)?
        {
            return Err(Refusal::Integrity);
        }
        Ok(Some(record.entry))
    }

    // A crash may leave this unselected file. It is never promoted by recovery.
    fn drop_temp(&self) -> Result<()> {
        if self.regular(TEMP)? {
            fs::remove_file(self.root.join(TEMP)).map_err(unavailable)?;
        }
        Ok(())
    }

    fn replace(&self, entry: Entry) -> Result<()> {
        self.drop_temp()?;
        let name = self.root.join(&entry.binding.invocation);
        let sha256 = sha256_hex(&canonical(&entry)?);
        let bytes = canonical(&Record { entry, sha256 })?;
        if bytes.len() as u64 > MAX_RECORD {
            return Err(Refusal::Limit);
        }
        let temp = self.root.join(TEMP);
        let mut out = OpenOptions::new()
            .mode(0o600)
            .write(true)
            .create_new(true)
            .open(&temp)
            .map_err(unavailable)?;
        out.write_all(&bytes).map_err(unavailable)?;
        out.sync_all().map_err(unavailable)?;
        fs::rename(&temp, name).map_err(unavailable)?;
        self.guard.sync_all().map_err(unavailable)
    }

    fn names(&self) -> Result<Vec<String>> {
        let mut names = Vec::new();
        for item in fs::read_dir(self.root).map_err(unavailable)? {
            let name = item
                .map_err(unavailable)?
                .file_name()
                .into_string()
                .map_err(|_| Refusal::Integrity)?;
            if name == TEMP {
                continue;
            }
            if !digest(&name) {
                return Err(Refusal::Integrity);
            }
            names.push(name);
            if names.len() > MAX_RECORDS {
                return Err(Refusal::Limit);
            }
        }
        Ok(names)
    }
}

/// Load an already committed receipt only. A missing record never triggers execution.
pub fn lookup(root: &Path, invocation: &str, approved: &str) -> Result<Vec<u8>> {
    Directory::lock(root)?
        .read(invocation)?
        .ok_or(Refusal::NotFound)?
        .answer(approved)
}

/// Persist a pending claim before scanning. Replays never run a second task pair.
/// This synchronous host API does filesystem I/O and must run outside an async executor.
pub fn submit(root: &Path, raw: &[u8], approved: &str) -> Result<Vec<u8>> {
    let start = now()?;
    let elapsed = SystemClock::default();
    let request = Request::parse(raw, approved)?;
    let mut entry = Entry::pending(&request, approved);
    let id = &entry.binding.invocation;
    {
        let dir = Directory::lock(root)?;
        if let Some(prior) = dir.read(id)? {
            if prior.binding != entry.binding {
                return Err(Refusal::Integrity);
            }
            return prior.answer(approved);
        }
        if now()? >= entry.binding.expires_ms.min(entry.binding.deadline_ms) {
            return Err(Refusal::Expired);
        }
        if entry.binding.expires_ms > start.saturating_add(MAX_AGE_MS)
            || dir.names()?.len() >= MAX_RECORDS
        {
            return Err(Refusal::Limit);
        }
        // Include the journal's own directory entry in the first durability barrier.
        File::open(root.parent().ok_or(Refusal::Invalid)?)
            .map_err(unavailable)?
            .sync_all()
            .map_err(unavailable)?;
        dir.replace(Entry::pending(&request, approved))?;
    }
    let answer = futures::executor::block_on(execute_bound(request, approved, start, elapsed));
    let completed_ms = now()?;
    entry.status = match answer {
        Ok(bytes) if completed_ms < entry.binding.deadline_ms.min(entry.binding.expires_ms) => {
            Status::Committed {
                completed_ms,
                receipt: serde_json::from_slice(&bytes).map_err(|_| Refusal::Execution)?,
            }
        }
        Ok(_) => Status::Rejected(Refusal::Expired),
        Err(reason) => Status::Rejected(reason),
    };
    let dir = Directory::lock(root)?;
    let prior = dir.read(id)?.ok_or(Refusal::Unknown)?;
    if prior.binding != entry.binding || !matches!(prior.status, Status::Pending) {
        return Err(Refusal::Integrity);
    }
    let id = id.clone();
    dir.replace(entry)?;
    dir.read(&id)?.ok_or(Refusal::Unknown)?.answer(approved)
}

/// Remove expired records only. The bounded sweep is safe to restart after any deletion.
pub fn prune(root: &Path) -> Result<Vec<u8>> {
    let dir = Directory::lock(root)?;
    dir.drop_temp()?;
    let names = dir.names()?;
    let cutoff = now()?;
    let mut removed = 0;
    for name in &names {
        let entry = dir.read(name)?.ok_or(Refusal::Integrity)?;
        if entry.binding.expires_ms <= cutoff {
            fs::remove_file(root.join(name)).map_err(unavailable)?;
            removed += 1;
        }
    }
    dir.guard.sync_all().map_err(unavailable)?;
    canonical(&json!({"removed":removed,"retained":names.len()-removed}))
}
