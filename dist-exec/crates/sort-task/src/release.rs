//! Settling an invocation's scratch directory: DataFusion releases it, then it is removed.
//!
//! Dropping a plan does not end its spill files. It aborts DataFusion's spawned tasks (a spill
//! reader holds its file, the file's working directory and the disk manager), and Tokio drops an
//! aborted task's future later, on a runtime worker, deleting the file then. Until then
//! DataFusion may delete entries of the scratch directory, or, through its disk manager, create
//! them. Every such holder keeps its disk manager alive, so once none does, nothing but the
//! invocation touches the directory.
//!
//! An invocation settles its directory before it answers, and on success before its receipt
//! exists, within the task's deadline ([`Cleanup::settle`]):
//!
//! - **Released** in time: the directory is removed; a removal that fails fails the invocation
//!   (typed, before any receipt).
//! - **Not released** by the deadline ([`Release::TimedOut`]): nothing is removed (an open spill
//!   file would keep its disk after its name is gone) and the invocation fails typed. The
//!   directory stays locked and owned by the shared drainer until DataFusion lets go, then is
//!   removed; a removal that fails leaves it, unlocked and still marked, to a reclaimer.
//!
//! An invocation cancelled before its directory is settled hands it to the drainer the same way.
use std::any::Any;
use std::path::PathBuf;
use std::sync::atomic::{fence, AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

use axon_scan_leaf::Clock;
use axon_scan_task::LeafErrorKindV1;
use datafusion::execution::DiskManager;

use crate::scratch::ScratchDir;
use crate::{error, SortError};

/// How often an invocation looks whether DataFusion has released its scratch directory.
const POLL: Duration = Duration::from_millis(1);
/// How often the drainer looks.
const DRAIN_POLL: Duration = Duration::from_millis(5);

/// What waiting for DataFusion to release the scratch directory found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Release {
    /// Nothing of DataFusion's holds it: it can be removed.
    Released,
    /// At the task's deadline, this many references of DataFusion's still held it.
    TimedOut { holders: usize },
}

/// References to the invocation's disk managers beyond its own.
fn holders(disks: &[Arc<DiskManager>]) -> usize {
    disks
        .iter()
        .map(|disk| Arc::strong_count(disk).saturating_sub(1))
        .sum()
}

struct Deferred {
    dir: ScratchDir,
    disks: Vec<Arc<DiskManager>>,
    probe: Option<SpillProbe>,
}

impl Deferred {
    fn settle(self) {
        fence(Ordering::Acquire);
        drop(self.disks);
        if let Some(probe) = &self.probe {
            probe.removing();
        }
        let _ = self.dir.close();
    }
}

static DRAINER: OnceLock<Option<mpsc::Sender<Deferred>>> = OnceLock::new();

fn drain_pending(receiver: mpsc::Receiver<Deferred>) {
    let mut pending: Vec<Deferred> = Vec::new();
    loop {
        if pending.is_empty() {
            match receiver.recv() {
                Ok(next) => pending.push(next),
                Err(_) => return,
            }
        } else {
            match receiver.recv_timeout(DRAIN_POLL) {
                Ok(next) => pending.push(next),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    // The process-wide sender normally outlives the drainer.
                    std::mem::forget(pending);
                    return;
                }
            }
        }
        pending.extend(receiver.try_iter().take(63));
        let mut i = 0;
        while i < pending.len() {
            if holders(&pending[i].disks) == 0 {
                pending.swap_remove(i).settle();
            } else {
                i += 1;
            }
        }
    }
}

/// Waits until nothing of DataFusion's holds `disks`, or the task's deadline.
async fn wait(
    disks: &[Arc<DiskManager>],
    clock: &dyn Clock,
    deadline_at_ms: u64,
    probe: Option<&SpillProbe>,
) -> Release {
    loop {
        let holders = holders(disks);
        if holders == 0 {
            // Pairs with the holders' last (releasing) decrements: their deletes are done.
            fence(Ordering::Acquire);
            return Release::Released;
        }
        if clock.now_ms() >= deadline_at_ms {
            return Release::TimedOut { holders };
        }
        if let Some(probe) = probe {
            probe.waiting();
        }
        tokio::time::sleep(POLL).await;
    }
}

/// An invocation's scratch directory and what DataFusion was given of it (its disk managers),
/// until it is settled. Dropped unsettled (a cancelled invocation), it goes to the drainer.
pub(crate) struct Cleanup {
    dir: Option<ScratchDir>,
    disks: Vec<Arc<DiskManager>>,
    probe: Option<SpillProbe>,
}

impl Cleanup {
    pub(crate) fn new(dir: ScratchDir, probe: Option<SpillProbe>) -> Self {
        Self {
            dir: Some(dir),
            disks: Vec::new(),
            probe,
        }
    }

    /// Records a disk manager rooted in the directory.
    pub(crate) fn track(&mut self, disk: &Arc<DiskManager>) {
        self.disks.push(Arc::clone(disk));
        if let Some(probe) = &self.probe {
            probe.track(disk);
        }
    }

    /// The unsettled directory, taken out to be settled (`None` once it was).
    pub(crate) fn take(&mut self) -> Option<Cleanup> {
        let dir = self.dir.take()?;
        Some(Cleanup {
            dir: Some(dir),
            disks: std::mem::take(&mut self.disks),
            probe: self.probe.clone(),
        })
    }

    /// Waits, until `deadline_at_ms` on `clock`, for DataFusion to release the directory, then
    /// removes it. Not released by then: the directory goes to the drainer and the invocation
    /// fails with a typed deadline error. Cancelled meanwhile: the directory goes to the drainer.
    pub(crate) async fn settle(
        mut self,
        clock: &dyn Clock,
        deadline_at_ms: u64,
    ) -> Result<(), SortError> {
        match wait(&self.disks, clock, deadline_at_ms, self.probe.as_ref()).await {
            Release::Released => {
                let Some(dir) = self.dir.take() else {
                    return Ok(());
                };
                // The last references: DataFusion deletes its working directories here.
                drop(std::mem::take(&mut self.disks));
                if let Some(probe) = &self.probe {
                    probe.removing();
                }
                dir.close().map_err(|e| {
                    error(
                        LeafErrorKindV1::Internal,
                        format!("removing the scratch directory: {e}"),
                    )
                    .into()
                })
            }
            Release::TimedOut { holders } => {
                let path = self
                    .dir
                    .as_ref()
                    .expect("unsettled directory")
                    .path()
                    .to_owned();
                self.drain();
                Err(SortError::ScratchBusy {
                    deadline_at_ms,
                    holders,
                    path,
                })
            }
        }
    }

    /// Keeps the directory locked until nothing of DataFusion's holds it, then removes it (at
    /// once when nothing does; otherwise on the shared drainer). A removal that fails leaves the
    /// directory, unlocked and still marked, to a reclaimer.
    fn drain(&mut self) {
        let Some(dir) = self.dir.take() else {
            return;
        };
        let deferred = Deferred {
            dir,
            disks: std::mem::take(&mut self.disks),
            probe: self.probe.clone(),
        };
        if holders(&deferred.disks) == 0 {
            deferred.settle();
            return;
        }
        let sender = DRAINER.get_or_init(|| {
            let (sender, receiver) = mpsc::channel();
            std::thread::Builder::new()
                .name("axon-scratch-drain".into())
                .spawn(move || drain_pending(receiver))
                .ok()
                .map(|_| sender)
        });
        // If the drainer is unavailable, retain the lock for the process's lifetime.
        // The startup sweep can reclaim the directory after restarting.
        match sender {
            Some(sender) => {
                if let Err(mpsc::SendError(unsent)) = sender.send(deferred) {
                    std::mem::forget(unsent);
                }
            }
            None => std::mem::forget(deferred),
        }
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        self.drain();
    }
}

/// Test-only: watches, and with [`SpillProbe::hold`] also holds, what an invocation gives
/// DataFusion of its scratch directory, as a DataFusion task that outlives its plan would.
#[doc(hidden)]
#[derive(Clone, Default)]
pub struct SpillProbe(Arc<Probe>);

#[derive(Default)]
struct Probe {
    hold: bool,
    tracked: Mutex<Vec<Weak<DiskManager>>>,
    held: Mutex<Vec<Box<dyn Any + Send + Sync>>>,
    held_files: Mutex<Vec<PathBuf>>,
    waiting: AtomicBool,
    notify: tokio::sync::Notify,
    alive_at_removal: Mutex<Vec<usize>>,
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl SpillProbe {
    /// Watches only.
    pub fn observe() -> Self {
        Self::default()
    }

    /// Also holds each disk manager, and one spill file created through it, until
    /// [`SpillProbe::release`].
    pub fn hold() -> Self {
        Self(Arc::new(Probe {
            hold: true,
            ..Probe::default()
        }))
    }

    pub(crate) fn track(&self, disk: &Arc<DiskManager>) {
        locked(&self.0.tracked).push(Arc::downgrade(disk));
        if self.0.hold {
            if let Ok(file) = disk.create_tmp_file("axon spill probe") {
                if let Some(path) = file.path() {
                    locked(&self.0.held_files).push(path.to_path_buf());
                }
                locked(&self.0.held).push(Box::new(file));
            }
            locked(&self.0.held).push(Box::new(Arc::clone(disk)));
        }
    }

    pub(crate) fn waiting(&self) {
        if !self.0.waiting.swap(true, Ordering::SeqCst) {
            self.0.notify.notify_one();
        }
    }

    pub(crate) fn removing(&self) {
        let alive = locked(&self.0.tracked)
            .iter()
            .filter(|disk| disk.strong_count() > 0)
            .count();
        locked(&self.0.alive_at_removal).push(alive);
    }

    /// Resolves once the invocation waits for a holder to release its scratch directory.
    pub async fn wait_requested(&self) {
        if !self.0.waiting.load(Ordering::SeqCst) {
            self.0.notify.notified().await;
        }
    }

    /// Whether the invocation has waited for a holder.
    pub fn was_waited_for(&self) -> bool {
        self.0.waiting.load(Ordering::SeqCst)
    }

    /// Drops what it holds.
    pub fn release(&self) {
        locked(&self.0.held).clear();
    }

    /// The spill files it holds (or held).
    pub fn held_files(&self) -> Vec<PathBuf> {
        locked(&self.0.held_files).clone()
    }

    /// For each removal of the scratch directory, how many of the invocation's disk managers
    /// were still alive (held by something of DataFusion's) when it began.
    pub fn alive_at_removal(&self) -> Vec<usize> {
        locked(&self.0.alive_at_removal).clone()
    }
}

impl std::fmt::Debug for SpillProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillProbe")
            .field("hold", &self.0.hold)
            .finish()
    }
}

impl PartialEq for SpillProbe {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for SpillProbe {}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_scan_leaf::ManualClock;
    use axon_scan_task::v3::TaskIdentityV3;
    use datafusion::execution::disk_manager::DiskManagerBuilder;

    #[tokio::test]
    async fn held_disk_returns_scratch_busy_before_wire_conversion() {
        let root = tempfile::tempdir().unwrap();
        let identity = TaskIdentityV3 {
            execution_id: "e".into(),
            plan_digest: "0".repeat(64),
            stage_id: "sort".into(),
            task_id: "t".into(),
            fence: 1,
            invocation_id: "i".into(),
        };
        let dir = crate::scratch::create(root.path(), &identity).unwrap().dir;
        let path = dir.path().to_owned();
        let mut cleanup = Cleanup::new(dir, None);
        let holder = Arc::new(DiskManagerBuilder::default().build().unwrap());
        cleanup.track(&holder);
        let error = cleanup.settle(&ManualClock::new(42), 42).await.unwrap_err();
        assert!(matches!(&error, SortError::ScratchBusy {
            deadline_at_ms: 42, holders: 1, path: held
        } if held == &path));
        assert_eq!(
            axon_scan_task::LeafErrorV1::from(error).kind,
            LeafErrorKindV1::LimitExceeded
        );
        drop(holder);
        tokio::time::timeout(Duration::from_secs(10), async {
            while root.path().read_dir().unwrap().next().is_some() {
                tokio::time::sleep(DRAIN_POLL).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_held_directory_does_not_block_other_deferred_cleanup() {
        let root = tempfile::tempdir().unwrap();
        let defer = |task_id: &str| {
            let identity = TaskIdentityV3 {
                execution_id: "e".into(),
                plan_digest: "0".repeat(64),
                stage_id: "sort".into(),
                task_id: task_id.into(),
                fence: 1,
                invocation_id: "i".into(),
            };
            let dir = crate::scratch::create(root.path(), &identity).unwrap().dir;
            let path = dir.path().to_owned();
            let holder = Arc::new(DiskManagerBuilder::default().build().unwrap());
            let mut cleanup = Cleanup::new(dir, None);
            cleanup.track(&holder);
            drop(cleanup);
            (path, holder)
        };
        let (held_path, held) = defer("held");
        let (released_path, released) = defer("released");
        drop(released);
        let wait_removed = |path: PathBuf| async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                while path.exists() {
                    tokio::time::sleep(DRAIN_POLL).await;
                }
            })
            .await
            .unwrap();
        };
        wait_removed(released_path).await;
        assert!(held_path.exists());
        drop(held);
        wait_removed(held_path).await;
    }
}
