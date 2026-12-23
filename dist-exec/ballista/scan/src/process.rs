use std::path::{Path, PathBuf};
use std::sync::{OnceLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use datafusion::common::Result;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;

use crate::host::host_error;

const MIB: u64 = 1024 * 1024;
pub(crate) const QUERY_BYTES: usize = 1024 * 1024 * 1024;
pub(crate) const SCRATCH_BYTES: u64 = 4096 * MIB;
const START_FREE: u64 = 5120 * MIB;
const MIN_FREE: u64 = 512 * MIB;
const EXIT_GRACE: Duration = Duration::from_secs(30);
const DISK_INTERVAL: Duration = Duration::from_millis(100);
const EXIT_DEADLINE: i32 = 124;

pub const MAX_PART_BYTES: usize = 8 * MIB as usize;

static SCRATCH_ROOT: OnceLock<PathBuf> = OnceLock::new();

/// Validate the container before allowing a production query to start.
pub fn prepare_guest_process(scratch: &Path) -> Result<()> {
    check_allocator(std::env::var("MALLOC_ARENA_MAX").ok().as_deref())?;
    let metadata = scratch
        .symlink_metadata()
        .map_err(|_| host_error("guest_scratch_invalid"))?;
    if !metadata.is_dir() {
        return Err(host_error("guest_scratch_invalid"));
    }
    let scratch = scratch
        .canonicalize()
        .map_err(|_| host_error("guest_scratch_invalid"))?;
    check_filesystem(filesystem(&scratch)?)?;
    if scratch
        .read_dir()
        .map_err(|_| host_error("guest_scratch_invalid"))?
        .next()
        .is_some()
    {
        return Err(host_error("guest_scratch_not_empty"));
    }

    install_guest_logging()?;
    SCRATCH_ROOT
        .set(scratch)
        .map_err(|_| host_error("guest_already_prepared"))
}

fn install_guest_logging() -> Result<()> {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(std::io::stderr)
                .with_filter(filter_fn(|meta| {
                    *meta.level() <= tracing::Level::INFO
                        && meta.target() == "axon_ballista_scan::host"
                })),
        )
        .try_init()
        .map_err(|_| host_error("guest_logging_unavailable"))?;
    std::panic::set_hook(Box::new(|_| {
        use std::io::Write;
        let _ = writeln!(std::io::stderr(), "guest_panicked");
    }));
    Ok(())
}

pub(crate) fn scratch_root() -> Result<&'static Path> {
    SCRATCH_ROOT
        .get()
        .map(PathBuf::as_path)
        .ok_or_else(|| host_error("guest_not_prepared"))
}

fn check_allocator(value: Option<&str>) -> Result<()> {
    if value != Some("2") {
        return Err(host_error("guest_allocator_invalid"));
    }
    Ok(())
}

fn check_filesystem((memory_backed, free): (bool, u64)) -> Result<()> {
    if memory_backed {
        return Err(host_error("guest_scratch_memory_backed"));
    }
    if free < START_FREE {
        return Err(host_error("guest_scratch_low_space"));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn filesystem(path: &Path) -> Result<(bool, u64)> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| host_error("guest_scratch_invalid"))?;
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: path is NUL-terminated and stat points to writable storage.
    if unsafe { libc::statfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return Err(host_error("guest_scratch_unavailable"));
    }
    // SAFETY: A successful statfs initialized the output.
    let stat = unsafe { stat.assume_init() };
    let memory_backed = matches!(stat.f_type as u32, 0x0102_1994 | 0x8584_58f6);
    let free = stat.f_bavail.saturating_mul(stat.f_bsize as _);
    Ok((memory_backed, free))
}

#[cfg(not(target_os = "linux"))]
fn filesystem(_path: &Path) -> Result<(bool, u64)> {
    Err(host_error("guest_scratch_unsupported_platform"))
}

struct GuardThread {
    stop: mpsc::Sender<()>,
    thread: Option<JoinHandle<()>>,
}

impl GuardThread {
    fn start(name: &str, run: impl FnOnce(mpsc::Receiver<()>) + Send + 'static) -> Result<Self> {
        let (stop, receiver) = mpsc::channel();
        let thread = thread::Builder::new()
            .name(name.into())
            .spawn(move || run(receiver))
            .map_err(|_| host_error("guest_guard_thread_failed"))?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}

impl Drop for GuardThread {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Keeps an independent OS thread armed until the guest exits or orderly
/// shutdown completes. `deadline` is the query deadline on a monotonic clock.
pub struct GuestExitTimer {
    _guard: GuardThread,
}

impl GuestExitTimer {
    pub fn start(deadline: Instant) -> Result<Self> {
        let expires = deadline
            .checked_add(EXIT_GRACE)
            .ok_or_else(|| host_error("guest_deadline_invalid"))?;
        Self::at(expires)
    }

    fn at(expires: Instant) -> Result<Self> {
        let guard = GuardThread::start("axon-guest-exit", move |stop| {
            if stop.recv_timeout(expires.saturating_duration_since(Instant::now()))
                == Err(mpsc::RecvTimeoutError::Timeout)
            {
                #[cfg(target_os = "linux")]
                // SAFETY: _exit terminates all threads without running exit handlers.
                unsafe {
                    libc::_exit(EXIT_DEADLINE);
                }
                #[cfg(not(target_os = "linux"))]
                std::process::exit(EXIT_DEADLINE);
            }
        })?;
        Ok(Self { _guard: guard })
    }
}

pub(crate) struct ScratchMonitor {
    _guard: GuardThread,
}

impl ScratchMonitor {
    pub(crate) fn start(
        path: PathBuf,
        cancel: tokio::sync::watch::Sender<Option<&'static str>>,
    ) -> Result<Self> {
        check_usage(&path).map_err(host_error)?;
        let guard = GuardThread::start("axon-guest-scratch", move |stop| {
            while stop.recv_timeout(DISK_INTERVAL) == Err(mpsc::RecvTimeoutError::Timeout) {
                if let Err(reason) = check_usage(&path) {
                    request_cancel(&cancel, reason);
                    break;
                }
            }
        })?;
        Ok(Self { _guard: guard })
    }
}

pub(crate) fn request_cancel(
    cancel: &tokio::sync::watch::Sender<Option<&'static str>>,
    reason: &'static str,
) {
    cancel.send_if_modified(|outcome| {
        if outcome.is_some() {
            return false;
        }
        *outcome = Some(reason);
        true
    });
}

pub(crate) fn check_usage(path: &Path) -> std::result::Result<(), &'static str> {
    let (_, free) = filesystem(path).map_err(|_| "guest_scratch_unavailable")?;
    if free < MIN_FREE {
        return Err("guest_scratch_low_space");
    }
    directory_size(path, SCRATCH_BYTES).map(|_| ())
}

fn directory_size(path: &Path, limit: u64) -> std::result::Result<u64, &'static str> {
    let missing = |error: &std::io::Error| error.kind() == std::io::ErrorKind::NotFound;
    let entries = match path.read_dir() {
        Ok(entries) => entries,
        Err(error) if missing(&error) => return Ok(0),
        Err(_) => return Err("guest_scratch_unavailable"),
    };
    let mut remaining = limit;
    for entry in entries {
        let entry = entry.map_err(|_| "guest_scratch_unavailable")?;
        let meta = match entry.path().symlink_metadata() {
            Ok(meta) => meta,
            Err(error) if missing(&error) => continue,
            Err(_) => return Err("guest_scratch_unavailable"),
        };
        let size = if meta.is_dir() {
            directory_size(&entry.path(), remaining)?
        } else if meta.is_file() {
            meta.len()
        } else {
            return Err("guest_scratch_invalid");
        };
        remaining = remaining.checked_sub(size).ok_or("guest_scratch_limit")?;
    }
    Ok(limit - remaining)
}

/// Accounts for complete encoded Arrow parts, including their schema and IPC framing.
#[derive(Default)]
pub struct GuestResultBudget {
    parts: usize,
    bytes: usize,
}

impl GuestResultBudget {
    pub fn add_part(&mut self, encoded_bytes: usize) -> Result<()> {
        if !(1..=MAX_PART_BYTES).contains(&encoded_bytes) {
            return Err(host_error("guest_part_limit"));
        }
        if self.parts == 128 || encoded_bytes > QUERY_BYTES - self.bytes {
            return Err(host_error("guest_result_limit"));
        }
        self.parts += 1;
        self.bytes += encoded_bytes;
        Ok(())
    }

    pub fn totals(&self) -> (usize, usize) {
        (self.parts, self.bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_checks_enforce_allocator_filesystem_and_starting_free_space() {
        for value in [None, Some("1"), Some("02"), Some("2 ")] {
            assert!(check_allocator(value).is_err());
        }
        assert!(check_allocator(Some("2")).is_ok());
        assert!(check_filesystem((true, START_FREE + 1)).is_err());
        assert!(check_filesystem((false, START_FREE - 1)).is_err());
        assert!(check_filesystem((false, START_FREE)).is_ok());
        assert!(check_filesystem((false, START_FREE + 1)).is_ok());
        #[cfg(target_os = "linux")]
        assert!(filesystem(Path::new("/dev/shm")).unwrap().0);
    }

    #[test]
    fn scratch_counts_nested_shuffle_and_spill_files_at_the_same_limit() {
        let root = tempfile::tempdir().unwrap();
        let stage = root.path().join("stage");
        std::fs::create_dir(&stage).unwrap();
        let shuffle = std::fs::File::create(stage.join("shuffle")).unwrap();
        let spill = std::fs::File::create(root.path().join("spill")).unwrap();
        shuffle.set_len(SCRATCH_BYTES / 2).unwrap();
        for offset in [1, 0] {
            spill.set_len(SCRATCH_BYTES / 2 - offset).unwrap();
            assert_eq!(
                directory_size(root.path(), SCRATCH_BYTES),
                Ok(SCRATCH_BYTES - offset)
            );
        }
        spill.set_len(SCRATCH_BYTES / 2 + 1).unwrap();
        assert_eq!(
            directory_size(root.path(), SCRATCH_BYTES),
            Err("guest_scratch_limit")
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn scratch_monitor_cancels_and_preserves_the_failure_reason() {
        let root = tempfile::tempdir().unwrap();
        let (cancel, mut outcome) = tokio::sync::watch::channel(None);
        let _monitor = ScratchMonitor::start(root.path().to_owned(), cancel.clone()).unwrap();
        std::fs::File::create(root.path().join("shuffle"))
            .unwrap()
            .set_len(SCRATCH_BYTES + 1)
            .unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(3), outcome.changed())
                    .await
                    .unwrap()
                    .unwrap();
            });
        request_cancel(&cancel, "query cancelled");
        assert_eq!(*outcome.borrow(), Some("guest_scratch_limit"));
    }

    #[test]
    fn result_limits_charge_framed_bytes_and_parts_only_on_success() {
        let mut result = GuestResultBudget::default();
        assert!(result.add_part(MAX_PART_BYTES + 1).is_err());
        assert!(result.add_part(0).is_err());
        for _ in 0..127 {
            result.add_part(MAX_PART_BYTES).unwrap();
        }
        assert_eq!(result.totals(), (127, QUERY_BYTES - MAX_PART_BYTES));
        result.add_part(MAX_PART_BYTES).unwrap();
        assert_eq!(result.totals(), (128, QUERY_BYTES));
        assert!(result.add_part(1).is_err());
        assert_eq!(result.totals(), (128, QUERY_BYTES));

        let mut tiny = GuestResultBudget::default();
        for _ in 0..128 {
            tiny.add_part(1).unwrap();
        }
        assert!(tiny.add_part(1).is_err());
        assert_eq!(tiny.totals(), (128, 128));
    }

    #[test]
    #[ignore = "run in the logging test's child process"]
    fn private_logging_child() {
        install_guest_logging().unwrap();
        assert!(matches!(
            install_guest_logging(),
            Err(datafusion::common::DataFusionError::Execution(ref code))
                if code == "guest_logging_unavailable"
        ));
        tracing::info!(target: "axon_ballista_scan::host", "guest-test-lifecycle");
        let span =
            tracing::info_span!(target: "delta_kernel", "planning", root = "guest-root-canary");
        let _entered = span.enter();
        tracing::error!(target: "delta_kernel", "guest-sql-canary");
        let panic = std::panic::catch_unwind(|| panic!("guest-token-canary"));
        assert!(panic.is_err());
    }

    #[test]
    fn private_logging_excludes_storage_diagnostics_and_panic_payloads() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "process::tests::private_logging_child",
                "--ignored",
                "--nocapture",
            ])
            .output()
            .unwrap();
        assert!(child.status.success());
        let stderr = String::from_utf8(child.stderr).unwrap();
        assert!(stderr.contains("guest-test-lifecycle"));
        assert!(stderr.contains("guest_panicked"));
        assert!(!stderr.contains("guest-root-canary"));
        assert!(!stderr.contains("guest-sql-canary"));
        assert!(!stderr.contains("guest-token-canary"));
    }

    #[test]
    #[ignore = "run in the watchdog test's child process"]
    fn watchdog_child_with_stalled_planning() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let planning = tokio::task::spawn_blocking(|| {
                loop {
                    std::thread::park();
                }
            });
            let _timer = GuestExitTimer::at(Instant::now() + Duration::from_millis(50)).unwrap();
            let _ = planning.await;
        });
    }

    #[test]
    fn watchdog_ends_process_with_stalled_planning() {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "process::tests::watchdog_child_with_stalled_planning",
                "--ignored",
            ])
            .spawn()
            .unwrap();
        let started = Instant::now();
        loop {
            if let Some(exit) = child.try_wait().unwrap() {
                assert_eq!(exit.code(), Some(EXIT_DEADLINE));
                break;
            }
            if started.elapsed() >= Duration::from_secs(4) {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("the guest watchdog did not end the test child");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
