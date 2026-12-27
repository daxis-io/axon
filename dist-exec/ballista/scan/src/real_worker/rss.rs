//! Linux accounting for the isolated, single-query RSS proof process.
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Instant;

use datafusion::execution::memory_pool::MemoryPool;
use serde_json::{Value, json};

static TRACE: OnceLock<Mutex<Trace>> = OnceLock::new();
type Pools = Vec<Weak<dyn MemoryPool>>;

struct Trace {
    started: Instant,
    scratch: PathBuf,
    output: BufWriter<File>,
    pools: Pools,
    peak_pool_bytes: usize,
    peak_scratch_bytes: u64,
}

pub(super) fn start(destination: &Path, scratch: PathBuf) {
    assert!(
        TRACE
            .set(Mutex::new(Trace {
                started: Instant::now(),
                scratch,
                output: BufWriter::new(File::create(destination).unwrap()),
                pools: Vec::new(),
                peak_pool_bytes: 0,
                peak_scratch_bytes: 0,
            }))
            .is_ok()
    );
}

pub(crate) fn pool(pool: &Arc<dyn MemoryPool>) {
    if let Some(state) = TRACE.get() {
        let mut state = state.lock().unwrap();
        state.pools.retain(|pool| pool.strong_count() != 0);
        if !state
            .pools
            .iter()
            .any(|current| current.ptr_eq(&Arc::downgrade(pool)))
        {
            state.pools.push(Arc::downgrade(pool));
        }
    }
}

pub(crate) fn mark(phase: &str) {
    if TRACE.get().is_some() {
        sample(phase, true);
    }
}

pub(super) fn sample(phase: &str, milestone: bool) -> Value {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let kb = |name: &str| -> u64 {
        let value = status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap();
        value
            .split_whitespace()
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            * 1024
    };
    let exact = milestone.then(|| {
        let rollup = std::fs::read_to_string("/proc/self/smaps_rollup").unwrap();
        let get = |name: &str| -> u64 {
            let value = rollup
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .unwrap();
            value
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<u64>()
                .unwrap()
                * 1024
        };
        let rss = get("Rss:");
        let anonymous = get("Anonymous:");
        json!({"rss_bytes": rss, "anonymous_bytes": anonymous,
            "file_or_shmem_bytes": rss - anonymous, "allocator": allocator()})
    });
    let mut state = TRACE.get().unwrap().lock().unwrap();
    let pool = state
        .pools
        .iter()
        .filter_map(Weak::upgrade)
        .map(|pool| pool.reserved())
        .sum::<usize>();
    state.peak_pool_bytes = state.peak_pool_bytes.max(pool);
    let scratch = super::scratch_bytes(&state.scratch);
    state.peak_scratch_bytes = state.peak_scratch_bytes.max(scratch);
    let row = json!({
        "ms": state.started.elapsed().as_millis() as u64, "phase": phase,
        "rss_bytes": kb("VmRSS:"), "peak_bytes": kb("VmHWM:"),
        "anonymous_bytes": kb("RssAnon:"), "file_bytes": kb("RssFile:"), "shmem_bytes": kb("RssShmem:"),
        "df_pool_bytes": pool, "df_pool_peak_bytes": state.peak_pool_bytes,
        "scratch_bytes": scratch, "scratch_peak_bytes": state.peak_scratch_bytes,
        "milestone": exact,
    });
    state.output.write_all(row.to_string().as_bytes()).unwrap();
    state.output.write_all(b"\n").unwrap();
    if milestone {
        state.output.flush().unwrap();
        println!("c8_sample {row}");
    }
    row
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod glibc {
    use std::ffi::{CStr, c_char, c_int, c_void};
    use std::ptr::null_mut;

    use serde_json::{Value, json};

    unsafe extern "C" {
        fn open_memstream(buf: *mut *mut c_char, size: *mut usize) -> *mut c_void;
        fn malloc_info(options: c_int, stream: *mut c_void) -> c_int;
        fn fclose(stream: *mut c_void) -> c_int;
        fn free(ptr: *mut c_void);
        fn malloc_trim(pad: usize) -> c_int;
    }

    pub(super) fn stats() -> Value {
        let mut buf = null_mut();
        let mut size = 0;
        // glibc owns the stream until fclose, then the caller owns the buffer.
        let xml = unsafe {
            let stream = open_memstream(&mut buf, &mut size);
            assert!(!stream.is_null());
            let result = malloc_info(0, stream);
            assert_eq!(fclose(stream), 0);
            assert_eq!(result, 0);
            assert!(!buf.is_null());
            let xml = CStr::from_ptr(buf).to_string_lossy().into_owned();
            free(buf.cast());
            xml
        };
        let (heaps, totals) = xml.rsplit_once("</heap>").unwrap();
        let size = |tag: &str| -> u64 {
            totals
                .lines()
                .find_map(|line| line.trim_start().strip_prefix(tag))
                .unwrap()
                .split_once("size=\"")
                .unwrap()
                .1
                .split('"')
                .next()
                .unwrap()
                .parse()
                .unwrap()
        };
        let arena = size("<system type=\"current\"");
        let free = size("<total type=\"rest\"") + size("<total type=\"fast\"");
        let mmap = size("<total type=\"mmap\"");
        json!({"arenas": heaps.matches("<heap nr=").count(),
            "arena_bytes": arena, "arena_free_bytes": free, "mmap_alloc_bytes": mmap,
            "arena_in_use_plus_mmap_estimate_bytes": arena.saturating_sub(free) + mmap})
    }

    pub(super) fn trim() {
        // This is only called after the end sample so it cannot affect peak RSS.
        unsafe { malloc_trim(0) };
    }
}

fn allocator() -> Value {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    let result = glibc::stats();
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    let result = Value::Null;
    result
}

pub(super) fn trim() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    glibc::trim();
}
