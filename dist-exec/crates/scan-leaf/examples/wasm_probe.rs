//! A wasm32 link probe: exports one function that runs `execute` (contract versions 1 and 2) over
//! an in-memory reader. Building it as a `cdylib` for wasm32-unknown-unknown links everything
//! `execute` can reach, so `scripts/check-wasm.sh` can assert that no `std::time` panic path
//! survives dead-code elimination. Native builds compile it too, which keeps it type-checked by clippy and tests.
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll};

use axon_scan_leaf::{execute, ManualClock, MemoryRangeReader};
use axon_scan_task::ScanTask;

/// Runs a task given as JSON bytes against an empty store and returns the result JSON length.
///
/// # Safety
/// `ptr` must point to `len` readable bytes.
#[no_mangle]
pub unsafe extern "C" fn axon_scan_leaf_probe(ptr: *const u8, len: usize) -> usize {
    let json = unsafe { std::slice::from_raw_parts(ptr, len) };
    let Ok(task) = ScanTask::from_json(&String::from_utf8_lossy(json)) else {
        return 0;
    };
    let reader = MemoryRangeReader::new();
    let clock = ManualClock::new(0);
    let mut fut = pin!(execute(&task, &reader, &clock));
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    loop {
        // The in-memory reader is always ready, so this completes without a real executor.
        if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
            return match result {
                Ok(result) => serde_json::to_vec(&result).map(|v| v.len()).unwrap_or(0),
                Err(_rejected) => 0,
            };
        }
    }
}

#[allow(dead_code)]
fn main() {}
