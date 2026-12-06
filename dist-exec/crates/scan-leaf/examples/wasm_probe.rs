//! A wasm32 link probe: exports one function that runs `execute` (contract versions 1 and 2) or,
//! for a version 3 envelope, `execute_scan_to_objects` (the Parquet export sink writing to an
//! in-memory commit store) over an in-memory reader. Building it as a `cdylib` for
//! wasm32-unknown-unknown links everything both can reach, so `scripts/check-wasm.sh` can assert
//! that no `std::time` panic path survives dead-code elimination. Native builds compile it too, which keeps it type-checked by clippy and tests.
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll};

use axon_scan_leaf::{
    execute, execute_scan_to_objects, ExportOptions, ManualClock, MemoryRangeReader,
};
use axon_scan_task::v3::{OutputRootV3, TaskEnvelopeV3};
use axon_scan_task::ScanTask;

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    loop {
        // In-memory readers and stores are always ready, so this completes without an executor.
        if let Poll::Ready(output) = fut.as_mut().poll(&mut cx) {
            return output;
        }
    }
}

/// Runs a task given as JSON bytes against an empty store and returns the result JSON length.
///
/// # Safety
/// `ptr` must point to `len` readable bytes.
#[no_mangle]
pub unsafe extern "C" fn axon_scan_leaf_probe(ptr: *const u8, len: usize) -> usize {
    let json = unsafe { std::slice::from_raw_parts(ptr, len) };
    let json = String::from_utf8_lossy(json);
    let reader = MemoryRangeReader::new();
    let clock = ManualClock::new(0);
    if let Ok(task) = TaskEnvelopeV3::from_json(&json) {
        let store = axon_object_commit::MemoryCommitStore::new(std::sync::Arc::new(
            axon_object_commit::ManualClock::new(0),
        ));
        let Ok(root) = OutputRootV3::parse("s3://exports/") else {
            return 0;
        };
        let outcome = block_on(execute_scan_to_objects(
            &task,
            &reader,
            &store,
            &root,
            &clock,
            ExportOptions::default(),
        ));
        return match outcome {
            Ok(outcome) => serde_json::to_vec(&outcome.result)
                .map(|v| v.len())
                .unwrap_or(0),
            Err(_rejected) => 0,
        };
    }
    let Ok(task) = ScanTask::from_json(&json) else {
        return 0;
    };
    match block_on(execute(&task, &reader, &clock)) {
        Ok(result) => serde_json::to_vec(&result).map(|v| v.len()).unwrap_or(0),
        Err(_rejected) => 0,
    }
}

#[allow(dead_code)]
fn main() {}
