//! Leaf executor for `ScanTaskV1` and `ScanTaskV2`, built for native targets and
//! wasm32-unknown-unknown.
//!
//! [`execute_task`] reads only the task's row groups of each Parquet file through a
//! caller-supplied [`RangeReader`] (ranged GETs only, never HEAD), applies the file's Delta
//! deletion vector at file-relative row positions before anything else sees the rows,
//! reconstructs the logical schema (column mapping, partition values), applies the residual
//! filter, and returns partial aggregates or Arrow IPC rows, all within the task's limits.
//!
//! Time comes from an injected [`Clock`]; nothing reachable on wasm32 calls `std::time`.
//! Feature `native` adds [`ObjectStoreRangeReader`] and [`SystemClock`].
mod agg;
mod clock;
mod dictionary;
mod dv;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod dv_kernel_diff;
mod error;
mod exec;
pub mod export;
mod filter;
mod io;
#[cfg(feature = "native")]
mod native;
mod plan;
mod schema;
mod supplied;

pub use agg::{DISTINCT_VALUE_BYTES, GROUP_BYTES, GROUP_SLOT_BYTES};
pub use clock::{Clock, ManualClock};
pub use error::{LeafError, TaskRejected};
pub use exec::{
    execute, execute_task, execute_task_v2, BATCH_ROWS, COALESCE_MAX_GAP, COALESCE_MAX_LEN,
    FETCH_CONCURRENCY, FOOTER_PREFETCH,
};
pub use export::{
    execute_scan_to_objects, ExportMetrics, ExportOptions, ExportOutcome, TaskRejectedV3,
};
pub use io::{Bytes, IoError, MaybeSendSync, MemoryRangeReader, RangeFuture, RangeReader};
#[cfg(feature = "native")]
pub use native::{local_roots_overlap, EpochClock, ObjectStoreRangeReader, SystemClock};
pub use plan::SUPPORTED_READER_FEATURES;
pub use supplied::{
    execute_supplied_task_v1, LimitCaps, PreparedSuppliedTaskV1, SuppliedError, SuppliedFile,
    SuppliedLimits, SuppliedObject, MAX_SUPPLIED_BYTES, MAX_SUPPLIED_FILES,
};
