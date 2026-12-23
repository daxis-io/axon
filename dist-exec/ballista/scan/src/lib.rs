//! Plans admitted Delta snapshots for Ballista and runs scan slices through an injected runner.
//!
//! [`TrustedQuery`] runs one query in a single host, with one trusted submitter
//! and a query-scoped admission registry. The process has one active host slot.
//! The scheduler, executor and Flight
//! listeners bind to loopback. Keep the host isolated from untrusted local
//! processes: Ballista's executor RPC accepts ready-made physical tasks.
//! The host calls the guarded `create_scheduler` API. Ballista's `start_server`
//! helper selects stock codecs for client plan ingress and bypasses those guards.
//! The scheduler checks fixed session settings before creation, update and
//! either submission RPC. Only the trusted host supplies the configured settings.

mod admission;
mod codec;
mod host;
mod http;
mod ingress;
mod process;
mod scan;

pub use admission::{AdmissionRegistry, TableSpec};
pub use codec::{ScanLogicalCodec, ScanPhysicalCodec};
pub use host::logging::install_host_logging;
pub use host::{HostQuery, QueryEvent, TrustedQuery};
pub use http::HttpScanRunner;
pub use ingress::{ReadOnlyLogicalPlan, RejectClientPhysicalPlan, read_only_sql_options};
pub use process::{GuestExitTimer, GuestResultBudget, MAX_PART_BYTES, prepare_guest_process};
pub use scan::{ScanAttempt, ScanError, ScanRunner, ScanSliceResolver};

use datafusion::common::DataFusionError;

fn rejected(message: &'static str) -> DataFusionError {
    DataFusionError::Plan(message.into())
}

#[cfg(test)]
mod real_worker;
