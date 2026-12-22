//! Plans admitted Delta snapshots for Ballista and runs scan slices through an injected runner.

mod admission;
mod codec;
mod http;
mod ingress;
mod scan;

pub use admission::{AdmissionRegistry, TableSpec};
pub use codec::{ScanLogicalCodec, ScanPhysicalCodec};
pub use http::HttpScanRunner;
pub use ingress::{ReadOnlyLogicalPlan, RejectClientPhysicalPlan, read_only_sql_options};
pub use scan::{ScanAttempt, ScanError, ScanRunner, ScanSliceResolver};

use datafusion::common::DataFusionError;

fn rejected(message: &'static str) -> DataFusionError {
    DataFusionError::Plan(message.into())
}
