//! Fail-closed reader-protocol check.
//!
//! The coordinator only plans scans whose read semantics every leaf implements. Kernel's own
//! read-support check runs first ([`check_reader_protocol`]); Axon's allowlist,
//! [`axon_scan_task::delta::SUPPORTED_READER_FEATURES`], is then a further restriction. Leaves
//! apply the same allowlist to every task they receive (`axon_scan_task::delta`).

use axon_scan_task::delta::{self, UnsupportedReaderFeature};
use delta_kernel::table_configuration::TableConfiguration;
use delta_kernel::table_features::Operation;

use crate::{snapshot_error, PlanError};

/// Checks a resolved snapshot's protocol and returns the effective reader features (sorted and
/// deduplicated: the explicit list for reader version 3, `columnMapping` for version 2 and
/// nothing for version 1).
///
/// 1. Kernel: `TableConfiguration::ensure_operation_supported(Operation::Scan)` — reader-version
///    range and kernel support of every enabled reader feature. (`Snapshot::build` and
///    `ScanBuilder::build` run it too; calling it here makes the order explicit: anything kernel
///    refuses is refused before Axon's rules are consulted.) Kernel refusals are
///    [`PlanError::UnsupportedFeature`] with feature `kernel`.
/// 2. Axon: [`delta::effective_reader_features`], so kernel-readable tables that leaves cannot
///    read (for example `typeWidening`) are still refused.
pub(crate) fn check_reader_protocol(config: &TableConfiguration) -> Result<Vec<String>, PlanError> {
    config
        .ensure_operation_supported(Operation::Scan)
        .map_err(snapshot_error)?;
    let protocol = config.protocol();
    let listed: Option<Vec<String>> = protocol
        .reader_features()
        .map(|features| features.iter().map(|f| f.to_string()).collect());
    delta::effective_reader_features(protocol.min_reader_version(), listed.as_deref())
        .map_err(unsupported)
}

fn unsupported(error: UnsupportedReaderFeature) -> PlanError {
    PlanError::UnsupportedFeature {
        feature: error.feature,
        reason: error.reason,
    }
}
