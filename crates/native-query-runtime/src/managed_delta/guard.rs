//! Typed managed-executor failures and the error-chain walker that recognises them.
//!
//! Scope, limit and storage-protocol failures raised by the managed storage wrappers are the
//! sentinel types below. Classification finds them by downcasting along the error source chain,
//! never by reading message text, and each resulting [`QueryError`] carries a fixed message that
//! is never derived from the chain.

use std::error::Error as StdError;
use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};

use deltalake::datafusion::common::DataFusionError;
use deltalake::parquet::errors::ParquetError;
use deltalake::DeltaTableError;
use query_contract::{
    QueryError, QueryErrorCode, QueryResource, QueryResourceDetails, QueryResourceReason,
};
use tokio::task::JoinError;

use crate::runtime_target;

/// Upper bound on the error nodes inspected per walk, so a cyclic or pathological chain ends.
const MAX_CHAIN_NODES: usize = 64;

/// The only message a panic anywhere in the executor may produce; panic payloads can quote
/// request data, including credentials.
pub(crate) const UNEXPECTED_FAILURE: &str = "managed Delta executor failed unexpectedly";

/// Storage access that the managed executor never permits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ManagedStorageViolation {
    OutOfScope,
    ReadOnly,
}

impl fmt::Display for ManagedStorageViolation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::OutOfScope => {
                "managed Delta storage access was outside the authorized table scope"
            }
            Self::ReadOnly => "managed Delta storage is read-only",
        })
    }
}

impl StdError for ManagedStorageViolation {}

const OUT_OF_SCOPE: u8 = 1;
const READ_ONLY: u8 = 2;

/// Records every violation raised during one request, even when a layer later swallows the error.
#[derive(Debug, Default)]
pub(crate) struct ViolationLatch(AtomicU8);

impl ViolationLatch {
    pub(crate) fn trip(&self, violation: ManagedStorageViolation) -> ManagedStorageViolation {
        let bit = match violation {
            ManagedStorageViolation::OutOfScope => OUT_OF_SCOPE,
            ManagedStorageViolation::ReadOnly => READ_ONLY,
        };
        self.0.fetch_or(bit, Ordering::AcqRel);
        violation
    }

    pub(crate) fn out_of_scope(&self) -> bool {
        self.0.load(Ordering::Acquire) & OUT_OF_SCOPE != 0
    }

    pub(crate) fn any(&self) -> Option<ManagedStorageViolation> {
        let bits = self.0.load(Ordering::Acquire);
        if bits & OUT_OF_SCOPE != 0 {
            Some(ManagedStorageViolation::OutOfScope)
        } else if bits & READ_ONLY != 0 {
            Some(ManagedStorageViolation::ReadOnly)
        } else {
            None
        }
    }
}

/// A managed execution limit stopped the request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ManagedLimit {
    StorageReadBudget,
    StorageDeadline,
    ExecutionDeadline,
    OperatorMemory,
}

impl fmt::Display for ManagedLimit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::StorageReadBudget => {
                "managed Delta storage-read budget exceeded its 64 MiB limit"
            }
            Self::StorageDeadline | Self::ExecutionDeadline => {
                "managed Delta execution exceeded its 30-second deadline"
            }
            Self::OperatorMemory => "managed Delta query exceeded its 1 GiB memory limit",
        })
    }
}

impl StdError for ManagedLimit {}

/// Storage returned an object or response that does not match the metered read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ManagedStorageFault {
    MissingObjectIdentity,
    SizeMismatch,
    BodyTooLong,
    TruncatedBody,
    UnsupportedPayload,
    CorruptObject,
}

impl fmt::Display for ManagedStorageFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::MissingObjectIdentity => {
                "managed Delta storage did not return an object version or strong ETag"
            }
            Self::SizeMismatch => {
                "managed Delta object does not match the size or range of the reserved read"
            }
            Self::BodyTooLong => "managed Delta storage returned more bytes than the reserved read",
            Self::TruncatedBody => {
                "managed Delta storage returned fewer bytes than the reserved read"
            }
            Self::UnsupportedPayload => {
                "managed Delta storage returned an unsupported response payload"
            }
            Self::CorruptObject => {
                "managed Delta table object is corrupt or does not match its committed metadata"
            }
        })
    }
}

impl StdError for ManagedStorageFault {}

/// Visits `err` and everything reachable from it until `visit` returns a value.
///
/// Besides `source()`, this descends into the wrappers whose `source()` skips the wrapped error:
/// Delta Kernel's `ObjectStore`, transparent `IOError` and boxed `Backtraced` variants, and the
/// custom payload of a `std::io::Error`.
pub(crate) fn visit_chain<'a, R>(
    err: &'a (dyn StdError + 'static),
    mut visit: impl FnMut(&'a (dyn StdError + 'static)) -> Option<R>,
) -> Option<R> {
    let mut pending: Vec<&'a (dyn StdError + 'static)> = vec![err];
    let mut visited = 0;
    while let Some(node) = pending.pop() {
        if visited == MAX_CHAIN_NODES {
            return None;
        }
        visited += 1;
        if let Some(found) = visit(node) {
            return Some(found);
        }
        match node.downcast_ref::<delta_kernel::Error>() {
            Some(delta_kernel::Error::ObjectStore(inner)) => pending.push(inner),
            Some(delta_kernel::Error::IOError(inner)) => pending.push(inner),
            Some(delta_kernel::Error::Backtraced { source, .. }) => pending.push(source.as_ref()),
            _ => {}
        }
        if let Some(inner) = node
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
        {
            pending.push(inner);
        }
        if let Some(source) = node.source() {
            pending.push(source);
        }
    }
    None
}

pub(crate) fn find_in_chain<'a, T: StdError + 'static>(
    err: &'a (dyn StdError + 'static),
) -> Option<&'a T> {
    visit_chain(err, |node| node.downcast_ref::<T>())
}

pub(super) fn violation_error(violation: ManagedStorageViolation) -> QueryError {
    QueryError::new(
        QueryErrorCode::SecurityPolicyViolation,
        violation.to_string(),
        runtime_target(),
    )
}

pub(super) fn limit_error(limit: ManagedLimit) -> QueryError {
    let error = QueryError::new(
        QueryErrorCode::ResourceExhausted,
        limit.to_string(),
        runtime_target(),
    );
    match limit {
        ManagedLimit::OperatorMemory => error.with_resource_details(QueryResourceDetails {
            resource: QueryResource::OperatorMemory,
            reason: QueryResourceReason::QuotaExceeded,
        }),
        // The shared contract has no storage-read or wall-clock resource; the code still
        // distinguishes these limits from engine failures and feature refusals.
        ManagedLimit::StorageReadBudget
        | ManagedLimit::StorageDeadline
        | ManagedLimit::ExecutionDeadline => error,
    }
}

pub(super) fn fault_error(fault: ManagedStorageFault) -> QueryError {
    QueryError::new(
        QueryErrorCode::ObjectStoreProtocol,
        fault.to_string(),
        runtime_target(),
    )
}

pub(super) fn unexpected_failure() -> QueryError {
    QueryError::new(
        QueryErrorCode::ExecutionFailed,
        UNEXPECTED_FAILURE,
        runtime_target(),
    )
}

/// Maps a managed sentinel found anywhere in the chain; `None` leaves the generic mapping in charge.
///
/// Precedence: scope violations, then limits (including DataFusion memory-pool exhaustion), then
/// storage-protocol faults, then panicked tasks.
pub(super) fn classify_chain(err: &(dyn StdError + 'static)) -> Option<QueryError> {
    if let Some(violation) = find_in_chain::<ManagedStorageViolation>(err) {
        return Some(violation_error(*violation));
    }
    if let Some(limit) = find_in_chain::<ManagedLimit>(err) {
        return Some(limit_error(*limit));
    }
    if visit_chain(err, |node| {
        node.downcast_ref::<DataFusionError>()
            .filter(|error| matches!(error, DataFusionError::ResourcesExhausted(_)))
    })
    .is_some()
    {
        return Some(limit_error(ManagedLimit::OperatorMemory));
    }
    if let Some(fault) = find_in_chain::<ManagedStorageFault>(err) {
        return Some(fault_error(*fault));
    }
    has_task_panic(err).then(unexpected_failure)
}

/// Whether the chain reports a panicked task, whose rendering would quote the panic payload.
///
/// A typed [`JoinError`] is found by downcasting (object_store's `JoinError` and DataFusion's
/// `ExecutionJoin` keep it). delta-rs turns a failed `spawn_blocking` join into
/// `DeltaTableError::Generic(join_error.to_string())`, which drops the type, so that one variant
/// is recognised by tokio's exact rendering.
fn has_task_panic(err: &(dyn StdError + 'static)) -> bool {
    visit_chain(err, |node| {
        let joined = node
            .downcast_ref::<JoinError>()
            .is_some_and(JoinError::is_panic);
        let rendered = matches!(
            node.downcast_ref::<DeltaTableError>(),
            Some(DeltaTableError::Generic(message)) if is_rendered_join_panic(message)
        );
        (joined || rendered).then_some(())
    })
    .is_some()
}

/// tokio renders a panicked task as `task {id} panicked` or `task {id} panicked with message {payload:?}`.
fn is_rendered_join_panic(message: &str) -> bool {
    message
        .strip_prefix("task ")
        .and_then(|rest| rest.split_once(' '))
        .is_some_and(|(id, rest)| {
            !id.is_empty()
                && id.bytes().all(|byte| byte.is_ascii_digit())
                && (rest == "panicked" || rest.starts_with("panicked with message "))
        })
}

/// Whether the chain carries a Parquet decoding failure.
///
/// The Parquet readers wrap every storage error as `ParquetError::External`; such a node is a
/// transport or service failure, not a corrupt object, so it does not count.
pub(super) fn has_parquet_decode_error(err: &(dyn StdError + 'static)) -> bool {
    visit_chain(err, |node| {
        node.downcast_ref::<ParquetError>()
            .filter(|error| !wraps_storage_error(error))
    })
    .is_some()
}

fn wraps_storage_error(error: &ParquetError) -> bool {
    match error {
        ParquetError::External(payload) => {
            let payload: &(dyn StdError + 'static) = payload.as_ref();
            find_in_chain::<object_store::Error>(payload).is_some()
        }
        _ => false,
    }
}

/// Gives an untyped Parquet decoding failure the stable corrupt-object code; typed codes such as
/// access denied or a missing object are kept.
pub(super) fn corrupt_unless_typed(decode_failure: bool, mapped: QueryError) -> QueryError {
    if decode_failure && mapped.code == QueryErrorCode::ExecutionFailed {
        fault_error(ManagedStorageFault::CorruptObject)
    } else {
        mapped
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    const OUT_OF_SCOPE_TEXT: &str =
        "managed Delta storage access was outside the authorized table scope";

    fn kernel_generic() -> delta_kernel::Error {
        delta_kernel::Error::generic_err(ManagedStorageViolation::OutOfScope)
    }

    fn found(err: &(dyn StdError + 'static)) -> Option<ManagedStorageViolation> {
        find_in_chain::<ManagedStorageViolation>(err).copied()
    }

    #[test]
    fn walker_finds_sentinel_through_wrappers() {
        let violation = ManagedStorageViolation::OutOfScope;
        assert_eq!(found(&kernel_generic()), Some(violation));
        assert_eq!(
            found(&delta_kernel::Error::from(
                object_store::Error::PermissionDenied {
                    path: "p".into(),
                    source: Box::new(violation),
                }
            )),
            Some(violation)
        );
        assert_eq!(
            found(&delta_kernel::Error::IOError(io::Error::other(violation))),
            Some(violation)
        );
        assert_eq!(
            found(&DeltaTableError::from(kernel_generic())),
            Some(violation)
        );
        let external =
            || DataFusionError::External(Box::new(DeltaTableError::from(kernel_generic())));
        assert_eq!(found(&external()), Some(violation));
        assert_eq!(
            found(&DataFusionError::Context("c".into(), Box::new(external()))),
            Some(violation)
        );
        assert_eq!(
            found(&object_store::Error::Generic {
                store: "s",
                source: Box::new(io::Error::other(violation)),
            }),
            Some(violation)
        );
        assert_eq!(
            found(&ParquetError::External(Box::new(external()))),
            Some(violation)
        );
        // With RUST_BACKTRACE set, Kernel boxes IO and Arrow errors with a backtrace.
        let backtraced = delta_kernel::Error::Backtraced {
            source: Box::new(delta_kernel::Error::IOError(io::Error::other(violation))),
            backtrace: Box::new(std::backtrace::Backtrace::disabled()),
        };
        assert_eq!(found(&backtraced), Some(violation));
        assert_eq!(found(&DeltaTableError::from(backtraced)), Some(violation));
    }

    #[test]
    fn walker_never_matches_message_text() {
        assert_eq!(
            violation_error(ManagedStorageViolation::OutOfScope).message,
            OUT_OF_SCOPE_TEXT
        );
        let lookalike = io::Error::other(OUT_OF_SCOPE_TEXT);
        assert_eq!(found(&lookalike), None);
        assert_eq!(
            found(&delta_kernel::Error::generic(OUT_OF_SCOPE_TEXT)),
            None
        );
        assert!(classify_chain(&DataFusionError::Execution(OUT_OF_SCOPE_TEXT.into())).is_none());
    }

    #[test]
    fn latch_reports_out_of_scope_before_read_only() {
        let latch = ViolationLatch::default();
        assert_eq!(latch.any(), None);
        latch.trip(ManagedStorageViolation::ReadOnly);
        assert_eq!(latch.any(), Some(ManagedStorageViolation::ReadOnly));
        assert!(!latch.out_of_scope());
        latch.trip(ManagedStorageViolation::OutOfScope);
        assert!(latch.out_of_scope());
        assert_eq!(latch.any(), Some(ManagedStorageViolation::OutOfScope));
    }

    #[test]
    fn limits_and_faults_map_to_stable_codes() {
        let budget = classify_chain(&object_store::Error::Generic {
            store: "s",
            source: Box::new(ManagedLimit::StorageReadBudget),
        })
        .unwrap();
        assert_eq!(budget.code, QueryErrorCode::ResourceExhausted);
        assert!(budget.message.contains("storage-read budget exceeded"));

        let pool = classify_chain(&DataFusionError::Context(
            "aggregate".into(),
            Box::new(DataFusionError::ResourcesExhausted("pool is full".into())),
        ))
        .unwrap();
        assert_eq!(pool.code, QueryErrorCode::ResourceExhausted);
        assert_eq!(
            pool.resource_details,
            Some(QueryResourceDetails {
                resource: QueryResource::OperatorMemory,
                reason: QueryResourceReason::QuotaExceeded,
            })
        );
        assert!(!pool.message.contains("pool is full"));

        let fault = classify_chain(&delta_kernel::Error::from(object_store::Error::Generic {
            store: "s",
            source: Box::new(ManagedStorageFault::BodyTooLong),
        }))
        .unwrap();
        assert_eq!(fault.code, QueryErrorCode::ObjectStoreProtocol);

        // A violation outranks a limit carried by the same chain.
        let both = DataFusionError::Context(
            "c".into(),
            Box::new(DataFusionError::Collection(vec![
                DataFusionError::External(Box::new(ManagedStorageViolation::ReadOnly)),
            ])),
        );
        assert_eq!(
            classify_chain(&both).unwrap().code,
            QueryErrorCode::SecurityPolicyViolation
        );
    }

    #[test]
    fn untyped_parquet_failures_become_corrupt_objects() {
        let generic = QueryError::new(QueryErrorCode::ExecutionFailed, "x", runtime_target());
        assert_eq!(
            corrupt_unless_typed(true, generic.clone()).code,
            QueryErrorCode::ObjectStoreProtocol
        );
        assert_eq!(
            corrupt_unless_typed(false, generic).code,
            QueryErrorCode::ExecutionFailed
        );
        let denied = QueryError::new(QueryErrorCode::AccessDenied, "x", runtime_target());
        assert_eq!(
            corrupt_unless_typed(true, denied).code,
            QueryErrorCode::AccessDenied
        );
        assert!(has_parquet_decode_error(&DataFusionError::ParquetError(
            Box::new(ParquetError::General("corrupt footer".into()))
        )));
        assert!(has_parquet_decode_error(&ParquetError::External(Box::new(
            io::Error::other("thrift decode failure")
        ))));
    }

    fn transport() -> object_store::Error {
        object_store::Error::Generic {
            store: "S3",
            source: Box::new(io::Error::other("connection reset by peer")),
        }
    }

    #[test]
    fn storage_errors_wrapped_by_parquet_readers_are_not_decode_failures() {
        // `ParquetError::from` is how the Parquet readers wrap storage errors; it also proves at
        // compile time that they link the same object_store as this crate.
        let wrapped = || ParquetError::from(transport());
        assert!(!has_parquet_decode_error(&wrapped()));
        assert!(!has_parquet_decode_error(&DataFusionError::ParquetError(
            Box::new(wrapped())
        )));
        assert!(!has_parquet_decode_error(&DataFusionError::Context(
            "scan".into(),
            Box::new(DataFusionError::ParquetError(Box::new(wrapped()))),
        )));
        assert!(!has_parquet_decode_error(&DeltaTableError::from(
            delta_kernel::Error::Parquet(wrapped())
        )));
        assert!(!has_parquet_decode_error(&ParquetError::External(
            Box::new(io::Error::other(transport()))
        )));
        assert!(classify_chain(&wrapped()).is_none());
    }

    #[test]
    fn rendered_join_panics_are_recognised_by_shape_only() {
        for message in [
            "task 12 panicked",
            "task 12 panicked with message \"TokioMultiThreadExecutor has crashed\"",
        ] {
            let error = classify_chain(&DeltaTableError::Generic(message.into())).unwrap();
            assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
            assert_eq!(error.message, UNEXPECTED_FAILURE);
        }
        for message in [
            "task 12 was cancelled",
            "Non Panic Task error: task 12 was cancelled",
            "task list panicked",
            "a task 12 panicked",
            "task  panicked",
        ] {
            assert!(
                classify_chain(&DeltaTableError::Generic(message.into())).is_none(),
                "{message}"
            );
        }
        // Text outside delta-rs's untyped join rendering is never inspected.
        assert!(classify_chain(&DataFusionError::Execution("task 12 panicked".into())).is_none());
    }
}
