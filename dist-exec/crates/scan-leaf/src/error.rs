//! Typed leaf errors, mapped one-to-one onto `LeafErrorV1`.
use axon_scan_task::{LeafErrorKindV1, LeafErrorV1};

/// A leaf execution failure. `kind` decides how the coordinator reacts (retry, split, fall back).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafError {
    pub kind: LeafErrorKindV1,
    pub message: String,
}

pub(crate) type Result<T, E = LeafError> = std::result::Result<T, E>;

impl LeafError {
    pub fn new(kind: LeafErrorKindV1, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::new(LeafErrorKindV1::InvalidTask, message)
    }
    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self::new(LeafErrorKindV1::UnsupportedFeature, message)
    }
    pub(crate) fn corrupt(message: impl Into<String>) -> Self {
        Self::new(LeafErrorKindV1::Corrupt, message)
    }
    pub(crate) fn io(message: impl Into<String>) -> Self {
        Self::new(LeafErrorKindV1::Io, message)
    }
    pub(crate) fn limit(message: impl Into<String>) -> Self {
        Self::new(LeafErrorKindV1::LimitExceeded, message)
    }
    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self::new(LeafErrorKindV1::Internal, message)
    }
    /// Checked integer arithmetic overflowed (Int64 sum, decimal sum, counts).
    pub(crate) fn overflow(message: impl Into<String>) -> Self {
        Self::new(LeafErrorKindV1::ArithmeticOverflow, message)
    }
}

impl std::fmt::Display for LeafError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.message)
    }
}

impl std::error::Error for LeafError {}

impl From<LeafError> for LeafErrorV1 {
    fn from(e: LeafError) -> Self {
        LeafErrorV1 {
            kind: e.kind,
            message: e.message,
        }
    }
}

impl From<arrow_schema::ArrowError> for LeafError {
    fn from(e: arrow_schema::ArrowError) -> Self {
        LeafError::internal(format!("arrow: {e}"))
    }
}

impl From<parquet::errors::ParquetError> for LeafError {
    fn from(e: parquet::errors::ParquetError) -> Self {
        LeafError::corrupt(format!("parquet: {e}"))
    }
}

impl From<crate::io::IoError> for LeafError {
    fn from(e: crate::io::IoError) -> Self {
        LeafError::io(e.to_string())
    }
}
