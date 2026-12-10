//! Encoding and checked decoding of contract version 3 documents stored as objects.
use axon_scan_task::v3::{
    CompletionReceiptV3, ExecutionRecordV3, ManifestPageV3, StageClosedV3, StagePlanV3,
    StageSealV3, TaskFenceRecordV3, ValidationErrorV3, MAX_EXECUTION_RECORD_BYTES_V3,
    MAX_PAGE_BYTES_V3, MAX_RECEIPT_BYTES_V3, MAX_STAGE_OUTCOME_BYTES_V3, MAX_STAGE_PLAN_BYTES_V3,
    MAX_TASK_FENCE_BYTES_V3,
};
use axon_scan_task::DecodeError;
use bytes::Bytes;
use serde::Serialize;

/// A stored version 3 document: decoded with its typed reader, then validated. `MAX_BYTES` is
/// its trusted ceiling: writers refuse to create a larger one and readers never buffer more.
pub trait Document: Serialize + Sized {
    const WHAT: &'static str;
    const MAX_BYTES: u64;
    fn decode_json(json: &str) -> Result<Self, DecodeError>;
    fn check(&self) -> Result<(), ValidationErrorV3>;
}

macro_rules! document {
    ($t:ty, $what:literal, $max:expr) => {
        impl Document for $t {
            const WHAT: &'static str = $what;
            const MAX_BYTES: u64 = $max;
            fn decode_json(json: &str) -> Result<Self, DecodeError> {
                <$t>::from_json(json)
            }
            fn check(&self) -> Result<(), ValidationErrorV3> {
                self.validate()
            }
        }
    };
}

document!(
    CompletionReceiptV3,
    "completion receipt",
    MAX_RECEIPT_BYTES_V3
);
document!(ManifestPageV3, "manifest page", MAX_PAGE_BYTES_V3);
document!(StagePlanV3, "stage plan", MAX_STAGE_PLAN_BYTES_V3);
document!(
    TaskFenceRecordV3,
    "task fence record",
    MAX_TASK_FENCE_BYTES_V3
);
document!(StageSealV3, "stage seal", MAX_STAGE_OUTCOME_BYTES_V3);
document!(StageClosedV3, "stage closure", MAX_STAGE_OUTCOME_BYTES_V3);
document!(
    ExecutionRecordV3,
    "execution record",
    MAX_EXECUTION_RECORD_BYTES_V3
);

/// A stored document that does not decode or validate.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{what} at {key} is invalid: {message}")]
pub struct DocumentError {
    pub what: &'static str,
    pub key: String,
    pub message: String,
}

/// The canonical JSON bytes of a document to be stored at `key`; refuses a document over its
/// type's ceiling.
pub fn encode<T: Document>(key: &str, doc: &T) -> Result<Bytes, DocumentError> {
    let error = |message: String| DocumentError {
        what: T::WHAT,
        key: key.into(),
        message,
    };
    let bytes = serde_json::to_vec(doc).map_err(|e| error(e.to_string()))?;
    if bytes.len() as u64 > T::MAX_BYTES {
        return Err(error(format!(
            "{} bytes exceed the {}-byte ceiling",
            bytes.len(),
            T::MAX_BYTES
        )));
    }
    Ok(Bytes::from(bytes))
}

/// Decodes and validates the document stored at `key`.
pub fn decode<T: Document>(key: &str, bytes: &[u8]) -> Result<T, DocumentError> {
    let error = |message: String| DocumentError {
        what: T::WHAT,
        key: key.into(),
        message,
    };
    if bytes.len() as u64 > T::MAX_BYTES {
        return Err(error(format!("over the {}-byte ceiling", T::MAX_BYTES)));
    }
    let json = std::str::from_utf8(bytes).map_err(|e| error(e.to_string()))?;
    let doc = T::decode_json(json).map_err(|e| error(e.to_string()))?;
    doc.check().map_err(|e| error(e.to_string()))?;
    Ok(doc)
}
