//! Encoding and checked decoding of contract version 3 documents stored as objects.
use axon_scan_task::v3::{
    CompletionReceiptV3, ExecutionRecordV3, ManifestPageV3, StagePlanV3, StageSealV3,
    TaskFenceRecordV3, ValidationErrorV3,
};
use axon_scan_task::DecodeError;
use bytes::Bytes;
use serde::Serialize;

/// A stored version 3 document: decoded with its typed reader, then validated.
pub trait Document: Serialize + Sized {
    const WHAT: &'static str;
    fn decode_json(json: &str) -> Result<Self, DecodeError>;
    fn check(&self) -> Result<(), ValidationErrorV3>;
}

macro_rules! document {
    ($t:ty, $what:literal) => {
        impl Document for $t {
            const WHAT: &'static str = $what;
            fn decode_json(json: &str) -> Result<Self, DecodeError> {
                <$t>::from_json(json)
            }
            fn check(&self) -> Result<(), ValidationErrorV3> {
                self.validate()
            }
        }
    };
}

document!(CompletionReceiptV3, "completion receipt");
document!(ManifestPageV3, "manifest page");
document!(StagePlanV3, "stage plan");
document!(TaskFenceRecordV3, "task fence record");
document!(StageSealV3, "stage seal");
document!(ExecutionRecordV3, "execution record");

/// A stored document that does not decode or validate.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{what} at {key} is invalid: {message}")]
pub struct DocumentError {
    pub what: &'static str,
    pub key: String,
    pub message: String,
}

/// The canonical JSON bytes of a document to be stored at `key`.
pub fn encode<T: Document>(key: &str, doc: &T) -> Result<Bytes, DocumentError> {
    serde_json::to_vec(doc)
        .map(Bytes::from)
        .map_err(|e| DocumentError {
            what: T::WHAT,
            key: key.into(),
            message: e.to_string(),
        })
}

/// Decodes and validates the document stored at `key`.
pub fn decode<T: Document>(key: &str, bytes: &[u8]) -> Result<T, DocumentError> {
    let error = |message: String| DocumentError {
        what: T::WHAT,
        key: key.into(),
        message,
    };
    let json = std::str::from_utf8(bytes).map_err(|e| error(e.to_string()))?;
    let doc = T::decode_json(json).map_err(|e| error(e.to_string()))?;
    doc.check().map_err(|e| error(e.to_string()))?;
    Ok(doc)
}
