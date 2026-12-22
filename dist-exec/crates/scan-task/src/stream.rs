//! Request and frame definitions for the private row stream Worker route.
use crate::ScanTask;
use serde::{Deserialize, Serialize};

pub const PATH: &str = "/v1/scan-stream";
pub const CONTENT_TYPE: &str = "application/vnd.axon.scan-stream.v1";
pub const MAX_ROW_GROUPS: usize = 128;
pub const MAX_FRAME_BYTES: usize = 4 << 20;
pub const SCHEMA: u8 = 1;
pub const BATCH: u8 = 2;
pub const SUCCESS: u8 = 3;
pub const FAILURE: u8 = 4;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub job: String,
    pub stage: u32,
    pub stage_attempt: u32,
    pub task: u64,
    pub task_attempt: u32,
    pub scan: u64,
    pub slice: u32,
}

impl Identity {
    pub fn valid(&self) -> bool {
        !self.job.is_empty()
            && self.job.len() <= 128
            && self
                .job
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub identity: Identity,
    pub remaining_ms: u64,
    pub task: ScanTask,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Success {
    pub identity: Identity,
    pub rows: u64,
    pub batches: u64,
    pub metrics: Metrics,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metrics {
    pub table_gets: u64,
    pub bytes_fetched: u64,
    pub scan_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureCode {
    StorageUnavailable,
    StorageError,
    InvalidTask,
    LimitExceeded,
    Corrupt,
    Stopped,
    StopUnknown,
    DeadlineExceeded,
    Internal,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub identity: Identity,
    pub code: FailureCode,
    pub metrics: Metrics,
}
