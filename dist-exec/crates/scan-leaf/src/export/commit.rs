//! The **only** module that touches `axon-object-commit`.
//!
//! The export encoder and the scan loop see a [`PartWriter`]; this adapter implements it with the
//! commit protocol's `AttemptWriter` (create-only parts, paged manifest, one receipt) and
//! implements the consumer's `PartInspector` with [`super::inspect::inspect_part`]. When the
//! writer or consumer API changes, this file is what changes.
use axon_object_commit::{AttemptWriter, CommitStore, PartInspector, WriteError, WriterOptions};
use axon_scan_task::v3::{
    CompletionReceiptRefV3, OutputRootV3, PartCodecV3, PartEntryV3, TaskEnvelopeV3,
};

use super::encoder::ReadyPart;
use super::{PartWriter, WriteFuture};
use crate::error::LeafError;

fn leaf_error(e: WriteError) -> LeafError {
    LeafError::new(e.kind(), e.to_string())
}

/// One invocation's writer over a commit store.
pub(crate) struct CommitWriter<'s> {
    inner: AttemptWriter<'s, dyn CommitStore + 's>,
}

impl<'s> CommitWriter<'s> {
    /// Opens the invocation's writer; the sink root must lie inside `authorized`.
    pub(crate) fn open(
        store: &'s (dyn CommitStore + 's),
        task: &TaskEnvelopeV3,
        authorized: &OutputRootV3,
    ) -> Result<Self, LeafError> {
        AttemptWriter::new(store, task, authorized, WriterOptions::default())
            .map(|inner| Self { inner })
            .map_err(leaf_error)
    }

    /// Writes the last manifest page and the completion receipt (the commit point).
    pub(crate) async fn finish(self) -> Result<CompletionReceiptRefV3, LeafError> {
        self.inner.finish().await.map_err(leaf_error)
    }
}

impl PartWriter for CommitWriter<'_> {
    fn write_part(&mut self, part: ReadyPart) -> WriteFuture<'_, ()> {
        Box::pin(async move {
            self.inner
                .write_part(part.partition, part.partition_values, part.rows, part.bytes)
                .await
                .map(|_| ())
                .map_err(leaf_error)
        })
    }
}

/// The consumer's part inspector for Parquet export parts.
#[derive(Debug, Default, Clone, Copy)]
pub struct ParquetPartInspector;

impl PartInspector for ParquetPartInspector {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        if codec != PartCodecV3::Parquet {
            return Err(format!("{codec:?} parts are not Parquet"));
        }
        // Footer only, borrowed: cheap enough for acceptance to inspect every part.
        super::inspect::inspect_part(bytes).map(|schema| schema.fingerprint)
    }

    /// The footer's rows must be the manifest entry's (a part file always records its rows,
    /// see `encoder::ROW_PLACEHOLDER`), and partition values must match partition columns.
    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        if entry.codec != PartCodecV3::Parquet {
            return Err(format!("{:?} parts are not Parquet", entry.codec));
        }
        super::inspect::inspect_entry(entry, bytes).map(|schema| schema.fingerprint)
    }
}
