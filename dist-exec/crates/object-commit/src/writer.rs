//! The writer side: one invocation's parts, manifest pages and completion receipt.
//!
//! Every object is created with [`CommitStore::put_if_absent`] under the invocation's own
//! prefix, so concurrent copies of an attempt never mix parts and nothing is ever overwritten.
//! Parts come first; a manifest page is created whenever `page_entries` parts are pending; after
//! the last part is acknowledged, [`AttemptWriter::finish`] writes the final page and then the
//! single immutable receipt, which is the invocation's commit point. A lost acknowledgement (or a
//! duplicate writer) is resolved by reading the existing object back and comparing bytes, never
//! by replacing it. A task with a fixed output partition ([`AttemptWriter::assigned`], or a
//! `RunPartition` task's `output_partition`) writes only that partition and records it in the
//! receipt, where acceptance checks it against the stage plan.
use axon_scan_task::v3::{
    CompletionReceiptRefV3, CompletionReceiptV3, ManifestPageV3, ManifestTotalsV3, ObjectRefV3,
    OutputKindV3, OutputRootV3, PartEntryV3, PartitionSchemeV3, PartitioningSpecV3, SinkLimitsV3,
    SinkSpecV3, TaskEnvelopeV3, TaskIdentityV3, TaskKindV3, TaskOutputV3, TaskResultV3,
    ValidationErrorV3, CONTRACT_VERSION_V3, MAX_PAGE_BYTES_V3, MAX_PAGE_ENTRIES_V3,
    MAX_RECEIPT_BYTES_V3,
};
use axon_scan_task::{LeafErrorKindV1, LeafErrorV1, ScalarV1};
use bytes::Bytes;

use crate::checksum::{checksum, object_ref};
use crate::doc::{self, DocumentError};
use crate::store::{create_immutable, CommitStore, CreateError, StoreError};

/// Writer tuning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterOptions {
    /// Entries per manifest page, 1 through [`MAX_PAGE_ENTRIES_V3`].
    pub page_entries: usize,
    /// Retries of an ambiguous store call per object.
    pub retries: u32,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            page_entries: MAX_PAGE_ENTRIES_V3,
            retries: 3,
        }
    }
}

/// Why a writer failed. After any error the writer is poisoned.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WriteError {
    #[error(transparent)]
    Invalid(#[from] ValidationErrorV3),
    #[error("page_entries must be 1..=1024, got {0}")]
    InvalidOptions(usize),
    #[error("sink limit {0} exceeded")]
    LimitExceeded(&'static str),
    #[error("a part must have at least one byte")]
    EmptyPart,
    #[error("partition {partition} is outside the task's assigned output partition {assigned}")]
    OutsideAssignment { partition: u32, assigned: u32 },
    #[error("{what} {key} already exists with different bytes; it is never overwritten")]
    Conflict { what: &'static str, key: String },
    #[error("receipt {key} already exists for {reason}")]
    ReceiptConflict { key: String, reason: &'static str },
    #[error("{key} was reported as existing but is gone")]
    Vanished { key: String },
    #[error("the writer failed earlier and accepts nothing more")]
    Poisoned,
    #[error(transparent)]
    Document(#[from] DocumentError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl WriteError {
    /// The leaf error kind a task result reports for this failure.
    pub fn kind(&self) -> LeafErrorKindV1 {
        match self {
            WriteError::Invalid(_)
            | WriteError::InvalidOptions(_)
            | WriteError::EmptyPart
            | WriteError::OutsideAssignment { .. } => LeafErrorKindV1::InvalidTask,
            WriteError::LimitExceeded(_) => LeafErrorKindV1::LimitExceeded,
            WriteError::Conflict { .. }
            | WriteError::ReceiptConflict { .. }
            | WriteError::Vanished { .. }
            | WriteError::Store(_) => LeafErrorKindV1::Io,
            WriteError::Poisoned | WriteError::Document(_) => LeafErrorKindV1::Internal,
        }
    }
}

/// Writes one invocation's output.
pub struct AttemptWriter<'s, S: CommitStore + ?Sized> {
    store: &'s S,
    root: OutputRootV3,
    identity: TaskIdentityV3,
    output: OutputKindV3,
    schema_fingerprint: String,
    partitioning: PartitioningSpecV3,
    output_partition: Option<u32>,
    limits: SinkLimitsV3,
    options: WriterOptions,
    totals: ManifestTotalsV3,
    page: Vec<PartEntryV3>,
    last_page: Option<ObjectRefV3>,
    poisoned: bool,
}

impl<'s, S: CommitStore + ?Sized> AttemptWriter<'s, S> {
    /// A writer for `task`, whose sink root must lie inside `authorized`. A `RunPartition` task's
    /// `output_partition` binds the writer to that partition ([`AttemptWriter::assigned`]).
    pub fn new(
        store: &'s S,
        task: &TaskEnvelopeV3,
        authorized: &OutputRootV3,
        options: WriterOptions,
    ) -> Result<Self, WriteError> {
        task.validate()?;
        let writer = Self::for_sink(
            store,
            task.identity.clone(),
            task.sink(),
            authorized,
            options,
        )?;
        match &task.task {
            TaskKindV3::RunPartition {
                output_partition: Some(partition),
                ..
            } => writer.assigned(*partition),
            _ => Ok(writer),
        }
    }

    /// A writer for one invocation and sink, with no fixed output partition.
    pub fn for_sink(
        store: &'s S,
        identity: TaskIdentityV3,
        sink: &SinkSpecV3,
        authorized: &OutputRootV3,
        options: WriterOptions,
    ) -> Result<Self, WriteError> {
        identity.validate()?;
        sink.validate()?;
        let root = sink.authorize(authorized)?;
        if !(1..=MAX_PAGE_ENTRIES_V3).contains(&options.page_entries) {
            return Err(WriteError::InvalidOptions(options.page_entries));
        }
        Ok(Self {
            store,
            root,
            identity,
            output: sink.output,
            schema_fingerprint: sink.schema_fingerprint.clone(),
            partitioning: sink.partitioning.clone(),
            output_partition: None,
            limits: sink.limits.clone(),
            options,
            totals: ManifestTotalsV3 {
                parts: 0,
                rows: 0,
                bytes: 0,
                pages: 0,
            },
            page: Vec::new(),
            last_page: None,
            poisoned: false,
        })
    }

    /// Binds the writer to one output partition (single or hash partitioning): every part must be
    /// in it, and the receipt records it so acceptance can check it against the stage plan.
    pub fn assigned(mut self, partition: u32) -> Result<Self, WriteError> {
        if matches!(self.partitioning.scheme, PartitionSchemeV3::Columns { .. }) {
            return Err(ValidationErrorV3::InvalidSink(
                "a fixed output partition needs single or hash partitioning",
            )
            .into());
        }
        self.partitioning.check_partition(partition, None)?;
        self.output_partition = Some(partition);
        Ok(self)
    }

    pub fn identity(&self) -> &TaskIdentityV3 {
        &self.identity
    }

    pub fn totals(&self) -> ManifestTotalsV3 {
        self.totals
    }

    /// Creates the next part (`rows` rows encoded in `bytes`) in `partition`.
    pub async fn write_part(
        &mut self,
        partition: u32,
        partition_values: Option<Vec<ScalarV1>>,
        rows: u64,
        bytes: Bytes,
    ) -> Result<PartEntryV3, WriteError> {
        let result = self
            .try_write_part(partition, partition_values, rows, bytes)
            .await;
        self.poison_on_error(result)
    }

    async fn try_write_part(
        &mut self,
        partition: u32,
        partition_values: Option<Vec<ScalarV1>>,
        rows: u64,
        bytes: Bytes,
    ) -> Result<PartEntryV3, WriteError> {
        if self.poisoned {
            return Err(WriteError::Poisoned);
        }
        if bytes.is_empty() {
            return Err(WriteError::EmptyPart);
        }
        self.partitioning
            .check_partition(partition, partition_values.as_deref())?;
        if let Some(assigned) = self.output_partition {
            if partition != assigned {
                return Err(WriteError::OutsideAssignment {
                    partition,
                    assigned,
                });
            }
        }
        let size = bytes.len() as u64;
        let parts = self.totals.parts + 1;
        if parts > self.limits.max_parts {
            return Err(WriteError::LimitExceeded("max_parts"));
        }
        let total_bytes = self
            .totals
            .bytes
            .checked_add(size)
            .filter(|b| *b <= self.limits.max_bytes)
            .ok_or(WriteError::LimitExceeded("max_bytes"))?;
        let total_rows = self
            .totals
            .rows
            .checked_add(rows)
            .ok_or(WriteError::LimitExceeded("rows"))?;
        let codec = self.output.codec();
        let sequence = self.totals.parts;
        let key = self
            .root
            .part(&self.identity, partition, sequence, codec)?
            .object_key;
        let entry = PartEntryV3 {
            key,
            partition,
            partition_values,
            sequence,
            codec,
            rows,
            bytes: size,
            checksum: checksum(&bytes),
        };
        // Validate the entry (partition-value bounds included) before writing the part.
        entry.validate()?;
        self.create("part", &entry.key, &bytes, size).await?;
        self.totals.parts = parts;
        self.totals.rows = total_rows;
        self.totals.bytes = total_bytes;
        self.page.push(entry.clone());
        if self.page.len() >= self.options.page_entries {
            self.flush_page().await?;
        }
        Ok(entry)
    }

    /// Writes the last page and the completion receipt; returns the receipt reference a task
    /// result carries.
    pub async fn finish(mut self) -> Result<CompletionReceiptRefV3, WriteError> {
        let result = self.try_finish().await;
        self.poison_on_error(result)
    }

    async fn try_finish(&mut self) -> Result<CompletionReceiptRefV3, WriteError> {
        if self.poisoned {
            return Err(WriteError::Poisoned);
        }
        if !self.page.is_empty() {
            self.flush_page().await?;
        }
        let receipt = CompletionReceiptV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: self.identity.clone(),
            output: self.output,
            schema_fingerprint: self.schema_fingerprint.clone(),
            partitioning: self.partitioning.clone(),
            output_partition: self.output_partition,
            totals: self.totals,
            first_page: self.last_page.clone(),
        };
        receipt.validate()?;
        let key = self.root.receipt(&self.identity)?.object_key;
        let bytes = doc::encode(&key, &receipt)?;
        match create_immutable(
            self.store,
            &key,
            &bytes,
            MAX_RECEIPT_BYTES_V3,
            self.options.retries,
        )
        .await
        {
            Ok(()) => {}
            Err(CreateError::Differs(existing)) => {
                let decoded = existing
                    .as_ref()
                    .map(|e| doc::decode::<CompletionReceiptV3>(&key, &e.bytes));
                let reason = match decoded {
                    Some(Ok(other)) if other.identity == self.identity => {
                        "the same invocation with a different manifest"
                    }
                    Some(Ok(_)) => "another identity",
                    Some(Err(_)) | None => "an invalid document",
                };
                return Err(WriteError::ReceiptConflict { key, reason });
            }
            Err(CreateError::Vanished) => return Err(WriteError::Vanished { key }),
            Err(CreateError::Store(e)) => return Err(e.into()),
        }
        Ok(CompletionReceiptRefV3 {
            receipt: object_ref(key, &bytes),
            totals: self.totals,
        })
    }

    async fn flush_page(&mut self) -> Result<(), WriteError> {
        let index = self.totals.pages;
        let page = ManifestPageV3 {
            contract_version: CONTRACT_VERSION_V3,
            identity: self.identity.clone(),
            page: index,
            entries: std::mem::take(&mut self.page),
            next: self.last_page.take(),
        };
        let key = self.root.manifest_page(&self.identity, index)?.object_key;
        let bytes = doc::encode(&key, &page)?;
        self.create("manifest page", &key, &bytes, MAX_PAGE_BYTES_V3)
            .await?;
        self.totals.pages = index + 1;
        self.last_page = Some(object_ref(key, &bytes));
        Ok(())
    }

    async fn create(
        &self,
        what: &'static str,
        key: &str,
        bytes: &Bytes,
        read_limit: u64,
    ) -> Result<(), WriteError> {
        match create_immutable(self.store, key, bytes, read_limit, self.options.retries).await {
            Ok(()) => Ok(()),
            Err(CreateError::Differs(_)) => Err(WriteError::Conflict {
                what,
                key: key.into(),
            }),
            Err(CreateError::Vanished) => Err(WriteError::Vanished { key: key.into() }),
            Err(CreateError::Store(e)) => Err(e.into()),
        }
    }

    fn poison_on_error<T>(&mut self, result: Result<T, WriteError>) -> Result<T, WriteError> {
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }
}

/// The bounded task result for an invocation: the receipt reference, or the typed failure.
pub fn task_result(
    identity: TaskIdentityV3,
    outcome: Result<CompletionReceiptRefV3, WriteError>,
) -> TaskResultV3 {
    TaskResultV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity,
        outcome: outcome
            .map(|receipt| TaskOutputV3::ObjectsWritten { receipt })
            .map_err(|e| LeafErrorV1 {
                kind: e.kind(),
                message: e.to_string(),
            }),
    }
}
