//! The consumer side: reading a sealed stage partition.
//!
//! A consumer starts from a [`SealedInputRefV3`] and reads nothing that the seal does not reach:
//! seal → each winner's receipt → its manifest pages → parts. Every object is checked against
//! the reference that led to it (exact size and SHA-256) and against the identity, output,
//! schema fingerprint and partitioning it must have, and every part key must be the key derived
//! from its receipt's identity. Corrupt or mismatched objects are typed errors; a missing object
//! is an error, never an empty result. Pages are held one at a time, so memory is bounded by a
//! page, not by the stage.
use axon_scan_task::v3::{
    CompletionReceiptV3, ManifestPageV3, ObjectRefV3, OutputRootV3, PartCodecV3, PartEntryV3,
    PartitionSchemeV3, SealedInputRefV3, StageSealV3, StageWinnerV3, ValidationErrorV3,
};
use bytes::Bytes;

use crate::checksum::verifies;
use crate::doc::{self, Document, DocumentError};
use crate::store::{get_retrying, CommitStore, MaybeSendSync, StoreError};

/// Reads the schema fingerprint a part's bytes declare (from a Parquet footer or an Arrow IPC
/// schema message). Format readers arrive with the sinks that write them.
pub trait PartInspector: MaybeSendSync {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String>;
}

/// Why a sealed input was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConsumeError {
    #[error(transparent)]
    Invalid(#[from] ValidationErrorV3),
    #[error(transparent)]
    Document(#[from] DocumentError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("input root {input} is not inside the authorized root {authorized}")]
    Unauthorized { input: String, authorized: String },
    #[error("{what} {key} is missing")]
    Missing { what: &'static str, key: String },
    #[error("{what} {key} has {actual} bytes, expected {expected}")]
    SizeMismatch {
        what: &'static str,
        key: String,
        expected: u64,
        actual: u64,
    },
    #[error("{what} {key} fails its checksum")]
    ChecksumMismatch { what: &'static str, key: String },
    #[error("{what} {key} does not match: {reason}")]
    IdentityMismatch {
        what: &'static str,
        key: String,
        reason: &'static str,
    },
    #[error("{what} {key} has schema fingerprint {actual}, expected {expected}")]
    SchemaMismatch {
        what: &'static str,
        key: String,
        expected: String,
        actual: String,
    },
    #[error("part {key} cannot be inspected: {message}")]
    Uninspectable { key: String, message: String },
    #[error("manifest of {key} is inconsistent: {reason}")]
    ManifestInconsistent { key: String, reason: &'static str },
    #[error("column-partitioned stages have no numbered input partitions")]
    UnpartitionedInput,
}

async fn fetch_verified<S: CommitStore + ?Sized, T: Document>(
    store: &S,
    retries: u32,
    what: &'static str,
    object: &ObjectRefV3,
) -> Result<T, ConsumeError> {
    let bytes = fetch(store, retries, what, object).await?;
    Ok(doc::decode(&object.key, &bytes)?)
}

async fn fetch<S: CommitStore + ?Sized>(
    store: &S,
    retries: u32,
    what: &'static str,
    object: &ObjectRefV3,
) -> Result<Bytes, ConsumeError> {
    let stored = get_retrying(store, &object.key, retries)
        .await?
        .ok_or_else(|| ConsumeError::Missing {
            what,
            key: object.key.clone(),
        })?;
    if stored.bytes.len() as u64 != object.bytes {
        return Err(ConsumeError::SizeMismatch {
            what,
            key: object.key.clone(),
            expected: object.bytes,
            actual: stored.bytes.len() as u64,
        });
    }
    if !verifies(&stored.bytes, object) {
        return Err(ConsumeError::ChecksumMismatch {
            what,
            key: object.key.clone(),
        });
    }
    Ok(stored.bytes)
}

/// A part entry that came from a verified seal, receipt and page.
#[derive(Debug, Clone, PartialEq)]
pub struct VerifiedPart {
    task_id: String,
    entry: PartEntryV3,
}

impl VerifiedPart {
    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    pub fn entry(&self) -> &PartEntryV3 {
        &self.entry
    }
}

/// One partition of a sealed stage.
pub struct SealedInput<'s, S: CommitStore + ?Sized> {
    store: &'s S,
    root: OutputRootV3,
    input: SealedInputRefV3,
    seal: StageSealV3,
    retries: u32,
}

impl<'s, S: CommitStore + ?Sized> SealedInput<'s, S> {
    /// Opens `input` of execution `execution_id` under plan `plan_digest`. The input root must
    /// lie inside `authorized`; the seal must match the reference and the plan.
    pub async fn open(
        store: &'s S,
        input: &SealedInputRefV3,
        execution_id: &str,
        plan_digest: &str,
        authorized: &OutputRootV3,
    ) -> Result<Self, ConsumeError> {
        input.validate(execution_id)?;
        let root = input.root()?;
        if !authorized.contains(&root) {
            return Err(ConsumeError::Unauthorized {
                input: root.url(),
                authorized: authorized.url(),
            });
        }
        let retries = 3;
        let seal: StageSealV3 = fetch_verified(store, retries, "stage seal", &input.seal).await?;
        let mismatch = |reason| ConsumeError::IdentityMismatch {
            what: "stage seal",
            key: input.seal.key.clone(),
            reason,
        };
        if seal.execution_id != execution_id {
            return Err(mismatch("another execution"));
        }
        if seal.plan_digest != plan_digest {
            return Err(mismatch("another plan digest"));
        }
        if seal.stage_id != input.stage_id {
            return Err(mismatch("another stage"));
        }
        if OutputRootV3::parse(&seal.output_root).ok().as_ref() != Some(&root) {
            return Err(mismatch("another output root"));
        }
        if seal.schema_fingerprint != input.schema_fingerprint {
            return Err(ConsumeError::SchemaMismatch {
                what: "stage seal",
                key: input.seal.key.clone(),
                expected: input.schema_fingerprint.clone(),
                actual: seal.schema_fingerprint.clone(),
            });
        }
        if matches!(seal.partitioning.scheme, PartitionSchemeV3::Columns { .. }) {
            return Err(ConsumeError::UnpartitionedInput);
        }
        seal.partitioning.check_partition(input.partition, None)?;
        Ok(Self {
            store,
            root,
            input: input.clone(),
            seal,
            retries,
        })
    }

    pub fn seal(&self) -> &StageSealV3 {
        &self.seal
    }

    pub fn partition(&self) -> u32 {
        self.input.partition
    }

    /// A cursor over this partition's parts, winner by winner.
    pub fn parts(&self) -> PartCursor<'_, 's, S> {
        PartCursor {
            input: self,
            winner: 0,
            receipt: None,
            next_page: None,
            page: Vec::new().into_iter(),
            expected_page: 0,
            expected_end: 0,
            seen: Seen::default(),
        }
    }

    /// Reads one part and verifies its size, checksum and declared schema fingerprint.
    pub async fn read_part(
        &self,
        part: &VerifiedPart,
        inspector: &dyn PartInspector,
    ) -> Result<Bytes, ConsumeError> {
        let entry = &part.entry;
        let object = ObjectRefV3 {
            key: entry.key.clone(),
            bytes: entry.bytes,
            checksum: entry.checksum.clone(),
        };
        let bytes = fetch(self.store, self.retries, "part", &object).await?;
        let actual = inspector
            .schema_fingerprint(entry.codec, &bytes)
            .map_err(|message| ConsumeError::Uninspectable {
                key: entry.key.clone(),
                message,
            })?;
        if actual != self.seal.schema_fingerprint {
            return Err(ConsumeError::SchemaMismatch {
                what: "part",
                key: entry.key.clone(),
                expected: self.seal.schema_fingerprint.clone(),
                actual,
            });
        }
        Ok(bytes)
    }
}

#[derive(Default)]
struct Seen {
    parts: u64,
    rows: u64,
    bytes: u64,
}

/// Iterates a sealed partition's parts. Each receipt's manifest is read from its last page to
/// its first, checking that sequences are dense and that the totals add up.
pub struct PartCursor<'i, 's, S: CommitStore + ?Sized> {
    input: &'i SealedInput<'s, S>,
    winner: usize,
    receipt: Option<(StageWinnerV3, CompletionReceiptV3)>,
    next_page: Option<ObjectRefV3>,
    page: std::vec::IntoIter<PartEntryV3>,
    expected_page: u32,
    expected_end: u64,
    seen: Seen,
}

impl<S: CommitStore + ?Sized> PartCursor<'_, '_, S> {
    /// The next part of the partition, or `None` after the last winner.
    pub async fn next(&mut self) -> Result<Option<VerifiedPart>, ConsumeError> {
        loop {
            for entry in self.page.by_ref() {
                if entry.partition == self.input.input.partition {
                    let (winner, _) = self.receipt.as_ref().ok_or_else(|| {
                        ConsumeError::ManifestInconsistent {
                            key: entry.key.clone(),
                            reason: "an entry without a receipt",
                        }
                    })?;
                    return Ok(Some(VerifiedPart {
                        task_id: winner.task_id.clone(),
                        entry,
                    }));
                }
            }
            if let Some(page_ref) = self.next_page.take() {
                self.load_page(page_ref).await?;
                continue;
            }
            if let Some((winner, receipt)) = self.receipt.take() {
                self.finish_receipt(&winner, &receipt)?;
            }
            let Some(winner) = self.input.seal.winners.get(self.winner).cloned() else {
                return Ok(None);
            };
            self.winner += 1;
            self.load_receipt(winner).await?;
        }
    }

    async fn load_receipt(&mut self, winner: StageWinnerV3) -> Result<(), ConsumeError> {
        let input = self.input;
        let object = &winner.receipt.receipt;
        let receipt: CompletionReceiptV3 =
            fetch_verified(input.store, input.retries, "receipt", object).await?;
        let mismatch = |reason| ConsumeError::IdentityMismatch {
            what: "receipt",
            key: object.key.clone(),
            reason,
        };
        let id = &receipt.identity;
        let seal = &input.seal;
        if id.execution_id != seal.execution_id
            || id.plan_digest != seal.plan_digest
            || id.stage_id != seal.stage_id
            || id.task_id != winner.task_id
            || id.fence != winner.fence
            || id.invocation_id != winner.invocation_id
        {
            return Err(mismatch("identity is not the sealed winner"));
        }
        if input.root.receipt(id)?.object_key != object.key {
            return Err(mismatch("not at the derived receipt key"));
        }
        if receipt.output != seal.output || receipt.partitioning != seal.partitioning {
            return Err(mismatch("output or partitioning differs from the seal"));
        }
        if receipt.schema_fingerprint != seal.schema_fingerprint {
            return Err(ConsumeError::SchemaMismatch {
                what: "receipt",
                key: object.key.clone(),
                expected: seal.schema_fingerprint.clone(),
                actual: receipt.schema_fingerprint.clone(),
            });
        }
        if receipt.totals != winner.receipt.totals {
            return Err(mismatch("totals differ from the seal"));
        }
        receipt.validate_keys(&input.root)?;
        self.next_page = receipt.first_page.clone();
        self.expected_page = receipt.totals.pages;
        self.expected_end = receipt.totals.parts;
        self.seen = Seen::default();
        self.receipt = Some((winner, receipt));
        Ok(())
    }

    async fn load_page(&mut self, page_ref: ObjectRefV3) -> Result<(), ConsumeError> {
        let input = self.input;
        let page: ManifestPageV3 =
            fetch_verified(input.store, input.retries, "manifest page", &page_ref).await?;
        let (_, receipt) =
            self.receipt
                .as_ref()
                .ok_or_else(|| ConsumeError::ManifestInconsistent {
                    key: page_ref.key.clone(),
                    reason: "a page without a receipt",
                })?;
        page.validate_against(receipt, &input.root)?;
        let inconsistent = |reason| ConsumeError::ManifestInconsistent {
            key: page_ref.key.clone(),
            reason,
        };
        self.expected_page = self
            .expected_page
            .checked_sub(1)
            .ok_or_else(|| inconsistent("more pages than the receipt lists"))?;
        if page.page != self.expected_page {
            return Err(inconsistent("pages out of order"));
        }
        let (first, last) = match (page.entries.first(), page.entries.last()) {
            (Some(first), Some(last)) => (first.sequence, last.sequence),
            _ => return Err(inconsistent("an empty page")),
        };
        if last.checked_add(1) != Some(self.expected_end) {
            return Err(inconsistent("sequences are not dense across pages"));
        }
        if page.page == 0 && first != 0 {
            return Err(inconsistent("the first page does not start at sequence 0"));
        }
        self.expected_end = first;
        for entry in &page.entries {
            self.seen.parts += 1;
            self.seen.rows = self.seen.rows.saturating_add(entry.rows);
            self.seen.bytes = self.seen.bytes.saturating_add(entry.bytes);
        }
        self.next_page = page.next;
        self.page = page.entries.into_iter();
        Ok(())
    }

    fn finish_receipt(
        &self,
        winner: &StageWinnerV3,
        receipt: &CompletionReceiptV3,
    ) -> Result<(), ConsumeError> {
        let t = &receipt.totals;
        if self.expected_page != 0
            || self.expected_end != 0
            || self.seen.parts != t.parts
            || self.seen.rows != t.rows
            || self.seen.bytes != t.bytes
        {
            return Err(ConsumeError::ManifestInconsistent {
                key: winner.receipt.receipt.key.clone(),
                reason: "pages do not add up to the receipt totals",
            });
        }
        Ok(())
    }
}
