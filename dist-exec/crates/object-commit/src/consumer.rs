//! The consumer side: reading a sealed stage partition.
//!
//! A consumer starts from a [`SealedInputRefV3`] and reads nothing that the seal does not reach:
//! seal → each winner's receipt → its manifest pages → parts. Every read is bounded in the store
//! call (by the referenced size, within the document ceiling or the part budget), and every
//! object is checked against the reference that led to it (exact size and SHA-256) and against
//! the identity, output, schema and partitioning it must have.
//!
//! The cursor is cancellation-safe: it commits progress only after a read has verified, so a
//! dropped `next()` future repeats the same step on the next call. Structural errors (anything
//! but a retryable store failure) are sticky: the cursor reports the same error forever after.
//! Parts are provisional until [`PartCursor::next`] returns `Ok(None)`, which happens only after
//! every receipt's pages have added up to its totals. A part handle ([`VerifiedPart`]) is bound to
//! the sealed input that produced it and is refused by any other.
use std::collections::VecDeque;

use axon_scan_task::v3::{
    ChecksumV3, CompletionReceiptV3, ExecutionRecordV3, ExecutionStateV3, ObjectRefV3,
    OutputRootV3, PartEntryV3, PartitionSchemeV3, SealedInputRefV3, StageSealV3, StageWinnerV3,
    TaskIdentityV3,
};

use crate::doc::Document;
use bytes::Bytes;

use crate::store::CommitStore;
use crate::verify::{self, Expected, ManifestWalk, DEFAULT_MAX_PART_BYTES};

pub use crate::verify::{PartInspector, VerifyError};

/// The consumer's error type (an alias of [`VerifyError`]).
pub type ConsumeError = VerifyError;

/// Consumer tuning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumerOptions {
    /// The largest part [`SealedInput::read_part`] reads (the per-part read budget).
    pub max_part_bytes: u64,
    /// Retries of an ambiguous read.
    pub retries: u32,
}

impl Default for ConsumerOptions {
    fn default() -> Self {
        Self {
            max_part_bytes: DEFAULT_MAX_PART_BYTES,
            retries: 3,
        }
    }
}

/// What a part handle is bound to: one partition of one sealed stage under one root.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Binding {
    root: String,
    execution_id: String,
    stage_id: String,
    seal_key: String,
    seal_checksum: ChecksumV3,
    partition: u32,
}

/// A part entry that came from this sealed input's verified seal, receipt and page.
#[derive(Debug, Clone, PartialEq)]
pub struct VerifiedPart {
    binding: Binding,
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
    seal: StageSealV3,
    binding: Binding,
    options: ConsumerOptions,
}

impl<'s, S: CommitStore + ?Sized> SealedInput<'s, S> {
    /// Opens `input` of execution `execution_id` under plan `plan_digest`, with default options.
    pub async fn open(
        store: &'s S,
        input: &SealedInputRefV3,
        execution_id: &str,
        plan_digest: &str,
        authorized: &OutputRootV3,
    ) -> Result<Self, ConsumeError> {
        Self::open_with(
            store,
            input,
            execution_id,
            plan_digest,
            authorized,
            ConsumerOptions::default(),
        )
        .await
    }

    /// Opens `input`: the input root must lie inside `authorized`; the seal (read within its
    /// ceiling) must match the reference's size and SHA-256, the execution, plan, stage, root and
    /// schema; and the partition must exist in its partitioning.
    pub async fn open_with(
        store: &'s S,
        input: &SealedInputRefV3,
        execution_id: &str,
        plan_digest: &str,
        authorized: &OutputRootV3,
        options: ConsumerOptions,
    ) -> Result<Self, ConsumeError> {
        input.validate(execution_id)?;
        let root = input.root()?;
        if !authorized.contains(&root) {
            return Err(ConsumeError::Unauthorized {
                input: root.url(),
                authorized: authorized.url(),
            });
        }
        let seal: StageSealV3 =
            verify::fetch_doc(store, options.retries, "stage seal", &input.seal).await?;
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
        let binding = Binding {
            root: root.url(),
            execution_id: execution_id.into(),
            stage_id: input.stage_id.clone(),
            seal_key: input.seal.key.clone(),
            seal_checksum: input.seal.checksum.clone(),
            partition: input.partition,
        };
        Ok(Self {
            store,
            root,
            seal,
            binding,
            options,
        })
    }

    /// Opens one partition of an execution's **published result**: the execution record (read
    /// within its ceiling) must name this execution and plan and be `Published`, and only its
    /// exact stage and seal reference are opened. This is how external results must be read; a
    /// stage of a non-`Running` execution that was not published is never a result, even if it
    /// was sealed while the execution was closing.
    pub async fn open_published(
        store: &'s S,
        root: &OutputRootV3,
        execution_id: &str,
        plan_digest: &str,
        schema_fingerprint: &str,
        partition: u32,
        authorized: &OutputRootV3,
    ) -> Result<Self, ConsumeError> {
        Self::open_published_with(
            store,
            root,
            execution_id,
            plan_digest,
            schema_fingerprint,
            partition,
            authorized,
            ConsumerOptions::default(),
        )
        .await
    }

    /// [`SealedInput::open_published`] with configured options (for example a larger part
    /// budget).
    #[allow(clippy::too_many_arguments)]
    pub async fn open_published_with(
        store: &'s S,
        root: &OutputRootV3,
        execution_id: &str,
        plan_digest: &str,
        schema_fingerprint: &str,
        partition: u32,
        authorized: &OutputRootV3,
        options: ConsumerOptions,
    ) -> Result<Self, ConsumeError> {
        if !authorized.contains(root) {
            return Err(ConsumeError::Unauthorized {
                input: root.url(),
                authorized: authorized.url(),
            });
        }
        let key = root.execution_record(execution_id)?.object_key;
        let stored =
            crate::store::get_retrying(store, &key, ExecutionRecordV3::MAX_BYTES, options.retries)
                .await?
                .ok_or_else(|| ConsumeError::Missing {
                    what: "execution record",
                    key: key.clone(),
                })?;
        let record: ExecutionRecordV3 = crate::doc::decode(&key, &stored.bytes)?;
        if record.execution_id != execution_id || record.plan_digest != plan_digest {
            return Err(ConsumeError::IdentityMismatch {
                what: "execution record",
                key,
                reason: "another execution or plan digest",
            });
        }
        let ExecutionStateV3::Published { stage_id, seal, .. } = record.state else {
            return Err(ConsumeError::NotPublished(Box::new(record.state)));
        };
        let input = SealedInputRefV3 {
            port: 0,
            input_root: root.url(),
            stage_id,
            partition,
            schema_fingerprint: schema_fingerprint.into(),
            seal,
        };
        Self::open_with(
            store,
            &input,
            execution_id,
            plan_digest,
            authorized,
            options,
        )
        .await
    }

    pub fn seal(&self) -> &StageSealV3 {
        &self.seal
    }

    pub fn partition(&self) -> u32 {
        self.binding.partition
    }

    /// A cursor over this partition's parts, winner by winner.
    pub fn parts(&self) -> PartCursor<'_, 's, S> {
        PartCursor {
            input: self,
            winner: 0,
            current: None,
            entries: VecDeque::new(),
            failed: None,
            every_partition: false,
        }
    }

    /// A walk over the manifest entries of **every** partition of the sealed stage, in the same
    /// order and with the same verification as [`Self::parts`] (seal, receipts, pages, dense
    /// sequences, totals), for a per-partition histogram. It yields entries, never a part
    /// handle, so nothing outside this input's partition can be read through it.
    pub fn entries(&self) -> EntryCursor<'_, 's, S> {
        EntryCursor {
            inner: PartCursor {
                input: self,
                winner: 0,
                current: None,
                entries: VecDeque::new(),
                failed: None,
                every_partition: true,
            },
        }
    }

    /// Reads one part of **this** input within the part budget and verifies its size, SHA-256
    /// and declared schema fingerprint. A handle from another input or partition is refused.
    pub async fn read_part(
        &self,
        part: &VerifiedPart,
        inspector: &dyn PartInspector,
    ) -> Result<Bytes, ConsumeError> {
        if part.binding != self.binding {
            return Err(ConsumeError::ForeignPart {
                key: part.entry.key.clone(),
            });
        }
        verify::read_part(
            self.store,
            self.options.retries,
            &part.entry,
            self.options.max_part_bytes,
            inspector,
            &self.seal.schema_fingerprint,
        )
        .await
    }

    async fn load_receipt(
        &self,
        winner: &StageWinnerV3,
    ) -> Result<CompletionReceiptV3, ConsumeError> {
        let object = &winner.receipt.receipt;
        let receipt: CompletionReceiptV3 =
            verify::fetch_doc(self.store, self.options.retries, "receipt", object).await?;
        let identity = TaskIdentityV3 {
            execution_id: self.seal.execution_id.clone(),
            plan_digest: self.seal.plan_digest.clone(),
            stage_id: self.seal.stage_id.clone(),
            task_id: winner.task_id.clone(),
            fence: winner.fence,
            invocation_id: winner.invocation_id.clone(),
        };
        verify::check_receipt(
            &receipt,
            &object.key,
            &self.root,
            &Expected {
                identity: &identity,
                output: self.seal.output,
                schema_fingerprint: &self.seal.schema_fingerprint,
                partitioning: &self.seal.partitioning,
                output_partition: None,
                totals: &winner.receipt.totals,
                limits: None,
            },
        )?;
        Ok(receipt)
    }
}

struct Current {
    winner: StageWinnerV3,
    receipt: CompletionReceiptV3,
    walk: ManifestWalk,
}

/// Iterates a sealed partition's parts. Each receipt's manifest is read from its last page to
/// its first, checking that sequences are dense and that the totals add up.
pub struct PartCursor<'i, 's, S: CommitStore + ?Sized> {
    input: &'i SealedInput<'s, S>,
    /// The next winner to load (the current one, while `current` is set).
    winner: usize,
    current: Option<Current>,
    entries: VecDeque<PartEntryV3>,
    failed: Option<ConsumeError>,
    /// Yield every partition's entries (an [`EntryCursor`]), not only the input's.
    every_partition: bool,
}

/// Every manifest entry of a sealed stage with the task that wrote it (see
/// [`SealedInput::entries`]).
pub struct EntryCursor<'i, 's, S: CommitStore + ?Sized> {
    inner: PartCursor<'i, 's, S>,
}

impl<S: CommitStore + ?Sized> EntryCursor<'_, '_, S> {
    /// The next entry and its task, or `None` once every winner has been read and verified.
    /// `reserve` is called as in [`PartCursor::next_budgeted`], before every document read.
    pub async fn next_budgeted<F>(
        &mut self,
        reserve: F,
    ) -> Result<Option<(String, PartEntryV3)>, ConsumeError>
    where
        F: FnMut(&'static str, &ObjectRefV3) -> Result<(), ConsumeError>,
    {
        Ok(self
            .inner
            .next_budgeted(reserve)
            .await?
            .map(|part| (part.task_id, part.entry)))
    }
}

enum Advance {
    Page(Result<(ManifestWalk, Vec<PartEntryV3>), ConsumeError>),
    Finish(Result<(), ConsumeError>),
    Receipt(Result<Box<(StageWinnerV3, CompletionReceiptV3)>, ConsumeError>),
    End,
}

impl<S: CommitStore + ?Sized> PartCursor<'_, '_, S> {
    /// The next part of the partition, or `None` once every winner has been read and verified.
    pub async fn next(&mut self) -> Result<Option<VerifiedPart>, ConsumeError> {
        self.next_budgeted(|_, _| Ok(())).await
    }

    /// [`Self::next`], calling `reserve(what, reference)` with every document it is about to
    /// read (a winner's `"receipt"` or a `"manifest page"`), its declared size included,
    /// **before** the read, so a caller can reserve what fetching and decoding it will hold.
    /// An error from `reserve` is returned as is and nothing is read; it is not sticky, and the
    /// cursor has not advanced. One page's entries stay buffered until they are yielded.
    pub async fn next_budgeted<F>(
        &mut self,
        mut reserve: F,
    ) -> Result<Option<VerifiedPart>, ConsumeError>
    where
        F: FnMut(&'static str, &ObjectRefV3) -> Result<(), ConsumeError>,
    {
        loop {
            if let Some(error) = &self.failed {
                return Err(error.clone());
            }
            while let Some(entry) = self.entries.pop_front() {
                if self.every_partition || entry.partition == self.input.binding.partition {
                    let task_id = self
                        .current
                        .as_ref()
                        .map(|c| c.winner.task_id.clone())
                        .unwrap_or_default();
                    return Ok(Some(VerifiedPart {
                        binding: self.input.binding.clone(),
                        task_id,
                        entry,
                    }));
                }
            }
            // Compute the next step without changing any state; commit it only on success.
            let advance = match &self.current {
                Some(current) if current.walk.has_next_page() => {
                    if let Some(page) = current.walk.next_page_ref() {
                        reserve("manifest page", page)?;
                    }
                    Advance::Page(
                        current
                            .walk
                            .next_page(
                                self.input.store,
                                self.input.options.retries,
                                &current.receipt,
                                &self.input.root,
                            )
                            .await,
                    )
                }
                Some(current) => Advance::Finish(
                    current
                        .walk
                        .finish(&current.receipt, &current.winner.receipt.receipt.key),
                ),
                None => match self.input.seal.winners.get(self.winner) {
                    Some(winner) => {
                        reserve("receipt", &winner.receipt.receipt)?;
                        Advance::Receipt(
                            self.input
                                .load_receipt(winner)
                                .await
                                .map(|receipt| Box::new((winner.clone(), receipt))),
                        )
                    }
                    None => Advance::End,
                },
            };
            match advance {
                Advance::Page(Ok((walk, entries))) => {
                    if let Some(current) = self.current.as_mut() {
                        current.walk = walk;
                    }
                    self.entries = entries.into();
                }
                Advance::Finish(Ok(())) => {
                    self.current = None;
                    self.winner += 1;
                }
                Advance::Receipt(Ok(loaded)) => {
                    let (winner, receipt) = *loaded;
                    self.current = Some(Current {
                        walk: ManifestWalk::new(&receipt),
                        winner,
                        receipt,
                    });
                }
                Advance::End => return Ok(None),
                Advance::Page(Err(e)) | Advance::Finish(Err(e)) | Advance::Receipt(Err(e)) => {
                    if e.is_structural() {
                        self.failed = Some(e.clone());
                    }
                    return Err(e);
                }
            }
        }
    }
}
