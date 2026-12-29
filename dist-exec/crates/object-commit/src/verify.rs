//! Verification shared by acceptance (the coordinator, before freezing a winner) and reading (a
//! consumer, before using a part).
//!
//! Every fetch is bounded in the store call itself: a referenced object is read with its declared
//! size as the limit (and that size must fit the document type's ceiling or the part budget), so
//! nothing larger is buffered. Every object is then checked against the reference that led to it
//! (exact size and SHA-256), and documents against the identity and plan they must match.
use axon_scan_task::v3::{
    CompletionReceiptV3, ManifestPageV3, ManifestTotalsV3, ObjectRefV3, OutputKindV3, OutputRootV3,
    PartCodecV3, PartEntryV3, PartitioningSpecV3, SinkLimitsV3, TaskIdentityV3, ValidationErrorV3,
};
use bytes::Bytes;

use crate::checksum::matches;
use crate::doc::{self, Document, DocumentError};
use crate::store::{get_retrying, CommitStore, MaybeSendSync, StoreError};

/// The default per-part read budget for both acceptance ([`crate::CoordinatorOptions`]) and
/// reading ([`crate::ConsumerOptions`]); raise both together for larger parts (the plan's
/// `max_bytes` still caps what acceptance reads).
pub const DEFAULT_MAX_PART_BYTES: u64 = 256 << 20;

/// Reads the schema fingerprint a part's bytes declare (from a Parquet footer or an Arrow IPC
/// schema message). Format readers arrive with the sinks that write them.
pub trait PartInspector: MaybeSendSync {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String>;

    /// Checks a part's bytes against its manifest entry beyond size and SHA-256 (for example
    /// that the rows its footer records are the entry's `rows`) and returns its declared schema
    /// fingerprint. Acceptance and consumers call this; the default checks nothing more than
    /// [`Self::schema_fingerprint`].
    fn inspect_entry(&self, entry: &PartEntryV3, bytes: &[u8]) -> Result<String, String> {
        self.schema_fingerprint(entry.codec, bytes)
    }
}

/// Why stored data was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VerifyError {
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
    #[error("{what} {key} declares {size} bytes, over the {limit}-byte budget")]
    TooLarge {
        what: &'static str,
        key: String,
        limit: u64,
        size: u64,
    },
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
    #[error("part {key} was not produced by this sealed input's cursor")]
    ForeignPart { key: String },
    /// The execution has no published result (it is running, closing or closed).
    #[error("the execution has not published a result: {0:?}")]
    NotPublished(Box<axon_scan_task::v3::ExecutionStateV3>),
}

impl VerifyError {
    /// False only for a store failure that a retry may cure; every other error is a property of
    /// the stored data or the request and does not change on retry.
    pub fn is_structural(&self) -> bool {
        !matches!(self, VerifyError::Store(e) if !matches!(e, StoreError::TooLarge { .. }))
    }
}

/// Reads exactly the referenced object: at most `budget` bytes (refused before reading when the
/// reference declares more), then its exact size and SHA-256.
pub(crate) async fn fetch<S: CommitStore + ?Sized>(
    store: &S,
    retries: u32,
    what: &'static str,
    object: &ObjectRefV3,
    budget: u64,
) -> Result<Bytes, VerifyError> {
    if object.bytes > budget {
        return Err(VerifyError::TooLarge {
            what,
            key: object.key.clone(),
            limit: budget,
            size: object.bytes,
        });
    }
    let stored = match get_retrying(store, &object.key, object.bytes, retries).await {
        Ok(Some(stored)) => stored,
        Ok(None) => {
            return Err(VerifyError::Missing {
                what,
                key: object.key.clone(),
            })
        }
        Err(StoreError::TooLarge { size, .. }) => {
            return Err(VerifyError::SizeMismatch {
                what,
                key: object.key.clone(),
                expected: object.bytes,
                actual: size,
            })
        }
        Err(e) => return Err(e.into()),
    };
    if stored.bytes.len() as u64 != object.bytes {
        return Err(VerifyError::SizeMismatch {
            what,
            key: object.key.clone(),
            expected: object.bytes,
            actual: stored.bytes.len() as u64,
        });
    }
    if !matches(&stored.bytes, &object.checksum) {
        return Err(VerifyError::ChecksumMismatch {
            what,
            key: object.key.clone(),
        });
    }
    Ok(stored.bytes)
}

/// Reads and decodes exactly the referenced document, within its type's ceiling.
pub(crate) async fn fetch_doc<S: CommitStore + ?Sized, T: Document>(
    store: &S,
    retries: u32,
    what: &'static str,
    object: &ObjectRefV3,
) -> Result<T, VerifyError> {
    // Only immutable input metadata reaches this path. Keep part bodies on
    // the bounded store path. A bad hint cannot authorize a different object,
    // mask a missing object with different bytes, or bypass typed validation.
    if object.bytes <= T::MAX_BYTES {
        if let Some(bytes) = store.cached_document(object) {
            if crate::checksum::verifies(&bytes, object) {
                return Ok(doc::decode(&object.key, &bytes)?);
            }
        }
    }
    let bytes = fetch(store, retries, what, object, T::MAX_BYTES).await?;
    let document = doc::decode(&object.key, &bytes)?;
    store.remember_document(object, &bytes);
    Ok(document)
}

/// What a receipt must say.
pub(crate) struct Expected<'a> {
    pub identity: &'a TaskIdentityV3,
    pub output: OutputKindV3,
    pub schema_fingerprint: &'a str,
    pub partitioning: &'a PartitioningSpecV3,
    /// `Some(assignment)`: the receipt's output partition must equal it.
    pub output_partition: Option<Option<u32>>,
    pub totals: &'a ManifestTotalsV3,
    /// The caps the totals must respect.
    pub limits: Option<&'a SinkLimitsV3>,
}

/// Checks a decoded receipt at `key` against what it must say.
pub(crate) fn check_receipt(
    receipt: &CompletionReceiptV3,
    key: &str,
    root: &OutputRootV3,
    expected: &Expected<'_>,
) -> Result<(), VerifyError> {
    let mismatch = |reason| VerifyError::IdentityMismatch {
        what: "receipt",
        key: key.into(),
        reason,
    };
    if receipt.identity != *expected.identity {
        return Err(mismatch("identity differs"));
    }
    if root.receipt(&receipt.identity)?.object_key != key {
        return Err(mismatch("not at the derived receipt key"));
    }
    if receipt.output != expected.output || receipt.partitioning != *expected.partitioning {
        return Err(mismatch("output or partitioning differs"));
    }
    if receipt.schema_fingerprint != expected.schema_fingerprint {
        return Err(VerifyError::SchemaMismatch {
            what: "receipt",
            key: key.into(),
            expected: expected.schema_fingerprint.into(),
            actual: receipt.schema_fingerprint.clone(),
        });
    }
    if let Some(assignment) = expected.output_partition {
        if receipt.output_partition != assignment {
            return Err(mismatch(
                "output partition differs from the task's assignment",
            ));
        }
    }
    if receipt.totals != *expected.totals {
        return Err(mismatch("totals differ from the reported receipt"));
    }
    if let Some(limits) = expected.limits {
        if receipt.totals.parts > limits.max_parts || receipt.totals.bytes > limits.max_bytes {
            return Err(mismatch("totals exceed the stage's sink caps"));
        }
    }
    receipt.validate_keys(root)?;
    Ok(())
}

/// A position in a receipt's manifest. Pages are walked from the last written to page 0;
/// [`ManifestWalk::next_page`] returns the **next** position instead of mutating, so a caller
/// commits progress only after a page has verified (cancellation-safe).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManifestWalk {
    next_page: Option<ObjectRefV3>,
    expected_page: u32,
    expected_end: u64,
    parts: u64,
    rows: u64,
    bytes: u64,
}

impl ManifestWalk {
    pub(crate) fn new(receipt: &CompletionReceiptV3) -> Self {
        Self {
            next_page: receipt.first_page.clone(),
            expected_page: receipt.totals.pages,
            expected_end: receipt.totals.parts,
            parts: 0,
            rows: 0,
            bytes: 0,
        }
    }

    pub(crate) fn has_next_page(&self) -> bool {
        self.next_page.is_some()
    }

    /// The next page's reference (its declared size included), before it is read.
    pub(crate) fn next_page_ref(&self) -> Option<&ObjectRefV3> {
        self.next_page.as_ref()
    }

    /// Reads and verifies the next page: its size and SHA-256, identity, derived keys, codec,
    /// partitions and assignment, page order, dense sequences and checked running totals.
    pub(crate) async fn next_page<S: CommitStore + ?Sized>(
        &self,
        store: &S,
        retries: u32,
        receipt: &CompletionReceiptV3,
        root: &OutputRootV3,
    ) -> Result<(ManifestWalk, Vec<PartEntryV3>), VerifyError> {
        let Some(page_ref) = &self.next_page else {
            return Err(VerifyError::ManifestInconsistent {
                key: String::new(),
                reason: "no page left to read",
            });
        };
        let page: ManifestPageV3 = fetch_doc(store, retries, "manifest page", page_ref).await?;
        page.validate_against(receipt, root)?;
        let inconsistent = |reason| VerifyError::ManifestInconsistent {
            key: page_ref.key.clone(),
            reason,
        };
        let expected_page = self
            .expected_page
            .checked_sub(1)
            .ok_or_else(|| inconsistent("more pages than the receipt lists"))?;
        if page.page != expected_page {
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
        let mut next = ManifestWalk {
            next_page: page.next.clone(),
            expected_page,
            expected_end: first,
            ..self.clone()
        };
        let overflow = || inconsistent("totals overflow");
        for entry in &page.entries {
            next.parts = next.parts.checked_add(1).ok_or_else(overflow)?;
            next.rows = next.rows.checked_add(entry.rows).ok_or_else(overflow)?;
            next.bytes = next.bytes.checked_add(entry.bytes).ok_or_else(overflow)?;
        }
        // Stop as soon as the pages claim more than the receipt (whose totals are already within
        // the plan's caps), before any of this page's parts are read.
        let t = &receipt.totals;
        if next.parts > t.parts || next.rows > t.rows || next.bytes > t.bytes {
            return Err(inconsistent("pages exceed the receipt totals"));
        }
        Ok((next, page.entries))
    }

    /// After the last page: the pages covered exactly the receipt's parts, rows and bytes.
    pub(crate) fn finish(
        &self,
        receipt: &CompletionReceiptV3,
        key: &str,
    ) -> Result<(), VerifyError> {
        let t = &receipt.totals;
        if self.next_page.is_some()
            || self.expected_page != 0
            || self.expected_end != 0
            || self.parts != t.parts
            || self.rows != t.rows
            || self.bytes != t.bytes
        {
            return Err(VerifyError::ManifestInconsistent {
                key: key.into(),
                reason: "pages do not add up to the receipt totals",
            });
        }
        Ok(())
    }
}

/// Reads one part within `budget` and verifies its size, SHA-256 and declared schema.
pub(crate) async fn read_part<S: CommitStore + ?Sized>(
    store: &S,
    retries: u32,
    entry: &PartEntryV3,
    budget: u64,
    inspector: &dyn PartInspector,
    schema_fingerprint: &str,
) -> Result<Bytes, VerifyError> {
    let bytes = fetch_part(store, retries, entry, budget).await?;
    inspect_part(entry, &bytes, inspector, schema_fingerprint)?;
    Ok(bytes)
}

/// Fetch and verify the content reference. Inspection remains in manifest order.
pub(crate) async fn fetch_part<S: CommitStore + ?Sized>(
    store: &S,
    retries: u32,
    entry: &PartEntryV3,
    budget: u64,
) -> Result<Bytes, VerifyError> {
    let object = ObjectRefV3 {
        key: entry.key.clone(),
        bytes: entry.bytes,
        checksum: entry.checksum.clone(),
    };
    fetch(store, retries, "part", &object, budget).await
}

pub(crate) fn inspect_part(
    entry: &PartEntryV3,
    bytes: &[u8],
    inspector: &dyn PartInspector,
    schema_fingerprint: &str,
) -> Result<(), VerifyError> {
    let actual =
        inspector
            .inspect_entry(entry, bytes)
            .map_err(|message| VerifyError::Uninspectable {
                key: entry.key.clone(),
                message,
            })?;
    if actual != schema_fingerprint {
        return Err(VerifyError::SchemaMismatch {
            what: "part",
            key: entry.key.clone(),
            expected: schema_fingerprint.into(),
            actual,
        });
    }
    Ok(())
}
