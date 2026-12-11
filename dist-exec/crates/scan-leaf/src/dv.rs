//! Delta deletion vectors: kernel decodes them, Axon decides what to read and what it may cost.
//!
//! Kernel (the Daxis fork's bounded decoder in `delta_kernel::actions::deletion_vector`) owns the
//! format: Z85 for inline vectors, the stored frame (size, magic, CRC), and the portable 64-bit
//! Roaring layout, decoded under [`DvDecodeLimits`] with a cooperative check between chunks,
//! buckets and containers. Kernel also says which bytes a stored vector occupies
//! (`stored_header_range` and `stored_range`).
//!
//! Axon keeps:
//!
//! - the location of a stored vector: the shared contract (`axon_scan_task::location`) resolves
//!   its object from the original spelling and requires it below the table root; kernel's
//!   `absolute_path` is used only for the byte range;
//! - the read: the header and frame are fetched through the executor's range scheduler as one
//!   read when the two ranges are adjacent (the default offset), otherwise as two exact ranges;
//! - the budget: the input bytes and [`decoded_bound`] are reserved against
//!   `max_buffered_bytes` before anything is fetched or decoded;
//! - the version byte: Axon admits only Delta's format version 1 (see [`decode_stored`]);
//! - the deadline, passed to kernel as its cooperative check (an interruption is the deadline
//!   error itself);
//! - the mapping of kernel's [`DvDecodeError`] to the leaf's error kinds ([`decode_error`]).
use std::ops::Range;

use axon_scan_task::location::TableRoot;
use axon_scan_task::{DeletionVectorDescriptorV1, DvStorageTypeV1};
use delta_kernel::actions::deletion_vector::{
    decode_inline_deletion_vector_with_check, decode_stored_deletion_vector_with_check,
    DeletionVectorDescriptor, DeletionVectorStorageType, DvDecodeError, DvDecodeLimit,
    DvDecodeLimits, DvFileFormat,
};
use roaring::RoaringTreemap;

use crate::error::{LeafError, Result};

/// Delta's only deletion vector file format version.
const DELTA_DV_FILE_VERSION: u8 = 1;

/// A deletion vector of one file: kernel's validated descriptor and how to read it.
#[derive(Debug, Clone)]
pub(crate) struct DvPlan {
    pub descriptor: DeletionVectorDescriptor,
    pub read: DvRead,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DvRead {
    /// An inline vector: kernel decodes the descriptor's Z85 text into `padded` binary bytes
    /// (`sizeInBytes` rounded up to four), which is what it charges against the byte limit.
    Inline { padded: u64 },
    /// A stored vector in `location` (Axon's resolved URL): the file header and the frame.
    Stored {
        location: String,
        header: Range<u64>,
        frame: Range<u64>,
    },
}

impl DvPlan {
    /// The bytes reading this vector brings in: the padded inline payload, or the stored read
    /// (from the file start through the frame end when that is one read, else header + frame).
    pub(crate) fn input_bytes(&self) -> u64 {
        match &self.read {
            DvRead::Inline { padded } => *padded,
            DvRead::Stored { header, frame, .. } => {
                (header.end - header.start) + (frame.end - frame.start)
            }
        }
    }

    /// The one range covering the header and the frame, when they are read together.
    pub(crate) fn single_read(&self) -> Option<Range<u64>> {
        match &self.read {
            DvRead::Stored { header, frame, .. } if header.end == frame.start => {
                Some(header.start..frame.end)
            }
            _ => None,
        }
    }

    /// `cardinality` as the descriptor declares it (non-negative: kernel's `try_new` checked).
    pub(crate) fn cardinality(&self) -> u64 {
        u64::try_from(self.descriptor.cardinality).unwrap_or(0)
    }
}

/// Validates a descriptor with kernel's constructor and resolves where its bytes live. No I/O.
///
/// A descriptor kernel's `try_new` refuses, or a stored location the shared contract refuses, is
/// `InvalidTask`. An inline payload larger than `max_buffered` is `LimitExceeded`, and Z85 text
/// whose length cannot hold `sizeInBytes` is `Corrupt`, both before any read.
pub(crate) fn plan(
    desc: &DeletionVectorDescriptorV1,
    root: &TableRoot,
    max_buffered: u64,
) -> Result<DvPlan> {
    let storage_type = match desc.storage_type {
        DvStorageTypeV1::Uuid => DeletionVectorStorageType::PersistedRelative,
        DvStorageTypeV1::Inline => DeletionVectorStorageType::Inline,
        DvStorageTypeV1::AbsolutePath => DeletionVectorStorageType::PersistedAbsolute,
    };
    let descriptor = DeletionVectorDescriptor::try_new(
        storage_type,
        desc.path_or_inline_dv.clone(),
        desc.offset,
        desc.size_in_bytes,
        desc.cardinality,
    )
    .map_err(|e| LeafError::invalid(format!("deletion vector descriptor: {e}")))?;
    let read = match desc.storage_type {
        DvStorageTypeV1::Inline => {
            // `try_new` checked `sizeInBytes >= 0`. O(1) checks only; the text is decoded (and
            // its alphabet checked) by kernel at scan time, under the deadline.
            let padded = (desc.size_in_bytes as u64).next_multiple_of(4);
            if padded > max_buffered {
                return Err(LeafError::limit(format!(
                    "inline deletion vector of {padded} bytes exceeds max_buffered_bytes \
                     {max_buffered}"
                )));
            }
            let chars = desc.path_or_inline_dv.len() as u64;
            if chars != padded / 4 * 5 {
                return Err(LeafError::corrupt(format!(
                    "inline deletion vector of {chars} Z85 characters cannot hold sizeInBytes {}",
                    desc.size_in_bytes
                )));
            }
            DvRead::Inline { padded }
        }
        DvStorageTypeV1::Uuid | DvStorageTypeV1::AbsolutePath => {
            let location = match root.resolve_deletion_vector(desc) {
                Ok(Some(location)) => location.url,
                Ok(None) => {
                    return Err(LeafError::internal(
                        "external deletion vector without a location",
                    ))
                }
                Err(e) => {
                    return Err(LeafError::invalid(format!(
                        "deletion vector location {:?}: {e}",
                        desc.path_or_inline_dv
                    )))
                }
            };
            let header = descriptor
                .stored_header_range(DvFileFormat::Delta)
                .ok_or_else(|| LeafError::internal("stored deletion vector without a header"))?;
            // Kernel's URL is not used for I/O (the contract's `location` is); its range is.
            let table_root = url::Url::parse(&root.url())
                .map_err(|e| LeafError::invalid(format!("table root_uri: {e}")))?;
            let (_, frame) = descriptor
                .stored_range(&table_root)
                .map_err(|e| LeafError::invalid(format!("deletion vector range: {e}")))?
                .ok_or_else(|| LeafError::internal("stored deletion vector without a frame"))?;
            DvRead::Stored {
                location,
                header,
                frame,
            }
        }
    };
    Ok(DvPlan { descriptor, read })
}

/// Limits for decoding one vector: the task's byte budget, the most positions the budget left
/// beside what the task holds could retain (four bytes each, [`decoded_bound`]'s per-position
/// cost; the reservation before the read is stricter), and the exclusive row bound `rows`.
pub(crate) fn limits(max_buffered: u64, remaining: u64, rows: u64) -> DvDecodeLimits {
    DvDecodeLimits::new(
        usize::try_from(max_buffered).unwrap_or(usize::MAX),
        remaining / 4,
        rows,
    )
}

/// Decodes an inline vector with kernel, checking `check` (the task deadline) between chunks of
/// Z85 text and bitmap containers.
pub(crate) fn decode_inline(
    plan: &DvPlan,
    limits: &DvDecodeLimits,
    what: &str,
    check: &mut dyn FnMut() -> Result<()>,
) -> Result<RoaringTreemap> {
    let mut stopped = None;
    let decoded = decode_inline_deletion_vector_with_check(&plan.descriptor, limits, &mut || {
        check().map_err(|e| interrupted(&mut stopped, e))
    });
    decoded.map_err(|e| decode_error(e, stopped, what, limits))
}

/// Decodes a stored vector with kernel from its file header and frame, checking `check` (the
/// task deadline) between CRC chunks, buckets and containers.
///
/// The header must be Delta's version byte 1. Axon reads every stored vector as Delta's format
/// (`DvFileFormat::Delta`), and a new format version would arrive with a new reader feature,
/// which the leaf's allowlist refuses; so in an admitted table any other byte (including an
/// Iceberg Puffin header) means the file is not what the log describes: `Corrupt`. Kernel itself
/// calls an unknown version unsupported.
pub(crate) fn decode_stored(
    plan: &DvPlan,
    header: &[u8],
    frame: &[u8],
    limits: &DvDecodeLimits,
    what: &str,
    check: &mut dyn FnMut() -> Result<()>,
) -> Result<RoaringTreemap> {
    if let [version] = header {
        if *version != DELTA_DV_FILE_VERSION {
            return Err(LeafError::corrupt(format!(
                "{what}: unsupported deletion vector file version {version}"
            )));
        }
    }
    let mut stopped = None;
    let decoded = decode_stored_deletion_vector_with_check(
        header,
        frame,
        &plan.descriptor,
        limits,
        &mut || check().map_err(|e| interrupted(&mut stopped, e)),
    );
    decoded.map_err(|e| decode_error(e, stopped, what, limits))
}

/// Keeps the leaf's own error (the deadline) for [`decode_error`] and hands kernel a stand-in.
fn interrupted(stopped: &mut Option<LeafError>, e: LeafError) -> delta_kernel::Error {
    let message = e.message.clone();
    *stopped = Some(e);
    delta_kernel::KernelError::generic(message).into()
}

/// Kernel's decode failures as leaf errors:
///
/// - `LimitExceeded(Position)`: a deleted row at or past the file's rows contradicts the file,
///   so `Corrupt`;
/// - `LimitExceeded(Bytes | Cardinality)`: the task's budget, `LimitExceeded`;
/// - `Corrupt`: `Corrupt`;
/// - `Unsupported` (native Roaring serialization): `UnsupportedFeature`;
/// - `Interrupted`: the check's own error, which is only ever the task deadline (the leaf's
///   deadline error: `LimitExceeded`, "deadline exceeded");
/// - anything kernel adds later: `Corrupt`, never a limit.
pub(crate) fn decode_error(
    e: DvDecodeError,
    stopped: Option<LeafError>,
    what: &str,
    limits: &DvDecodeLimits,
) -> LeafError {
    match e {
        DvDecodeError::LimitExceeded(DvDecodeLimit::Position) => LeafError::corrupt(format!(
            "{what}: deletion vector deletes row {rows} or later of a {rows}-row file",
            rows = limits.max_position
        )),
        DvDecodeError::LimitExceeded(DvDecodeLimit::Bytes) => LeafError::limit(format!(
            "{what}: deletion vector bytes exceed max_buffered_bytes {}",
            limits.max_bytes
        )),
        DvDecodeError::LimitExceeded(DvDecodeLimit::Cardinality) => LeafError::limit(format!(
            "{what}: deletion vector of more than {} rows exceeds what max_buffered_bytes leaves",
            limits.max_cardinality
        )),
        DvDecodeError::Corrupt(e) => LeafError::corrupt(format!("{what}: {e}")),
        DvDecodeError::Unsupported(reason) => {
            LeafError::unsupported(format!("{what}: deletion vector: {reason}"))
        }
        DvDecodeError::Interrupted(e) => stopped
            .unwrap_or_else(|| LeafError::internal(format!("{what}: decode interrupted: {e}"))),
        other => LeafError::corrupt(format!("{what}: deletion vector: {other}")),
    }
}

/// Upper bound on a decoded DV's retained size, before parsing. The executor reserves this.
///
/// The proxy for retained size is roaring's serialized size, which tracks its heap use within a
/// small constant factor. It is a documented proxy, not a byte-for-byte measurement. With
/// `n = min(cardinality, rows)` set positions in `K = min(n, ceil(rows / 2^16))` containers and
/// `B = min(K, ceil(rows / 2^32))` non-empty buckets, the bound is
/// `8 + 12*B + 11*K + 4*n`. It holds for every container kind kernel's decoder can leave in
/// roaring 0.11:
///
/// - 8 bytes for the bucket count and 12 per bucket (key, cookie, size);
/// - 9 per container (key and cardinality, an offset, at most one run-bitset bit), plus 2 for
///   a run container's run count;
/// - container data of at most 4 bytes per position:
///   - an array uses 2 per value;
///   - a bitmap holds over 4,096 values in 8,192 bytes, under 2 per value;
///   - a run store uses 4 per run, with at most one run per value (`insert_range` keeps
///     fragmented runs separate).
///
/// Empty buckets are dropped when the treemap is built, so they do not count.
/// Both bounded kernel decoders debit each container from the descriptor cardinality before
/// inserting positions and reject a nonzero remainder. This estimates the retained bitmap,
/// excluding parser scratch space and allocator overhead.
pub(crate) fn decoded_bound(cardinality: u64, rows: u64) -> u64 {
    let n = cardinality.min(rows);
    let containers = n.min(rows.div_ceil(1 << 16));
    let buckets = containers.min(rows.div_ceil(1 << 32));
    8u64.saturating_add(12u64.saturating_mul(buckets))
        .saturating_add(11u64.saturating_mul(containers))
        .saturating_add(4u64.saturating_mul(n))
}

#[cfg(test)]
mod tests {
    use super::*;

    const UUID_Z85: &str = "vBn[lx{q8@P<9BNH/isA";

    fn root() -> TableRoot {
        TableRoot::parse("s3://bucket/table/").unwrap()
    }

    fn uuid_dv(offset: Option<i32>, size: i32) -> DeletionVectorDescriptorV1 {
        DeletionVectorDescriptorV1 {
            storage_type: DvStorageTypeV1::Uuid,
            path_or_inline_dv: UUID_Z85.into(),
            offset,
            size_in_bytes: size,
            cardinality: 2,
        }
    }

    #[test]
    fn stored_ranges_come_from_kernel_and_the_object_from_the_contract() {
        let p = plan(&uuid_dv(None, 40), &root(), u64::MAX).unwrap();
        match &p.read {
            DvRead::Stored {
                location,
                header,
                frame,
            } => {
                assert_eq!(
                    location,
                    "s3://bucket/table/deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
                );
                assert_eq!((header.clone(), frame.clone()), (0..1, 1..49));
            }
            other => panic!("{other:?}"),
        }
        // Adjacent: one read of the header and the frame.
        assert_eq!(p.single_read(), Some(0..49));
        assert_eq!(p.input_bytes(), 49);
        // Even a one-byte gap uses two exact reads.
        let far = plan(&uuid_dv(Some(2), 40), &root(), u64::MAX).unwrap();
        assert_eq!(far.single_read(), None);
        assert_eq!(far.input_bytes(), 1 + 48);
    }

    #[test]
    fn inline_payloads_are_checked_before_any_read() {
        let inline = |text: &str, size: i32| DeletionVectorDescriptorV1 {
            storage_type: DvStorageTypeV1::Inline,
            path_or_inline_dv: text.into(),
            offset: None,
            size_in_bytes: size,
            cardinality: 1,
        };
        let p = plan(&inline("0000000000", 6), &root(), u64::MAX).unwrap();
        assert_eq!(p.read, DvRead::Inline { padded: 8 });
        let kind = |r: Result<DvPlan>| r.unwrap_err().kind;
        use axon_scan_task::LeafErrorKindV1::*;
        assert_eq!(
            kind(plan(&inline("0000000000", 6), &root(), 7)),
            LimitExceeded
        );
        assert_eq!(kind(plan(&inline("00000", 6), &root(), u64::MAX)), Corrupt);
        let mut offset = inline("0000000000", 6);
        offset.offset = Some(1);
        assert_eq!(kind(plan(&offset, &root(), u64::MAX)), InvalidTask);
        assert_eq!(
            kind(plan(&uuid_dv(Some(-1), 4), &root(), u64::MAX)),
            InvalidTask
        );
    }

    #[test]
    fn decode_errors_map_to_leaf_kinds() {
        use axon_scan_task::LeafErrorKindV1::*;
        let limits = DvDecodeLimits::new(10, 20, 300);
        let kind = |e| decode_error(e, None, "f", &limits).kind;
        assert_eq!(
            kind(DvDecodeError::LimitExceeded(DvDecodeLimit::Position)),
            Corrupt
        );
        assert_eq!(
            kind(DvDecodeError::LimitExceeded(DvDecodeLimit::Bytes)),
            LimitExceeded
        );
        assert_eq!(
            kind(DvDecodeError::LimitExceeded(DvDecodeLimit::Cardinality)),
            LimitExceeded
        );
        assert_eq!(
            kind(DvDecodeError::Unsupported("native".into())),
            UnsupportedFeature
        );
        let corrupt = delta_kernel::KernelError::generic("bad").into();
        assert_eq!(kind(DvDecodeError::Corrupt(corrupt)), Corrupt);
        // An interruption is the leaf's own error.
        let deadline = LeafError::limit("deadline exceeded: 5 ms elapsed");
        let interrupted =
            DvDecodeError::Interrupted(delta_kernel::KernelError::generic("x").into());
        assert_eq!(
            decode_error(interrupted, Some(deadline.clone()), "f", &limits),
            deadline
        );
        let message = decode_error(
            DvDecodeError::LimitExceeded(DvDecodeLimit::Position),
            None,
            "f",
            &limits,
        )
        .message;
        assert!(message.contains("deletes row 300"), "{message}");
    }

    #[test]
    fn a_version_byte_other_than_one_is_corrupt() {
        let p = plan(&uuid_dv(None, 40), &root(), u64::MAX).unwrap();
        let limits = DvDecodeLimits::default();
        for version in [0u8, 2, b'P'] {
            let e =
                decode_stored(&p, &[version], &[0; 48], &limits, "f", &mut || Ok(())).unwrap_err();
            assert_eq!(
                e.kind,
                axon_scan_task::LeafErrorKindV1::Corrupt,
                "{version}"
            );
        }
    }

    #[test]
    fn inline_count_matches_the_descriptor() {
        let encoded = DeletionVectorDescriptor::inline_from_positions([1, 3]).unwrap();
        let mut p = plan(
            &DeletionVectorDescriptorV1 {
                storage_type: DvStorageTypeV1::Inline,
                path_or_inline_dv: encoded.path_or_inline_dv,
                offset: None,
                size_in_bytes: encoded.size_in_bytes,
                cardinality: encoded.cardinality,
            },
            &root(),
            128,
        )
        .unwrap();
        let limits = DvDecodeLimits::new(128, 4, 8);
        let decode = |p: &DvPlan| decode_inline(p, &limits, "f", &mut || Ok(()));
        assert_eq!(decode(&p).unwrap().iter().collect::<Vec<_>>(), [1, 3]);
        for count in [1, 3] {
            p.descriptor.cardinality = count;
            assert_eq!(
                decode(&p).unwrap_err().kind,
                axon_scan_task::LeafErrorKindV1::Corrupt
            );
        }
    }

    #[test]
    fn the_task_deadline_interrupts_kernels_decoder() {
        let p = plan(&uuid_dv(None, 40), &root(), u64::MAX).unwrap();
        let e = decode_stored(
            &p,
            &[1],
            &[0; 48],
            &DvDecodeLimits::default(),
            "f",
            &mut || Err(LeafError::limit("deadline exceeded: 1 ms elapsed")),
        )
        .unwrap_err();
        assert_eq!(e, LeafError::limit("deadline exceeded: 1 ms elapsed"));
    }
}
