//! Delta deletion vectors (protocol "Deletion Vector Format").
//!
//! Implemented directly rather than through `DeletionVectorDescriptor::read` because the kernel
//! reads the whole DV file through a synchronous `StorageHandler` and resolves paths with `url`;
//! here every DV is one ranged read of exactly `[offset, offset + 4 + sizeInBytes + 4)`.
//!
//! Stored layout (integers: size and CRC big-endian, magic little-endian):
//! ```text
//! byte 0                      format version (1)
//! offset .. offset+4          dataSize = sizeInBytes (u32 BE)
//! offset+4 .. offset+8        magic 1681511377 (u32 LE), "portable" RoaringBitmapArray
//! offset+8 .. offset+4+size   serialized 64-bit roaring treemap
//! offset+4+size .. +4         CRC-32 (IEEE) of bytes offset+4 .. offset+4+size (u32 BE)
//! ```
//! Inline (`'i'`) DVs are Z85 text of `magic || treemap` (no size, no CRC).
use axon_scan_task::{DeletionVectorDescriptorV1, DvStorageTypeV1};
use roaring::RoaringTreemap;

use crate::error::{LeafError, Result};
use axon_scan_task::location::TableRoot;

const PORTABLE_MAGIC: u32 = 1_681_511_377;
const NATIVE_MAGIC: u32 = 1_681_511_376;
/// Read the version byte together with the DV when the DV starts within this many bytes.
pub(crate) const VERSION_BYTE_COALESCE: u64 = 64 * 1024;

/// Where a DV's bytes come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DvSource {
    /// An inline DV, validated but still encoded: the plan never holds decoded bytes. The Z85
    /// text stays in the task and is decoded at scan time, for one file at a time.
    Inline {
        /// `sizeInBytes`: the unpadded decoded length.
        size: u32,
    },
    File {
        location: String,
        /// Start of the `dataSize` field.
        start: u64,
        size: u32,
    },
}

/// Validates a descriptor and resolves where its bytes live. No I/O. `'u'` and `'p'` locations
/// come from the shared contract (`axon_scan_task::location`); a location it rejects is
/// `InvalidTask`. Inline (`'i'`) payloads are Z85-decoded here.
/// `max_buffered` bounds the inline payload, which is checked before it is decoded.
pub(crate) fn source(
    desc: &DeletionVectorDescriptorV1,
    root: &TableRoot,
    max_buffered: u64,
) -> Result<DvSource> {
    if desc.size_in_bytes < 0 || desc.cardinality < 0 || desc.offset.is_some_and(|o| o < 0) {
        return Err(LeafError::invalid(
            "deletion vector size, cardinality and offset must be non-negative",
        ));
    }
    let size = desc.size_in_bytes as u32;
    let file = |location: String| -> Result<DvSource> {
        Ok(DvSource::File {
            location,
            start: desc.offset.unwrap_or(1) as u64,
            size,
        })
    };
    match desc.storage_type {
        DvStorageTypeV1::Inline => {
            if desc.offset.is_some() {
                return Err(LeafError::invalid(
                    "inline deletion vectors must not carry an offset",
                ));
            }
            // O(1) checks only; nothing is scanned, decoded or allocated here. The alphabet is
            // validated while the text is decoded at scan time, under the deadline.
            let text = desc.path_or_inline_dv.as_bytes();
            let decoded_len = (text.len() / 5 * 4) as u64;
            if decoded_len.max(u64::from(size)) > max_buffered {
                return Err(LeafError::limit(format!(
                    "inline deletion vector of {} bytes exceeds max_buffered_bytes {max_buffered}",
                    decoded_len.max(u64::from(size))
                )));
            }
            // Z85 pads to a multiple of four bytes; `sizeInBytes` is the unpadded length.
            if !text.len().is_multiple_of(5)
                || decoded_len < u64::from(size)
                || decoded_len - u64::from(size) >= 4
            {
                return Err(LeafError::corrupt(format!(
                    "inline deletion vector of {} Z85 characters cannot hold sizeInBytes {size}",
                    text.len()
                )));
            }
            Ok(DvSource::Inline { size })
        }
        DvStorageTypeV1::Uuid | DvStorageTypeV1::AbsolutePath => {
            match root.resolve_deletion_vector(desc) {
                Ok(Some(location)) => file(location.url),
                Ok(None) => Err(LeafError::internal(
                    "external deletion vector without a location",
                )),
                Err(e) => Err(LeafError::invalid(format!(
                    "deletion vector location {:?}: {e}",
                    desc.path_or_inline_dv
                ))),
            }
        }
    }
}

/// Decodes `magic || treemap` (the inline payload, or a stored DV after its size field).
pub(crate) fn decode_bitmap(
    payload: &[u8],
    bounds: DvBounds,
    check: &mut dyn FnMut() -> Result<()>,
) -> Result<RoaringTreemap> {
    if payload.len() < 4 {
        return Err(LeafError::corrupt("deletion vector shorter than its magic"));
    }
    let magic = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    match magic {
        PORTABLE_MAGIC => parse_bitmap_array(&payload[4..], bounds, check),
        NATIVE_MAGIC => Err(LeafError::unsupported(
            "native roaring serialization in deletion vectors",
        )),
        other => Err(LeafError::corrupt(format!(
            "invalid deletion vector magic {other}"
        ))),
    }
}

/// Limits a decoded DV must respect while it is parsed, so a crafted DV cannot expand into an
/// unbounded bitmap: no more set positions than the descriptor's `cardinality`, and none at or
/// beyond the file's row count.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DvBounds {
    pub cardinality: u64,
    pub rows: u64,
}

impl DvBounds {
    #[cfg(test)]
    pub(crate) fn unbounded() -> Self {
        Self {
            cardinality: u64::MAX,
            rows: u64::MAX,
        }
    }
}

/// Little-endian reader over a byte slice; running out of bytes is `Corrupt`.
struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|e| *e <= self.data.len())
            .ok_or_else(|| bitmap_error(format!("truncated at byte {}", self.pos)))?;
        let out = &self.data[self.pos..end];
        self.pos = end;
        Ok(out)
    }
    fn u16(&mut self) -> Result<u16> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }
    fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn u64(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
}

fn bitmap_error(m: impl std::fmt::Display) -> LeafError {
    LeafError::corrupt(format!("invalid deletion vector bitmap: {m}"))
}

/// The largest high-32 key Delta allows: the most significant bit must be clear.
pub(crate) const MAX_BUCKET_KEY: u32 = 0x7FFF_FFFF;

/// Parses Delta's portable `RoaringBitmapArray` (the bytes after the magic) strictly:
///
/// ```text
/// u64 LE   bucket count
/// repeated: u32 LE high-32 key, then a portable 32-bit RoaringBitmap of the low 32 bits
/// ```
///
/// Keys must be strictly ascending (distinct) and at most `0x7FFF_FFFF` (Delta requires the
/// most significant bit clear), the count must fit the payload, every 32-bit bitmap must pass
/// [`parse_bitmap32`], and the payload must be consumed exactly. Neither
/// `RoaringTreemap::deserialize_from` nor `RoaringBitmap::deserialize_from` is used: the first
/// lets a repeated key replace an earlier bucket, and the second ignores container offsets and
/// does not check a run container's declared cardinality.
pub(crate) fn parse_bitmap_array(
    data: &[u8],
    bounds: DvBounds,
    check: &mut dyn FnMut() -> Result<()>,
) -> Result<RoaringTreemap> {
    let mut r = Reader { data, pos: 0 };
    let count = r.u64()?;
    // Every bucket takes at least a 4-byte key and an 8-byte (cookie + size) bitmap header.
    let rest = (data.len() - r.pos) as u64;
    if count > rest / 12 {
        return Err(bitmap_error(format!(
            "{count} buckets cannot fit in {rest} bytes"
        )));
    }
    let mut buckets = Vec::with_capacity(count as usize);
    let mut last: Option<u32> = None;
    let mut seen = 0u64;
    for _ in 0..count {
        check()?;
        let key = r.u32()?;
        if key > MAX_BUCKET_KEY {
            return Err(bitmap_error(format!(
                "bucket key {key:#x} has its most significant bit set"
            )));
        }
        if let Some(prev) = last.filter(|l| key <= *l) {
            return Err(bitmap_error(format!(
                "bucket keys are not strictly ascending ({key} after {prev})"
            )));
        }
        last = Some(key);
        let (bitmap, used) = parse_bitmap32(
            &data[r.pos..],
            u64::from(key) << 32,
            bounds,
            &mut seen,
            check,
        )?;
        r.pos += used;
        if !bitmap.is_empty() {
            buckets.push((key, bitmap));
        }
    }
    if r.pos != data.len() {
        return Err(bitmap_error(format!(
            "{} trailing bytes",
            data.len() - r.pos
        )));
    }
    Ok(RoaringTreemap::from_bitmaps(buckets))
}

const SERIAL_COOKIE_NO_RUNCONTAINER: u32 = 12346;
const SERIAL_COOKIE: u32 = 12347;
const NO_OFFSET_THRESHOLD: usize = 4;
const MAX_CONTAINERS: usize = 1 << 16;
const ARRAY_MAX_CARDINALITY: u32 = 4096;
const BITMAP_WORDS: usize = 1024;

/// Parses one portable 32-bit RoaringBitmap (RoaringFormatSpec) at the start of `data` and
/// returns it with the number of bytes it occupies. Every rule of the format is checked:
///
/// - **Cookie:** `12346` (no run containers) followed by a u32 container count of at most
///   65,536; or `12347 | (count - 1) << 16` followed by a run-container bitset of
///   `ceil(count / 8)` bytes, whose padding bits past the last container must be zero.
/// - **Descriptive header:** per container a u16 key and a u16 `cardinality - 1`. Keys must be
///   strictly ascending.
/// - **Offset header:** present for cookie `12346`, or for `12347` with at least 4 containers.
///   Each u32 offset, measured from the start of this bitmap, must equal the container's actual
///   byte position.
/// - **Containers:** they are read in order, and each decoded cardinality must equal its header.
///   - Run (bit set): a u16 run count, then `(start, length - 1)` u16 pairs. Runs must be sorted
///     and non-overlapping (each start greater than the previous end), may not pass 65,535, and
///     adjacent runs denote one merged range.
///   - Array (no run bit, cardinality ≤ 4,096): strictly increasing u16 values.
///   - Bitmap (no run bit, cardinality > 4,096): 1,024 u64 words whose popcount is the
///     cardinality.
///
///   A non-run container's kind is fixed by its cardinality, so an inconsistent kind surfaces as
///   a size, offset or cardinality mismatch.
/// - **Bounds:** every position (`high | key << 16 | low`) must be below `bounds.rows`, and the
///   running count of positions across buckets (`seen`) may not exceed `bounds.cardinality`.
///   Both are checked before a container is materialised.
/// - **Time:** `check` (the task deadline) runs before every container, so work between checks
///   is bounded by one container (at most 8 KiB of input). Containers are materialised in
///   bulk: bitmap words straight from their little-endian bytes, arrays by `append`, runs by
///   `insert_range`, never one set bit at a time.
/// - **Memory:** besides the input (already counted against `max_buffered_bytes` when it was
///   fetched) and the output bitmap (bounded above, and counted by the executor while the
///   file is scanned), the parser keeps at most 65,536 headers (512 KiB), 65,536 offsets
///   (256 KiB) and one container's array or run list (at most 256 KiB): under 1 MiB.
///
/// The parse is not exact on its own: the caller detects trailing bytes after the last bitmap.
pub(crate) fn parse_bitmap32(
    data: &[u8],
    high: u64,
    bounds: DvBounds,
    seen: &mut u64,
    check: &mut dyn FnMut() -> Result<()>,
) -> Result<(roaring::RoaringBitmap, usize)> {
    let mut r = Reader { data, pos: 0 };
    let cookie = r.u32()?;
    let (size, runs, has_offsets) = if cookie == SERIAL_COOKIE_NO_RUNCONTAINER {
        let size = r.u32()? as usize;
        if size > MAX_CONTAINERS {
            return Err(bitmap_error(format!("{size} containers (more than 65536)")));
        }
        (size, None, true)
    } else if cookie & 0xFFFF == SERIAL_COOKIE {
        let size = (cookie >> 16) as usize + 1;
        let bitset = r.take(size.div_ceil(8))?;
        let used_bits = size % 8;
        if used_bits != 0 && bitset[bitset.len() - 1] >> used_bits != 0 {
            return Err(bitmap_error("run bitset padding bits are set"));
        }
        (size, Some(bitset), size >= NO_OFFSET_THRESHOLD)
    } else {
        return Err(bitmap_error(format!("unknown cookie {cookie:#x}")));
    };
    let mut headers = Vec::with_capacity(size);
    for i in 0..size {
        if i % ENTRIES_PER_CHECK == 0 {
            check()?;
        }
        let key = r.u16()?;
        let cardinality = u32::from(r.u16()?) + 1;
        if let Some(&(prev, _)) = headers.last() {
            if key <= prev {
                return Err(bitmap_error(format!(
                    "container keys are not strictly ascending ({key} after {prev})"
                )));
            }
        }
        headers.push((key, cardinality));
    }
    let mut offsets = Vec::with_capacity(if has_offsets { size } else { 0 });
    if has_offsets {
        for i in 0..size {
            if i % ENTRIES_PER_CHECK == 0 {
                check()?;
            }
            offsets.push(r.u32()?);
        }
    }
    let mut bitmap = roaring::RoaringBitmap::new();
    for (i, (key, cardinality)) in headers.iter().copied().enumerate() {
        check()?;
        if let Some(offset) = offsets.get(i) {
            if *offset as usize != r.pos {
                return Err(bitmap_error(format!(
                    "container {i} offset {offset} but its data starts at byte {}",
                    r.pos
                )));
            }
        }
        let is_run = runs.is_some_and(|bits| (bits[i / 8] >> (i % 8)) & 1 == 1);
        let base = u32::from(key) << 16;
        // Validate the container completely before materialising any of it.
        enum Parsed<'a> {
            Runs(Vec<(u16, u16)>),
            Values(Vec<u16>),
            /// The 8 KiB of little-endian words, as LSB-0 bytes.
            Words(&'a [u8]),
        }
        let (parsed, decoded, max_low) = if is_run {
            let n = r.u16()? as usize;
            let mut list = Vec::with_capacity(n);
            let mut total = 0u32;
            let mut prev_end: Option<u32> = None;
            for j in 0..n {
                if j > 0 && j % ENTRIES_PER_CHECK == 0 {
                    check()?;
                }
                let start = u32::from(r.u16()?);
                let end = start + u32::from(r.u16()?);
                if end > 0xFFFF {
                    return Err(bitmap_error(format!("run {start}..={end} passes 65535")));
                }
                if prev_end.is_some_and(|p| start <= p) {
                    return Err(bitmap_error("runs overlap or are not sorted"));
                }
                prev_end = Some(end);
                total += end - start + 1;
                list.push((start as u16, end as u16));
            }
            (Parsed::Runs(list), total, prev_end.unwrap_or(0))
        } else if cardinality <= ARRAY_MAX_CARDINALITY {
            let mut values = Vec::with_capacity(cardinality as usize);
            for _ in 0..cardinality {
                let v = r.u16()?;
                if values.last().is_some_and(|last| v <= *last) {
                    return Err(bitmap_error(
                        "array container values are not strictly increasing",
                    ));
                }
                values.push(v);
            }
            let max_low = values.last().copied().map(u32::from).unwrap_or(0);
            (Parsed::Values(values), cardinality, max_low)
        } else {
            let raw = r.take(BITMAP_WORDS * 8)?;
            let word =
                |c: &[u8]| u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]);
            let total: u32 = raw.chunks_exact(8).map(|c| word(c).count_ones()).sum();
            let max_low = raw
                .chunks_exact(8)
                .rposition(|c| word(c) != 0)
                .map(|wi| (wi * 64 + 63 - word(&raw[wi * 8..]).leading_zeros() as usize) as u32)
                .unwrap_or(0);
            (Parsed::Words(raw), total, max_low)
        };
        if decoded != cardinality {
            return Err(bitmap_error(format!(
                "container {key} declares cardinality {cardinality} but holds {decoded}"
            )));
        }
        let max_position = high | u64::from(base | max_low);
        if max_position >= bounds.rows {
            return Err(bitmap_error(format!(
                "deletes row {max_position} of a {}-row file",
                bounds.rows
            )));
        }
        *seen += u64::from(decoded);
        if *seen > bounds.cardinality {
            return Err(bitmap_error(format!(
                "holds more than the descriptor's cardinality {}",
                bounds.cardinality
            )));
        }
        match parsed {
            Parsed::Runs(list) => {
                for (j, (start, end)) in list.into_iter().enumerate() {
                    if j > 0 && j % ENTRIES_PER_CHECK == 0 {
                        check()?;
                    }
                    bitmap.insert_range(base | u32::from(start)..=base | u32::from(end));
                }
            }
            Parsed::Values(values) => {
                bitmap
                    .append(values.into_iter().map(|v| base | u32::from(v)))
                    .map_err(|_| bitmap_error("array values out of order"))?;
            }
            Parsed::Words(raw) => {
                // One container in bulk: `base` is a multiple of 65,536, so the 65,536 bits
                // land exactly in this key's container.
                bitmap |= roaring::RoaringBitmap::from_lsb0_bytes(base, raw);
            }
        }
    }
    Ok((bitmap, r.pos))
}

/// Parses a stored DV given the bytes starting at its `dataSize` field.
pub(crate) fn decode_stored(
    bytes: &[u8],
    size: u32,
    bounds: DvBounds,
    check: &mut dyn FnMut() -> Result<()>,
) -> Result<RoaringTreemap> {
    let size = size as usize;
    if bytes.len() != size + 8 {
        return Err(LeafError::corrupt(format!(
            "deletion vector read returned {} bytes, expected {}",
            bytes.len(),
            size + 8
        )));
    }
    let data_size = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    if data_size != size {
        return Err(LeafError::corrupt(format!(
            "deletion vector size mismatch: log says {size}, file says {data_size}"
        )));
    }
    let payload = &bytes[4..4 + size];
    let tail = &bytes[4 + size..];
    let stored = u32::from_be_bytes([tail[0], tail[1], tail[2], tail[3]]);
    // The CRC is computed in bounded chunks with a deadline check before each one.
    let mut state = CRC_INIT;
    for chunk in payload.chunks(CRC_CHUNK) {
        check()?;
        state = crc32_update(state, chunk);
    }
    let actual = !state;
    if stored != actual {
        return Err(LeafError::corrupt(format!(
            "deletion vector CRC mismatch: stored {stored:#010x}, computed {actual:#010x}"
        )));
    }
    decode_bitmap(payload, bounds, check)
}

/// CRC input processed between deadline checks.
pub(crate) const CRC_CHUNK: usize = 64 * 1024;
/// Header entries, offsets or runs (4 bytes each, so 8 KiB) processed between deadline checks.
pub(crate) const ENTRIES_PER_CHECK: usize = 2048;

/// Upper bound on a decoded DV's retained size, before parsing. The executor reserves this.
///
/// The proxy for retained size is roaring's serialized size, which tracks its heap use within a
/// small constant factor. It is a documented proxy, not a byte-for-byte measurement. With
/// `n = min(cardinality, rows)` set positions in `K = min(n, ceil(rows / 2^16))` containers and
/// `B = min(K, ceil(rows / 2^32))` non-empty buckets, the bound is
/// `8 + 12*B + 11*K + 4*n`. It must hold for every container kind this decoder's
/// materialisation can leave in roaring 0.11.5:
///
/// - 8 bytes for the bucket count and 12 per bucket (key, cookie, size);
/// - 9 per container (key and cardinality, an offset, at most one run-bitset bit), plus 2 for
///   a run container's run count;
/// - container data of at most 4 bytes per position:
///   - an array uses 2 per value;
///   - a bitmap holds over 4,096 values in 8,192 bytes, under 2 per value;
///   - a run store uses 4 per run, with at most one run per value. `insert_range` turns a fresh
///     container into a run store whenever its first range spans more than 2 values, and later
///     ranges stay separate runs. So a fragmented run container approaches 4 bytes per value.
///
/// Empty buckets are dropped when the treemap is built, so they do not count.
pub(crate) fn decoded_bound(cardinality: u64, rows: u64) -> u64 {
    let n = cardinality.min(rows);
    let containers = n.min(rows.div_ceil(1 << 16));
    let buckets = containers.min(rows.div_ceil(1 << 32));
    8u64.saturating_add(12u64.saturating_mul(buckets))
        .saturating_add(11u64.saturating_mul(containers))
        .saturating_add(4u64.saturating_mul(n))
}

const Z85_ALPHABET: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Z85 characters decoded between deadline checks: 64 KiB of input, rounded down to whole
/// 5-character groups.
pub(crate) const INLINE_CHUNK_CHARS: usize = 64 * 1024 / 5 * 5;

/// Validates and decodes an inline DV's Z85 text into its `size` payload bytes. The text is
/// processed in chunks of [`INLINE_CHUNK_CHARS`] with a deadline check before each chunk. Each
/// character is looked up in a 256-entry table (O(1)), so an invalid character is `Corrupt`
/// as soon as its chunk is reached. Output goes straight into one preallocated buffer, with no
/// per-chunk allocation.
pub(crate) fn decode_inline(
    text: &str,
    size: u32,
    check: &mut dyn FnMut() -> Result<()>,
) -> Result<Vec<u8>> {
    let size = size as usize;
    let mut out = Vec::with_capacity(text.len() / 5 * 4);
    for chunk in text.as_bytes().chunks(INLINE_CHUNK_CHARS) {
        check()?;
        z85_decode_into(chunk, &mut out)
            .map_err(|e| LeafError::corrupt(format!("inline deletion vector: {e}")))?;
    }
    if out.len() < size || out.len() - size >= 4 {
        return Err(LeafError::corrupt(format!(
            "inline deletion vector decodes to {} bytes, sizeInBytes is {size}",
            out.len()
        )));
    }
    out.truncate(size);
    Ok(out)
}

/// Decodes Z85 (ZeroMQ base-85) text; the length must be a multiple of five.
#[cfg(test)]
pub(crate) fn z85_decode(text: &str) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(text.len() / 5 * 4);
    z85_decode_into(text.as_bytes(), &mut out)?;
    Ok(out)
}

/// Z85 digit of each byte value, or `u8::MAX` when the byte is not in the alphabet.
const Z85_DECODE: [u8; 256] = {
    let mut table = [u8::MAX; 256];
    let mut i = 0;
    while i < Z85_ALPHABET.len() {
        table[Z85_ALPHABET[i] as usize] = i as u8;
        i += 1;
    }
    table
};

/// Appends the decoding of `bytes` (a multiple of 5 characters) to `out`, using
/// [`Z85_DECODE`] for O(1) lookup per character.
fn z85_decode_into(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    if !bytes.len().is_multiple_of(5) {
        return Err(format!("z85 length {} is not a multiple of 5", bytes.len()));
    }
    for group in bytes.chunks_exact(5) {
        let mut value: u64 = 0;
        for c in group {
            let digit = Z85_DECODE[*c as usize];
            if digit == u8::MAX {
                return Err(format!("invalid z85 character {:?}", *c as char));
            }
            value = value * 85 + u64::from(digit);
        }
        let value = u32::try_from(value).map_err(|_| "z85 group overflows u32".to_string())?;
        out.extend_from_slice(&value.to_be_bytes());
    }
    Ok(())
}

/// CRC-32/ISO-HDLC (the zlib/IEEE CRC), as used by Delta deletion vectors.
#[cfg(test)]
pub(crate) fn crc32(data: &[u8]) -> u32 {
    !crc32_update(CRC_INIT, data)
}

const CRC_INIT: u32 = 0xFFFF_FFFF;

/// Folds `data` into a running (pre-inverted) CRC-32 state.
fn crc32_update(mut crc: u32, data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
                k += 1;
            }
            table[i] = c;
            i += 1;
        }
        table
    };
    for b in data {
        crc = TABLE[((crc ^ u32::from(*b)) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn z85_spec_vector() {
        // ZeroMQ RFC 32 test vector.
        assert_eq!(
            z85_decode("HelloWorld").unwrap(),
            vec![0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B]
        );
        assert!(z85_decode("Hell").is_err());
        assert!(z85_decode("Hell~").is_err());
        assert!(z85_decode("#####").is_err());
    }

    fn bucket(key: u32, values: &[u32]) -> Vec<u8> {
        let mut out = key.to_le_bytes().to_vec();
        let bitmap: roaring::RoaringBitmap = values.iter().copied().collect();
        bitmap.serialize_into(&mut out).unwrap();
        out
    }

    fn array(count: u64, buckets: &[Vec<u8>]) -> Vec<u8> {
        let mut out = count.to_le_bytes().to_vec();
        buckets.iter().for_each(|b| out.extend_from_slice(b));
        out
    }

    #[test]
    fn bitmap_array_is_parsed_strictly() {
        // Valid: ascending keys, including a high-32 bucket.
        let ok = array(2, &[bucket(0, &[1, 7]), bucket(1, &[5])]);
        let parsed = parse_bitmap_array(&ok, DvBounds::unbounded(), &mut || Ok(())).unwrap();
        assert_eq!(parsed.iter().collect::<Vec<_>>(), vec![1, 7, (1 << 32) + 5]);
        // Matches roaring's own serialization of the same set.
        let mut expected = Vec::new();
        parsed.serialize_into(&mut expected).unwrap();
        assert_eq!(expected, ok);
        assert!(
            parse_bitmap_array(&array(0, &[]), DvBounds::unbounded(), &mut || Ok(()))
                .unwrap()
                .is_empty()
        );

        let cases = [
            (
                "duplicate key",
                array(2, &[bucket(0, &[1]), bucket(0, &[2])]),
            ),
            (
                "descending keys",
                array(2, &[bucket(1, &[1]), bucket(0, &[2])]),
            ),
            ("trailing bytes", [ok.clone(), vec![0]].concat()),
            (
                "count overrun",
                array(3, &[bucket(0, &[1]), bucket(1, &[2])]),
            ),
            ("huge count", array(u64::MAX, &[bucket(0, &[1])])),
            ("count under", array(1, &[bucket(0, &[1]), bucket(1, &[2])])),
            ("truncated bucket", ok[..ok.len() - 1].to_vec()),
            ("short count", vec![1, 0, 0]),
        ];
        for (name, bytes) in cases {
            let e = parse_bitmap_array(&bytes, DvBounds::unbounded(), &mut || Ok(())).unwrap_err();
            assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::Corrupt, "{name}");
        }
        // roaring's own treemap deserializer would have let the duplicate's second bucket win.
        let dup = array(2, &[bucket(0, &[1]), bucket(0, &[2])]);
        let lenient = RoaringTreemap::deserialize_from(&dup[..]).unwrap();
        assert_eq!(lenient.iter().collect::<Vec<_>>(), vec![2]);
    }

    // ---- Portable 32-bit format (RoaringFormatSpec) -------------------------------------

    #[derive(Clone)]
    enum Body {
        Array(Vec<u16>),
        Bits(Vec<u64>),
        /// `(start, length - 1)` pairs, as serialized.
        Run(Vec<(u16, u16)>),
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Offsets {
        Auto,
        Omit,
        Shift(usize, i64),
    }

    fn body_bytes(b: &Body) -> Vec<u8> {
        let mut out = Vec::new();
        match b {
            Body::Array(v) => v
                .iter()
                .for_each(|x| out.extend_from_slice(&x.to_le_bytes())),
            Body::Bits(w) => w
                .iter()
                .for_each(|x| out.extend_from_slice(&x.to_le_bytes())),
            Body::Run(r) => {
                out.extend_from_slice(&(r.len() as u16).to_le_bytes());
                for (s, l) in r {
                    out.extend_from_slice(&s.to_le_bytes());
                    out.extend_from_slice(&l.to_le_bytes());
                }
            }
        }
        out
    }

    /// Serializes containers `(key, header cardinality, body)` per the spec, with knobs to break it.
    fn ser32(containers: &[(u16, u32, Body)], run_cookie: bool, offsets: Offsets) -> Vec<u8> {
        let size = containers.len();
        let mut out = Vec::new();
        if run_cookie {
            out.extend_from_slice(&(12347u32 | ((size as u32 - 1) << 16)).to_le_bytes());
            let mut bits = vec![0u8; size.div_ceil(8)];
            for (i, (_, _, b)) in containers.iter().enumerate() {
                if matches!(b, Body::Run(_)) {
                    bits[i / 8] |= 1 << (i % 8);
                }
            }
            out.extend_from_slice(&bits);
        } else {
            out.extend_from_slice(&12346u32.to_le_bytes());
            out.extend_from_slice(&(size as u32).to_le_bytes());
        }
        for (k, card, _) in containers {
            out.extend_from_slice(&k.to_le_bytes());
            out.extend_from_slice(&((card - 1) as u16).to_le_bytes());
        }
        let bodies: Vec<Vec<u8>> = containers.iter().map(|(_, _, b)| body_bytes(b)).collect();
        if (!run_cookie || size >= 4) && offsets != Offsets::Omit {
            let mut at = out.len() + 4 * size;
            for (i, b) in bodies.iter().enumerate() {
                let shift = match offsets {
                    Offsets::Shift(j, d) if j == i => d,
                    _ => 0,
                };
                out.extend_from_slice(&((at as i64 + shift) as u32).to_le_bytes());
                at += b.len();
            }
        }
        bodies.iter().for_each(|b| out.extend_from_slice(b));
        out
    }

    fn one_bucket(key: u32, bitmap32: &[u8]) -> Vec<u8> {
        let mut out = 1u64.to_le_bytes().to_vec();
        out.extend_from_slice(&key.to_le_bytes());
        out.extend_from_slice(bitmap32);
        out
    }

    fn parse(bytes: &[u8]) -> Result<Vec<u64>> {
        parse_bitmap_array(bytes, DvBounds::unbounded(), &mut || Ok(())).map(|t| t.iter().collect())
    }

    fn bits_of(values: &[u16]) -> Vec<u64> {
        let mut w = vec![0u64; 1024];
        values
            .iter()
            .for_each(|v| w[*v as usize / 64] |= 1 << (v % 64));
        w
    }

    #[test]
    fn valid_portable_bitmaps_of_every_container_kind() {
        let dense: Vec<u16> = (0..5000).map(|i| i * 3).collect();
        let cases: Vec<(&str, Vec<u8>, Vec<u64>)> = vec![
            (
                "array",
                ser32(&[(0, 3, Body::Array(vec![1, 5, 9]))], false, Offsets::Auto),
                vec![1, 5, 9],
            ),
            (
                "bitmap",
                ser32(
                    &[(1, 5000, Body::Bits(bits_of(&dense)))],
                    false,
                    Offsets::Auto,
                ),
                dense.iter().map(|v| (1 << 16) + u64::from(*v)).collect(),
            ),
            (
                "runs, no offsets (< 4 containers)",
                ser32(
                    &[(0, 11, Body::Run(vec![(0, 9), (20, 0)]))],
                    true,
                    Offsets::Auto,
                ),
                (0..10).chain([20]).collect(),
            ),
            (
                "adjacent runs denote one range",
                ser32(
                    &[(0, 10, Body::Run(vec![(0, 4), (5, 4)]))],
                    true,
                    Offsets::Auto,
                ),
                (0..10).collect(),
            ),
            (
                "run cookie with offsets (>= 4 containers), mixed kinds",
                ser32(
                    &[
                        (0, 2, Body::Run(vec![(7, 1)])),
                        (2, 1, Body::Array(vec![3])),
                        (3, 5000, Body::Bits(bits_of(&dense))),
                        (9, 65536, Body::Run(vec![(0, 65535)])),
                    ],
                    true,
                    Offsets::Auto,
                ),
                [7u64, 8, (2 << 16) + 3]
                    .into_iter()
                    .chain(dense.iter().map(|v| (3 << 16) + u64::from(*v)))
                    .chain((9u64 << 16)..(10 << 16))
                    .collect(),
            ),
            (
                "empty bucket (Delta writes them)",
                ser32(&[], false, Offsets::Auto),
                vec![],
            ),
        ];
        for (name, b32, expected) in cases {
            assert_eq!(parse(&one_bucket(0, &b32)).unwrap(), expected, "{name}");
        }
        // roaring-rs's own serialization, with and without run containers, round-trips.
        let mut rb: roaring::RoaringBitmap = (0..70_000u32).step_by(7).collect();
        rb.insert_range(200_000..=260_000);
        rb.extend([1 << 20, (1 << 20) + 1, 5 << 24]);
        for optimize in [false, true] {
            let mut rb = rb.clone();
            if optimize {
                rb.optimize();
            }
            let mut b32 = Vec::new();
            rb.serialize_into(&mut b32).unwrap();
            let expected: Vec<u64> = rb.iter().map(|v| (5u64 << 32) | u64::from(v)).collect();
            assert_eq!(
                parse(&one_bucket(5, &b32)).unwrap(),
                expected,
                "optimize {optimize}"
            );
        }
    }

    #[test]
    fn malformed_portable_bitmaps_are_corrupt() {
        let arr = |v: Vec<u16>| Body::Array(v);
        let four = |first: Body, card: u32| {
            vec![
                (0, card, first),
                (1, 1, arr(vec![1])),
                (2, 1, arr(vec![2])),
                (3, 1, arr(vec![3])),
            ]
        };
        // 5001 set bits under a header cardinality of 5000.
        let bad_bits = bits_of(&(0..5001).collect::<Vec<u16>>());
        let cases: Vec<(&str, Vec<u8>)> = vec![
            (
                "unknown cookie",
                [99u32.to_le_bytes(), 0u32.to_le_bytes()].concat(),
            ),
            (
                "too many containers",
                [12346u32.to_le_bytes(), 65_537u32.to_le_bytes()].concat(),
            ),
            ("run bitset padding set", {
                let mut b = ser32(&[(0, 1, Body::Run(vec![(0, 0)]))], true, Offsets::Auto);
                b[4] |= 0x80;
                b
            }),
            (
                "container keys descending",
                ser32(
                    &[(2, 1, arr(vec![1])), (1, 1, arr(vec![1]))],
                    false,
                    Offsets::Auto,
                ),
            ),
            (
                "container keys duplicate",
                ser32(
                    &[(1, 1, arr(vec![1])), (1, 1, arr(vec![2]))],
                    false,
                    Offsets::Auto,
                ),
            ),
            (
                "wrong offset",
                ser32(&four(arr(vec![0]), 1), false, Offsets::Shift(2, 2)),
            ),
            (
                "offsets missing (no-run cookie)",
                ser32(&four(arr(vec![0]), 1), false, Offsets::Omit),
            ),
            (
                "offsets missing (run cookie, 4 containers)",
                ser32(&four(Body::Run(vec![(0, 0)]), 1), true, Offsets::Omit),
            ),
            (
                "run cardinality mismatch",
                ser32(&[(0, 10, Body::Run(vec![(0, 10)]))], true, Offsets::Auto),
            ),
            (
                "empty run container",
                ser32(&[(0, 1, Body::Run(vec![]))], true, Offsets::Auto),
            ),
            (
                "overlapping runs",
                ser32(
                    &[(0, 13, Body::Run(vec![(0, 9), (5, 2)]))],
                    true,
                    Offsets::Auto,
                ),
            ),
            (
                "unsorted runs",
                ser32(
                    &[(0, 2, Body::Run(vec![(20, 0), (0, 0)]))],
                    true,
                    Offsets::Auto,
                ),
            ),
            (
                "run past 65535",
                ser32(
                    &[(0, 11, Body::Run(vec![(65_530, 10)]))],
                    true,
                    Offsets::Auto,
                ),
            ),
            (
                "unsorted array",
                ser32(&[(0, 2, arr(vec![5, 1]))], false, Offsets::Auto),
            ),
            (
                "duplicate array value",
                ser32(&[(0, 2, arr(vec![1, 1]))], false, Offsets::Auto),
            ),
            (
                "bitmap popcount mismatch",
                ser32(&[(0, 5000, Body::Bits(bad_bits))], false, Offsets::Auto),
            ),
            // A bitmap body under an array-sized cardinality: kind follows cardinality, so the
            // body is misread and the stream no longer lines up.
            (
                "wrong container kind",
                ser32(
                    &[(0, 10, Body::Bits(bits_of(&(0..10).collect::<Vec<_>>())))],
                    false,
                    Offsets::Auto,
                ),
            ),
            (
                "array-kind body under bitmap cardinality",
                ser32(&[(0, 5000, arr((0..5000).collect()))], false, Offsets::Auto),
            ),
            ("truncated container", {
                let b = ser32(&[(0, 3, arr(vec![1, 2, 3]))], false, Offsets::Auto);
                b[..b.len() - 1].to_vec()
            }),
        ];
        for (name, b32) in cases {
            let e = parse(&one_bucket(0, &b32)).unwrap_err();
            assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::Corrupt, "{name}");
        }
        // Trailing bytes after the last bitmap.
        let mut b = one_bucket(0, &ser32(&[(0, 1, arr(vec![1]))], false, Offsets::Auto));
        b.push(0);
        assert!(parse(&b).is_err());
    }

    #[test]
    fn bucket_keys_must_have_the_high_bit_clear() {
        let b32 = ser32(&[(0, 1, Body::Array(vec![1]))], false, Offsets::Auto);
        assert_eq!(
            parse(&one_bucket(MAX_BUCKET_KEY, &b32)).unwrap(),
            vec![(0x7FFF_FFFFu64 << 32) | 1]
        );
        let e = parse(&one_bucket(0x8000_0000, &b32)).unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::Corrupt);
        assert!(e.message.contains("most significant bit"), "{}", e.message);
        assert!(parse(&one_bucket(u32::MAX, &b32)).is_err());
    }

    #[test]
    fn parsing_is_bounded_by_rows_and_cardinality() {
        // A 12-byte run container naming 65,536 rows cannot expand past the file or descriptor.
        let full = one_bucket(
            0,
            &ser32(
                &[(0, 65_536, Body::Run(vec![(0, 65_535)]))],
                true,
                Offsets::Auto,
            ),
        );
        let ok = DvBounds {
            cardinality: 65_536,
            rows: 65_536,
        };
        assert_eq!(
            parse_bitmap_array(&full, ok, &mut || Ok(())).unwrap().len(),
            65_536
        );
        let few_rows = DvBounds {
            cardinality: 65_536,
            rows: 65_535,
        };
        assert!(parse_bitmap_array(&full, few_rows, &mut || Ok(()))
            .unwrap_err()
            .message
            .contains("row"));
        let low_card = DvBounds {
            cardinality: 65_535,
            rows: 1 << 20,
        };
        assert!(parse_bitmap_array(&full, low_card, &mut || Ok(()))
            .unwrap_err()
            .message
            .contains("cardinality"));
    }

    /// The values RoaringFormatSpec's testdata/README.md documents for both Java files.
    fn spec_expected() -> Vec<u64> {
        (0..100_000)
            .step_by(1000)
            .chain((100_000..200_000).map(|k| 3 * k))
            .chain(700_000..800_000)
            .collect()
    }

    #[test]
    fn java_roaring_format_spec_files_decode() {
        let files: [(&str, &[u8], u32); 2] = [
            (
                "bitmapwithoutruns.bin",
                include_bytes!("../tests/data/roaring-format-spec/bitmapwithoutruns.bin"),
                SERIAL_COOKIE_NO_RUNCONTAINER,
            ),
            (
                "bitmapwithruns.bin",
                include_bytes!("../tests/data/roaring-format-spec/bitmapwithruns.bin"),
                SERIAL_COOKIE,
            ),
        ];
        let expected = spec_expected();
        assert_eq!(expected.len(), 200_100);
        for (name, bytes, cookie) in files {
            // The file exercises the cookie it claims (with runs: run bitset + offsets).
            assert_eq!(
                u32::from_le_bytes(bytes[..4].try_into().unwrap()) & 0xFFFF,
                cookie,
                "{name}"
            );
            let mut seen = 0;
            let (bitmap, used) =
                parse_bitmap32(bytes, 0, DvBounds::unbounded(), &mut seen, &mut || Ok(())).unwrap();
            assert_eq!(used, bytes.len(), "{name}: every byte consumed");
            assert_eq!(seen, 200_100, "{name}");
            assert_eq!(
                bitmap.iter().map(u64::from).collect::<Vec<_>>(),
                expected,
                "{name}"
            );
            // And as the single bucket of a Delta RoaringBitmapArray (high key 3).
            let parsed = parse(&one_bucket(3, bytes)).unwrap();
            assert_eq!(parsed.len(), expected.len(), "{name}");
            assert!(
                parsed
                    .iter()
                    .zip(&expected)
                    .all(|(a, b)| *a == (3u64 << 32) | *b),
                "{name}"
            );
        }
    }

    #[test]
    fn deadline_expires_mid_parse_of_a_dense_dv() {
        use crate::clock::{Clock, Deadline, ManualClock};
        // 100 dense bitmap containers of 6,000 set bits: 600,000 positions, 800 KiB of words.
        let dense = bits_of(&(0..6000).collect::<Vec<u16>>());
        let containers: Vec<(u16, u32, Body)> = (0..100u16)
            .map(|k| (k, 6000, Body::Bits(dense.clone())))
            .collect();
        let data = one_bucket(0, &ser32(&containers, false, Offsets::Auto));
        assert_eq!(
            parse(&data).unwrap().len(),
            600_000,
            "decodes fully without a deadline"
        );

        // A clock that advances 1 ms per reading, against a 10 ms budget.
        let clock = ManualClock::ticking(0, 1);
        let deadline = Deadline::start(&clock, 10);
        let e = parse_bitmap_array(&data, DvBounds::unbounded(), &mut || deadline.check(&clock))
            .unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::LimitExceeded);
        assert!(e.message.contains("deadline"), "{}", e.message);
        // One reading to start, then one check per bucket and per container: the parse stopped
        // at the 10th check (the 9th container), nowhere near the 100th.
        assert_eq!(clock.now_ms(), 11);
    }

    /// A real task deadline over a clock that advances 1 ms per reading. After a failure,
    /// `now_ms()` equals the number of readings so far: 1 at start plus one per check.
    fn ticking_deadline(budget_ms: u64) -> (crate::clock::ManualClock, crate::clock::Deadline) {
        let clock = crate::clock::ManualClock::ticking(0, 1);
        let deadline = crate::clock::Deadline::start(&clock, budget_ms);
        (clock, deadline)
    }

    fn assert_deadline(e: LeafError) {
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::LimitExceeded);
        assert!(e.message.contains("deadline"), "{}", e.message);
    }

    #[test]
    fn deadline_expires_during_the_crc_of_a_large_stored_dv() {
        use crate::clock::Clock;
        // 1 MiB payload: 16 CRC chunks of 64 KiB. Checks: one per chunk, before it is hashed.
        let payload = vec![7u8; 16 * CRC_CHUNK];
        let mut stored = (payload.len() as u32).to_be_bytes().to_vec();
        stored.extend_from_slice(&payload);
        stored.extend_from_slice(&crc32(&payload).to_be_bytes());
        let (clock, deadline) = ticking_deadline(5);
        let e = decode_stored(
            &stored,
            payload.len() as u32,
            DvBounds::unbounded(),
            &mut || deadline.check(&clock),
        )
        .unwrap_err();
        assert_deadline(e);
        // Failed at the 5th check: before hashing chunk 5 of 16.
        assert_eq!(clock.now_ms(), 6);
    }

    #[test]
    fn inline_text_decodes_in_chunks_under_the_deadline() {
        use crate::clock::Clock;
        // 16 chunks of Z85 text.
        let payload: Vec<u8> = (0..(16 * INLINE_CHUNK_CHARS / 5 * 4))
            .map(|i| i as u8)
            .collect();
        let text = z85_encode_for_test(&payload);
        let size = payload.len() as u32;
        assert_eq!(decode_inline(&text, size, &mut || Ok(())).unwrap(), payload);

        // An invalid character late in the text (in the last chunk): validation is part of the
        // chunked decode, so it is only found when that chunk is reached.
        let mut bad = text.clone().into_bytes();
        let late = bad.len() - 3;
        bad[late] = b'~';
        let bad = String::from_utf8(bad).unwrap();
        let e = decode_inline(&bad, size, &mut || Ok(())).unwrap_err();
        assert_eq!(
            e.kind,
            axon_scan_task::LeafErrorKindV1::Corrupt,
            "{}",
            e.message
        );
        assert!(e.message.contains("invalid z85 character"), "{}", e.message);
        // Under a deadline that expires mid-decode, the deadline wins: the decode stops before
        // chunk 5 of 16 and never reaches the invalid character.
        let (clock, deadline) = ticking_deadline(5);
        let e = decode_inline(&bad, size, &mut || deadline.check(&clock)).unwrap_err();
        assert_deadline(e);
        assert_eq!(clock.now_ms(), 6);
        // Malformed text and a wrong size are Corrupt.
        assert!(decode_inline("~~~~~", 4, &mut || Ok(())).is_err());
        assert!(decode_inline(&text, size + 4, &mut || Ok(())).is_err());
    }

    fn z85_encode_for_test(bytes: &[u8]) -> String {
        let mut out = String::new();
        for chunk in bytes.chunks(4) {
            let mut v = u64::from(u32::from_be_bytes(chunk.try_into().unwrap()));
            let mut digits = [0u8; 5];
            for d in digits.iter_mut().rev() {
                *d = Z85_ALPHABET[(v % 85) as usize];
                v /= 85;
            }
            out.push_str(std::str::from_utf8(&digits).unwrap());
        }
        out
    }

    #[test]
    fn deadline_expires_inside_a_large_header() {
        use crate::clock::Clock;
        // 65,536 single-value containers: 256 KiB of header plus 256 KiB of offsets, checked
        // every 2,048 entries (8 KiB): 32 header checks, then 32 offset checks.
        let containers: Vec<(u16, u32, Body)> = (0..=u16::MAX)
            .map(|k| (k, 1, Body::Array(vec![1])))
            .collect();
        let data = one_bucket(0, &ser32(&containers, false, Offsets::Auto));
        assert_eq!(parse(&data).unwrap().len(), 65_536);
        // Check 1 is the bucket, checks 2..=33 the header entries, 34..=65 the offsets.
        let (clock, deadline) = ticking_deadline(5);
        let e = parse_bitmap_array(&data, DvBounds::unbounded(), &mut || deadline.check(&clock))
            .unwrap_err();
        assert_deadline(e);
        assert_eq!(clock.now_ms(), 6, "stopped in the header");
        let (clock, deadline) = ticking_deadline(40);
        assert_deadline(
            parse_bitmap_array(&data, DvBounds::unbounded(), &mut || deadline.check(&clock))
                .unwrap_err(),
        );
        assert_eq!(clock.now_ms(), 41, "stopped in the offsets");
    }

    #[test]
    fn deadline_expires_inside_a_large_run_container() {
        use crate::clock::Clock;
        // One run container of 16,384 single-value runs (64 KiB of run data), checked every
        // 2,048 runs while parsing (7 checks) and again while materialising (7 checks).
        let runs: Vec<(u16, u16)> = (0..16_384u32).map(|j| ((4 * j) as u16, 0)).collect();
        let data = one_bucket(
            0,
            &ser32(&[(0, 16_384, Body::Run(runs))], true, Offsets::Auto),
        );
        assert_eq!(parse(&data).unwrap().len(), 16_384);
        // Checks: 1 bucket, 2 header, 3 container, 4..=10 run parsing, 11..=17 materialising.
        let (clock, deadline) = ticking_deadline(6);
        assert_deadline(
            parse_bitmap_array(&data, DvBounds::unbounded(), &mut || deadline.check(&clock))
                .unwrap_err(),
        );
        assert_eq!(clock.now_ms(), 7, "stopped while parsing runs");
        let (clock, deadline) = ticking_deadline(14);
        assert_deadline(
            parse_bitmap_array(&data, DvBounds::unbounded(), &mut || deadline.check(&clock))
                .unwrap_err(),
        );
        assert_eq!(clock.now_ms(), 15, "stopped while materialising runs");
        // With room for every check, the parse completes: 17 checks in all.
        let (clock, deadline) = ticking_deadline(18);
        parse_bitmap_array(&data, DvBounds::unbounded(), &mut || deadline.check(&clock)).unwrap();
        assert_eq!(clock.now_ms(), 18);
    }

    #[test]
    fn decoded_bound_covers_the_retained_size() {
        // The bound holds for each container kind roaring can end up with.
        let dense: Vec<u16> = (0..6000).collect();
        let cases: Vec<(Vec<u8>, u64)> = vec![
            (
                one_bucket(
                    0,
                    &ser32(&[(0, 3, Body::Array(vec![1, 5, 9]))], false, Offsets::Auto),
                ),
                1 << 16,
            ),
            (
                one_bucket(
                    0,
                    &ser32(
                        &[(0, 6000, Body::Bits(bits_of(&dense)))],
                        false,
                        Offsets::Auto,
                    ),
                ),
                1 << 16,
            ),
            (
                one_bucket(
                    0,
                    &ser32(
                        &[(0, 65_536, Body::Run(vec![(0, 65_535)]))],
                        true,
                        Offsets::Auto,
                    ),
                ),
                1 << 16,
            ),
            (
                one_bucket(
                    0,
                    &ser32(
                        &(0..40u16)
                            .map(|k| (k, 2, Body::Array(vec![0, 9])))
                            .collect::<Vec<_>>(),
                        false,
                        Offsets::Auto,
                    ),
                ),
                40 << 16,
            ),
        ];
        for (data, rows) in cases {
            let t = parse_bitmap_array(&data, DvBounds::unbounded(), &mut || Ok(())).unwrap();
            let bound = decoded_bound(t.len(), rows);
            assert!(
                t.serialized_size() as u64 <= bound,
                "{} > {bound}",
                t.serialized_size()
            );
        }
        // A fragmented run container: a first run of 3 values makes roaring keep a run store,
        // and the 2,000 separate single-value runs after it stay separate runs, so the body
        // costs about 4 bytes per value, not 2.
        let mut runs = vec![(0u16, 2u16)];
        runs.extend((0..2000u16).map(|j| (10 + 2 * j, 0)));
        let n = 3 + 2000;
        let data = one_bucket(0, &ser32(&[(0, n, Body::Run(runs))], true, Offsets::Auto));
        let t = parse_bitmap_array(&data, DvBounds::unbounded(), &mut || Ok(())).unwrap();
        let actual = t.serialized_size() as u64;
        assert!(
            actual > 8 + 12 + 9 + 2 * u64::from(n),
            "{actual}: the previous 2-bytes-per-value bound would undercount"
        );
        let bound = decoded_bound(t.len(), 1 << 16);
        assert!(actual <= bound, "{actual} > {bound}");
        // Empty buckets (which Delta writes) are dropped, so they cost nothing.
        let empty_then_one = [
            2u64.to_le_bytes().to_vec(),
            0u32.to_le_bytes().to_vec(),
            ser32(&[], false, Offsets::Auto),
            1u32.to_le_bytes().to_vec(),
            ser32(&[(0, 1, Body::Array(vec![3]))], false, Offsets::Auto),
        ]
        .concat();
        let t = parse_bitmap_array(&empty_then_one, DvBounds::unbounded(), &mut || Ok(())).unwrap();
        assert_eq!(t.bitmaps().count(), 1);
    }

    #[test]
    fn stored_round_trip_and_corruption() {
        let mut bitmap = RoaringTreemap::new();
        bitmap.extend([0u64, 9, 1 << 33]);
        let mut payload = PORTABLE_MAGIC.to_le_bytes().to_vec();
        bitmap.serialize_into(&mut payload).unwrap();
        let mut stored = (payload.len() as u32).to_be_bytes().to_vec();
        stored.extend_from_slice(&payload);
        stored.extend_from_slice(&crc32(&payload).to_be_bytes());
        let size = payload.len() as u32;
        assert_eq!(
            decode_stored(&stored, size, DvBounds::unbounded(), &mut || Ok(())).unwrap(),
            bitmap
        );

        let mut bad_crc = stored.clone();
        *bad_crc.last_mut().unwrap() ^= 1;
        assert!(
            decode_stored(&bad_crc, size, DvBounds::unbounded(), &mut || Ok(()))
                .unwrap_err()
                .message
                .contains("CRC")
        );
        let mut bad_size = stored.clone();
        bad_size[3] ^= 1;
        assert!(decode_stored(&bad_size, size, DvBounds::unbounded(), &mut || Ok(())).is_err());
        assert!(decode_stored(
            &stored[..stored.len() - 1],
            size,
            DvBounds::unbounded(),
            &mut || Ok(())
        )
        .is_err());
        assert!(decode_bitmap(
            &NATIVE_MAGIC.to_le_bytes(),
            DvBounds::unbounded(),
            &mut || Ok(())
        )
        .is_err());
    }
}
