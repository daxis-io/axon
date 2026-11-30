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
use crate::location::{has_scheme, TableRoot};

const PORTABLE_MAGIC: u32 = 1_681_511_377;
const NATIVE_MAGIC: u32 = 1_681_511_376;
/// Read the version byte together with the DV when the DV starts within this many bytes.
pub(crate) const VERSION_BYTE_COALESCE: u64 = 64 * 1024;

/// Where a DV's bytes come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DvSource {
    Inline(Vec<u8>),
    File {
        location: String,
        /// Start of the `dataSize` field.
        start: u64,
        size: u32,
    },
}

/// Validates a descriptor and resolves where its bytes live. No I/O.
pub(crate) fn source(desc: &DeletionVectorDescriptorV1, root: &TableRoot) -> Result<DvSource> {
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
            let bytes = z85_decode(&desc.path_or_inline_dv).map_err(LeafError::corrupt)?;
            let size = size as usize;
            // Z85 pads to a multiple of four bytes; `sizeInBytes` is the unpadded length.
            if bytes.len() < size || bytes.len() - size >= 4 {
                return Err(LeafError::corrupt(format!(
                    "inline deletion vector decodes to {} bytes, sizeInBytes is {size}",
                    bytes.len()
                )));
            }
            Ok(DvSource::Inline(bytes[..size].to_vec()))
        }
        DvStorageTypeV1::Uuid => {
            let rel = uuid_relative_path(&desc.path_or_inline_dv).map_err(LeafError::invalid)?;
            file(root.resolve(&rel)?)
        }
        DvStorageTypeV1::AbsolutePath => {
            if !has_scheme(&desc.path_or_inline_dv) {
                return Err(LeafError::invalid(format!(
                    "absolute deletion vector path {:?} is not a URI",
                    desc.path_or_inline_dv
                )));
            }
            file(root.resolve(&desc.path_or_inline_dv)?)
        }
    }
}

/// Decodes `magic || treemap` (the inline payload, or a stored DV after its size field).
pub(crate) fn decode_bitmap(payload: &[u8]) -> Result<RoaringTreemap> {
    if payload.len() < 4 {
        return Err(LeafError::corrupt("deletion vector shorter than its magic"));
    }
    let magic = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    match magic {
        PORTABLE_MAGIC => parse_bitmap_array(&payload[4..]),
        NATIVE_MAGIC => Err(LeafError::unsupported(
            "native roaring serialization in deletion vectors",
        )),
        other => Err(LeafError::corrupt(format!(
            "invalid deletion vector magic {other}"
        ))),
    }
}

/// Parses Delta's portable `RoaringBitmapArray` (the bytes after the magic) strictly:
///
/// ```text
/// u64 LE   bucket count
/// repeated: u32 LE high-32 key, then a portable 32-bit RoaringBitmap of the low 32 bits
/// ```
///
/// Keys must be strictly ascending (distinct), the count must fit the payload, and the payload
/// must be consumed exactly. `RoaringTreemap::deserialize_from` is not used because it accepts a
/// repeated key (the later bucket silently replaces the earlier one), which would let a crafted
/// DV with a valid CRC and a matching cardinality resurrect deleted rows. Each 32-bit bitmap is
/// read with roaring's checked deserializer, which rejects unsorted container keys and
/// malformed containers.
pub(crate) fn parse_bitmap_array(data: &[u8]) -> Result<RoaringTreemap> {
    use std::io::Read as _;
    let bad = |m: String| LeafError::corrupt(format!("invalid deletion vector bitmap: {m}"));
    let (count, rest) = match data.split_first_chunk::<8>() {
        Some((count, rest)) => (u64::from_le_bytes(*count), rest),
        None => return Err(bad("shorter than its bucket count".into())),
    };
    // Every bucket takes at least a 4-byte key and an 8-byte (cookie + size) bitmap header.
    if count > rest.len() as u64 / 12 {
        return Err(bad(format!(
            "{count} buckets cannot fit in {} bytes",
            rest.len()
        )));
    }
    let mut cursor = std::io::Cursor::new(rest);
    let mut buckets = Vec::with_capacity(count as usize);
    let mut last: Option<u32> = None;
    for _ in 0..count {
        let mut key = [0u8; 4];
        cursor
            .read_exact(&mut key)
            .map_err(|e| bad(format!("bucket key: {e}")))?;
        let key = u32::from_le_bytes(key);
        if last.is_some_and(|l| key <= l) {
            return Err(bad(format!(
                "bucket keys are not strictly ascending ({key} after {})",
                last.unwrap_or_default()
            )));
        }
        last = Some(key);
        let bitmap = roaring::RoaringBitmap::deserialize_from(&mut cursor)
            .map_err(|e| bad(format!("bucket {key}: {e}")))?;
        buckets.push((key, bitmap));
    }
    if cursor.position() != rest.len() as u64 {
        return Err(bad(format!(
            "{} trailing bytes",
            rest.len() as u64 - cursor.position()
        )));
    }
    Ok(RoaringTreemap::from_bitmaps(buckets))
}

/// Parses a stored DV given the bytes starting at its `dataSize` field.
pub(crate) fn decode_stored(bytes: &[u8], size: u32) -> Result<RoaringTreemap> {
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
    let actual = crc32(payload);
    if stored != actual {
        return Err(LeafError::corrupt(format!(
            "deletion vector CRC mismatch: stored {stored:#010x}, computed {actual:#010x}"
        )));
    }
    decode_bitmap(payload)
}

const Z85_ALPHABET: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Decodes Z85 (ZeroMQ base-85) text; the length must be a multiple of five.
pub(crate) fn z85_decode(text: &str) -> Result<Vec<u8>, String> {
    let mut table = [u8::MAX; 256];
    for (i, c) in Z85_ALPHABET.iter().enumerate() {
        table[*c as usize] = i as u8;
    }
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(5) {
        return Err(format!("z85 length {} is not a multiple of 5", bytes.len()));
    }
    let mut out = Vec::with_capacity(bytes.len() / 5 * 4);
    for chunk in bytes.chunks_exact(5) {
        let mut value: u64 = 0;
        for c in chunk {
            let digit = table[*c as usize];
            if digit == u8::MAX {
                return Err(format!("invalid z85 character {:?}", *c as char));
            }
            value = value * 85 + u64::from(digit);
        }
        let value = u32::try_from(value).map_err(|_| "z85 group overflows u32".to_string())?;
        out.extend_from_slice(&value.to_be_bytes());
    }
    Ok(out)
}

/// `<random prefix><20-char z85 UUID>` to `<prefix>/deletion_vector_<uuid>.bin` (no prefix: no
/// directory), as the protocol and the kernel derive it. The protocol does not restrict the
/// prefix's characters (writers use short random strings), so any prefix is accepted that keeps
/// the derived path a plain relative reference: no `:` (a first segment with `:` parses as a URL
/// scheme, e.g. `s3:`), no leading `/`, and no `?`, `#`, `\` or NUL. `/` is allowed and makes
/// nested directories. Dot and empty segments, encoded or not (`..`, `%2e%2e`, `a//b`), and
/// anything outside the table root are rejected afterwards by `TableRoot::resolve`, which
/// checks the derived path after strict percent-decoding.
pub(crate) fn uuid_relative_path(encoded: &str) -> Result<String, String> {
    let bytes = encoded.as_bytes();
    if bytes.len() < 20 {
        return Err(format!(
            "'u' deletion vector path {encoded:?} is shorter than 20 characters"
        ));
    }
    let split = bytes.len() - 20;
    let prefix = std::str::from_utf8(&bytes[..split])
        .map_err(|_| "deletion vector path prefix is not UTF-8".to_string())?;
    if prefix.starts_with('/') || prefix.contains([':', '?', '#', '\\', '\0']) {
        return Err(format!(
            "'u' deletion vector prefix {prefix:?} is not a plain relative path"
        ));
    }
    let uuid_text = std::str::from_utf8(&bytes[split..])
        .map_err(|_| "deletion vector UUID is not UTF-8".to_string())?;
    let uuid = z85_decode(uuid_text)?;
    let hex: String = uuid.iter().map(|b| format!("{b:02x}")).collect();
    let uuid = format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    );
    Ok(if prefix.is_empty() {
        format!("deletion_vector_{uuid}.bin")
    } else {
        format!("{prefix}/deletion_vector_{uuid}.bin")
    })
}

/// CRC-32/ISO-HDLC (the zlib/IEEE CRC), as used by Delta deletion vectors.
pub(crate) fn crc32(data: &[u8]) -> u32 {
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
    let mut crc = 0xFFFF_FFFFu32;
    for b in data {
        crc = TABLE[((crc ^ u32::from(*b)) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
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

    #[test]
    fn uuid_paths_match_kernel_examples() {
        // Examples from delta_kernel's `DeletionVectorDescriptor::relative_path` docs.
        assert_eq!(
            uuid_relative_path("ab^-aqEH.-t@S}K{vb[*k^").unwrap(),
            "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
        );
        assert_eq!(
            uuid_relative_path("vBn[lx{q8@P<9BNH/isA").unwrap(),
            "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
        );
        assert!(uuid_relative_path("short").is_err());
        for prefix in [
            "s3://other/",
            "s3:",
            "x:y",
            "/",
            "/a",
            "a?b",
            "a#b",
            "a\\b",
            "a\0b",
        ] {
            let encoded = format!("{prefix}vBn[lx{{q8@P<9BNH/isA");
            assert!(uuid_relative_path(&encoded).is_err(), "{prefix:?}");
        }
    }

    fn u_dv(path: &str) -> DeletionVectorDescriptorV1 {
        DeletionVectorDescriptorV1 {
            storage_type: DvStorageTypeV1::Uuid,
            path_or_inline_dv: format!("{path}vBn[lx{{q8@P<9BNH/isA"),
            offset: Some(1),
            size_in_bytes: 36,
            cardinality: 2,
        }
    }

    #[test]
    fn uuid_prefixes_are_safe_relative_paths_under_the_root() {
        let root = TableRoot::parse("s3://bucket/t/").unwrap();
        let file = "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin";
        for (prefix, dir) in [
            ("", ""),
            ("a_b", "a_b/"),
            ("ab/cd", "ab/cd/"),
            ("a.b", "a.b/"),
            ("a%2Fb", "a%2Fb/"),
        ] {
            match source(&u_dv(prefix), &root).unwrap() {
                DvSource::File { location, .. } => {
                    assert_eq!(location, format!("s3://bucket/t/{dir}{file}"), "{prefix}")
                }
                other => panic!("{other:?}"),
            }
        }
        for prefix in [
            "..", "../", "%2e%2e", "%2E%2e/", "ab/../..", "a//b", ".", "s3:", "s3://x/", "%zz",
            "%+2",
        ] {
            let e = source(&u_dv(prefix), &root).unwrap_err();
            assert_eq!(
                e.kind,
                axon_scan_task::LeafErrorKindV1::InvalidTask,
                "{prefix}"
            );
        }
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
        let parsed = parse_bitmap_array(&ok).unwrap();
        assert_eq!(parsed.iter().collect::<Vec<_>>(), vec![1, 7, (1 << 32) + 5]);
        // Matches roaring's own serialization of the same set.
        let mut expected = Vec::new();
        parsed.serialize_into(&mut expected).unwrap();
        assert_eq!(expected, ok);
        assert!(parse_bitmap_array(&array(0, &[])).unwrap().is_empty());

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
            let e = parse_bitmap_array(&bytes).unwrap_err();
            assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::Corrupt, "{name}");
        }
        // roaring's own treemap deserializer would have let the duplicate's second bucket win.
        let dup = array(2, &[bucket(0, &[1]), bucket(0, &[2])]);
        let lenient = RoaringTreemap::deserialize_from(&dup[..]).unwrap();
        assert_eq!(lenient.iter().collect::<Vec<_>>(), vec![2]);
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
        assert_eq!(decode_stored(&stored, size).unwrap(), bitmap);

        let mut bad_crc = stored.clone();
        *bad_crc.last_mut().unwrap() ^= 1;
        assert!(decode_stored(&bad_crc, size)
            .unwrap_err()
            .message
            .contains("CRC"));
        let mut bad_size = stored.clone();
        bad_size[3] ^= 1;
        assert!(decode_stored(&bad_size, size).is_err());
        assert!(decode_stored(&stored[..stored.len() - 1], size).is_err());
        assert!(decode_bitmap(&NATIVE_MAGIC.to_le_bytes()).is_err());
    }
}
