//! Content checksums (SHA-256, lowercase hex) for parts, pages, receipts and seals.
use axon_scan_task::v3::{ChecksumAlgorithmV3, ChecksumV3, ObjectRefV3};
use sha2::{Digest, Sha256};

/// The SHA-256 of `bytes` as 64 lowercase hex digits.
pub fn sha256_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest.iter() {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    out
}

/// The contract checksum of `bytes`.
pub fn checksum(bytes: &[u8]) -> ChecksumV3 {
    ChecksumV3::sha256(sha256_hex(bytes))
}

/// True when `bytes` has exactly the expected checksum.
pub fn matches(bytes: &[u8], expected: &ChecksumV3) -> bool {
    match expected.algorithm {
        ChecksumAlgorithmV3::Sha256 => sha256_hex(bytes) == expected.value,
    }
}

/// A reference to an object holding `bytes` at `key`.
pub fn object_ref(key: impl Into<String>, bytes: &[u8]) -> ObjectRefV3 {
    ObjectRefV3 {
        key: key.into(),
        bytes: bytes.len() as u64,
        checksum: checksum(bytes),
    }
}

/// True when `bytes` is exactly the referenced object (size and checksum).
pub fn verifies(bytes: &[u8], object: &ObjectRefV3) -> bool {
    bytes.len() as u64 == object.bytes && matches(bytes, &object.checksum)
}
