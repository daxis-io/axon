//! `axon-key-hash-v1`: the stable group-key hash that routes aggregate groups to output
//! partitions, and the canonical value encoding it hashes.
//!
//! The function is part of the contract: a leaf and a reducer built from different code (Rust
//! native, Rust wasm32, or another language) must place every group key in the same partition,
//! so it never depends on `std::hash`, pointer width, endianness or a random seed.
//!
//! # Canonical encoding
//!
//! A key tuple is `u32le(count)` followed by each value's encoding. All integers are
//! little-endian; lengths are `u64le` byte counts.
//!
//! | Value | Bytes |
//! |---|---|
//! | `Null` | `00` |
//! | `Boolean(b)` | `01`, `u8(b)` |
//! | `Int64(v)` | `02`, `i64le(v)` |
//! | `Float64(v)` | `03`, `u64le(bits)` of the canonical value: `-0.0` becomes `+0.0` and every NaN becomes `0x7FF8000000000000` |
//! | `Decimal128 { value, precision, scale }` | `04`, `u8(precision)`, `u8(scale)` (two's complement), `u64le(len)`, the canonical base-10 `value` text |
//! | `Utf8(s)` | `05`, `u64le(len)`, UTF-8 bytes |
//! | `Binary(b64)` | `06`, `u64le(len)`, the standard padded base64 text |
//! | `Date32(d)` | `07`, `i32le(d)` |
//! | `TimestampMicros { value, tz }` | `08`, `i64le(value)`, then `00` for no zone or `01`, `u64le(len)`, UTF-8 zone |
//!
//! Every value is type-tagged, so `Int64(1)` and `Utf8("1")` never collide by construction, and
//! the canonicalization matches group-key equality: values that group together encode equally.
//! Decimal and binary values are hashed through their canonical contract text, which is unique
//! for a validated value, so the function is total over any [`ScalarV1`] without parsing.
//!
//! # Hash and partition
//!
//! `hash = fmix64(fnv1a64(encoding))`: 64-bit FNV-1a (offset basis `0xcbf29ce484222325`, prime
//! `0x100000001b3`) over the bytes, then the MurmurHash3 64-bit finalizer
//! (`h ^= h >> 33; h *= 0xff51afd7ed558ccd; h ^= h >> 33; h *= 0xc4ceb9fe1a85ec53; h ^= h >> 33`,
//! wrapping) so every output bit depends on every input bit. A group belongs to partition
//! `hash % num_partitions`. The golden vectors in `tests/key_hash.rs` pin the function.
//!
//! The hash is not keyed: a client that controls group-key values can skew partitions. Skew is
//! bounded by the per-partition caps (a skewed partition fails closed with a limit error); it
//! never makes a result wrong.
use crate::ScalarV1;

/// The contract name of this hash, as carried by `OutputPartitioningV2.hash`.
pub const KEY_HASH_V1: &str = "axon-key-hash-v1";
/// The canonical bits every NaN group key or distinct value hashes and compares as.
pub const CANONICAL_NAN_BITS: u64 = 0x7FF8_0000_0000_0000;

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// The canonical bits of a float group key or distinct value: `-0.0` is `+0.0` and every NaN is
/// [`CANONICAL_NAN_BITS`].
pub fn canonical_f64_bits(v: f64) -> u64 {
    if v == 0.0 {
        0
    } else if v.is_nan() {
        CANONICAL_NAN_BITS
    } else {
        v.to_bits()
    }
}

fn put_len(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(&(len as u64).to_le_bytes());
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    put_len(out, text.len());
    out.extend_from_slice(text.as_bytes());
}

/// Appends the canonical encoding of one value (see the module docs).
pub fn encode_value(value: &ScalarV1, out: &mut Vec<u8>) {
    match value {
        ScalarV1::Null => out.push(0x00),
        ScalarV1::Boolean(b) => out.extend_from_slice(&[0x01, u8::from(*b)]),
        ScalarV1::Int64(v) => {
            out.push(0x02);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarV1::Float64(v) => {
            out.push(0x03);
            out.extend_from_slice(&canonical_f64_bits(*v).to_le_bytes());
        }
        ScalarV1::Decimal128 {
            value,
            precision,
            scale,
        } => {
            out.extend_from_slice(&[0x04, *precision, *scale as u8]);
            put_text(out, value);
        }
        ScalarV1::Utf8(s) => {
            out.push(0x05);
            put_text(out, s);
        }
        ScalarV1::Binary(b64) => {
            out.push(0x06);
            put_text(out, b64);
        }
        ScalarV1::Date32(d) => {
            out.push(0x07);
            out.extend_from_slice(&d.to_le_bytes());
        }
        ScalarV1::TimestampMicros { value, tz } => {
            out.push(0x08);
            out.extend_from_slice(&value.to_le_bytes());
            match tz {
                None => out.push(0x00),
                Some(tz) => {
                    out.push(0x01);
                    put_text(out, tz);
                }
            }
        }
    }
}

/// Appends the canonical encoding of a key tuple: `u32le(count)` then each value.
pub fn encode_key(keys: &[ScalarV1], out: &mut Vec<u8>) {
    out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
    for key in keys {
        encode_value(key, out);
    }
}

/// 64-bit FNV-1a followed by the MurmurHash3 `fmix64` finalizer.
pub fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h = FNV_OFFSET;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^= h >> 33;
    h
}

/// `axon-key-hash-v1` of a group-key tuple.
pub fn key_hash(keys: &[ScalarV1]) -> u64 {
    let mut bytes = Vec::with_capacity(4 + 16 * keys.len());
    encode_key(keys, &mut bytes);
    hash_bytes(&bytes)
}

/// The output partition of a group-key tuple: `key_hash(keys) % num_partitions`. A
/// `num_partitions` of 0 is treated as 1 so the function is total; contract validation only
/// admits 1 through [`crate::MAX_OUTPUT_PARTITIONS`].
pub fn partition_of(keys: &[ScalarV1], num_partitions: u32) -> u32 {
    (key_hash(keys) % u64::from(num_partitions.max(1))) as u32
}
