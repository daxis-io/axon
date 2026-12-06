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
use std::cmp::Ordering;
use std::hash::Hasher;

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

/// Where the canonical encoding goes: a buffer, or straight into the hash. Streaming the
/// encoding into the hash keeps `key_hash` and `partition_of` allocation-free, whatever the
/// size of the key, while hashing exactly the bytes `encode_key` produces.
trait Sink {
    fn put(&mut self, bytes: &[u8]);
}

impl Sink for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

/// 64-bit FNV-1a state.
struct Fnv1a(u64);

impl Sink for Fnv1a {
    fn put(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 ^= u64::from(*b);
            self.0 = self.0.wrapping_mul(FNV_PRIME);
        }
    }
}

/// The MurmurHash3 `fmix64` finalizer.
fn fmix64(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^= h >> 33;
    h
}

/// Feeds the encoding to a [`std::hash::Hasher`].
struct HasherSink<'h, H: Hasher>(&'h mut H);

impl<H: Hasher> Sink for HasherSink<'_, H> {
    fn put(&mut self, bytes: &[u8]) {
        self.0.write(bytes);
    }
}

/// One value's canonical encoding as a fixed head (at most 18 bytes: a timestamp with a zone)
/// and a borrowed body (the value's text, which always comes last), so it can be hashed,
/// copied or compared without allocating.
struct Encoded<'a> {
    head: [u8; 18],
    len: usize,
    body: &'a [u8],
}

impl<'a> Encoded<'a> {
    fn of(value: &'a ScalarV1) -> Self {
        let mut e = Encoded {
            head: [0; 18],
            len: 0,
            body: &[],
        };
        match value {
            ScalarV1::Null => e.push(&[0x00]),
            ScalarV1::Boolean(b) => e.push(&[0x01, u8::from(*b)]),
            ScalarV1::Int64(v) => {
                e.push(&[0x02]);
                e.push(&v.to_le_bytes());
            }
            ScalarV1::Float64(v) => {
                e.push(&[0x03]);
                e.push(&canonical_f64_bits(*v).to_le_bytes());
            }
            ScalarV1::Decimal128 {
                value,
                precision,
                scale,
            } => {
                e.push(&[0x04, *precision, *scale as u8]);
                e.text(value);
            }
            ScalarV1::Utf8(s) => {
                e.push(&[0x05]);
                e.text(s);
            }
            ScalarV1::Binary(b64) => {
                e.push(&[0x06]);
                e.text(b64);
            }
            ScalarV1::Date32(d) => {
                e.push(&[0x07]);
                e.push(&d.to_le_bytes());
            }
            ScalarV1::TimestampMicros { value, tz } => {
                e.push(&[0x08]);
                e.push(&value.to_le_bytes());
                match tz {
                    None => e.push(&[0x00]),
                    Some(tz) => {
                        e.push(&[0x01]);
                        e.text(tz);
                    }
                }
            }
        }
        e
    }

    fn push(&mut self, bytes: &[u8]) {
        self.head[self.len..self.len + bytes.len()].copy_from_slice(bytes);
        self.len += bytes.len();
    }

    /// `u64le(len)` then the text, which is the body.
    fn text(&mut self, text: &'a str) {
        self.push(&(text.len() as u64).to_le_bytes());
        self.body = text.as_bytes();
    }

    fn write(&self, out: &mut impl Sink) {
        out.put(&self.head[..self.len]);
        out.put(self.body);
    }

    fn bytes(&self) -> impl Iterator<Item = u8> + '_ {
        self.head[..self.len].iter().chain(self.body).copied()
    }
}

fn write_value(value: &ScalarV1, out: &mut impl Sink) {
    Encoded::of(value).write(out);
}

fn write_key(keys: &[ScalarV1], out: &mut impl Sink) {
    out.put(&(keys.len() as u32).to_le_bytes());
    for key in keys {
        write_value(key, out);
    }
}

/// Appends the canonical encoding of one value (see the module docs).
pub fn encode_value(value: &ScalarV1, out: &mut Vec<u8>) {
    write_value(value, out);
}

/// Appends the canonical encoding of a key tuple: `u32le(count)` then each value.
pub fn encode_key(keys: &[ScalarV1], out: &mut Vec<u8>) {
    write_key(keys, out);
}

/// 64-bit FNV-1a followed by the MurmurHash3 `fmix64` finalizer.
pub fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h = Fnv1a(FNV_OFFSET);
    h.put(bytes);
    fmix64(h.0)
}

/// `axon-key-hash-v1` of a group-key tuple: `hash_bytes` of its canonical encoding, streamed
/// into the hash without materializing the encoding (no allocation).
pub fn key_hash(keys: &[ScalarV1]) -> u64 {
    let mut h = Fnv1a(FNV_OFFSET);
    write_key(keys, &mut h);
    fmix64(h.0)
}

/// Feeds the canonical encoding of a key tuple to `hasher`, without allocating. Equal
/// canonical keys (`-0.0` and `0.0`, every NaN) feed equal bytes; any keyed hasher (for
/// example a randomly keyed `RandomState`) then gives a collision-resistant index key.
pub fn hash_key_into<H: Hasher>(keys: &[ScalarV1], hasher: &mut H) {
    write_key(keys, &mut HasherSink(hasher));
}

/// Compares two values by their canonical encodings (the order of distinct sets), without
/// allocating. `Equal` exactly when the canonical values are equal.
pub fn cmp_canonical_values(a: &ScalarV1, b: &ScalarV1) -> Ordering {
    Encoded::of(a).bytes().cmp(Encoded::of(b).bytes())
}

/// Compares two key tuples by their canonical encodings (`encode_key` bytes), without
/// allocating. The value encodings are prefix-free, so comparing value by value after the
/// count is the same as comparing the whole encodings.
pub fn cmp_canonical_keys(a: &[ScalarV1], b: &[ScalarV1]) -> Ordering {
    (a.len() as u32)
        .to_le_bytes()
        .cmp(&(b.len() as u32).to_le_bytes())
        .then_with(|| {
            a.iter()
                .zip(b)
                .map(|(x, y)| cmp_canonical_values(x, y))
                .find(|o| o.is_ne())
                .unwrap_or(Ordering::Equal)
        })
}

/// Streams one key tuple's canonical encoding into `axon-key-hash-v1` value by value, from
/// borrowed values: a string or binary key is hashed in place, never copied, so routing a row
/// allocates nothing whatever its key's size. Feeding the same values as [`partition_of`]'s
/// tuple gives the same partition.
pub struct KeyHasher(Fnv1a);

impl KeyHasher {
    /// A hasher for a tuple of `count` values.
    pub fn new(count: usize) -> Self {
        let mut h = Fnv1a(FNV_OFFSET);
        h.put(&(count as u32).to_le_bytes());
        Self(h)
    }

    /// Feeds one value (its encoding is bounded for everything but text and binary, which
    /// [`Self::utf8`] and [`Self::binary`] feed without a copy).
    pub fn value(&mut self, value: &ScalarV1) {
        write_value(value, &mut self.0);
    }

    /// Feeds a `ScalarV1::Utf8` value from a borrowed string.
    pub fn utf8(&mut self, text: &str) {
        self.0.put(&[0x05]);
        self.0.put(&(text.len() as u64).to_le_bytes());
        self.0.put(text.as_bytes());
    }

    /// Feeds a `ScalarV1::Binary` value (standard padded base64) from borrowed bytes, encoding
    /// it in bounded chunks.
    pub fn binary(&mut self, bytes: &[u8]) {
        use base64::Engine as _;
        self.0.put(&[0x06]);
        self.0
            .put(&((bytes.len().div_ceil(3) * 4) as u64).to_le_bytes());
        // Whole 3-byte groups encode without padding, so chunking keeps the encoding.
        let mut out = [0u8; 1024];
        for chunk in bytes.chunks(768) {
            let n = base64::engine::general_purpose::STANDARD
                .encode_slice(chunk, &mut out)
                .unwrap_or(0);
            self.0.put(&out[..n]);
        }
    }

    /// The tuple's partition of `num_partitions` (0 is treated as 1).
    pub fn partition(self, num_partitions: u32) -> u32 {
        (fmix64(self.0 .0) % u64::from(num_partitions.max(1))) as u32
    }
}

/// The output partition of a group-key tuple: `key_hash(keys) % num_partitions`. A
/// `num_partitions` of 0 is treated as 1 so the function is total; contract validation only
/// admits 1 through [`crate::MAX_OUTPUT_PARTITIONS`]. Allocation-free.
pub fn partition_of(keys: &[ScalarV1], num_partitions: u32) -> u32 {
    (key_hash(keys) % u64::from(num_partitions.max(1))) as u32
}
