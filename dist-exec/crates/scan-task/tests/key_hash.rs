//! Golden vectors for `axon-key-hash-v1`. They were produced by an independent Python
//! implementation of the README specification, not by this crate; changing any of them changes
//! the contract (every partitioned result would route differently) and needs a new hash name.
use axon_scan_task::key_hash::{encode_key, key_hash, CANONICAL_NAN_BITS};
use axon_scan_task::{partition_of, ScalarV1, KEY_HASH_V1};

fn dec(value: &str, precision: u8, scale: i8) -> ScalarV1 {
    ScalarV1::Decimal128 {
        value: value.into(),
        precision,
        scale,
    }
}

fn ts(value: i64, tz: Option<&str>) -> ScalarV1 {
    ScalarV1::TimestampMicros {
        value,
        tz: tz.map(str::to_string),
    }
}

/// (keys, hash, partitions for n = 1, 8, 64, 4096, encoding hex)
fn golden() -> Vec<(Vec<ScalarV1>, u64, [u32; 4], &'static str)> {
    use ScalarV1::*;
    vec![
        (vec![], 0x4d33a93727192487, [0, 7, 7, 1159], "00000000"),
        (
            vec![Null],
            0xebdb2a4c2957fac0,
            [0, 0, 0, 2752],
            "0100000000",
        ),
        (
            vec![Boolean(true)],
            0x32003ffb47d3e2d6,
            [0, 6, 22, 726],
            "010000000101",
        ),
        (
            vec![Int64(0)],
            0x3daeb486036c24a3,
            [0, 3, 35, 1187],
            "01000000020000000000000000",
        ),
        (
            vec![Int64(-1)],
            0xc12fec4da194e95c,
            [0, 4, 28, 2396],
            "0100000002ffffffffffffffff",
        ),
        (
            vec![Int64(i64::MAX)],
            0xe4e39ba17f5aafe3,
            [0, 3, 35, 4067],
            "0100000002ffffffffffffff7f",
        ),
        (
            vec![Float64(0.0)],
            0x16a1268c4147c8c2,
            [0, 2, 2, 2242],
            "01000000030000000000000000",
        ),
        (
            vec![Float64(1.5)],
            0x01c853d595acd83a,
            [0, 2, 58, 2106],
            "0100000003000000000000f83f",
        ),
        (
            vec![Float64(f64::NAN)],
            0x62b68c87c9b9ae6d,
            [0, 5, 45, 3693],
            "0100000003000000000000f87f",
        ),
        (
            vec![dec("-12345", 10, 2)],
            0xc49d5ef18cacfb6e,
            [0, 6, 46, 2926],
            "01000000040a0206000000000000002d3132333435",
        ),
        (
            vec![Utf8("a".into())],
            0x38775df726b0e8d1,
            [0, 1, 17, 2257],
            "0100000005010000000000000061",
        ),
        (
            vec![Utf8("héllo ✓".into())],
            0x4e3c6a71fc7462a1,
            [0, 1, 33, 673],
            "01000000050a0000000000000068c3a96c6c6f20e29c93",
        ),
        (
            vec![Binary("AAEC/w==".into())],
            0xe9f71f95255f2ab7,
            [0, 7, 55, 2743],
            "01000000060800000000000000414145432f773d3d",
        ),
        (
            vec![Date32(-719162)],
            0xd4fb08e8de350884,
            [0, 4, 4, 2180],
            "0100000007c606f5ff",
        ),
        (
            vec![ts(1_700_000_000_000_000, Some("UTC"))],
            0xbbda344092209538,
            [0, 0, 56, 1336],
            "010000000800401e18240a0600010300000000000000555443",
        ),
        (
            vec![ts(1_700_000_000_000_000, None)],
            0xb10ace08d169a575,
            [0, 5, 53, 1397],
            "010000000800401e18240a060000",
        ),
        (
            vec![Utf8("a".into()), Int64(1), Null],
            0xd243c2bf934d7afd,
            [0, 5, 61, 2813],
            "030000000501000000000000006102010000000000000000",
        ),
    ]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn golden_vectors_are_pinned() {
    assert_eq!(KEY_HASH_V1, "axon-key-hash-v1");
    for (keys, hash, partitions, encoding) in golden() {
        let mut bytes = Vec::new();
        encode_key(&keys, &mut bytes);
        assert_eq!(hex(&bytes), encoding, "{keys:?}");
        assert_eq!(key_hash(&keys), hash, "{keys:?}");
        for (n, expected) in [1, 8, 64, 4096].into_iter().zip(partitions) {
            assert_eq!(partition_of(&keys, n), expected, "{keys:?} n={n}");
        }
    }
}

#[test]
fn canonicalization_matches_group_key_equality() {
    let f = |v: f64| vec![ScalarV1::Float64(v)];
    assert_eq!(key_hash(&f(-0.0)), key_hash(&f(0.0)));
    let negative_nan = f64::from_bits(CANONICAL_NAN_BITS | (1 << 63));
    let payload_nan = f64::from_bits(CANONICAL_NAN_BITS | 1);
    assert_eq!(key_hash(&f(negative_nan)), key_hash(&f(f64::NAN)));
    assert_eq!(key_hash(&f(payload_nan)), key_hash(&f(f64::NAN)));
    assert_ne!(key_hash(&f(1.0)), key_hash(&f(-1.0)));
    // Type tags keep equal-looking values of different types apart.
    assert_ne!(
        key_hash(&[ScalarV1::Int64(1)]),
        key_hash(&[ScalarV1::Utf8("1".into())])
    );
    assert_ne!(key_hash(&[ts(1, None)]), key_hash(&[ts(1, Some("UTC"))]));
    assert_ne!(key_hash(&[dec("1", 10, 2)]), key_hash(&[dec("1", 10, 3)]));
    // Length prefixes keep tuple boundaries apart.
    assert_ne!(
        key_hash(&[ScalarV1::Utf8("ab".into()), ScalarV1::Utf8("c".into())]),
        key_hash(&[ScalarV1::Utf8("a".into()), ScalarV1::Utf8("bc".into())])
    );
}

#[test]
fn zero_partitions_is_total_and_partitions_are_in_range() {
    assert_eq!(partition_of(&[ScalarV1::Int64(7)], 0), 0);
    for n in [1, 2, 3, 7, 64, 4096] {
        for i in 0..1000 {
            assert!(partition_of(&[ScalarV1::Int64(i)], n) < n);
        }
    }
}

#[test]
fn sequential_keys_spread_evenly() {
    // 100k sequential Int64 and Utf8 keys over 64 partitions: every partition within 10% of the
    // mean (a weak hash would cluster sequential keys).
    for strings in [false, true] {
        let n = 64u32;
        let total = 100_000;
        let mut counts = vec![0u32; n as usize];
        for i in 0..total {
            let key = if strings {
                ScalarV1::Utf8(format!("user-{i}"))
            } else {
                ScalarV1::Int64(i)
            };
            counts[partition_of(&[key], n) as usize] += 1;
        }
        let mean = total as f64 / f64::from(n);
        for (p, c) in counts.iter().enumerate() {
            assert!(
                (f64::from(*c) - mean).abs() < 0.1 * mean,
                "partition {p}: {c} vs mean {mean} (strings={strings})"
            );
        }
    }
}

/// A deterministic spread of values over every type, including canonicalization edge cases and
/// texts that share prefixes.
fn sample_values() -> Vec<ScalarV1> {
    let mut v = vec![
        ScalarV1::Null,
        ScalarV1::Boolean(false),
        ScalarV1::Boolean(true),
        ScalarV1::Float64(-0.0),
        ScalarV1::Float64(0.0),
        ScalarV1::Float64(f64::NAN),
        ScalarV1::Float64(-f64::NAN),
        ScalarV1::Float64(f64::INFINITY),
        ScalarV1::Float64(-1.5),
        ScalarV1::Date32(-1),
        ScalarV1::Date32(256),
        ScalarV1::TimestampMicros { value: 7, tz: None },
        ScalarV1::TimestampMicros {
            value: 7,
            tz: Some("UTC".into()),
        },
        ScalarV1::TimestampMicros {
            value: 7,
            tz: Some("UTC+1".into()),
        },
        ScalarV1::Binary("QUJD".into()),
        ScalarV1::Binary("QUI=".into()),
    ];
    for i in [i64::MIN, -256, -1, 0, 1, 255, 256, i64::MAX] {
        v.push(ScalarV1::Int64(i));
    }
    for s in ["", "a", "ab", "abc", "b", "\u{e9}", "a\u{0}"] {
        v.push(ScalarV1::Utf8(s.into()));
    }
    for (value, p, s) in [
        ("1", 10, 2),
        ("1", 11, 2),
        ("10", 10, 2),
        ("-1", 10, 2),
        ("1", 10, 3),
    ] {
        v.push(ScalarV1::Decimal128 {
            value: value.into(),
            precision: p,
            scale: s,
        });
    }
    v
}

#[test]
fn canonical_comparison_and_hasher_feed_match_encode_key() {
    use axon_scan_task::key_hash::{
        cmp_canonical_keys, cmp_canonical_values, encode_key, encode_value, hash_key_into,
    };
    use std::hash::Hasher;
    /// Records exactly the bytes fed to a hasher.
    #[derive(Default)]
    struct Recorder(Vec<u8>);
    impl Hasher for Recorder {
        fn finish(&self) -> u64 {
            0
        }
        fn write(&mut self, bytes: &[u8]) {
            self.0.extend_from_slice(bytes);
        }
    }
    let values = sample_values();
    let enc_v = |v: &ScalarV1| {
        let mut out = Vec::new();
        encode_value(v, &mut out);
        out
    };
    let enc_k = |k: &[ScalarV1]| {
        let mut out = Vec::new();
        encode_key(k, &mut out);
        out
    };
    for a in &values {
        for b in &values {
            assert_eq!(
                cmp_canonical_values(a, b),
                enc_v(a).cmp(&enc_v(b)),
                "{a:?} {b:?}"
            );
        }
    }
    // Tuples of up to three values (and of different lengths) compare like their encodings.
    let mut keys: Vec<Vec<ScalarV1>> = vec![vec![]];
    for a in values.iter().step_by(3) {
        keys.push(vec![a.clone()]);
        for b in values.iter().step_by(5) {
            keys.push(vec![a.clone(), b.clone()]);
            keys.push(vec![b.clone(), a.clone(), ScalarV1::Null]);
        }
    }
    for a in &keys {
        let mut fed = Recorder::default();
        hash_key_into(a, &mut fed);
        assert_eq!(fed.0, enc_k(a), "{a:?}");
        for b in &keys {
            assert_eq!(
                cmp_canonical_keys(a, b),
                enc_k(a).cmp(&enc_k(b)),
                "{a:?} {b:?}"
            );
        }
    }
}

/// `KeyHasher` streams borrowed values into the same hash: every golden tuple, and strings and
/// binaries of every length class (base64 chunking included), route exactly as `partition_of`.
#[test]
fn streaming_hasher_matches_partition_of() {
    use axon_scan_task::key_hash::KeyHasher;
    use base64::Engine as _;
    let feed = |keys: &[ScalarV1], n: u32| {
        let mut h = KeyHasher::new(keys.len());
        for key in keys {
            match key {
                ScalarV1::Utf8(s) => h.utf8(s),
                ScalarV1::Binary(b64) => h.binary(
                    &base64::engine::general_purpose::STANDARD
                        .decode(b64)
                        .unwrap(),
                ),
                other => h.value(other),
            }
        }
        h.partition(n)
    };
    let mut tuples: Vec<Vec<ScalarV1>> = golden().into_iter().map(|g| g.0).collect();
    for len in [0usize, 1, 2, 3, 767, 768, 769, 1536, 5000, 1 << 20] {
        let text: String = (0..len)
            .map(|i| char::from(b'a' + (i % 26) as u8))
            .collect();
        let bytes: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
        tuples.push(vec![
            ScalarV1::Utf8(text.clone()),
            ScalarV1::Int64(len as i64),
        ]);
        tuples.push(vec![
            ScalarV1::Binary(base64::engine::general_purpose::STANDARD.encode(&bytes)),
            ScalarV1::Null,
            ScalarV1::Utf8(text),
        ]);
    }
    for keys in &tuples {
        for n in [1u32, 8, 64, 4096] {
            assert_eq!(feed(keys, n), partition_of(keys, n), "{n}");
        }
    }
}
