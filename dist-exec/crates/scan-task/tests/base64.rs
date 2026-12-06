//! The allocation-free base64 validator accepts exactly what decoding then re-encoding with
//! standard padded base64 reproduces (the previous implementation).
use axon_scan_task::{ScalarV1, ValidationError};
use base64::{engine::general_purpose::STANDARD, Engine as _};

fn reference(s: &str) -> bool {
    STANDARD
        .decode(s)
        .is_ok_and(|bytes| STANDARD.encode(bytes) == s)
}

fn actual(s: &str) -> bool {
    match ScalarV1::Binary(s.to_string()).validate() {
        Ok(()) => true,
        Err(ValidationError::InvalidBase64) => false,
        Err(other) => panic!("{other:?}"),
    }
}

#[test]
fn canonical_base64_matches_decode_and_reencode() {
    // Every string of up to 8 characters over an alphabet that covers each case: zero and
    // non-zero low bits before padding, both symbol characters, padding and invalid bytes.
    let alphabet = ['A', 'B', 'Q', 'w', '+', '/', '=', '-'];
    let mut checked = 0;
    for len in 0..=8u32 {
        for mut n in 0..(alphabet.len() as u64).pow(len) {
            let mut s = String::new();
            for _ in 0..len {
                s.push(alphabet[(n % alphabet.len() as u64) as usize]);
                n /= alphabet.len() as u64;
            }
            assert_eq!(actual(&s), reference(&s), "{s:?}");
            checked += 1;
        }
    }
    assert!(checked > 16_000_000);
    // Canonical encodings of random bytes, and each with its last data character perturbed.
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..20_000 {
        let len = (next() % 40) as usize;
        let bytes: Vec<u8> = (0..len).map(|_| next() as u8).collect();
        let encoded = STANDARD.encode(&bytes);
        assert!(actual(&encoded), "{encoded}");
        let mut chars: Vec<char> = encoded.chars().collect();
        if let Some(i) = chars.iter().rposition(|c| *c != '=') {
            chars[i] = ['A', 'B', 'Q', 'z', '9', '/', '='][(next() % 7) as usize];
            let mutated: String = chars.into_iter().collect();
            assert_eq!(actual(&mutated), reference(&mutated), "{mutated:?}");
        }
    }
}
