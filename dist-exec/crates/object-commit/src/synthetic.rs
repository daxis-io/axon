//! Owner-manifest-bound input for the small synthetic revenue qualification.
use crate::checksum::sha256_hex;
use serde::Deserialize;

pub const NAMESPACE: &str = "synthetic-orders-v1/";
pub const MANIFEST: &str = "_fixture.json";
pub const MAX_MANIFEST: usize = 16384;
pub const MAX_BYTES: usize = 8 << 20;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub byte_size: usize,
    pub path: String,
    pub sha256: String,
}

pub fn digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Split a reserved object key into its owner manifest digest, snapshot ID and relative path.
pub fn split(key: &str) -> Result<Option<(&str, &str, &str)>, &'static str> {
    let Some(tail) = key.strip_prefix(NAMESPACE) else {
        return Ok(None);
    };
    let (manifest, rest) = tail.split_once('/').ok_or("missing manifest")?;
    let (snapshot, path) = rest.split_once('/').ok_or("missing snapshot")?;
    if !digest(manifest) || !digest(snapshot) {
        return Err("invalid synthetic table root");
    }
    Ok(Some((manifest, snapshot, path)))
}

pub fn entries(raw: &[u8], pin: &str) -> Result<Vec<Entry>, &'static str> {
    if raw.len() > MAX_MANIFEST || sha256_hex(raw) != pin {
        return Err("fixture manifest mismatch");
    }
    let entries: Vec<Entry> =
        serde_json::from_slice(raw).map_err(|_| "invalid fixture manifest")?;
    let mut total = 0usize;
    if entries.is_empty() || entries.len() > 48 {
        return Err("invalid fixture entry count");
    }
    let mut seen = std::collections::BTreeSet::new();
    for e in &entries {
        let valid_path = if let Some(log) = e.path.strip_prefix("_delta_log/") {
            log.strip_suffix(".json")
                .is_some_and(|n| n.len() == 20 && n.bytes().all(|b| b.is_ascii_digit()))
        } else {
            e.path.len() <= 128
                && e.path.ends_with(".parquet")
                && e.path.as_bytes()[0].is_ascii_alphanumeric()
                && e.path
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        };
        total = total.checked_add(e.byte_size).ok_or("fixture too large")?;
        if !valid_path
            || !seen.insert(&e.path)
            || !digest(&e.sha256)
            || e.byte_size == 0
            || total > MAX_BYTES
        {
            return Err("invalid fixture entry");
        }
    }
    Ok(entries)
}

impl Entry {
    pub fn verify(&self, raw: &[u8]) -> Result<(), &'static str> {
        if self.byte_size != raw.len() || self.sha256 != sha256_hex(raw) {
            return Err("fixture content mismatch");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_logs_and_data_match_the_same_bounded_manifest() {
        let raw = serde_json::to_vec(&serde_json::json!([
            {"byte_size":3,"path":"_delta_log/00000000000000000000.json","sha256":sha256_hex(b"log")},
            {"byte_size":4,"path":"orders.parquet","sha256":sha256_hex(b"data")}
        ])).unwrap();
        let pin = sha256_hex(&raw);
        let objects = entries(&raw, &pin).unwrap();
        assert!(objects[0].verify(b"log").is_ok());
        assert!(objects[0].verify(b"LOG").is_err());
        assert!(objects[1].verify(b"DATA").is_err());
        assert!(entries(&raw, &"0".repeat(64)).is_err());
        for path in ["../data.parquet", "_delta_log/../0.json"] {
            let raw =
                serde_json::to_vec(&serde_json::json!([{"byte_size":1,"path":path,"sha256":pin}]))
                    .unwrap();
            assert!(entries(&raw, &sha256_hex(&raw)).is_err());
        }
    }
}
