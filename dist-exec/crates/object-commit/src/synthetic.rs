//! Owner-manifest-bound input for the small synthetic revenue qualification.
use crate::checksum::sha256_hex;
use bytes::Bytes;
use futures::lock::Mutex;
use serde::Deserialize;
use std::{collections::BTreeMap, future::Future, ops::Range};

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

/// One authenticated manifest and at most MAX_BYTES of object bodies per task.
#[derive(Default)]
pub struct VerifiedObjects(Mutex<Option<VerifiedFixture>>);

struct VerifiedFixture {
    prefix: String,
    entries: Vec<Entry>,
    objects: BTreeMap<String, Bytes>,
}

impl VerifiedObjects {
    /// Serialize misses so parallel ranges cannot fetch the same object twice.
    pub async fn range<F, Fut>(
        &self,
        key: &str,
        range: Range<u64>,
        fetch: F,
    ) -> Result<Bytes, String>
    where
        F: Fn(String, usize) -> Fut,
        Fut: Future<Output = Result<Vec<u8>, String>>,
    {
        let (pin, _, path) = split(key)?.ok_or("not a synthetic object")?;
        let prefix = &key[..key.len() - path.len()];
        let mut slot = self.0.lock().await;
        if slot.is_none() {
            let raw = fetch(format!("{prefix}{MANIFEST}"), MAX_MANIFEST).await?;
            *slot = Some(VerifiedFixture {
                prefix: prefix.into(),
                entries: entries(&raw, pin)?,
                objects: BTreeMap::new(),
            });
        }
        let fixture = slot.as_mut().expect("initialized");
        if fixture.prefix != prefix {
            return Err("mixed synthetic task roots".into());
        }
        let entry = fixture
            .entries
            .iter()
            .find(|e| e.path == path)
            .ok_or("unlisted synthetic object")?;
        if range.start >= range.end || range.end > entry.byte_size as u64 {
            return Err("invalid synthetic range".into());
        }
        if !fixture.objects.contains_key(path) {
            let raw = fetch(key.into(), entry.byte_size).await?;
            entry.verify(&raw)?;
            fixture.objects.insert(path.into(), Bytes::from(raw));
        }
        Ok(fixture.objects[path].slice(range.start as usize..range.end as usize))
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

    #[test]
    fn interleaved_ranges_meter_only_actual_fetches_and_reject_oversized_manifest() {
        use crate::OpCounts;
        use futures::executor::block_on;
        use std::cell::RefCell;
        let manifest = |size: usize| {
            serde_json::to_vec(&serde_json::json!([
                {"byte_size":size,"path":"a.parquet","sha256":sha256_hex(b"ab")},
                {"byte_size":3,"path":"b.parquet","sha256":sha256_hex(b"cde")}
            ]))
            .unwrap()
        };
        for (raw, allowed) in [(manifest(2), true), (manifest(MAX_BYTES - 2), false)] {
            let prefix = format!("{NAMESPACE}{}/{}/", sha256_hex(&raw), "0".repeat(64));
            let counts = OpCounts::default();
            let fetched = RefCell::new(Vec::new());
            let get = |key: String, _: usize| {
                let (raw, fetched, counts) = (&raw, &fetched, &counts);
                async move {
                    counts
                        .count_range_get(async {
                            let path = key.rsplit('/').next().unwrap();
                            fetched.borrow_mut().push(path.to_string());
                            Ok(match path {
                                MANIFEST => raw.clone(),
                                "a.parquet" => b"ab".to_vec(),
                                "b.parquet" => b"cde".to_vec(),
                                _ => panic!("unexpected GET"),
                            })
                        })
                        .await
                }
            };
            let cache = VerifiedObjects::default();
            let a = format!("{prefix}a.parquet");
            let b = format!("{prefix}b.parquet");
            let first = block_on(cache.range(&a, 0..1, get));
            if allowed {
                assert_eq!(&first.unwrap()[..], b"a");
                assert_eq!(&block_on(cache.range(&b, 0..3, get)).unwrap()[..], b"cde");
                assert_eq!(&block_on(cache.range(&a, 1..2, get)).unwrap()[..], b"b");
                assert_eq!(*fetched.borrow(), [MANIFEST, "a.parquet", "b.parquet"]);
            } else {
                assert!(first.is_err());
                assert_eq!(*fetched.borrow(), [MANIFEST]);
            }
            assert_eq!(counts.snapshot().get, if allowed { 3 } else { 1 });
            assert_eq!(
                counts.snapshot().bytes_read,
                raw.len() as u64 + if allowed { 5 } else { 0 }
            );
        }
    }
}
