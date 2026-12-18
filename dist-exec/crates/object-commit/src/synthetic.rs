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

/// At most one fetch for the manifest and each listed object per task, including failures.
#[derive(Default)]
pub struct VerifiedObjects(Mutex<FixtureCache>);

#[derive(Default)]
struct FixtureCache {
    fixture: Option<VerifiedFixture>,
    fetch_failed: bool,
}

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
        let mut cache = self.0.lock().await;
        if cache.fetch_failed {
            return Err("previous synthetic fetch did not verify".into());
        }
        // Leave the cache closed if a fetch is dropped after issuing the storage request.
        let FixtureCache {
            fixture,
            fetch_failed,
        } = &mut *cache;
        if fixture.is_none() {
            *fetch_failed = true;
            let raw = fetch(format!("{prefix}{MANIFEST}"), MAX_MANIFEST).await?;
            *fixture = Some(VerifiedFixture {
                prefix: prefix.into(),
                entries: entries(&raw, pin)?,
                objects: BTreeMap::new(),
            });
            *fetch_failed = false;
        }
        let fixture = fixture.as_mut().expect("initialized");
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
            *fetch_failed = true;
            let raw = fetch(key.into(), entry.byte_size).await?;
            entry.verify(&raw)?;
            fixture.objects.insert(path.into(), Bytes::from(raw));
            *fetch_failed = false;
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

    #[test]
    fn a_failed_or_dropped_fetch_cannot_spend_the_same_reservation_twice() {
        use futures::executor::block_on;
        use futures::{pin_mut, poll};
        use std::cell::Cell;

        let raw = serde_json::to_vec(&serde_json::json!([
            {"byte_size":2,"path":"a.parquet","sha256":sha256_hex(b"ab")},
            {"byte_size":2,"path":"b.parquet","sha256":sha256_hex(b"cd")}
        ]))
        .unwrap();
        let prefix = format!("{NAMESPACE}{}/{}/", sha256_hex(&raw), "0".repeat(64));
        let path = format!("{prefix}a.parquet");
        let other = format!("{prefix}b.parquet");
        for failure in ["manifest", "corrupt object", "interrupted object"] {
            let cache = VerifiedObjects::default();
            let requested = Cell::new(0);
            let fetch = |key: String, limit: usize| {
                requested.set(requested.get() + limit);
                let raw = &raw;
                async move {
                    if key.ends_with(MANIFEST) {
                        return if failure == "manifest" {
                            Err("manifest transport failed".into())
                        } else {
                            Ok(raw.clone())
                        };
                    }
                    if failure == "interrupted object" {
                        futures::future::pending::<()>().await;
                    }
                    Ok(b"xx".to_vec())
                }
            };
            if failure == "interrupted object" {
                block_on(async {
                    let range = cache.range(&path, 0..1, fetch);
                    pin_mut!(range);
                    assert!(poll!(range).is_pending());
                });
            } else {
                assert!(block_on(cache.range(&path, 0..1, fetch)).is_err());
            }
            assert!(block_on(cache.range(&path, 0..1, fetch)).is_err());
            assert!(block_on(cache.range(&other, 0..1, fetch)).is_err());
            let expected = MAX_MANIFEST + if failure == "manifest" { 0 } else { 2 };
            assert_eq!(requested.get(), expected, "{failure}");
        }
    }
}
