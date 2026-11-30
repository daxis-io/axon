#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn locations_are_scoped_and_decoded() {
        assert_eq!(
            key("s3://bucket/", "s3://bucket/table/a%20b.parquet"),
            Some("table/a b.parquet".into())
        );
        assert_eq!(key("s3://bucket/", "s3://bucket2/file"), None);
        assert_eq!(
            key("s3://bucket/table/", "s3://bucket/table/%2e%2e/secret"),
            None
        );
        assert_eq!(key("s3://bucket/", "s3://bucket/bad%zz"), None);
    }
    #[test]
    fn secrets_body_limits_and_gate() {
        assert!(secret_eq(b"secret", b"secret"));
        assert!(!secret_eq(b"secret", b"secreT"));
        assert!(!secret_eq(b"secret", b"secret!"));
        assert!(body_chunk_ok(2, 3, 5));
        assert!(!body_chunk_ok(3, 3, 5));
        assert_eq!(clamp(10, 5), 5);
        assert_eq!(clamp(3, 5), 3);
        let gate = Gate::default();
        let permit = gate.acquire(1, 0, 100).unwrap();
        assert!(gate.acquire(1, 0, 100).is_none());
        drop(permit);
        assert!(gate.acquire(1, 0, 100).is_some());
    }
}

use std::cell::{Cell, RefCell};

pub fn key(prefix: &str, location: &str) -> Option<String> {
    if !valid_prefix(prefix) {
        return None;
    }
    let rest = location.strip_prefix(prefix)?;
    let authority_end = prefix.find("://")? + 3;
    if prefix[authority_end..].starts_with('/') || prefix[authority_end..].is_empty() {
        return None;
    }
    let path = &location[authority_end..];
    let path = path.split_once('/')?.1;
    if rest.contains(['?', '#', '\\']) || rest.is_empty() {
        return None;
    }
    let mut bytes = Vec::with_capacity(path.len());
    let mut chars = path.bytes();
    while let Some(c) = chars.next() {
        if c == b'%' {
            let hi = (chars.next()? as char).to_digit(16)?;
            let lo = (chars.next()? as char).to_digit(16)?;
            bytes.push((hi * 16 + lo) as u8);
        } else {
            bytes.push(c);
        }
    }
    let decoded = String::from_utf8(bytes).ok()?;
    if decoded
        .split('/')
        .any(|p| p.is_empty() || p == "." || p == "..")
        || decoded.contains(['\\', '\0'])
    {
        return None;
    }
    Some(decoded)
}

pub fn secret_eq(expected: &[u8], actual: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    expected.ct_eq(actual).into()
}
pub fn clamp(requested: u64, ceiling: u64) -> u64 {
    requested.min(ceiling)
}
pub fn valid_prefix(prefix: &str) -> bool {
    let rest = prefix
        .strip_prefix("s3://")
        .or_else(|| prefix.strip_prefix("r2://"));
    let Some(rest) = rest else {
        return false;
    };
    if !rest.ends_with('/') || rest.contains(['?', '#', '\\', '%', '@', ':']) {
        return false;
    }
    let mut parts = rest.split('/');
    let bucket = parts.next().unwrap_or_default();
    !bucket.is_empty()
        && parts.clone().next_back() == Some("")
        && parts.all(|p| p != "." && p != "..")
        && !rest.contains("//")
}
pub fn body_length_ok(length: Option<&str>, max: usize) -> bool {
    length.is_none_or(|s| s.parse::<usize>().is_ok_and(|n| n <= max))
}
pub fn body_chunk_ok(current: usize, added: usize, max: usize) -> bool {
    current.checked_add(added).is_some_and(|n| n <= max)
}
pub struct Config {
    pub prefix: String,
    pub concurrency: usize,
    pub ceiling: u64,
    pub lease_ms: u64,
}
impl Config {
    pub fn parse(
        prefix: Option<&str>,
        concurrency: Option<&str>,
        ceiling: Option<&str>,
        lease: Option<&str>,
    ) -> Option<Self> {
        fn positive<T: std::str::FromStr + PartialOrd + Default>(
            s: Option<&str>,
            default: T,
        ) -> Option<T> {
            match s {
                Some(s) => s.parse::<T>().ok().filter(|v| *v > T::default()),
                None => Some(default),
            }
        }
        let prefix = prefix.filter(|p| valid_prefix(p))?.to_owned();
        let concurrency = positive(concurrency, 1usize)?;
        let ceiling = positive(ceiling, 16 * 1024 * 1024u64)?;
        let lease_ms = positive(lease, 120_000u64)?;
        if ceiling < concurrency as u64 || lease_ms < 1000 {
            return None;
        }
        Some(Self {
            prefix,
            concurrency,
            ceiling,
            lease_ms,
        })
    }
}
#[derive(Default)]
pub struct Gate {
    leases: RefCell<Vec<(u64, u64)>>,
    next_id: Cell<u64>,
}
pub struct Permit<'a> {
    gate: &'a Gate,
    id: u64,
}
impl Gate {
    pub fn acquire(&self, max: usize, now: u64, ttl: u64) -> Option<Permit<'_>> {
        let mut leases = self.leases.borrow_mut();
        leases.retain(|(_, expires)| *expires > now);
        if leases.len() >= max {
            return None;
        }
        let id = self.next_id.get();
        self.next_id.set(id.checked_add(1)?);
        leases.push((id, now.saturating_add(ttl)));
        Some(Permit { gate: self, id })
    }
}
impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.gate
            .leases
            .borrow_mut()
            .retain(|(id, _)| *id != self.id);
    }
}

#[cfg(test)]
mod review_tests {
    use super::*;
    #[test]
    fn lease_expiry_and_late_drop_do_not_release_new_permits() {
        let gate = Gate::default();
        let old = gate.acquire(1, 100, 10).unwrap();
        assert!(gate.acquire(1, 109, 10).is_none());
        let new = gate.acquire(1, 110, 10).unwrap();
        drop(old);
        assert!(gate.acquire(1, 111, 10).is_none());
        drop(new);
        assert!(gate.acquire(1, 111, 10).is_some());
    }
    #[test]
    fn request_limits_and_config_are_checked() {
        assert!(body_length_ok(Some("5"), 5));
        assert!(!body_length_ok(Some("6"), 5));
        assert!(!body_length_ok(Some("x"), 5));
        assert!(!body_chunk_ok(usize::MAX, 1, 5));
        assert!(Config::parse(Some("s3://tables/"), Some("2"), Some("10"), Some("1000")).is_some());
        assert!(Config::parse(Some("s3://tables"), None, None, None).is_none());
        assert!(Config::parse(Some("s3://tables/"), Some("0"), None, None).is_none());
    }
    #[test]
    fn unsafe_locations_are_rejected() {
        for path in [
            "../x",
            "%2E/x",
            "..%2F../x",
            "a//b",
            "%00",
            "%ff",
            "a?x",
            "a#x",
        ] {
            assert_eq!(
                key("s3://tables/", &format!("s3://tables/{path}")),
                None,
                "{path}"
            );
        }
        assert_eq!(key("s3://tables/", "s3://tables/%252e"), Some("%2e".into()));
        assert_eq!(key("s3://tables/", "s3://tables-evil/x"), None);
        assert!(key("s3:///", "s3:///x").is_none());
    }
}
