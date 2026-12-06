#[cfg(test)]
mod tests {
    use super::*;
    fn key(prefix: &str, location: &str) -> Option<String> {
        Prefix::parse(prefix)?.key(location).ok()
    }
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
    fn canonical_partition_paths_decode_once_and_stay_under_prefix() {
        assert_eq!(
            key(
                "s3://bucket/table%3A2026/",
                "s3://bucket/table:2026/part%20one/data.parquet"
            ),
            Some("table:2026/part one/data.parquet".into())
        );
        assert_eq!(
            key(
                "s3://bucket/table%3A2026/",
                "s3://bucket/table:2026-evil/file"
            ),
            None
        );
        assert_eq!(
            key("s3://bucket/", "s3://bucket/part%2520one/file"),
            Some("part%20one/file".into())
        );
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

use axon_scan_task::location::{LocationError, TableRoot};

/// The request header carrying `LEAF_SHARED_SECRET`.
pub const SECRET_HEADER: &str = "x-leaf-shared-secret";

/// `TABLE_URI_PREFIX`, validated and parsed once: an absolute lower-case `s3://bucket/...` or
/// `r2://bucket/...` URL ending in `/`, whose authority is a bare bucket (no userinfo, port or
/// escapes).
pub struct Prefix {
    root: TableRoot,
}
impl Prefix {
    pub fn parse(prefix: &str) -> Option<Self> {
        let rest = prefix
            .strip_prefix("s3://")
            .or_else(|| prefix.strip_prefix("r2://"))?;
        let authority = rest.split('/').next().unwrap_or_default();
        if !prefix.ends_with('/') || authority.is_empty() || authority.contains(['@', ':', '%']) {
            return None;
        }
        TableRoot::parse(prefix).ok().map(|root| Self { root })
    }

    /// The once-decoded R2 key of `location`, a canonical `s3://` or `r2://` URL strictly below
    /// the prefix (the leaf passes `ResolvedLocation::url`s). Another scheme or bucket is
    /// `CrossStore`; anything not below the prefix is `OutsideRoot` or `Invalid`.
    pub fn key(&self, location: &str) -> Result<String, LocationError> {
        if !(location.starts_with("s3://") || location.starts_with("r2://")) {
            return Err(LocationError::Invalid(
                "expected an absolute lower-case s3:// or r2:// URL".into(),
            ));
        }
        self.root
            .resolve_file(location)
            .map(|location| location.object_key)
    }
}

/// Status and error code for a request header that cannot be read: the credential header is an
/// authentication failure like a missing one (401); any other header is a bad request (400).
pub fn unreadable_header(name: &str) -> (u16, &'static str) {
    if name.eq_ignore_ascii_case(SECRET_HEADER) {
        (401, "unauthorized")
    } else {
        (400, "invalid_task_json")
    }
}

/// Error codes that ask the client to retry later (`503` with `Retry-After: 1`): the admission
/// gate is full, or the request's lease ran out before execution began.
pub fn retry_later(code: &str) -> bool {
    matches!(code, "busy" | "lease_expired")
}

pub fn secret_eq(expected: &[u8], actual: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    expected.ct_eq(actual).into()
}
pub fn clamp(requested: u64, ceiling: u64) -> u64 {
    requested.min(ceiling)
}

pub fn body_length_ok(length: Option<&str>, max: usize) -> bool {
    length.is_none_or(|s| s.parse::<usize>().is_ok_and(|n| n <= max))
}
pub fn body_chunk_ok(current: usize, added: usize, max: usize) -> bool {
    current.checked_add(added).is_some_and(|n| n <= max)
}
pub struct Config {
    pub prefix: Prefix,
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
        let prefix = Prefix::parse(prefix?)?;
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
    fn key(prefix: &str, location: &str) -> Option<String> {
        Prefix::parse(prefix)?.key(location).ok()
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
    #[test]
    fn encoded_separators_are_rejected_in_locations_and_prefixes() {
        let prefix = Prefix::parse("s3://tables/t/").unwrap();
        for path in ["a%2Fb", "a%2fb", "%2F", "t%2F..%2Fu/x"] {
            assert!(
                matches!(
                    prefix.key(&format!("s3://tables/t/{path}")),
                    Err(LocationError::Invalid(_))
                ),
                "{path}"
            );
        }
        // `t%2Fu` is one segment: never the directory `t/u`.
        assert!(prefix.key("s3://tables/t%2Fu/x").is_err());
        assert!(Prefix::parse("s3://tables/t%2F/").is_none());
        assert!(Prefix::parse("s3://tables/a%2Fb/").is_none());
    }
    #[test]
    fn schemes_userinfo_ports_and_case_are_checked() {
        let s3 = Prefix::parse("s3://tables/").unwrap();
        let r2 = Prefix::parse("r2://tables/").unwrap();
        assert_eq!(s3.key("s3://tables/x").unwrap(), "x");
        assert_eq!(r2.key("r2://tables/x").unwrap(), "x");
        // The same bucket under the other scheme is another store.
        assert_eq!(s3.key("r2://tables/x"), Err(LocationError::CrossStore));
        assert_eq!(r2.key("s3://tables/x"), Err(LocationError::CrossStore));
        for location in [
            "s3://user@tables/x",
            "s3://user:secret@tables/x",
            "s3://tables:443/x",
            "s3://TABLES/x",
        ] {
            assert_eq!(
                s3.key(location),
                Err(LocationError::CrossStore),
                "{location}"
            );
        }
        // Locations are the leaf's canonical URLs: a non-canonical upper-case scheme, a relative
        // path or another scheme is refused before resolution.
        for location in [
            "S3://tables/x",
            "x",
            "tables/x",
            "gs://tables/x",
            "file:///x",
        ] {
            assert!(
                matches!(s3.key(location), Err(LocationError::Invalid(_))),
                "{location}"
            );
        }
        for prefix in [
            "S3://tables/",
            "R2://tables/",
            "gs://tables/",
            "s3://user@tables/",
            "s3://user:pw@tables/",
            "s3://tables:443/",
            "s3://tab%6Ces/",
            "s3://tables",
            "s3://tables/t",
            "s3://tables//",
        ] {
            assert!(Prefix::parse(prefix).is_none(), "{prefix}");
        }
    }
    #[test]
    fn location_errors_keep_their_kind_in_the_message() {
        let s3 = Prefix::parse("s3://tables/t/").unwrap();
        assert_eq!(s3.key("s3://other/t/x"), Err(LocationError::CrossStore));
        assert_eq!(s3.key("s3://tables/u/x"), Err(LocationError::OutsideRoot));
        let message = s3.key("s3://tables/t/%zz").unwrap_err().to_string();
        assert!(message.contains("invalid percent escape"), "{message}");
    }
    #[test]
    fn retry_and_header_statuses() {
        assert!(retry_later("busy"));
        assert!(retry_later("lease_expired"));
        for code in ["secret_not_configured", "invalid_config", "unauthorized"] {
            assert!(!retry_later(code), "{code}");
        }
        assert_eq!(unreadable_header(SECRET_HEADER), (401, "unauthorized"));
        assert_eq!(
            unreadable_header("X-Leaf-Shared-Secret"),
            (401, "unauthorized")
        );
        assert_eq!(
            unreadable_header("content-length"),
            (400, "invalid_task_json")
        );
    }
}
