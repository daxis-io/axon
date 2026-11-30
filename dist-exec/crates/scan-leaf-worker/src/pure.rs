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
        assert!(within_limit(5, 5));
        assert!(!within_limit(6, 5));
        assert_eq!(clamp(10, 5), 5);
        assert_eq!(clamp(3, 5), 3);
        let gate = Gate::default();
        let permit = gate.acquire(1).unwrap();
        assert!(gate.acquire(1).is_none());
        drop(permit);
        assert!(gate.acquire(1).is_some());
    }
}

use std::cell::Cell;

pub fn key(prefix: &str, location: &str) -> Option<String> {
    if !(prefix.starts_with("s3://") || prefix.starts_with("r2://")) || !prefix.ends_with('/') {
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
    if decoded.split('/').any(|p| p == "." || p == "..") || decoded.contains(['\\', '\0']) {
        return None;
    }
    Some(decoded)
}

pub fn secret_eq(expected: &[u8], actual: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    expected.ct_eq(actual).into()
}
pub fn within_limit(size: usize, max: usize) -> bool {
    size <= max
}
pub fn clamp(requested: u64, ceiling: u64) -> u64 {
    requested.min(ceiling)
}
#[derive(Default)]
pub struct Gate(Cell<usize>);
pub struct Permit<'a>(&'a Gate);
impl Gate {
    pub fn acquire(&self, max: usize) -> Option<Permit<'_>> {
        let n = self.0.get();
        if n >= max {
            return None;
        }
        self.0.set(n + 1);
        Some(Permit(self))
    }
}
impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.0 .0.set(self.0 .0.get() - 1);
    }
}
