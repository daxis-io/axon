//! Table-root and Delta file location rules shared by coordinators and leaves.
//!
//! Paths are decoded exactly once. Returned URLs use canonical percent encoding, and object keys
//! contain the decoded full path without the leading slash (including the table-root segments).
//! Absolute files and `p` deletion vectors outside the table root are valid in Delta (for example,
//! shallow clones) but unsupported in M1. Root folders containing `?` or `#` are also unsupported.
use crate::{DeletionVectorDescriptorV1, DvStorageTypeV1};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LocationError {
    #[error("invalid location: {0}")]
    Invalid(String),
    #[error("location uses a different scheme or authority")]
    CrossStore,
    #[error("location is not strictly below the table root")]
    OutsideRoot,
}

/// A canonical absolute URL and its once-decoded object-store key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedLocation {
    pub url: String,
    pub object_key: String,
}

/// A table root validated before any path normalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRoot {
    scheme: String,
    authority: String,
    segments: Vec<String>,
}

fn invalid(message: &str) -> LocationError {
    LocationError::Invalid(message.into())
}

fn scheme_prefix(input: &str) -> Option<(&str, &str)> {
    let first = input.split('/').next().unwrap_or("");
    let colon = first.find(':')?;
    let scheme = &first[..colon];
    if !scheme
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphabetic)
        || !scheme
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'-' | b'.'))
    {
        return None;
    }
    Some((scheme, &input[colon + 1..]))
}

fn split_url(url: &str) -> Result<(&str, &str, &str), LocationError> {
    let (scheme, rest) = scheme_prefix(url).ok_or_else(|| invalid("expected an absolute URL"))?;
    let (authority, path) = if let Some(rest) = rest.strip_prefix("//") {
        rest.split_at(rest.find('/').unwrap_or(rest.len()))
    } else if scheme.eq_ignore_ascii_case("file") && rest.starts_with('/') {
        ("", rest)
    } else {
        return Err(invalid("URL requires an authority"));
    };
    if (authority.is_empty() && !scheme.eq_ignore_ascii_case("file"))
        || authority
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '?' | '#' | '\\'))
    {
        return Err(invalid("invalid URL authority"));
    }
    let authority =
        if scheme.eq_ignore_ascii_case("file") && authority.eq_ignore_ascii_case("localhost") {
            ""
        } else {
            authority
        };
    Ok((scheme, authority, path))
}

fn decode_segment(segment: &str) -> Result<String, LocationError> {
    let bytes = segment.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = |b: u8| -> Option<u8> {
                match b {
                    b'0'..=b'9' => Some(b - b'0'),
                    b'a'..=b'f' => Some(b - b'a' + 10),
                    b'A'..=b'F' => Some(b - b'A' + 10),
                    _ => None,
                }
            };
            let (Some(a), Some(b)) = (
                bytes.get(i + 1).and_then(|b| hex(*b)),
                bytes.get(i + 2).and_then(|b| hex(*b)),
            ) else {
                return Err(invalid("invalid percent escape"));
            };
            decoded.push(a * 16 + b);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8(decoded).map_err(|_| invalid("path is not UTF-8"))?;
    validate_segment(&decoded)?;
    Ok(decoded)
}

/// Checks one **decoded** path segment against the rules every location segment obeys: not
/// empty, not `.` or `..`, and no `/`, `\`, `?`, `#`, C0 control or DEL. Object-key builders
/// (contract version 3) apply it to raw identifiers before encoding them with
/// [`encode_segment`].
pub fn validate_segment(decoded: &str) -> Result<(), LocationError> {
    if decoded.is_empty()
        || decoded == "."
        || decoded == ".."
        || decoded.contains(['/', '\\', '?', '#'])
        || decoded.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return Err(invalid("empty, dot, or forbidden path segment"));
    }
    Ok(())
}

fn segments(path: &str) -> Result<Vec<String>, LocationError> {
    path.split('/').map(decode_segment).collect()
}

/// Percent-encodes one decoded segment with the canonical RFC 3986 `pchar` set used for every
/// resolved URL: ASCII alphanumerics and `-._~!$&'()*+,;=:@` stay, every other byte is `%XX`.
pub fn encode_segment(segment: &str) -> String {
    use std::fmt::Write;
    let mut encoded = String::new();
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b':'
                    | b'@'
            )
        {
            encoded.push(char::from(b));
        } else {
            write!(encoded, "%{b:02X}").expect("writing to String cannot fail");
        }
    }
    encoded
}

impl TableRoot {
    /// Validate the root's original spelling, including at most one trailing slash.
    pub fn parse(root_uri: &str) -> Result<Self, LocationError> {
        let (scheme, authority, path) = split_url(root_uri)?;
        let body = path.strip_prefix('/').unwrap_or(path);
        let body = body.strip_suffix('/').unwrap_or(body);
        let parts = if body.is_empty() {
            if path.len() > 1 {
                return Err(invalid("multiple root slashes"));
            }
            Vec::new()
        } else {
            segments(body)?
        };
        Ok(Self {
            scheme: scheme.to_ascii_lowercase(),
            authority: authority.into(),
            segments: parts,
        })
    }

    /// The canonical root URL with one trailing slash (`scheme://authority/seg/.../`).
    pub fn url(&self) -> String {
        let mut url = format!("{}://{}/", self.scheme, self.authority);
        for segment in &self.segments {
            url.push_str(&encode_segment(segment));
            url.push('/');
        }
        url
    }

    /// The once-decoded object-key prefix of everything below this root: empty for a bucket
    /// root, otherwise the root's segments joined by `/` with a trailing `/`.
    pub fn object_prefix(&self) -> String {
        let mut prefix = String::new();
        for segment in &self.segments {
            prefix.push_str(segment);
            prefix.push('/');
        }
        prefix
    }

    /// True when `other` is this root or lies below it (same scheme and authority, and this
    /// root's segments are a prefix of `other`'s).
    pub fn contains_root(&self, other: &TableRoot) -> bool {
        self.scheme == other.scheme
            && self.authority == other.authority
            && other.segments.starts_with(&self.segments)
    }

    /// The physical store this root names. `s3://` and `r2://` with the same bucket are one
    /// store (an R2 bucket is reachable through both spellings); every other scheme is its own.
    fn physical_store(&self) -> (&str, &str) {
        let scheme = match self.scheme.as_str() {
            s if s.eq_ignore_ascii_case("r2") || s.eq_ignore_ascii_case("s3") => "s3",
            s => s,
        };
        (scheme, self.authority.as_str())
    }

    /// True when this root and `other` can name the same objects: they are in the same physical
    /// store ([`Self::physical_store`]) and one root's decoded segments are a prefix of the
    /// other's. Use this, not [`Self::contains_root`], to keep two roots apart.
    pub fn physically_overlaps(&self, other: &TableRoot) -> bool {
        self.physical_store() == other.physical_store()
            && (other.segments.starts_with(&self.segments)
                || self.segments.starts_with(&other.segments))
    }

    /// The decoded segments of `other` below this root, when `other` is this root or lies below
    /// it ([`Self::contains_root`]); empty when they are the same root.
    pub fn relative_segments<'a>(&self, other: &'a TableRoot) -> Option<&'a [String]> {
        self.contains_root(other)
            .then(|| &other.segments[self.segments.len()..])
    }

    /// Resolve a relative encoded path or an absolute URL strictly below this root.
    pub fn resolve_file(&self, path: &str) -> Result<ResolvedLocation, LocationError> {
        // A path with "://" but no valid scheme (`1x://a`, `a/b://c`) holds an empty segment, so
        // the relative branch rejects it.
        let parts = if scheme_prefix(path).is_some() {
            let (scheme, authority, path) = split_url(path)?;
            if !scheme.eq_ignore_ascii_case(&self.scheme) || authority != self.authority {
                return Err(LocationError::CrossStore);
            }
            let body = path.strip_prefix('/').unwrap_or(path);
            let parts = segments(body)?;
            if parts.len() <= self.segments.len() || !parts.starts_with(&self.segments) {
                return Err(LocationError::OutsideRoot);
            }
            parts
        } else {
            if path.starts_with('/') {
                return Err(invalid("relative path starts with slash"));
            }
            let mut parts = self.segments.clone();
            parts.extend(segments(path)?);
            parts
        };
        let object_key = parts.join("/");
        let encoded = parts
            .iter()
            .map(|s| encode_segment(s))
            .collect::<Vec<_>>()
            .join("/");
        Ok(ResolvedLocation {
            url: format!("{}://{}/{}", self.scheme, self.authority, encoded),
            object_key,
        })
    }

    /// Resolve an external deletion vector; inline vectors have no location.
    pub fn resolve_deletion_vector(
        &self,
        dv: &DeletionVectorDescriptorV1,
    ) -> Result<Option<ResolvedLocation>, LocationError> {
        match dv.storage_type {
            DvStorageTypeV1::Inline => Ok(None),
            DvStorageTypeV1::AbsolutePath => {
                if scheme_prefix(&dv.path_or_inline_dv).is_none() {
                    return Err(invalid("absolute deletion vector requires a URL"));
                }
                self.resolve_file(&dv.path_or_inline_dv).map(Some)
            }
            DvStorageTypeV1::Uuid => {
                let text = &dv.path_or_inline_dv;
                let split = text
                    .len()
                    .checked_sub(20)
                    .ok_or_else(|| invalid("UUID Z85 suffix is too short"))?;
                let (prefix, encoded) = (
                    text.get(..split)
                        .ok_or_else(|| invalid("invalid UUID boundary"))?,
                    text.get(split..)
                        .ok_or_else(|| invalid("invalid UUID boundary"))?,
                );
                if !prefix.is_empty() {
                    for part in segments(prefix)? {
                        if part.contains(':') {
                            return Err(invalid("colon in deletion vector prefix"));
                        }
                    }
                }
                const ALPHABET: &[u8; 85] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
                let mut uuid = [0u8; 16];
                for (i, chunk) in encoded.as_bytes().chunks_exact(5).enumerate() {
                    let mut n = 0u64;
                    for c in chunk {
                        let digit = ALPHABET
                            .iter()
                            .position(|v| v == c)
                            .ok_or_else(|| invalid("invalid Z85 character"))?;
                        n = n * 85 + digit as u64;
                    }
                    let n = u32::try_from(n).map_err(|_| invalid("Z85 group overflow"))?;
                    uuid[i * 4..i * 4 + 4].copy_from_slice(&n.to_be_bytes());
                }
                let hex = uuid.iter().map(|b| format!("{b:02x}")).collect::<String>();
                let file = format!(
                    "deletion_vector_{}-{}-{}-{}-{}.bin",
                    &hex[..8],
                    &hex[8..12],
                    &hex[12..16],
                    &hex[16..20],
                    &hex[20..]
                );
                let path = if prefix.is_empty() {
                    file
                } else {
                    format!("{prefix}/{file}")
                };
                self.resolve_file(&path).map(Some)
            }
        }
    }
}
