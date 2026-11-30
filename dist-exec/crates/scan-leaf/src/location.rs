//! Object locations and table-root containment.
//!
//! Every location the leaf reads (data files, `'u'` and `'p'` deletion vectors) must name an
//! object strictly below the table root. Containment is decided on the canonical form: the URL
//! path percent-decoded exactly once (the object key, as object stores decode it), compared
//! segment by segment against the decoded root path. Dot segments, empty segments, backslashes,
//! NULs, queries and fragments are rejected rather than normalised away, so no encoding of
//! `..` (raw, `%2e%2e`, `%2F..%2F`) can escape the root.
use crate::error::{LeafError, Result};

/// True when `s` starts with an RFC 3986 scheme followed by `://`.
pub(crate) fn has_scheme(s: &str) -> bool {
    match s.find("://") {
        Some(i) if i > 0 => {
            let scheme = &s[..i];
            scheme.starts_with(|c: char| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        }
        _ => false,
    }
}

/// `scheme://authority/path` split into parts; `path` keeps its percent-encoding.
struct Uri<'a> {
    scheme: &'a str,
    authority: &'a str,
    path: &'a str,
}

fn parse_uri(s: &str) -> std::result::Result<Uri<'_>, String> {
    if !has_scheme(s) {
        return Err(format!("{s:?} is not an absolute URL"));
    }
    if s.contains(['?', '#']) {
        return Err(format!("{s:?} has a query or fragment"));
    }
    let i = s.find("://").expect("checked by has_scheme");
    let rest = &s[i + 3..];
    let (authority, path) = match rest.find('/') {
        Some(j) => (&rest[..j], &rest[j..]),
        None => (rest, ""),
    };
    Ok(Uri {
        scheme: &s[..i],
        authority,
        path,
    })
}

/// Strict single percent-decoding: every `%` must be followed by exactly two ASCII hex digits
/// (`0-9`, `a-f`, `A-F`; no sign, no shorter escape) and the result must be UTF-8.
pub(crate) fn percent_decode(s: &str) -> std::result::Result<String, String> {
    fn hex(b: Option<&u8>) -> Option<u8> {
        match b? {
            d @ b'0'..=b'9' => Some(d - b'0'),
            d @ b'a'..=b'f' => Some(d - b'a' + 10),
            d @ b'A'..=b'F' => Some(d - b'A' + 10),
            _ => None,
        }
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let (Some(hi), Some(lo)) = (hex(bytes.get(i + 1)), hex(bytes.get(i + 2))) else {
                return Err(format!("invalid percent-escape in {s:?}"));
            };
            out.push(hi * 16 + lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| format!("{s:?} does not decode to UTF-8"))
}

fn check_segments(rel: &str, what: &str) -> std::result::Result<(), String> {
    for seg in rel.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." || seg.contains(['\\', '\0']) {
            return Err(format!("{what} has an empty, dot or invalid path segment"));
        }
    }
    Ok(())
}

/// A validated table root.
#[derive(Debug, Clone)]
pub(crate) struct TableRoot {
    /// `scheme://authority/encoded/root/path/`, always ending in exactly one `/`, used to join
    /// relative paths. A bare root keeps its root slash: `file:///`, `s3://bucket/`.
    base: String,
    scheme: String,
    authority: String,
    /// The decoded root path, ending in `/`.
    decoded_path: String,
}

impl TableRoot {
    /// Validates and normalises a table root. The encoded and decoded forms must describe the
    /// same segment structure, so a root:
    ///
    /// - is `scheme://authority` optionally followed by `/segment/...`, and may end with at most
    ///   one `/` (`s3://bucket`, `s3://bucket/`, `file:///`, `file:///data/t/`);
    /// - has no empty segment (`s3://bucket//`, `file:///data/t//`, `s3://b//t` are rejected);
    /// - has no segment whose strict single decoding is empty, `.`, `..`, or contains `/`, `\`
    ///   or NUL. That rules out an encoded slash (`%2F`, `%2f`), which would change the segment
    ///   structure after decoding.
    ///
    /// The normalised base is `scheme://authority/` plus the encoded segments, each followed by
    /// `/`. It always ends in exactly one `/`, and a bare root keeps its root slash.
    pub(crate) fn parse(root_uri: &str) -> Result<Self> {
        let invalid = |m: String| LeafError::invalid(format!("table root_uri {root_uri:?}: {m}"));
        let uri = parse_uri(root_uri).map_err(invalid)?;
        let mut encoded_segments: Vec<&str> = Vec::new();
        let mut decoded_segments: Vec<String> = Vec::new();
        if !uri.path.is_empty() && uri.path != "/" {
            let body = uri.path.strip_prefix('/').unwrap_or(uri.path);
            let body = body.strip_suffix('/').unwrap_or(body);
            for seg in body.split('/') {
                let decoded = percent_decode(seg).map_err(invalid)?;
                if seg.is_empty()
                    || decoded.is_empty()
                    || decoded == "."
                    || decoded == ".."
                    || decoded.contains(['/', '\\', '\0'])
                {
                    return Err(invalid(format!(
                        "segment {seg:?} is empty, a dot segment, or decodes to a separator"
                    )));
                }
                encoded_segments.push(seg);
                decoded_segments.push(decoded);
            }
        }
        let join = |segs: &[&str]| segs.iter().map(|s| format!("{s}/")).collect::<String>();
        let decoded_refs: Vec<&str> = decoded_segments.iter().map(String::as_str).collect();
        Ok(Self {
            base: format!(
                "{}://{}/{}",
                uri.scheme,
                uri.authority,
                join(&encoded_segments)
            ),
            scheme: uri.scheme.to_ascii_lowercase(),
            authority: uri.authority.to_string(),
            decoded_path: format!("/{}", join(&decoded_refs)),
        })
    }

    /// Resolves a Delta path — an absolute URL inside the root, or a path relative to it — to the
    /// location handed to `RangeReader::get_range`, keeping the path's percent-encoding.
    pub(crate) fn resolve(&self, path: &str) -> Result<String> {
        let location = if has_scheme(path) {
            path.to_string()
        } else {
            if path.is_empty() || path.starts_with('/') {
                return Err(LeafError::invalid(format!(
                    "invalid relative path {path:?}"
                )));
            }
            format!("{}{path}", self.base)
        };
        self.check_contained(&location)
            .map_err(|m| LeafError::invalid(format!("{path:?}: {m}")))?;
        Ok(location)
    }

    fn check_contained(&self, location: &str) -> std::result::Result<(), String> {
        let uri = parse_uri(location)?;
        if !uri.scheme.eq_ignore_ascii_case(&self.scheme) || uri.authority != self.authority {
            return Err("outside the table's store (scheme or authority differs)".into());
        }
        let decoded = percent_decode(uri.path)?;
        let rel = decoded
            .strip_prefix(&self.decoded_path)
            .ok_or_else(|| "outside the table root".to_string())?;
        check_segments(rel, "path below the table root")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root() -> TableRoot {
        TableRoot::parse("s3://bucket/tables/t1/").unwrap()
    }

    #[test]
    fn resolves_relative_and_absolute_paths_inside_the_root() {
        let r = root();
        assert_eq!(
            r.resolve("a.parquet").unwrap(),
            "s3://bucket/tables/t1/a.parquet"
        );
        assert_eq!(
            r.resolve("letter=a%253Ab/p.parquet").unwrap(),
            "s3://bucket/tables/t1/letter=a%253Ab/p.parquet"
        );
        // Absolute URLs inside the root are used as given (no double prefixing).
        assert_eq!(
            r.resolve("s3://bucket/tables/t1/letter=a%253Ab/p.parquet")
                .unwrap(),
            "s3://bucket/tables/t1/letter=a%253Ab/p.parquet"
        );
        assert_eq!(
            r.resolve("S3://bucket/tables/t1/x").unwrap(),
            "S3://bucket/tables/t1/x"
        );
        // A root without a trailing slash behaves the same; so does an encoded root.
        let r2 = TableRoot::parse("file:///data/my%20table").unwrap();
        assert_eq!(r2.resolve("x").unwrap(), "file:///data/my%20table/x");
        assert!(r2.resolve("file:///data/my table/x").is_ok());
    }

    #[test]
    fn rejects_everything_outside_the_root() {
        let r = root();
        for bad in [
            "",
            "/abs",
            "../x",
            "a/../../x",
            "a/./b",
            "a//b",
            "%2e%2e/x",
            "a%2F..%2F..%2Fx",
            "x%5C..%5Cy",
            "x?y",
            "x#y",
            "%zz",
            "%ff",
            "s3://other/tables/t1/x",
            "gs://bucket/tables/t1/x",
            "s3://bucket/tables/t10/x",
            "s3://bucket/tables/t1",
            "s3://bucket/tables/t1/",
            "s3://bucket/tables/t1/%2e%2e/t2/x",
            "s3://user@bucket/tables/t1/x",
        ] {
            let e = r.resolve(bad).unwrap_err();
            assert_eq!(
                e.kind,
                axon_scan_task::LeafErrorKindV1::InvalidTask,
                "{bad}"
            );
        }
        assert!(TableRoot::parse("relative/root").is_err());
        assert!(TableRoot::parse("s3://b/t/../u").is_err());
    }

    #[test]
    fn percent_decoding_is_strict_and_single() {
        assert_eq!(percent_decode("a%253Ab").unwrap(), "a%3Ab");
        assert_eq!(percent_decode("%41%7e%7E").unwrap(), "A~~");
        for bad in [
            "%+2", "%-2", "%2", "%", "%zz", "%%", "%%41", "% 2", "%c3%28",
        ] {
            assert!(percent_decode(bad).is_err(), "{bad}");
        }
        let r = root();
        for bad in ["a%+2b", "a%2", "a%zz", "a%%"] {
            assert!(r.resolve(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn bare_roots_keep_their_root_slash() {
        for root_uri in ["file:///", "file://"] {
            let r = TableRoot::parse(root_uri).unwrap();
            assert_eq!(r.base, "file:///");
            assert_eq!(r.resolve("x").unwrap(), "file:///x");
            assert_eq!(r.resolve("a/b.parquet").unwrap(), "file:///a/b.parquet");
            assert_eq!(r.resolve("file:///x").unwrap(), "file:///x");
            assert_eq!(r.resolve("file:///a/b").unwrap(), "file:///a/b");
            for bad in [
                "file:///",
                "file:////x",
                "file://host/x",
                "s3://b/x",
                "../x",
            ] {
                assert!(r.resolve(bad).is_err(), "{root_uri} {bad}");
            }
        }
        for root_uri in ["s3://bucket/", "s3://bucket"] {
            let r = TableRoot::parse(root_uri).unwrap();
            assert_eq!(r.base, "s3://bucket/");
            assert_eq!(r.resolve("x").unwrap(), "s3://bucket/x");
            assert_eq!(r.resolve("t/p.parquet").unwrap(), "s3://bucket/t/p.parquet");
            assert_eq!(r.resolve("s3://bucket/x").unwrap(), "s3://bucket/x");
            for bad in [
                "s3://bucket",
                "s3://bucket/",
                "s3://bucket2/x",
                "s3://bucket//x",
            ] {
                assert!(r.resolve(bad).is_err(), "{root_uri} {bad}");
            }
        }
        for (root_uri, base) in [
            ("file:///data/t/", "file:///data/t/"),
            ("file:///data/t", "file:///data/t/"),
            ("s3://b/my%20table", "s3://b/my%20table/"),
        ] {
            let r = TableRoot::parse(root_uri).unwrap();
            assert_eq!(r.base, base, "{root_uri}");
            assert_eq!(r.resolve("x").unwrap(), format!("{base}x"));
        }
    }

    #[test]
    fn roots_with_empty_or_encoded_separator_segments_are_rejected() {
        for bad in [
            "s3://bucket//",
            "s3://bucket///",
            "file:///data/t//",
            "file:///data/t///",
            "s3://b//t",
            "file:////x",
            "s3://bucket/t%2F",
            "s3://bucket/t%2f",
            "s3://b/a%2Fb",
            "s3://b/a%5Cb",
            "s3://b/a%00b",
            "s3://b/%2e%2e",
            "s3://b/t/./u",
            "s3://b/t/%zz",
            "s3://b/t/%+2",
        ] {
            let e = TableRoot::parse(bad).unwrap_err();
            assert_eq!(
                e.kind,
                axon_scan_task::LeafErrorKindV1::InvalidTask,
                "{bad}"
            );
        }
    }
}
