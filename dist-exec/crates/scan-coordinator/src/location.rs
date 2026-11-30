//! Table-root containment, checked exactly as Milestone 1 leaves check it.
//!
//! Every data file and every deletion vector a task names must be an object strictly below the
//! table root. The decision is made on the canonical form: the URL path percent-decoded exactly
//! once (the object key), compared segment by segment with the decoded root path. Scheme is
//! compared case-insensitively and the authority exactly as written (no default-port or case
//! normalisation). Dot segments, empty segments, backslashes, NULs, queries and fragments are
//! rejected rather than normalised away, so no spelling of `..` can leave the root, and a table
//! that a leaf would refuse fails at plan time instead of at execution.

/// Why a location was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Another scheme or authority: a different object store.
    OtherStore(String),
    /// Same store, but not strictly below the root or not canonical.
    OutsideRoot(String),
}

/// True when `s` starts with an RFC 3986 scheme followed by `://`.
fn has_scheme(s: &str) -> bool {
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

/// `(scheme, authority, path)` of `scheme://authority/path`; the path keeps its encoding.
fn split(s: &str) -> Result<(&str, &str, &str), String> {
    if !has_scheme(s) {
        return Err(format!("{s:?} is not an absolute URL"));
    }
    if s.contains(['?', '#']) {
        return Err(format!("{s:?} has a query or fragment"));
    }
    let i = s.find("://").expect("checked by has_scheme");
    let rest = &s[i + 3..];
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    Ok((&s[..i], authority, path))
}

/// Strict single percent-decoding: every `%` starts a two-hex-digit escape; the result is UTF-8.
fn percent_decode(s: &str) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let byte = bytes
                .get(i + 1..i + 3)
                .and_then(|h| std::str::from_utf8(h).ok())
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(|| format!("invalid percent-escape in {s:?}"))?;
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| format!("{s:?} does not decode to UTF-8"))
}

fn check_segments(rel: &str, what: &str) -> Result<(), String> {
    for segment in rel.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." || segment.contains(['\\', '\0'])
        {
            return Err(format!("{what} has an empty, dot or invalid path segment"));
        }
    }
    Ok(())
}

/// A validated table root.
#[derive(Debug, Clone)]
pub(crate) struct TableRoot {
    /// The root URI without trailing slashes, for joining relative paths.
    base: String,
    scheme: String,
    authority: String,
    /// The decoded root path, ending in `/`.
    decoded_path: String,
}

impl TableRoot {
    pub(crate) fn parse(root_uri: &str) -> Result<Self, String> {
        let (scheme, authority, path) = split(root_uri)?;
        let decoded = percent_decode(path)?;
        let trimmed = decoded.trim_matches('/');
        if !trimmed.is_empty() {
            check_segments(trimmed, "table root")?;
        }
        Ok(Self {
            base: root_uri.trim_end_matches('/').to_string(),
            scheme: scheme.to_ascii_lowercase(),
            authority: authority.to_string(),
            decoded_path: if trimmed.is_empty() {
                "/".to_string()
            } else {
                format!("/{trimmed}/")
            },
        })
    }

    /// Checks a Delta path (an absolute URL, or a path relative to the root) and returns the
    /// location it names, keeping its percent-encoding.
    pub(crate) fn check(&self, path: &str) -> Result<String, Refusal> {
        let location = if has_scheme(path) {
            path.to_string()
        } else if path.is_empty() || path.starts_with('/') {
            return Err(Refusal::OutsideRoot(format!(
                "invalid relative path {path:?}"
            )));
        } else {
            format!("{}/{path}", self.base)
        };
        self.contains(&location)?;
        Ok(location)
    }

    /// Strict containment of an absolute location.
    pub(crate) fn contains(&self, location: &str) -> Result<(), Refusal> {
        let (scheme, authority, path) = split(location).map_err(Refusal::OutsideRoot)?;
        if !scheme.eq_ignore_ascii_case(&self.scheme) || authority != self.authority {
            return Err(Refusal::OtherStore(
                "scheme or authority differs from the table root".to_string(),
            ));
        }
        let decoded = percent_decode(path).map_err(Refusal::OutsideRoot)?;
        let rel = decoded
            .strip_prefix(&self.decoded_path)
            .ok_or_else(|| Refusal::OutsideRoot("not below the table root".to_string()))?;
        check_segments(rel, "path below the table root").map_err(Refusal::OutsideRoot)
    }
}

impl TableRoot {
    /// Checks a `'u'` deletion vector, `<random prefix><20-char z85 UUID>`, whose file is
    /// `<prefix>/deletion_vector_<uuid>.bin` below the root (no prefix: directly below it).
    ///
    /// The protocol does not restrict the prefix to alphanumerics (`a_b` is valid), so any
    /// prefix is accepted that forms a safe relative path: not a URL, no `:` in its first
    /// decoded segment (it would read as a scheme), and, after the same single strict
    /// percent-decode, no dot or empty segments, `\`, NUL, `?` or `#`, with the derived location
    /// strictly below the root. The UUID part never enters the path (the file name uses the
    /// decoded UUID), so a fixed file name stands in for it.
    pub(crate) fn check_uuid_dv(&self, path_or_inline_dv: &str) -> Result<(), Refusal> {
        const Z85_UUID_LEN: usize = 20;
        const FILE: &str = "deletion_vector_00000000-0000-0000-0000-000000000000.bin";
        let split = path_or_inline_dv
            .len()
            .checked_sub(Z85_UUID_LEN)
            .filter(|&i| path_or_inline_dv.is_char_boundary(i))
            .ok_or_else(|| Refusal::OutsideRoot("'u' deletion vector path is too short".into()))?;
        let prefix = &path_or_inline_dv[..split];
        if prefix.is_empty() {
            return self.check(FILE).map(|_| ());
        }
        let refuse = |why: &str| {
            Refusal::OutsideRoot(format!("'u' deletion vector prefix {prefix:?} {why}"))
        };
        if has_scheme(prefix) {
            return Err(refuse("is a URL"));
        }
        let first = prefix.split('/').next().unwrap_or_default();
        if percent_decode(first)
            .map_err(Refusal::OutsideRoot)?
            .contains(':')
        {
            return Err(refuse("has a scheme-like first segment"));
        }
        self.check(&format!("{prefix}/{FILE}"))
            .map(|_| ())
            .map_err(|refusal| match refusal {
                Refusal::OutsideRoot(why) | Refusal::OtherStore(why) => refuse(&why),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root() -> TableRoot {
        TableRoot::parse("s3://bucket/tables/t1/").unwrap()
    }

    #[test]
    fn accepts_relative_and_absolute_paths_strictly_below_the_root() {
        let r = root();
        assert_eq!(
            r.check("a.parquet").unwrap(),
            "s3://bucket/tables/t1/a.parquet"
        );
        assert_eq!(
            r.check("letter=a%253Ab/p.parquet").unwrap(),
            "s3://bucket/tables/t1/letter=a%253Ab/p.parquet"
        );
        for ok in [
            "s3://bucket/tables/t1/letter=a%253Ab/p.parquet",
            "S3://bucket/tables/t1/x",
        ] {
            assert_eq!(r.check(ok).unwrap(), ok);
        }
        let encoded_root = TableRoot::parse("file:///data/my%20table").unwrap();
        assert_eq!(
            encoded_root.check("x").unwrap(),
            "file:///data/my%20table/x"
        );
        assert!(encoded_root.check("file:///data/my table/x").is_ok());
    }

    #[test]
    fn refuses_other_stores() {
        let r = root();
        for other in [
            "s3://other/tables/t1/x",
            "gs://bucket/tables/t1/x",
            // Userinfo, an explicit port and host case all change the authority.
            "s3://user@bucket/tables/t1/x",
            "s3://user:secret@bucket/tables/t1/x",
            "s3://bucket:443/tables/t1/x",
            "s3://BUCKET/tables/t1/x",
        ] {
            assert!(
                matches!(r.check(other), Err(Refusal::OtherStore(_))),
                "{other}"
            );
        }
        let http = TableRoot::parse("http://host/t/").unwrap();
        // Default ports are not normalised away: the authority must match as written.
        assert!(matches!(
            http.check("http://host:80/t/x"),
            Err(Refusal::OtherStore(_))
        ));
    }

    #[test]
    fn refuses_paths_outside_the_root_or_not_canonical() {
        let r = root();
        for bad in [
            "",
            "/abs",
            "../x",
            // `..` is refused, never normalised, even when it would land back inside the root.
            "a/../x",
            "a/../../x",
            "a/./b",
            "./a",
            "a//b",
            "a/",
            "%2e%2e/x",
            "%2E%2E/x",
            "a%2F..%2F..%2Fx",
            "x%5C..%5Cy",
            "x\\y",
            "x%00y",
            "x?y",
            "x#y",
            "%zz",
            "%ff",
            "s3://bucket/tables/t10/x",
            "s3://bucket/tables/t1",
            "s3://bucket/tables/t1/",
            "s3://bucket/tables/t1/%2e%2e/t2/x",
            "s3://bucket/tables/t1/a/../b",
            "s3://bucket/tables/t2/x",
        ] {
            assert!(
                matches!(r.check(bad), Err(Refusal::OutsideRoot(_))),
                "{bad}: {:?}",
                r.check(bad)
            );
        }
        assert!(TableRoot::parse("relative/root").is_err());
        assert!(TableRoot::parse("s3://b/t/../u").is_err());
        assert!(TableRoot::parse("s3://b/t?x").is_err());
    }

    #[test]
    fn uuid_dv_prefixes_must_form_safe_relative_paths() {
        const UUID: &str = "vBn[lx{q8@P<9BNH/isA";
        let r = root();
        for ok in ["", "ab", "a_b", "a-b.c", "a/b", "a%20b", "a/x:y"] {
            assert!(r.check_uuid_dv(&format!("{ok}{UUID}")).is_ok(), "{ok:?}");
        }
        // The kernel's reference descriptors.
        assert!(r.check_uuid_dv("ab^-aqEH.-t@S}K{vb[*k^").is_ok());
        for bad in [
            "..",
            "../",
            "a/..",
            ".",
            "./a",
            "%2e%2e",
            "%2E%2E/a",
            "a%2F..",
            "s3:",
            "s3:x",
            "s3%3A",
            "x%3Ay",
            "s3://other/",
            "file:///x",
            "/",
            "/a",
            "a/",
            "a//b",
            "a\\b",
            "a%5Cb",
            "a%00b",
            "a?b",
            "a#b",
            "%zz",
        ] {
            assert!(
                matches!(
                    r.check_uuid_dv(&format!("{bad}{UUID}")),
                    Err(Refusal::OutsideRoot(_))
                ),
                "{bad:?}"
            );
        }
        assert!(r.check_uuid_dv("short").is_err());
    }
}
