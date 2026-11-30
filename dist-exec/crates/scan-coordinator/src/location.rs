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

/// Strict single percent-decoding: every `%` is followed by exactly two ASCII hex digits
/// (`0-9`, `a-f`, `A-F`; no sign, no shorter escape); the result is UTF-8.
fn percent_decode(s: &str) -> Result<String, String> {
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
    /// `scheme://authority/encoded/root/path/`, always ending in exactly one `/`, for joining
    /// relative paths. A bare root keeps its root slash: `file:///`, `s3://bucket/`.
    base: String,
    scheme: String,
    authority: String,
    /// The decoded root path, ending in `/`.
    decoded_path: String,
}

impl TableRoot {
    /// A root is `scheme://authority`, optionally followed by `/` and non-empty segments, with at
    /// most one trailing `/`. Its encoded and decoded forms must have the same segments: no
    /// empty segment (`s3://bucket//`, `file:///data/t///`), no encoded `/` (`%2F`), and no dot
    /// or invalid segment after the single strict decode.
    pub(crate) fn parse(root_uri: &str) -> Result<Self, String> {
        let (scheme, authority, path) = split(root_uri)?;
        // `path` is empty or starts with `/`; `""` and `"/"` are the bare root.
        let body = path.strip_prefix('/').unwrap_or(path);
        let body = body.strip_suffix('/').unwrap_or(body);
        if body.is_empty() && path.len() > 1 {
            return Err(format!("table root {root_uri:?} has an empty path segment"));
        }
        let decoded = percent_decode(body)?;
        if !body.is_empty() {
            if body.to_ascii_lowercase().contains("%2f") {
                return Err(format!("table root {root_uri:?} has an encoded '/'"));
            }
            check_segments(&decoded, "table root")?;
        }
        let (base, decoded_path) = if body.is_empty() {
            (format!("{scheme}://{authority}/"), "/".to_string())
        } else {
            (
                format!("{scheme}://{authority}/{body}/"),
                format!("/{decoded}/"),
            )
        };
        Ok(Self {
            base,
            scheme: scheme.to_ascii_lowercase(),
            authority: authority.to_string(),
            decoded_path,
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
            format!("{}{path}", self.base)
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

const Z85_ALPHABET: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Z85 decoding of a `'u'` deletion vector's UUID: 5-character groups, each a big-endian `u32`.
fn z85_decode(text: &str) -> Result<Vec<u8>, String> {
    let mut table = [u8::MAX; 256];
    for (i, c) in Z85_ALPHABET.iter().enumerate() {
        table[usize::from(*c)] = i as u8;
    }
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(5) {
        return Err(format!("z85 length {} is not a multiple of 5", bytes.len()));
    }
    let mut out = Vec::with_capacity(bytes.len() / 5 * 4);
    for chunk in bytes.chunks_exact(5) {
        let mut value: u64 = 0;
        for c in chunk {
            let digit = table[usize::from(*c)];
            if digit == u8::MAX {
                return Err(format!("invalid z85 character {:?}", *c as char));
            }
            value = value * 85 + u64::from(digit);
        }
        let value = u32::try_from(value).map_err(|_| "z85 group overflows u32".to_string())?;
        out.extend_from_slice(&value.to_be_bytes());
    }
    Ok(out)
}

/// `<random prefix><20-char z85 UUID>` to `<prefix>/deletion_vector_<uuid>.bin` (no prefix: no
/// directory), as the protocol, the kernel and the leaf derive it. The protocol does not
/// restrict the prefix's characters, so any prefix is accepted that keeps the derived path a
/// plain relative reference: no `:` anywhere (a first segment with `:` parses as a scheme, e.g.
/// `s3:`), no leading `/`, and no `?`, `#`, `\` or NUL. `/` is allowed and makes nested
/// directories. Dot and empty segments, encoded or not (`..`, `%2e%2e`, `a//b`), and anything
/// outside the table root are refused afterwards by [`TableRoot::check`] on the derived path.
fn uuid_relative_path(encoded: &str) -> Result<String, String> {
    let bytes = encoded.as_bytes();
    if bytes.len() < 20 {
        return Err(format!(
            "'u' deletion vector path {encoded:?} is shorter than 20 characters"
        ));
    }
    let split = bytes.len() - 20;
    let prefix = std::str::from_utf8(&bytes[..split])
        .map_err(|_| "deletion vector path prefix is not UTF-8".to_string())?;
    if prefix.starts_with('/') || prefix.contains([':', '?', '#', '\\', '\0']) {
        return Err(format!(
            "'u' deletion vector prefix {prefix:?} is not a plain relative path"
        ));
    }
    let uuid_text = std::str::from_utf8(&bytes[split..])
        .map_err(|_| "deletion vector UUID is not UTF-8".to_string())?;
    let uuid = z85_decode(uuid_text)?;
    let hex: String = uuid.iter().map(|b| format!("{b:02x}")).collect();
    let uuid = format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    );
    Ok(if prefix.is_empty() {
        format!("deletion_vector_{uuid}.bin")
    } else {
        format!("{prefix}/deletion_vector_{uuid}.bin")
    })
}

impl TableRoot {
    /// Checks a `'u'` deletion vector exactly as leaves locate it: derive its relative path,
    /// then apply [`TableRoot::check`] to that path.
    pub(crate) fn check_uuid_dv(&self, path_or_inline_dv: &str) -> Result<(), Refusal> {
        let rel = uuid_relative_path(path_or_inline_dv).map_err(Refusal::OutsideRoot)?;
        self.check(&rel).map(|_| ())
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
        // Examples from delta_kernel's `DeletionVectorDescriptor::relative_path` docs.
        assert_eq!(
            uuid_relative_path("ab^-aqEH.-t@S}K{vb[*k^").unwrap(),
            "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
        );
        assert_eq!(
            uuid_relative_path(UUID).unwrap(),
            "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
        );
        let r = root();
        for ok in ["", "ab", "a_b", "ab/cd", "a.b", "a%2Fb", "a%20b", "x%3Ay"] {
            assert!(r.check_uuid_dv(&format!("{ok}{UUID}")).is_ok(), "{ok:?}");
        }
        for bad in [
            // Not a plain relative reference.
            "s3://other/",
            "s3:",
            "x:y",
            "a/x:y",
            "/",
            "/a",
            "a?b",
            "a#b",
            "a\\b",
            "a\0b",
            // Dot, empty or invalid segments once derived and decoded once.
            "..",
            "../",
            "a/..",
            ".",
            "./a",
            "%2e%2e",
            "%2E%2E/a",
            "a%2F..",
            "a/",
            "a//b",
            "a%5Cb",
            "a%00b",
            "%zz",
            "%+2",
            "a%2",
        ] {
            assert!(
                matches!(
                    r.check_uuid_dv(&format!("{bad}{UUID}")),
                    Err(Refusal::OutsideRoot(_))
                ),
                "{bad:?}"
            );
        }
        // Too short, or a UUID part that is not z85.
        for bad in ["short", "~~~~~~~~~~~~~~~~~~~~", "#####vBn[lx{q8@P<9BN"] {
            assert!(r.check_uuid_dv(bad).is_err(), "{bad:?}");
        }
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
            assert!(r.check(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn bare_roots_keep_their_root_slash() {
        for root_uri in ["file:///", "file://"] {
            let r = TableRoot::parse(root_uri).unwrap();
            assert_eq!(r.check("x").unwrap(), "file:///x");
            assert_eq!(r.check("a/b.parquet").unwrap(), "file:///a/b.parquet");
            assert_eq!(r.check("file:///x").unwrap(), "file:///x");
            assert_eq!(r.check("file:///a/b").unwrap(), "file:///a/b");
            for bad in [
                "file:///",
                "file:////x",
                "file://host/x",
                "s3://b/x",
                "../x",
            ] {
                assert!(r.check(bad).is_err(), "{root_uri} {bad}");
            }
        }
        for root_uri in ["s3://bucket/", "s3://bucket"] {
            let r = TableRoot::parse(root_uri).unwrap();
            assert_eq!(r.check("x").unwrap(), "s3://bucket/x");
            assert_eq!(r.check("t/p.parquet").unwrap(), "s3://bucket/t/p.parquet");
            assert_eq!(r.check("s3://bucket/x").unwrap(), "s3://bucket/x");
            for bad in [
                "s3://bucket",
                "s3://bucket/",
                "s3://bucket2/x",
                "s3://bucket//x",
            ] {
                assert!(r.check(bad).is_err(), "{root_uri} {bad}");
            }
        }
        for root_uri in ["file:///data/t/", "file:///data/t"] {
            let r = TableRoot::parse(root_uri).unwrap();
            assert_eq!(r.check("x").unwrap(), "file:///data/t/x");
        }
    }

    #[test]
    fn roots_have_the_same_segments_encoded_and_decoded() {
        for ok in [
            "s3://bucket",
            "s3://bucket/",
            "file:///",
            "file://",
            "file:///data/t/",
            "s3://b/t%20x/",
            "s3://b/a%252Fb/",
        ] {
            assert!(TableRoot::parse(ok).is_ok(), "{ok}");
        }
        let encoded = TableRoot::parse("s3://b/a%252Fb/").unwrap();
        assert_eq!(encoded.check("x").unwrap(), "s3://b/a%252Fb/x");
        for bad in [
            // More than one trailing slash, or empty segments.
            "s3://bucket//",
            "file:///data/t///",
            "file:///data/t//",
            "s3://b//t",
            "file:////x",
            "s3://b/t//u/",
            // An encoded '/' (or other segment change) after the single decode.
            "s3://bucket/t%2F",
            "s3://bucket/t%2f/u/",
            "s3://b/%2e%2e/",
            "s3://b/t/../u",
            "s3://b/t%5Cu/",
            "s3://b/t%00/",
            "s3://b/t%zz/",
            "s3://b/t?x",
            "relative/root",
        ] {
            assert!(TableRoot::parse(bad).is_err(), "{bad}");
        }
    }
}
