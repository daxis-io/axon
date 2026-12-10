//! The hosted-mode guard. Anything that would touch a hosted account (a non-loopback endpoint
//! or store, `--target cloudflare`, `--target aws-vm`) **refuses to run** unless every one of
//! these is present:
//!
//! 1. the explicit `--allow-hosted` flag;
//! 2. an explicit spend cap in USD (`--spend-cap-usd`, positive and finite; there is no default:
//!    [`APPROVED_SPEND_CAP_USD`], $50, is the figure approved for the first hosted phase and what
//!    the hosted configurations pass explicitly);
//! 3. a named stop owner (`--stop-owner`, free text: who may set and clear the STOP record; it
//!    is recorded in the coordinator's metrics and the scorecard);
//! 4. the account id, read from the environment (`CLOUDFLARE_ACCOUNT_ID` or `AWS_ACCOUNT_ID`),
//!    never from a flag or a file;
//! 5. a bucket allowlist (`--bucket-allowlist a,b`) that covers every bucket the run would use.
//!
//! A refusal lists every missing guard at once. Account ids and secrets are only ever shown
//! masked ([`mask`]).
use serde::Serialize;

/// The spend cap approved for the first hosted phase. Nothing applies it silently: every hosted
/// command requires `--spend-cap-usd` explicitly.
pub const APPROVED_SPEND_CAP_USD: f64 = 50.0;

/// Which hosted account a run would use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HostedTarget {
    Cloudflare,
    AwsVm,
}

impl HostedTarget {
    /// The environment variable holding the account id.
    pub fn account_env(&self) -> &'static str {
        match self {
            HostedTarget::Cloudflare => "CLOUDFLARE_ACCOUNT_ID",
            HostedTarget::AwsVm => "AWS_ACCOUNT_ID",
        }
    }

    fn account_id_ok(&self, id: &str) -> bool {
        match self {
            HostedTarget::Cloudflare => id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()),
            HostedTarget::AwsVm => id.len() == 12 && id.bytes().all(|b| b.is_ascii_digit()),
        }
    }
}

/// What the operator supplied.
#[derive(Debug, Clone, Default)]
pub struct HostedGuardInput {
    pub allow_hosted: bool,
    pub spend_cap_usd: Option<f64>,
    pub stop_owner: Option<String>,
    /// The value of [`HostedTarget::account_env`] (read by the caller from the environment).
    pub account_id: Option<String>,
    pub bucket_allowlist: Vec<String>,
    /// Every bucket the run would read or write.
    pub buckets_in_use: Vec<String>,
}

/// A passed guard: what a hosted run is bound by.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HostedGuard {
    pub target: HostedTarget,
    pub spend_cap_usd: f64,
    pub stop_owner: String,
    /// Masked.
    pub account: String,
    pub buckets: Vec<String>,
}

/// Checks every guard; refuses with all missing ones.
pub fn check_hosted(
    target: HostedTarget,
    input: &HostedGuardInput,
) -> Result<HostedGuard, Vec<String>> {
    let mut missing = Vec::new();
    if !input.allow_hosted {
        missing.push("the explicit --allow-hosted flag".to_string());
    }
    let cap = input.spend_cap_usd.filter(|c| c.is_finite() && *c > 0.0);
    if cap.is_none() {
        missing.push("an explicit positive spend cap in USD (--spend-cap-usd; no default)".into());
    }
    let owner = input
        .stop_owner
        .as_deref()
        .map(str::trim)
        .filter(|o| !o.is_empty() && o.len() <= 128 && !o.chars().any(char::is_control));
    if owner.is_none() {
        missing.push("a named stop owner (--stop-owner)".into());
    }
    let account = input
        .account_id
        .as_deref()
        .map(str::trim)
        .filter(|a| target.account_id_ok(a));
    if account.is_none() {
        missing.push(format!(
            "the account id in {} (from the environment, well-formed)",
            target.account_env()
        ));
    }
    let allow: Vec<String> = input
        .bucket_allowlist
        .iter()
        .map(|b| b.trim().to_string())
        .filter(|b| !b.is_empty())
        .collect();
    if allow.is_empty() {
        missing.push("a bucket allowlist (--bucket-allowlist)".into());
    } else {
        let outside: Vec<&String> = input
            .buckets_in_use
            .iter()
            .filter(|b| !allow.contains(b))
            .collect();
        if !outside.is_empty() {
            missing.push(format!(
                "buckets outside the allowlist: {}",
                outside
                    .iter()
                    .map(|b| b.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    if !missing.is_empty() {
        return Err(missing);
    }
    Ok(HostedGuard {
        target,
        spend_cap_usd: cap.unwrap_or_default(),
        stop_owner: owner.unwrap_or_default().to_string(),
        account: mask(account.unwrap_or_default()),
        buckets: allow,
    })
}

/// A secret or account id for logs: its first four characters and its length, never more (an
/// empty or short value shows only its length).
pub fn mask(value: &str) -> String {
    let n = value.chars().count();
    if n <= 8 {
        return format!("<{n} chars>");
    }
    let head: String = value.chars().take(4).collect();
    format!("{head}…<{n} chars>")
}

/// `text` with every identifier-like token masked: a run of at least 12 hex digits (an account,
/// zone or key id, as R2 endpoints embed the account id in their host) becomes [`mask`]'s form.
pub fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut token = String::new();
    let flush = |token: &mut String, out: &mut String| {
        if token.len() >= 12 && token.bytes().all(|b| b.is_ascii_hexdigit()) {
            out.push_str(&mask(token));
        } else {
            out.push_str(token);
        }
        token.clear();
    };
    for c in text.chars() {
        if c.is_ascii_alphanumeric() {
            token.push(c);
        } else {
            flush(&mut token, &mut out);
            out.push(c);
        }
    }
    flush(&mut token, &mut out);
    out
}

/// True when `url` names a loopback host (`127.0.0.0/8`, `::1`, `localhost`): the local stack.
pub fn is_loopback_url(url: &str) -> bool {
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    match parsed.host() {
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// The bucket of an `s3://` or `r2://` URI.
pub fn bucket_of(uri: &str) -> Option<String> {
    let rest = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("r2://"))?;
    rest.split('/')
        .next()
        .filter(|b| !b.is_empty())
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full(target: HostedTarget) -> HostedGuardInput {
        HostedGuardInput {
            allow_hosted: true,
            spend_cap_usd: Some(25.0),
            stop_owner: Some("ops-oncall".into()),
            account_id: Some(match target {
                HostedTarget::Cloudflare => "0123456789abcdef0123456789abcdef".into(),
                HostedTarget::AwsVm => "123456789012".into(),
            }),
            bucket_allowlist: vec!["axon-bench-tables".into(), "axon-bench-out".into()],
            buckets_in_use: vec!["axon-bench-tables".into(), "axon-bench-out".into()],
        }
    }

    #[test]
    fn every_guard_is_required_and_all_missing_ones_are_listed() {
        for target in [HostedTarget::Cloudflare, HostedTarget::AwsVm] {
            let guard = check_hosted(target, &full(target)).unwrap();
            assert_eq!(guard.stop_owner, "ops-oncall");
            assert!(!guard.account.contains("456789"), "{}", guard.account);
            let strip: [fn(&mut HostedGuardInput); 6] = [
                |i| i.allow_hosted = false,
                |i| i.spend_cap_usd = None,
                |i| i.stop_owner = Some("  ".into()),
                |i| i.account_id = None,
                |i| i.bucket_allowlist.clear(),
                |i| i.buckets_in_use.push("someone-elses-bucket".into()),
            ];
            for (n, strip) in strip.iter().enumerate() {
                let mut input = full(target);
                strip(&mut input);
                let missing = check_hosted(target, &input).unwrap_err();
                assert_eq!(missing.len(), 1, "guard {n}: {missing:?}");
            }
            let missing = check_hosted(target, &HostedGuardInput::default()).unwrap_err();
            assert_eq!(missing.len(), 5, "{missing:?}");
            for bad in [Some(0.0), Some(-1.0), Some(f64::INFINITY), Some(f64::NAN)] {
                let mut input = full(target);
                input.spend_cap_usd = bad;
                assert!(check_hosted(target, &input).is_err());
            }
            let mut input = full(target);
            input.account_id = Some("not-an-account".into());
            assert!(check_hosted(target, &input).is_err());
        }
    }

    #[test]
    fn masking_and_loopback_detection() {
        assert_eq!(mask("0123456789abcdef0123456789abcdef"), "0123…<32 chars>");
        assert_eq!(mask("short"), "<5 chars>");
        assert_eq!(mask(""), "<0 chars>");
        for local in [
            "http://127.0.0.1:8787/leaf-0",
            "http://localhost:1/",
            "http://[::1]:9/",
        ] {
            assert!(is_loopback_url(local), "{local}");
        }
        for hosted in [
            "https://axon-front-door.example.workers.dev/",
            "https://0123.r2.cloudflarestorage.com",
            "http://10.0.0.5:8080/",
            "not a url",
        ] {
            assert!(!is_loopback_url(hosted), "{hosted}");
        }
        assert_eq!(
            redact("https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com/x"),
            "https://0123…<32 chars>.r2.cloudflarestorage.com/x"
        );
        assert_eq!(
            redact("account 123456789012 ok"),
            "account 1234…<12 chars> ok"
        );
        assert_eq!(
            redact("http://127.0.0.1:8787/leaf-0"),
            "http://127.0.0.1:8787/leaf-0"
        );
        assert_eq!(bucket_of("r2://exports/q/").as_deref(), Some("exports"));
        assert_eq!(bucket_of("file:///tmp/x/"), None);
    }
}
