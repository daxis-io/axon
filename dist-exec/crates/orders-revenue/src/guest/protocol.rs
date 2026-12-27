//! Constants and control framing shared by the COUNT receiver supervisor and its exec helper.
//! Both binaries include this file with `#[path]`; it is not a library module of `main.rs`.
//!
//! Control framing on the private Unix socket (one request per connection):
//!   client -> supervisor:  `<kind>\n` followed by the raw body, then the client half-closes.
//!   supervisor -> client:  one JSON object on one line, `{"ok":true,...}` or `{"ok":false,"error":...}`.
//! The reply never carries profile bytes, bearers or secrets.
use std::{path::PathBuf, time::Duration};

pub const PRODUCTION_CONTROL_DIR: &str = "/run/axon-count-receiver";
pub const SOCKET_NAME: &str = "control.sock";
pub const PROFILE_NAME: &str = "profile.json";
/// The receiver's own effective profile maximum (`Profile::load` reads 65537 bytes and refuses more).
pub const MAX_PROFILE_BYTES: u64 = 65_536;
/// A raw readiness bearer: 64 lowercase hex digits. The exec helper strips one trailing newline.
pub const MAX_READINESS_BYTES: u64 = 64;
pub const MAX_REPLY_BYTES: u64 = 4_096;
pub const HEADER_MAX_BYTES: usize = 16;
pub const STARTUP_BOUND: Duration = Duration::from_secs(60);
pub const CONNECTION_BOUND: Duration = Duration::from_secs(10);
pub const TERM_BOUND: Duration = Duration::from_secs(5);
pub const KILL_BOUND: Duration = Duration::from_secs(2);

/// The only deployment keys the receiver may inherit from the supervisor's environment. Every
/// other variable is dropped, so the receiver never sees proxy, AWS or ambient settings. These are
/// the keys the receiver's readiness fixture reads; a production adapter must justify any addition.
pub const LEGACY_RECEIVER_ENV: &[&str] = &[
    "TABLES",
    "OUTPUT_URI_PREFIX",
    "CONTROL_BUCKET",
    "ENABLE_TEST_LOCAL_STORE",
    "CONTROL_LOCAL_STORE_ROOT",
    "LEAF_ENDPOINTS",
    "NATIVE_ENDPOINTS",
    "LEAF_SHARED_SECRET",
    "COUNT_DISPATCH_HMAC_KEY",
    "PRICING_CONFIG",
    "SPEND_GUARD_CONFIG",
];

// The supervisor supplies the opt-in and its pinned loopback address separately.
pub const AUTHORITY_RECEIVER_ENV: &[&str] = &["LEAF_SHARED_SECRET", "COUNT_DISPATCH_HMAC_KEY"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Profile,
    Readiness,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Profile => "profile",
            Kind::Readiness => "readiness",
        }
    }

    pub fn limit(self) -> u64 {
        match self {
            Kind::Profile => MAX_PROFILE_BYTES,
            Kind::Readiness => MAX_READINESS_BYTES,
        }
    }

    pub fn parse(header: &[u8]) -> Option<Kind> {
        match header {
            b"profile" => Some(Kind::Profile),
            b"readiness" => Some(Kind::Readiness),
            _ => None,
        }
    }
}

/// A launch or boot identifier in the one form the receiver accepts (handoff.rs, `launch_id`): the
/// RFC 4122 variant, the random (version 4) form, and the canonical lowercase hyphenated text. The
/// version and the variant are both required; checking one of them is not enough.
pub fn is_canonical_v4_uuid(text: &str) -> bool {
    uuid::Uuid::parse_str(text).is_ok_and(|id| {
        id.get_variant() == uuid::Variant::RFC4122
            && id.get_version() == Some(uuid::Version::Random)
            && id.to_string() == text
    })
}

/// True for exactly 64 lowercase hex digits, the form of every SHA-256 pin and bearer here.
pub fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// The private control directory. Production uses the fixed path; test builds (feature
/// `gate-suite`, never the image build) may point it at a temporary private directory.
#[cfg(feature = "gate-suite")]
pub fn control_dir() -> PathBuf {
    std::env::var_os("AXON_COUNT_RECEIVER_TEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(PRODUCTION_CONTROL_DIR))
}

#[cfg(not(feature = "gate-suite"))]
pub fn control_dir() -> PathBuf {
    PathBuf::from(PRODUCTION_CONTROL_DIR)
}

/// The longest detail a refusal may carry. Details name a cause and never echo untrusted bytes.
pub const MAX_DETAIL_BYTES: usize = 160;

/// Printable ASCII only, truncated: the bounded form of any detail that leaves the supervisor or is
/// logged by the exec helper. Anything else becomes `?`, so no control byte reaches a log.
pub fn bounded_detail(text: &str) -> String {
    text.chars()
        .take(MAX_DETAIL_BYTES)
        .map(|c| if (' '..='~').contains(&c) { c } else { '?' })
        .collect()
}

/// The exec helper's bound on each control read and write. Test builds may shorten it so a silent
/// supervisor is a fast, deterministic timeout; production uses the default.
#[cfg(feature = "gate-suite")]
pub fn reply_timeout() -> Duration {
    std::env::var("AXON_COUNT_RECEIVER_TEST_REPLY_TIMEOUT_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(30))
}

#[cfg(not(feature = "gate-suite"))]
pub fn reply_timeout() -> Duration {
    Duration::from_secs(30)
}

/// The readiness probe's test-only delay: each probe waits this long before it sends, so a test
/// can force a late answer. Production builds have no delay.
#[cfg(feature = "gate-suite")]
pub fn probe_delay() -> Duration {
    std::env::var("AXON_COUNT_RECEIVER_TEST_PROBE_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::ZERO)
}

#[cfg(not(feature = "gate-suite"))]
pub fn probe_delay() -> Duration {
    Duration::ZERO
}

/// The whole-startup bound. Test builds may shorten it to exercise the deadline.
#[cfg(feature = "gate-suite")]
pub fn startup_bound() -> Duration {
    std::env::var("AXON_COUNT_RECEIVER_TEST_STARTUP_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(STARTUP_BOUND)
}

#[cfg(not(feature = "gate-suite"))]
pub fn startup_bound() -> Duration {
    STARTUP_BOUND
}
