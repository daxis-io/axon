//! Fixed exec helper for the COUNT receiver supervisor. It takes exactly one argument, `profile`
//! or `readiness`, reads its body from stdin up to the kind's bound, and delivers that body to the
//! supervisor's private control socket. It has no shell, takes no other argument, and never echoes
//! its input or the supervisor's raw reply.
//!   profile    stdin = the raw synthetic handoff profile bytes (at most 65536 bytes)
//!   readiness  stdin = the raw readiness bearer (64 lowercase hex digits, one newline allowed)
//!
//! Exit status. Stdout always carries exactly one JSON line: the supervisor's canonical reply for
//! exit 0 and 1, and a structured helper refusal `{"error","ok","detail"}` for exit 2 and 3.
//!   0  a well-formed success for the request's kind; the reply line is printed exactly as received
//!   1  a well-formed refusal (`ok: false`, a stable code, optional bounded detail and cause)
//!   2  the helper refused before anything was sent (usage, oversized or malformed input)
//!   3  a transport or wire failure, or a reply that is not exactly one canonical line of the
//!      expected shape; the reply's content is never printed
//!
//! Wire failures have distinct codes: HELPER_UNAVAILABLE (no socket accepted the connection),
//! HELPER_TIMEOUT (a read or write hit its bound), HELPER_IO (any other read or write error),
//! HELPER_NO_REPLY (the supervisor closed without replying) and HELPER_REPLY (the reply was
//! truncated, repeated, multi-line, non-canonical, the wrong shape for the kind, or too large).
#[path = "../guest/protocol.rs"]
#[allow(dead_code)] // each binary uses only part of the shared framing
mod protocol;

use protocol::{
    bounded_detail, control_dir, is_canonical_v4_uuid, is_digest, reply_timeout, Kind,
    MAX_DETAIL_BYTES, MAX_REPLY_BYTES, PRODUCTION_CONTROL_DIR, SOCKET_NAME,
};
use serde_json::{json, Map, Value};
use std::{
    io::{ErrorKind, Read, Write},
    net::{Shutdown, SocketAddr},
    os::unix::net::UnixStream,
    process::ExitCode,
};

const EXIT_OK: u8 = 0;
const EXIT_REFUSED: u8 = 1;
const EXIT_HELPER: u8 = 2;
const EXIT_WIRE: u8 = 3;

/// A failure the helper reports itself: the exit class, a stable code and a bounded message.
#[derive(Debug)]
struct Failure {
    exit: u8,
    code: &'static str,
    message: String,
}

fn helper(exit: u8, code: &'static str, message: impl Into<String>) -> Failure {
    Failure {
        exit,
        code,
        message: message.into(),
    }
}

/// A reply that is not the expected shape. The message is fixed text; the reply is never quoted.
fn malformed(what: &str) -> Failure {
    helper(
        EXIT_WIRE,
        "HELPER_REPLY",
        format!("supervisor reply is not well formed: {what}"),
    )
}

fn main() -> ExitCode {
    let (exit, line) = match attempt() {
        Ok(reply) => reply,
        Err(failure) => {
            eprintln!("refusing: {}", bounded_detail(&failure.message));
            let line = json!({
                "ok": false,
                "error": failure.code,
                "detail": bounded_detail(&failure.message),
            });
            (failure.exit, line.to_string())
        }
    };
    println!("{line}");
    ExitCode::from(exit)
}

fn attempt() -> Result<(u8, String), Failure> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let kind = match args.as_slice() {
        [name] if name == "profile" => Kind::Profile,
        [name] if name == "readiness" => Kind::Readiness,
        _ => {
            return Err(helper(
                EXIT_HELPER,
                "HELPER_USAGE",
                format!("usage: axon-count-receiver-exec profile|readiness (body on stdin; control dir {PRODUCTION_CONTROL_DIR})"),
            ))
        }
    };
    // The bound is the protocol's, on the raw input. A readiness bearer is 64 digits and may carry
    // exactly one trailing newline (as `echo` writes it), so its raw bound is one byte larger; the
    // newline is stripped before the digest check. Profile bytes are delivered exactly as given.
    let limit = kind.limit();
    let raw_limit = match kind {
        Kind::Profile => limit,
        Kind::Readiness => limit + 1,
    };
    let mut body = Vec::new();
    std::io::stdin()
        .take(raw_limit + 1)
        .read_to_end(&mut body)
        .map_err(|error| {
            helper(
                EXIT_HELPER,
                "HELPER_INPUT",
                format!("cannot read stdin: {error}"),
            )
        })?;
    if body.len() as u64 > raw_limit {
        return Err(helper(
            EXIT_HELPER,
            "HELPER_INPUT",
            format!("{} input exceeds {limit} bytes", kind.name()),
        ));
    }
    if kind == Kind::Readiness {
        if body.last() == Some(&b'\n') {
            body.pop();
        }
        let bearer = std::str::from_utf8(&body).unwrap_or("");
        if !is_digest(bearer) {
            return Err(helper(
                EXIT_HELPER,
                "HELPER_INPUT",
                "readiness input must be one 64-digit lowercase hex bearer",
            ));
        }
    }

    let socket = control_dir().join(SOCKET_NAME);
    let mut stream = UnixStream::connect(&socket).map_err(|error| {
        helper(
            EXIT_WIRE,
            "HELPER_UNAVAILABLE",
            format!("supervisor control socket unavailable: {error}"),
        )
    })?;
    let bound = reply_timeout();
    stream
        .set_read_timeout(Some(bound))
        .and_then(|()| stream.set_write_timeout(Some(bound)))
        .map_err(|error| {
            helper(
                EXIT_WIRE,
                "HELPER_IO",
                format!("cannot bound the control socket: {error}"),
            )
        })?;
    let header = format!("{}\n", kind.name());
    stream
        .write_all(header.as_bytes())
        .and_then(|()| stream.write_all(&body))
        .and_then(|()| stream.shutdown(Shutdown::Write))
        .map_err(|error| wire_error("control write", &error))?;
    drop(body);
    let mut reply = Vec::new();
    (&mut stream)
        .take(MAX_REPLY_BYTES + 1)
        .read_to_end(&mut reply)
        .map_err(|error| wire_error("control read", &error))?;
    if reply.is_empty() {
        return Err(helper(
            EXIT_WIRE,
            "HELPER_NO_REPLY",
            "the supervisor closed the control socket without a reply",
        ));
    }
    if reply.len() as u64 > MAX_REPLY_BYTES {
        return Err(malformed("the reply exceeds its bound"));
    }
    classify_reply(kind, &reply)
}

/// Maps a read or write error to its wire class: a timeout is HELPER_TIMEOUT, anything else is
/// HELPER_IO. The OS error text is not part of the message.
fn wire_error(operation: &str, error: &std::io::Error) -> Failure {
    match error.kind() {
        ErrorKind::TimedOut | ErrorKind::WouldBlock => helper(
            EXIT_WIRE,
            "HELPER_TIMEOUT",
            format!("{operation} timed out at its bound"),
        ),
        _ => helper(EXIT_WIRE, "HELPER_IO", format!("{operation} failed")),
    }
}

/// A stable code: uppercase letters and underscores, bounded in length.
fn is_code(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 40
        && text
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte == b'_')
}

/// A cause: lowercase letters and underscores, bounded in length.
fn is_cause(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 40
        && text
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
}

/// Bounded printable ASCII: the only form in which a detail is printed.
fn is_bounded_text(text: &str) -> bool {
    text.len() <= MAX_DETAIL_BYTES && text.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}

/// True when the object has exactly the keys given, no more and no fewer.
fn exact_keys(object: &Map<String, Value>, keys: &[&str]) -> bool {
    object.len() == keys.len() && keys.iter().all(|key| object.contains_key(*key))
}

/// The success shape for each kind. Delivery is exactly two fields. Readiness is exactly six: the
/// receiver's bound loopback address, the launch id, the profile digest and the boot id.
fn success_shape_ok(kind: Kind, object: &Map<String, Value>) -> bool {
    match kind {
        Kind::Profile => {
            exact_keys(object, &["ok", "state"])
                && object.get("state").and_then(Value::as_str) == Some("delivered")
        }
        Kind::Readiness => {
            if !exact_keys(
                object,
                &[
                    "boot_id",
                    "launch_id",
                    "ok",
                    "profile_sha256",
                    "receiver",
                    "state",
                ],
            ) {
                return false;
            }
            let receiver_ok = object
                .get("receiver")
                .and_then(Value::as_str)
                .and_then(|text| text.parse::<SocketAddr>().ok())
                .is_some_and(|address| address.ip().is_loopback() && address.port() != 0);
            object.get("state").and_then(Value::as_str) == Some("ready")
                && receiver_ok
                && object
                    .get("launch_id")
                    .and_then(Value::as_str)
                    .is_some_and(is_canonical_v4_uuid)
                && object
                    .get("profile_sha256")
                    .and_then(Value::as_str)
                    .is_some_and(is_digest)
                && object
                    .get("boot_id")
                    .and_then(Value::as_str)
                    .is_some_and(is_canonical_v4_uuid)
        }
    }
}

/// A well-formed refusal: exactly `ok` and `error`, plus at most a bounded `detail` and a cause.
/// Returns the refusal rebuilt from its validated fields only.
fn refusal_value(object: &Map<String, Value>) -> Result<Value, Failure> {
    let allowed = |key: &str| matches!(key, "ok" | "error" | "detail" | "cause");
    if object.keys().any(|key| !allowed(key.as_str())) || !object.contains_key("error") {
        return Err(malformed("a refusal with keys outside its shape"));
    }
    let code = object
        .get("error")
        .and_then(Value::as_str)
        .filter(|code| is_code(code))
        .ok_or_else(|| malformed("a refusal without a stable code"))?;
    let mut refusal = json!({"ok": false, "error": code});
    if let Some(detail) = object.get("detail") {
        let detail = detail
            .as_str()
            .filter(|text| is_bounded_text(text))
            .ok_or_else(|| malformed("a refusal detail that is not bounded text"))?;
        refusal["detail"] = json!(detail);
    }
    if let Some(cause) = object.get("cause") {
        let cause = cause
            .as_str()
            .filter(|cause| is_cause(cause))
            .ok_or_else(|| malformed("a refusal cause that is not a stable identifier"))?;
        refusal["cause"] = json!(cause);
    }
    Ok(refusal)
}

/// Classifies the supervisor's reply. The reply must be exactly one canonical JSON line: one trailing
/// newline, no other line break, compact and key-sorted as the supervisor writes it, and an object.
/// `ok: true` must be the success shape for this kind; `ok: false` must be a well-formed refusal.
/// Anything else is HELPER_REPLY, and its content is never printed.
fn classify_reply(kind: Kind, bytes: &[u8]) -> Result<(u8, String), Failure> {
    if bytes.last() != Some(&b'\n') {
        return Err(malformed("the reply is not terminated by a newline"));
    }
    let body = &bytes[..bytes.len() - 1];
    if body.iter().any(|byte| matches!(byte, b'\n' | b'\r')) {
        return Err(malformed("the reply spans more than one line"));
    }
    let text = std::str::from_utf8(body).map_err(|_| malformed("the reply is not UTF-8"))?;
    let value: Value =
        serde_json::from_str(text).map_err(|_| malformed("the reply is not one JSON object"))?;
    if serde_json::to_string(&value).ok().as_deref() != Some(text) {
        return Err(malformed("the reply is not canonical compact JSON"));
    }
    let object = value
        .as_object()
        .ok_or_else(|| malformed("the reply is not an object"))?;
    match object.get("ok").and_then(Value::as_bool) {
        Some(true) if success_shape_ok(kind, object) => Ok((EXIT_OK, text.to_owned())),
        Some(true) => Err(malformed(
            "a success that is not the shape for this request",
        )),
        Some(false) => Ok((EXIT_REFUSED, refusal_value(object)?.to_string())),
        None => Err(malformed("the reply has no boolean ok")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LAUNCH: &str = "1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed";
    const BOOT: &str = "e02af116-ed3b-4501-9318-23f22ad90134";
    const DIGEST: &str = "f845d054189e3c550296a8e793108c22bb23ec94734564d5c08c2a12b661d571";

    fn ready_line() -> String {
        json!({
            "ok": true,
            "state": "ready",
            "receiver": "127.0.0.1:41291",
            "launch_id": LAUNCH,
            "profile_sha256": DIGEST,
            "boot_id": BOOT,
        })
        .to_string()
    }

    #[test]
    fn the_exact_success_shape_passes_through_for_its_kind() {
        let delivered = br#"{"ok":true,"state":"delivered"}"#;
        let mut line = delivered.to_vec();
        line.push(b'\n');
        let (exit, out) = classify_reply(Kind::Profile, &line).expect("delivery");
        assert_eq!(exit, EXIT_OK);
        assert_eq!(out.as_bytes(), delivered);

        let mut ready = ready_line().into_bytes();
        ready.push(b'\n');
        let (exit, out) = classify_reply(Kind::Readiness, &ready).expect("ready");
        assert_eq!(exit, EXIT_OK);
        assert_eq!(out, ready_line());
    }

    #[test]
    fn a_success_for_the_other_kind_or_with_extra_or_missing_fields_is_malformed() {
        let mut ready = ready_line().into_bytes();
        ready.push(b'\n');
        let failure = classify_reply(Kind::Profile, &ready).expect_err("wrong kind");
        assert_eq!(failure.exit, EXIT_WIRE);
        assert_eq!(failure.code, "HELPER_REPLY");

        let extra = br#"{"ok":true,"state":"delivered","x":1}"#;
        let mut extra = extra.to_vec();
        extra.push(b'\n');
        assert!(classify_reply(Kind::Profile, &extra).is_err());

        let short = json!({"ok": true, "state": "ready", "receiver": "127.0.0.1:1"}).to_string();
        let mut short = short.into_bytes();
        short.push(b'\n');
        assert!(classify_reply(Kind::Readiness, &short).is_err());
    }

    #[test]
    fn a_success_must_carry_well_formed_identity_fields() {
        for (field, value) in [
            ("receiver", json!("10.0.0.1:41291")),
            ("launch_id", json!("NOT-A-UUID")),
            ("profile_sha256", json!("ABC")),
            ("boot_id", json!("1b9d6bcd-bbfd-4b2d-1b5d-ab8dfbbd4bed")),
            ("state", json!("delivered")),
        ] {
            let mut object: Value = serde_json::from_str(&ready_line()).expect("ready");
            object[field] = value;
            let mut line = object.to_string().into_bytes();
            line.push(b'\n');
            assert!(
                classify_reply(Kind::Readiness, &line).is_err(),
                "{field} must be validated"
            );
        }
    }

    /// The identifier rule is the receiver's: RFC 4122 variant and version 4, canonical text. Each
    /// clause has its own sample, so a regression in one is not hidden by the other.
    #[test]
    fn the_identifier_rule_requires_both_the_v4_version_and_the_rfc_variant() {
        // A standard generated v4 is accepted.
        for _ in 0..64 {
            assert!(is_canonical_v4_uuid(&uuid::Uuid::new_v4().to_string()));
        }
        assert!(is_canonical_v4_uuid(BOOT));
        // Version only: version nibble 4, variant nibble 1 (not RFC 4122). Refused.
        assert!(!is_canonical_v4_uuid(
            "1b9d6bcd-bbfd-4b2d-1b5d-ab8dfbbd4bed"
        ));
        // Variant only: RFC variant, version 1. Refused.
        assert!(!is_canonical_v4_uuid(
            "1b9d6bcd-bbfd-1b2d-9b5d-ab8dfbbd4bed"
        ));
        // Version 5 with the RFC variant. Refused: the rule is version 4 specifically.
        assert!(!is_canonical_v4_uuid(
            "1b9d6bcd-bbfd-5b2d-9b5d-ab8dfbbd4bed"
        ));
        // Canonical text only: uppercase and unhyphenated forms are refused.
        assert!(!is_canonical_v4_uuid(&LAUNCH.to_uppercase()));
        assert!(!is_canonical_v4_uuid(&LAUNCH.replace('-', "")));
    }

    #[test]
    fn a_well_formed_refusal_keeps_only_its_validated_fields() {
        let raw = b"{\"cause\":\"startup_deadline\",\"detail\":\"status 504\",\"error\":\"READINESS_DEADLINE\",\"ok\":false}\n";
        let (exit, out) = classify_reply(Kind::Readiness, raw).expect("refusal");
        assert_eq!(exit, EXIT_REFUSED);
        assert_eq!(
            out,
            r#"{"cause":"startup_deadline","detail":"status 504","error":"READINESS_DEADLINE","ok":false}"#
        );

        let bare = b"{\"error\":\"NOT_STARTED\",\"ok\":false}\n";
        let (exit, _) = classify_reply(Kind::Profile, bare).expect("bare refusal");
        assert_eq!(exit, EXIT_REFUSED);
    }

    #[test]
    fn a_refusal_with_unknown_keys_or_unbounded_fields_is_malformed() {
        let cases: [&[u8]; 5] = [
            b"{\"error\":\"NOT_STARTED\",\"ok\":false,\"extra\":\"x\"}\n",
            b"{\"error\":\"lower_case\",\"ok\":false}\n",
            b"{\"error\":\"NOT_STARTED\",\"ok\":false,\"detail\":\"control \\u0007 byte\"}\n",
            b"{\"error\":\"NOT_STARTED\",\"ok\":false,\"cause\":\"Mixed\"}\n",
            b"{\"ok\":false}\n",
        ];
        for raw in cases {
            let failure = classify_reply(Kind::Profile, raw).expect_err("malformed refusal");
            assert_eq!(failure.code, "HELPER_REPLY");
        }
    }

    #[test]
    fn framing_must_be_exactly_one_canonical_line() {
        let delivered = br#"{"ok":true,"state":"delivered"}"#;
        // No trailing newline (a truncated reply).
        assert!(classify_reply(Kind::Profile, delivered).is_err());
        // Two replies on two lines.
        let twice = [&delivered[..], &b"\n"[..], &delivered[..], &b"\n"[..]].concat();
        assert!(classify_reply(Kind::Profile, &twice).is_err());
        // A CR-terminated reply.
        let crlf = [&delivered[..], &b"\r\n"[..]].concat();
        assert!(classify_reply(Kind::Profile, &crlf).is_err());
        // A pretty-printed object spanning several lines.
        let pretty = b"{\n  \"ok\": true,\n  \"state\": \"delivered\"\n}\n";
        assert!(classify_reply(Kind::Profile, pretty).is_err());
        // Compact, but not key-sorted: canonical means the supervisor's own encoding.
        let unsorted = b"{\"state\":\"delivered\",\"ok\":true}\n";
        assert!(classify_reply(Kind::Profile, unsorted).is_err());
    }

    #[test]
    fn garbage_is_malformed_and_never_echoed_by_the_classification() {
        let failure = classify_reply(Kind::Profile, b"garbage <script>\n").expect_err("garbage");
        assert_eq!(failure.exit, EXIT_WIRE);
        assert!(!failure.message.contains("<script>"));
        assert!(classify_reply(Kind::Profile, b"\n").is_err());
    }

    #[test]
    fn transport_errors_map_to_distinct_wire_codes() {
        let timed_out = std::io::Error::from(ErrorKind::TimedOut);
        assert_eq!(
            wire_error("control read", &timed_out).code,
            "HELPER_TIMEOUT"
        );
        let reset = std::io::Error::from(ErrorKind::ConnectionReset);
        assert_eq!(wire_error("control read", &reset).code, "HELPER_IO");
    }
}
