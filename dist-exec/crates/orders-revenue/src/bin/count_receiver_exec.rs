//! Fixed exec helper for the COUNT receiver supervisor. It takes exactly one argument, `profile`
//! or `readiness`, reads its body from stdin up to the kind's bound, and delivers that body to the
//! supervisor's private control socket. It has no shell, takes no other argument, and never echoes
//! its input or the supervisor's raw reply.
//!   profile    stdin = the raw synthetic handoff profile bytes (at most 65536 bytes)
//!   readiness  stdin = the raw readiness bearer (64 lowercase hex digits, one newline allowed)
//!
//! Exit status, one JSON line always on stdout:
//!   0  the supervisor replied well-formed `ok: true`; that reply is printed exactly as received
//!   1  the supervisor replied well-formed `ok: false` with a stable code; the code and a bounded
//!      detail are printed, nothing else
//!   2  the helper refused before anything was sent (usage, oversized or malformed input)
//!   3  the wire failed (no supervisor, a read or write error) or the reply was not well formed;
//!      the reply's content is not printed, only the fact that it was malformed
#[path = "../guest/protocol.rs"]
#[allow(dead_code)] // each binary uses only part of the shared framing
mod protocol;

use protocol::{
    bounded_detail, control_dir, is_digest, Kind, MAX_DETAIL_BYTES, MAX_REPLY_BYTES,
    PRODUCTION_CONTROL_DIR, SOCKET_NAME,
};
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    net::Shutdown,
    os::unix::net::UnixStream,
    process::ExitCode,
    time::Duration,
};

const EXIT_OK: u8 = 0;
const EXIT_REFUSED: u8 = 1;
const EXIT_HELPER: u8 = 2;
const EXIT_WIRE: u8 = 3;

/// A failure the helper itself reports: the exit class, a stable code and a bounded message.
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
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .and_then(|_| stream.set_write_timeout(Some(Duration::from_secs(30))))
        .map_err(|error| {
            helper(
                EXIT_WIRE,
                "HELPER_WIRE",
                format!("cannot bound the control socket: {error}"),
            )
        })?;
    let header = format!("{}\n", kind.name());
    stream
        .write_all(header.as_bytes())
        .and_then(|_| stream.write_all(&body))
        .and_then(|_| stream.shutdown(Shutdown::Write))
        .map_err(|error| {
            helper(
                EXIT_WIRE,
                "HELPER_WIRE",
                format!("control write failed: {error}"),
            )
        })?;
    drop(body);
    let mut reply = Vec::new();
    (&mut stream)
        .take(MAX_REPLY_BYTES + 1)
        .read_to_end(&mut reply)
        .map_err(|error| {
            helper(
                EXIT_WIRE,
                "HELPER_WIRE",
                format!("control read failed: {error}"),
            )
        })?;
    if reply.len() as u64 > MAX_REPLY_BYTES {
        return Err(helper(
            EXIT_WIRE,
            "HELPER_WIRE",
            "supervisor reply exceeds its bound",
        ));
    }
    classify_reply(&reply)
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

/// Classifies the supervisor's one-line reply. Only a well-formed object with a boolean `ok` counts
/// as a reply. `ok: true` is success and is passed through exactly. `ok: false` must name a stable
/// code, and its detail must be bounded printable text; only those fields are printed. Anything
/// else is a wire failure, and its content is never printed.
fn classify_reply(bytes: &[u8]) -> Result<(u8, String), Failure> {
    let malformed = |what: &str| {
        helper(
            EXIT_WIRE,
            "HELPER_WIRE",
            format!("supervisor reply is not well formed: {what}"),
        )
    };
    let text = std::str::from_utf8(bytes).map_err(|_| malformed("not UTF-8"))?;
    let line = text.trim_end();
    let value: Value = serde_json::from_str(line).map_err(|_| malformed("not one JSON object"))?;
    let object = value
        .as_object()
        .ok_or_else(|| malformed("not an object"))?;
    match object.get("ok").and_then(Value::as_bool) {
        Some(true) => Ok((EXIT_OK, line.to_owned())),
        Some(false) => {
            let code = object
                .get("error")
                .and_then(Value::as_str)
                .filter(|code| is_code(code))
                .ok_or_else(|| malformed("a refusal without a stable code"))?;
            let mut refusal = json!({"ok": false, "error": code});
            if let Some(cause) = object.get("cause") {
                let cause = cause
                    .as_str()
                    .filter(|cause| is_cause(cause))
                    .ok_or_else(|| malformed("a refusal cause that is not a stable identifier"))?;
                refusal["cause"] = json!(cause);
            }
            if let Some(detail) = object.get("detail") {
                let detail = detail
                    .as_str()
                    .filter(|text| {
                        text.len() <= MAX_DETAIL_BYTES
                            && text.bytes().all(|b| (0x20..=0x7e).contains(&b))
                    })
                    .ok_or_else(|| malformed("a refusal detail that is not bounded text"))?;
                refusal["detail"] = json!(detail);
            }
            Ok((EXIT_REFUSED, refusal.to_string()))
        }
        None => Err(malformed("no boolean ok")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_well_formed_success_is_passed_through_exactly() {
        let line = r#"{"ok":true,"state":"delivered"}"#;
        let (exit, out) = classify_reply(format!("{line}\n").as_bytes()).expect("success");
        assert_eq!(exit, EXIT_OK);
        assert_eq!(out, line);
    }

    #[test]
    fn a_well_formed_refusal_keeps_only_its_code_and_bounded_detail() {
        let raw = br#"{"ok":false,"error":"NOT_READY","detail":"transport: no connection","extra":"<raw>"}"#;
        let (exit, out) = classify_reply(raw).expect("refusal");
        assert_eq!(exit, EXIT_REFUSED);
        assert_eq!(
            out,
            r#"{"detail":"transport: no connection","error":"NOT_READY","ok":false}"#
        );
    }

    #[test]
    fn malformed_replies_are_wire_failures_and_never_echoed() {
        let cases: [&[u8]; 7] = [
            b"garbage with <script>",
            br#"{"ok":"yes"}"#,
            br#"{"ok":false}"#,
            br#"{"ok":false,"error":"lower_case"}"#,
            br#"{"ok":false,"error":"NOT_READY","detail":"control \u0007 byte"}"#,
            b"[1,2]",
            b"",
        ];
        for raw in cases {
            let failure = classify_reply(raw).expect_err("malformed");
            assert_eq!(failure.exit, EXIT_WIRE, "{raw:?}");
            assert_eq!(failure.code, "HELPER_WIRE");
            assert!(!failure.message.contains("<script>"));
        }
    }
}
