//! Fixed exec helper for the COUNT receiver supervisor. It takes exactly one argument, `profile`
//! or `readiness`, reads its body from stdin up to the kind's bound, and delivers that body to the
//! supervisor's private control socket. It has no shell, takes no other argument, never echoes its
//! input and prints only the supervisor's one-line JSON reply.
//!   profile    stdin = the raw synthetic handoff profile bytes (at most 65536 bytes)
//!   readiness  stdin = the raw readiness bearer (64 lowercase hex digits, one newline allowed)
//! Exit status: 0 when the supervisor replied `"ok":true`, 1 on a supervisor refusal, 2 when the
//! helper itself refuses (bad usage, oversized or malformed input, or no reachable supervisor).
#[path = "../guest/protocol.rs"]
#[allow(dead_code)] // each binary uses only part of the shared framing
mod protocol;

use protocol::{
    control_dir, is_digest, Kind, MAX_REPLY_BYTES, PRODUCTION_CONTROL_DIR, SOCKET_NAME,
};
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    process::ExitCode,
    time::Duration,
};

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(message) => {
            eprintln!("refusing: {message}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<bool, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let kind = match args.as_slice() {
        [name] if name == "profile" => Kind::Profile,
        [name] if name == "readiness" => Kind::Readiness,
        _ => {
            return Err(format!(
                "usage: axon-count-receiver-exec profile|readiness (body on stdin; control dir {PRODUCTION_CONTROL_DIR})"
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
        .map_err(|error| format!("cannot read stdin: {error}"))?;
    if body.len() as u64 > raw_limit {
        return Err(format!("{} input exceeds {limit} bytes", kind.name()));
    }
    if kind == Kind::Readiness {
        if body.last() == Some(&b'\n') {
            body.pop();
        }
        let bearer = std::str::from_utf8(&body).unwrap_or("");
        if !is_digest(bearer) {
            return Err("readiness input must be one 64-digit lowercase hex bearer".into());
        }
    }
    let socket = control_dir().join(SOCKET_NAME);
    let mut stream = UnixStream::connect(&socket)
        .map_err(|error| format!("supervisor control socket unavailable: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .and_then(|_| stream.set_write_timeout(Some(Duration::from_secs(30))))
        .map_err(|error| format!("cannot bound the control socket: {error}"))?;
    let header = format!("{}\n", kind.name());
    stream
        .write_all(header.as_bytes())
        .and_then(|_| stream.write_all(&body))
        .and_then(|_| stream.shutdown(std::net::Shutdown::Write))
        .map_err(|error| format!("control write failed: {error}"))?;
    drop(body);
    let mut reply = Vec::new();
    (&mut stream)
        .take(MAX_REPLY_BYTES + 1)
        .read_to_end(&mut reply)
        .map_err(|error| format!("control read failed: {error}"))?;
    if reply.len() as u64 > MAX_REPLY_BYTES {
        return Err("supervisor reply exceeds its bound".into());
    }
    let text = String::from_utf8(reply).map_err(|_| "supervisor reply is not UTF-8")?;
    let ok = serde_json::from_str::<serde_json::Value>(&text)
        .ok()
        .and_then(|value| value["ok"].as_bool())
        == Some(true);
    println!("{}", text.trim_end());
    Ok(ok)
}
