use std::io::{self, Read, Write};
use std::panic::{self, AssertUnwindSafe};

use native_query_runtime::{
    execute_managed_delta_snapshots, managed_delta_fixture_response, ManagedDeltaFixtureRequest,
    ManagedDeltaSnapshotsRequest, MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION,
};
use query_contract::QueryErrorCode;
use serde_json::{json, Value};

const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
/// Written to stderr for each panic in place of its text, so callers and tests can still see that
/// a panic happened.
const PANIC_MARKER: &[u8] = b"axon-managed-delta-executor: suppressed an internal panic\n";

fn main() -> io::Result<()> {
    // Panic text can quote request data, including credentials, so a panic prints only a fixed
    // marker; the caller still receives one typed response on stdout.
    panic::set_hook(Box::new(|_| {
        let _ = io::stderr().write_all(PANIC_MARKER);
    }));
    let mut input = Vec::new();
    let read = io::stdin()
        .lock()
        .take((MAX_MESSAGE_BYTES + 1) as u64)
        .read_to_end(&mut input);
    let output = respond(read, &input, execute);
    io::stdout().lock().write_all(&output)
}

/// Produces exactly one newline-terminated JSON response for one request.
fn respond(read: io::Result<usize>, input: &[u8], execute: impl FnOnce(&[u8]) -> Value) -> Vec<u8> {
    let response = match read {
        Ok(size) if size <= MAX_MESSAGE_BYTES => {
            let protocol_version = requested_protocol(input);
            panic::catch_unwind(AssertUnwindSafe(|| execute(input))).unwrap_or_else(|_| {
                error(
                    protocol_version,
                    QueryErrorCode::ExecutionFailed,
                    "managed Delta executor failed unexpectedly",
                )
            })
        }
        Ok(_) => error(
            MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION,
            QueryErrorCode::InvalidRequest,
            "managed Delta executor request exceeded 1 MiB",
        ),
        Err(_) => error(
            MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION,
            QueryErrorCode::ExecutionFailed,
            "could not read managed Delta executor request",
        ),
    };
    let mut output = serde_json::to_vec(&response).expect("valid JSON response");
    if output.len() >= MAX_MESSAGE_BYTES {
        output = serde_json::to_vec(&error(
            response["protocol_version"].as_u64().unwrap_or(1) as u8,
            QueryErrorCode::ResourceExhausted,
            "managed Delta executor response exceeded its 1 MiB output budget",
        ))
        .expect("valid JSON error");
    }
    output.push(b'\n');
    output
}

fn requested_protocol(input: &[u8]) -> u8 {
    if serde_json::from_slice::<Value>(input).is_ok_and(|value| value["protocol_version"] == 2) {
        2
    } else {
        MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION
    }
}

fn execute(input: &[u8]) -> Value {
    if requested_protocol(input) == 2 {
        let Ok(request) = serde_json::from_slice::<ManagedDeltaSnapshotsRequest>(input) else {
            return error(
                2,
                QueryErrorCode::InvalidRequest,
                "invalid actor snapshot request",
            );
        };
        let query_id = request.query_id.clone();
        return match execute_managed_delta_snapshots(request) {
            Ok(result) => json!({
                "status": "ok", "protocol_version": 2, "query_id": result.query_id,
                "snapshots": result.snapshots, "read_budget_charged_bytes": result.read_budget_charged_bytes,
            }),
            Err(error) => json!({
                "status": "error", "protocol_version": 2, "query_id": query_id,
                "code": error.code, "message": error.message,
            }),
        };
    }
    match serde_json::from_slice::<ManagedDeltaFixtureRequest>(input) {
        Ok(request) => json!(managed_delta_fixture_response(request)),
        Err(_) => error(
            MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION,
            QueryErrorCode::InvalidRequest,
            "invalid managed Delta executor request",
        ),
    }
}

fn error(protocol_version: u8, code: QueryErrorCode, message: &str) -> Value {
    json!({
        "status": "error", "protocol_version": protocol_version, "query_id": null,
        "code": code, "message": message,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn single_response(output: &[u8]) -> Value {
        assert_eq!(output.last(), Some(&b'\n'));
        assert_eq!(output.iter().filter(|&&byte| byte == b'\n').count(), 1);
        serde_json::from_slice(output).unwrap()
    }

    #[test]
    fn a_panic_yields_one_typed_response_without_panic_text() {
        for (input, protocol_version) in [
            (br#"{"protocol_version":2}"#.as_slice(), 2),
            (br#"{"protocol_version":1}"#.as_slice(), 1),
            (b"not json".as_slice(), 1),
        ] {
            let output = respond(Ok(input.len()), input, |_| {
                panic!("secret-example-7 appeared in a panic message")
            });
            let response = single_response(&output);
            assert_eq!(response["status"], "error");
            assert_eq!(response["code"], "execution_failed");
            assert_eq!(response["protocol_version"], protocol_version);
            assert!(!String::from_utf8(output)
                .unwrap()
                .contains("secret-example-7"));
        }
    }

    #[test]
    fn oversized_responses_become_resource_exhausted() {
        let output = respond(
            Ok(2),
            b"{}",
            |_| json!({"status": "ok", "protocol_version": 2, "padding": "x".repeat(MAX_MESSAGE_BYTES)}),
        );
        assert!(output.len() < MAX_MESSAGE_BYTES);
        let response = single_response(&output);
        assert_eq!(response["code"], "resource_exhausted");
        assert_eq!(response["protocol_version"], 2);
    }

    #[test]
    fn unreadable_and_oversized_requests_never_execute() {
        // A flag rather than a panic: a caught panic would also produce execution_failed.
        let executed = std::cell::Cell::new(false);
        let record = |_: &[u8]| -> Value {
            executed.set(true);
            json!({"status": "ok", "protocol_version": 1})
        };
        let oversized = single_response(&respond(
            Ok(MAX_MESSAGE_BYTES + 1),
            br#"{"protocol_version":1}"#,
            record,
        ));
        assert_eq!(oversized["code"], "invalid_request");
        assert_eq!(
            oversized["message"],
            "managed Delta executor request exceeded 1 MiB"
        );
        let unreadable = single_response(&respond(
            Err(io::Error::other("closed")),
            br#"{"protocol_version":1}"#,
            record,
        ));
        assert_eq!(unreadable["code"], "execution_failed");
        assert_eq!(
            unreadable["message"],
            "could not read managed Delta executor request"
        );
        assert!(!executed.get(), "a request executed after a failed read");
        // The probe itself works: a readable request does execute.
        assert_eq!(
            single_response(&respond(Ok(2), b"{}", record))["status"],
            "ok"
        );
        assert!(executed.get());
    }
}
