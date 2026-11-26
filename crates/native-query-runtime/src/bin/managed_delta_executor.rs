use std::io::{self, Read, Write};

use native_query_runtime::{
    execute_managed_delta_snapshots, managed_delta_fixture_response, ManagedDeltaFixtureRequest,
    ManagedDeltaSnapshotsRequest, MANAGED_DELTA_EXECUTOR_PROTOCOL_VERSION,
};
use query_contract::QueryErrorCode;
use serde_json::{json, Value};

const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

fn main() -> io::Result<()> {
    let mut input = Vec::new();
    let response = match io::stdin()
        .lock()
        .take((MAX_MESSAGE_BYTES + 1) as u64)
        .read_to_end(&mut input)
    {
        Ok(size) if size <= MAX_MESSAGE_BYTES => execute(&input),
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
            QueryErrorCode::ExecutionFailed,
            "managed Delta executor response exceeded its 1 MiB output budget",
        ))
        .expect("valid JSON error");
    }
    output.push(b'\n');
    io::stdout().lock().write_all(&output)
}

fn execute(input: &[u8]) -> Value {
    if serde_json::from_slice::<Value>(input).is_ok_and(|value| value["protocol_version"] == 2) {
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
