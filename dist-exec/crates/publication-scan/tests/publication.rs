use std::io::Write;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use axon_object_commit::checksum::sha256_hex;
use axon_publication_scan::{execute, Refusal, MAX_WIRE};
use axon_scan_leaf::{Clock, EpochClock};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures::executor::block_on;
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::{json, Value};

fn wire(value: &Value) -> Vec<u8> {
    let mut copy = value.clone();
    copy.sort_all_objects();
    serde_json::to_vec(&copy).unwrap()
}

fn seal(value: &Value) -> String {
    sha256_hex(&wire(value))
}

fn parquet(values: &[i64], nullable: bool, group_size: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "amount_cents",
        DataType::Int64,
        nullable,
    )]));
    let data = Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
    let batch = RecordBatch::try_new(schema.clone(), vec![data]).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group_size))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn repin(request: &mut Value) {
    request["publication_sha256"] = json!(seal(&request["publication"]));
}

fn file(request: &mut Value, name: &str, data: &[u8], rows: usize) {
    let p = &mut request["publication"];
    p["tables"][name] = json!({
        "name": name,
        "table_id": seal(&json!([p["scope"], p["branch"], name])),
        "sha256": sha256_hex(data),
        "schema": "amount_cents:int64:required:v1",
        "rows": rows, "bytes": data.len(), "cut_sha256": p["cut_sha256"],
    });
    request["objects"][name] = json!(STANDARD.encode(data));
    repin(request);
}

fn fixture() -> Value {
    let scope = sha256_hex(b"scope");
    let branch = sha256_hex(b"branch");
    let expires = EpochClock.now_ms() + 60_000;
    let mut request = json!({
        "invocation":sha256_hex(b"approved invocation"),"scope":scope,"branch":branch,
        "deadline_ms":expires,
        "publication":{
            "scope":scope,"branch":branch,"version":1,"expires_ms":expires,
            "cut_sha256":sha256_hex(b"transactional frontier"),"tables":{},
        },
        "objects":{},
    });
    file(
        &mut request,
        "orders",
        &parquet(&[110, 225, -5], false, 4096),
        3,
    );
    file(&mut request, "refunds", &parquet(&[12, 8], false, 4096), 2);
    request
}

fn cli(raw: &[u8], approved: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_axon-publication-scan"))
        .arg(approved)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(raw).unwrap();
    child.wait_with_output().unwrap()
}

fn refuse(request: &Value, expected: Refusal) {
    let raw = wire(request);
    let output = cli(&raw, &sha256_hex(&raw));
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        format!("{expected}\n")
    );
}

#[test]
fn real_leaf_receipt_binds_both_sums_and_metered_inputs() {
    let request = fixture();
    let raw = wire(&request);
    let approved = sha256_hex(&raw);
    let output = cli(&raw, &approved);
    assert!(output.status.success(), "{:?}", output.stderr);
    let tables = &request["publication"]["tables"];
    let bytes =
        tables["orders"]["bytes"].as_u64().unwrap() + tables["refunds"]["bytes"].as_u64().unwrap();
    let mut expected = json!({
        "invocation":request["invocation"], "publication_sha256":request["publication_sha256"],
        "result":{"orders":{"rows":3,"cents":330},"refunds":{"rows":2,"cents":20}},
        "usage":{"input_bytes":bytes,"rows":5,"tasks":2}
    });
    expected["receipt_sha256"] = json!(seal(&expected));
    assert_eq!(output.stdout, wire(&expected));
    // A fresh process with the same pin computes an identical, deterministic receipt.
    assert_eq!(cli(&raw, &approved).stdout, output.stdout);
}

#[test]
fn mixed_cuts_foreign_tables_and_stale_scope_are_refused_even_under_new_request_digests() {
    for path in [
        "/scope",
        "/branch",
        "/publication/tables/refunds/table_id",
        "/publication/tables/refunds/cut_sha256",
        "/publication/tables/orders/sha256",
    ] {
        let mut request = fixture();
        *request.pointer_mut(path).unwrap() = json!(sha256_hex(b"other"));
        repin(&mut request);
        refuse(&request, Refusal::Integrity);
    }
    let mut other = fixture();
    other["publication"]["tables"]["refunds"]["name"] = json!("orders");
    repin(&mut other);
    refuse(&other, Refusal::Integrity);
    let mut corrupt = fixture();
    corrupt["objects"]["orders"] = json!(STANDARD.encode(vec![
        0;
        corrupt["publication"]["tables"]["orders"]["bytes"]
            .as_u64()
            .unwrap() as usize
    ]));
    refuse(&corrupt, Refusal::Integrity);
}

#[test]
fn new_publication_cannot_replace_either_original_pin() {
    let mut request = fixture();
    let approved = seal(&request);
    let pin = request["publication_sha256"].clone();
    file(&mut request, "refunds", &parquet(&[90], false, 4096), 1);
    let output = cli(&wire(&request), &approved);
    assert!(!output.status.success() && output.stdout.is_empty());
    request["publication_sha256"] = pin;
    refuse(&request, Refusal::Integrity);
}

#[test]
fn a_second_task_overflow_cannot_publish_the_first_task() {
    for values in [[i64::MAX, 1], [i64::MIN, -1]] {
        let mut request = fixture();
        file(&mut request, "refunds", &parquet(&values, false, 4096), 2);
        refuse(&request, Refusal::Overflow);
    }
}

#[test]
fn valid_hashes_do_not_excuse_a_bad_footer_or_different_physical_layout() {
    for data in [
        parquet(&[12, 8], true, 4096),
        parquet(&[12, 8], false, 1),
        parquet(&[12], false, 4096),
        b"PAR1bad".to_vec(),
    ] {
        let mut request = fixture();
        file(&mut request, "refunds", &data, 2);
        refuse(&request, Refusal::Parquet);
    }
}

#[test]
fn deadline_and_retention_are_independently_required() {
    for path in ["/deadline_ms", "/publication/expires_ms"] {
        let mut request = fixture();
        *request.pointer_mut(path).unwrap() = json!(1);
        repin(&mut request);
        refuse(&request, Refusal::Expired);
    }
}

#[test]
fn bounded_closed_json_and_member_limits() {
    let mut request = fixture();
    let raw = wire(&request);
    let duplicate = [br#"{"scope":"stale","#.as_slice(), &raw[1..]].concat();
    for body in [duplicate, [raw, vec![b'\n']].concat()] {
        assert_eq!(
            block_on(execute(&body, &sha256_hex(&body))),
            Err(Refusal::Invalid)
        );
    }
    assert_eq!(
        block_on(execute(&vec![0; MAX_WIRE + 1], "")),
        Err(Refusal::Limit)
    );
    request["objects"]["extra"] = json!("AAA=");
    refuse(&request, Refusal::Invalid);
    for (field, value) in [("rows", 4097), ("rows", 0), ("bytes", 1048577)] {
        let mut over = fixture();
        over["publication"]["tables"]["orders"][field] = json!(value);
        repin(&mut over);
        refuse(&over, Refusal::Limit);
    }
}

#[test]
fn full_row_limit_and_signed_int64_endpoints_survive_a_dropped_receipt() {
    let mut request = fixture();
    for (name, endpoint) in [("orders", i64::MAX), ("refunds", i64::MIN)] {
        let mut values = vec![0; 4096];
        values[4095] = endpoint;
        file(&mut request, name, &parquet(&values, false, 4096), 4096);
    }
    let raw = wire(&request);
    let pin = sha256_hex(&raw);
    // The caller loses the first reply and retains only its digest. A new process
    // must return the exact receipt while the original request and hold remain live.
    let lost_digest = {
        let output = cli(&raw, &pin);
        assert!(output.status.success());
        sha256_hex(&output.stdout)
    };
    let replay = cli(&raw, &pin);
    assert!(replay.status.success());
    assert_eq!(sha256_hex(&replay.stdout), lost_digest);
    let response: Value = serde_json::from_slice(&replay.stdout).unwrap();
    assert_eq!(response["usage"]["rows"], 8192);
    assert_eq!(
        response["result"]["orders"],
        json!({"rows":4096,"cents":i64::MAX})
    );
    assert_eq!(
        response["result"]["refunds"],
        json!({"rows":4096,"cents":i64::MIN})
    );
}

#[cfg(unix)]
#[path = "publication/durable.rs"]
mod durable;
