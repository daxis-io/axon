use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::ipc::writer::StreamWriter;
use axon_ballista_scan::{HttpScanRunner, ScanAttempt, ScanError, ScanRunner};
use axon_scan_task::stream::{
    BATCH, CONTENT_TYPE, FAILURE, MAX_FRAME_BYTES, Request, SCHEMA, SUCCESS,
};
use axon_scan_task::{ScanTask, ScanTaskV1};
use datafusion::common::DataFusionError;
use futures::TryStreamExt;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};

const SECRET: &str = "local-http-secret-canary";
const REMOTE_TEXT: &str = "remote-text-canary";
const TEST_TIME: Duration = Duration::from_secs(5);

fn attempt() -> ScanAttempt {
    ScanAttempt {
        job: "jobA".into(),
        stage: 12,
        stage_attempt: 3,
        task: 17,
        task_attempt: 2,
        scan: 29,
        slice: 4,
    }
}

fn identity() -> Value {
    json!({
        "job": "jobA", "stage": 12, "stage_attempt": 3, "task": 17,
        "task_attempt": 2, "scan": 29, "slice": 4
    })
}

fn task() -> ScanTask {
    let mut task = ScanTaskV1::from_json(include_str!(
        "../../../crates/scan-task/tests/fixtures/plain.json"
    ))
    .unwrap();
    task.aggregate = None;
    task.attempt = attempt().task_attempt;
    ScanTask::V1(task)
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
}

fn batch() -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int64Array::from(vec![Some(7), None]))],
    )
    .unwrap()
}

fn ipc(schema: &Schema, batches: &[RecordBatch]) -> Vec<u8> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
    }
    writer.into_inner().unwrap()
}

fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend(u32::try_from(payload.len()).unwrap().to_le_bytes());
    out.extend(payload);
    out
}

fn schema_frame() -> Vec<u8> {
    frame(SCHEMA, &ipc(&schema(), &[]))
}

fn batch_frame() -> Vec<u8> {
    frame(BATCH, &ipc(&schema(), &[batch()]))
}

fn control(tag: u8, value: &Value) -> Vec<u8> {
    frame(tag, &serde_json::to_vec(value).unwrap())
}

fn metrics() -> Value {
    // The tested batch need not agree with any of these operator counters.
    json!({"table_gets": u64::MAX, "bytes_fetched": 0, "scan_ms": 61})
}

fn success() -> Value {
    json!({"identity": identity(), "rows": 2, "batches": 1, "metrics": metrics()})
}

fn failure(code: &str) -> Value {
    json!({"identity": identity(), "code": code, "metrics": metrics()})
}

fn valid_frames() -> [Vec<u8>; 3] {
    [schema_frame(), batch_frame(), control(SUCCESS, &success())]
}

fn worker_output(code: &str) -> Vec<u8> {
    [
        schema_frame(),
        batch_frame(),
        control(FAILURE, &failure(code)),
    ]
    .concat()
}

async fn read_request(socket: &mut TcpStream) -> (String, Vec<u8>) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().await.unwrap());
        assert!(head.len() < 16 << 10);
    }
    let head = String::from_utf8(head).unwrap();
    let length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap();
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.unwrap();
    (head, body)
}

async fn listener() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
}

async fn reply(
    status: u16,
    headers: String,
    body: Vec<u8>,
    declared: usize,
) -> (SocketAddr, JoinHandle<(String, Vec<u8>)>) {
    let listener = listener().await;
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = read_request(&mut socket).await;
        let response = format!(
            "HTTP/1.1 {status} Test\r\nContent-Length: {declared}\r\nConnection: close\r\n{headers}\r\n"
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        // Once a header is refused the client may close before reading the body.
        let _ = socket.write_all(&body).await;
        request
    });
    (address, task)
}

fn stream_type() -> String {
    format!("Content-Type: {CONTENT_TYPE}\r\n")
}

async fn collect(runner: &HttpScanRunner) -> Result<Vec<RecordBatch>, ScanError> {
    runner
        .scan(attempt(), task(), schema())
        .await?
        .try_collect()
        .await
}

async fn assert_reply(body: Vec<u8>, expected: ScanError) {
    let (address, server) = reply(200, stream_type(), body.clone(), body.len()).await;
    let runner =
        HttpScanRunner::new(address, SECRET, Instant::now() + TEST_TIME, |_, _| {}).unwrap();
    assert_eq!(collect(&runner).await.unwrap_err(), expected);
    server.await.unwrap();
}

#[tokio::test]
async fn verifies_schema_counts_identity_eof_and_records_metrics() {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let receiver = observed.clone();
    let body = valid_frames().concat();
    let (address, server) = reply(200, stream_type(), body.clone(), body.len()).await;
    let runner = HttpScanRunner::new(
        address,
        SECRET,
        Instant::now() + TEST_TIME,
        move |id, stats| {
            receiver.lock().unwrap().push((id.clone(), stats));
        },
    )
    .unwrap();
    let batches = collect(&runner).await.unwrap();
    assert_eq!(batches, [batch()]);
    let (headers, body) = server.await.unwrap();
    assert!(headers.starts_with("POST /v1/scan-stream HTTP/1.1\r\n"));
    assert!(headers.contains(&format!("x-leaf-shared-secret: {SECRET}\r\n")));
    assert!(!String::from_utf8_lossy(&body).contains(SECRET));
    let request: Request = serde_json::from_slice(&body).unwrap();
    assert_eq!(serde_json::to_value(&request.identity).unwrap(), identity());
    assert_eq!(request.task.attempt(), request.identity.task_attempt);
    assert!((1..=5000).contains(&request.remaining_ms));
    let observed = observed.lock().unwrap();
    let [(id, stats)] = observed.as_slice() else {
        panic!("expected one terminal receipt")
    };
    assert_eq!(id, &request.identity);
    assert_eq!(serde_json::to_value(stats).unwrap(), metrics());
}

#[tokio::test]
async fn accepts_an_empty_stream_and_a_zero_column_batch() {
    let schema = Arc::new(Schema::empty());
    let zero_columns = RecordBatch::try_new_with_options(
        schema.clone(),
        vec![],
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(4)),
    )
    .unwrap();
    for (expected, rows) in [(vec![], 0), (vec![zero_columns], 4)] {
        let mut body = frame(SCHEMA, &ipc(&schema, &[]));
        if !expected.is_empty() {
            body.extend(frame(BATCH, &ipc(&schema, &expected)));
        }
        body.extend(control(
            SUCCESS,
            &json!({
                "identity": identity(), "rows": rows, "batches": expected.len(), "metrics": metrics()
            }),
        ));
        let (address, server) = reply(200, stream_type(), body.clone(), body.len()).await;
        let runner =
            HttpScanRunner::new(address, SECRET, Instant::now() + TEST_TIME, |_, _| {}).unwrap();
        let mut task = task();
        let ScanTask::V1(plan) = &mut task else {
            unreachable!()
        };
        plan.projection.clear();
        let actual: Vec<RecordBatch> = runner
            .scan(attempt(), task, schema.clone())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(actual, expected);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn rejects_cuts_at_every_boundary_and_inside_headers_and_payloads() {
    let frames = valid_frames();
    let body = frames.concat();
    let mut frame_start = 0;
    for frame in frames {
        for cut in [
            frame_start,
            frame_start + 2,
            frame_start + 5 + (frame.len() - 5) / 2,
        ] {
            assert_reply(body[..cut].to_vec(), ScanError::Transient).await;
        }
        frame_start += frame.len();
    }

    let (address, server) = reply(200, stream_type(), body[..11].to_vec(), body.len()).await;
    let runner =
        HttpScanRunner::new(address, SECRET, Instant::now() + TEST_TIME, |_, _| {}).unwrap();
    assert_eq!(collect(&runner).await.unwrap_err(), ScanError::Transient);
    server.await.unwrap();
}

#[tokio::test]
async fn rejects_every_wrong_identity_field_and_wrong_counts() {
    for (field, wrong) in [
        ("job", json!("jobB")),
        ("stage", json!(99)),
        ("stage_attempt", json!(99)),
        ("task", json!(99)),
        ("task_attempt", json!(99)),
        ("scan", json!(99)),
        ("slice", json!(99)),
    ] {
        for (tag, mut value) in [
            (SUCCESS, success()),
            (FAILURE, failure("storage_unavailable")),
        ] {
            value["identity"][field] = wrong.clone();
            assert_reply(
                [schema_frame(), batch_frame(), control(tag, &value)].concat(),
                ScanError::Terminal,
            )
            .await;
        }
    }
    for field in ["rows", "batches"] {
        let mut wrong = success();
        wrong[field] = json!(99);
        assert_reply(
            [schema_frame(), batch_frame(), control(SUCCESS, &wrong)].concat(),
            ScanError::Terminal,
        )
        .await;
    }
}

#[tokio::test]
async fn requires_exact_metrics_on_both_final_tags() {
    for (tag, value) in [
        (SUCCESS, success()),
        (FAILURE, failure("storage_unavailable")),
    ] {
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove("metrics");
        assert_reply(
            [schema_frame(), batch_frame(), control(tag, &missing)].concat(),
            ScanError::Terminal,
        )
        .await;
        let mut extra = value.clone();
        extra["metrics"]["unexpected"] = json!(0);
        assert_reply(
            [schema_frame(), batch_frame(), control(tag, &extra)].concat(),
            ScanError::Terminal,
        )
        .await;
        for field in ["table_gets", "bytes_fetched", "scan_ms"] {
            let mut missing = value.clone();
            missing["metrics"].as_object_mut().unwrap().remove(field);
            assert_reply(
                [schema_frame(), batch_frame(), control(tag, &missing)].concat(),
                ScanError::Terminal,
            )
            .await;
            for invalid in [json!(-1), json!(1.25), json!("1"), Value::Null] {
                let mut typed = value.clone();
                typed["metrics"][field] = invalid;
                assert_reply(
                    [schema_frame(), batch_frame(), control(tag, &typed)].concat(),
                    ScanError::Terminal,
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn rejects_wrong_order_schema_ipc_and_bytes_after_final() {
    let other = Arc::new(Schema::new(vec![Field::new(
        "wrong",
        DataType::Int64,
        true,
    )]));
    let other_batch = RecordBatch::try_new(other.clone(), batch().columns().to_vec()).unwrap();
    let mut inner_oversize = ipc(&schema(), &[]);
    inner_oversize[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut missing_ipc_eof = ipc(&schema(), &[batch()]);
    missing_ipc_eof.truncate(missing_ipc_eof.len() - 8);
    for body in [
        [batch_frame(), schema_frame(), control(SUCCESS, &success())].concat(),
        [
            schema_frame(),
            schema_frame(),
            batch_frame(),
            control(SUCCESS, &success()),
        ]
        .concat(),
        [schema_frame(), frame(99, b"?")].concat(),
        [
            frame(SCHEMA, &ipc(&other, &[])),
            batch_frame(),
            control(SUCCESS, &success()),
        ]
        .concat(),
        [
            schema_frame(),
            frame(BATCH, &ipc(&other, &[other_batch])),
            control(SUCCESS, &success()),
        ]
        .concat(),
        [
            frame(SCHEMA, &inner_oversize),
            batch_frame(),
            control(SUCCESS, &success()),
        ]
        .concat(),
        [
            schema_frame(),
            frame(BATCH, &missing_ipc_eof),
            control(SUCCESS, &success()),
        ]
        .concat(),
        [valid_frames().concat(), vec![1]].concat(),
        [worker_output("storage_unavailable"), vec![1]].concat(),
    ] {
        assert_reply(body, ScanError::Terminal).await;
    }
}

async fn write_incomplete_http_body(socket: &mut TcpStream, prefix: &[u8]) {
    socket
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {CONTENT_TYPE}\r\nContent-Length: {}\r\n\r\n",
                prefix.len() + 20,
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    socket.write_all(prefix).await.unwrap();
}

async fn hold_open(prefix: Vec<u8>) -> (SocketAddr, JoinHandle<()>) {
    let listener = listener().await;
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request(&mut socket).await;
        write_incomplete_http_body(&mut socket, &prefix).await;
        // The peer must close without waiting for any further response bytes.
        assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
    });
    (address, server)
}

#[tokio::test]
async fn rejects_oversize_header_without_reading_a_payload() {
    let header = [
        vec![SCHEMA],
        ((MAX_FRAME_BYTES + 1) as u32).to_le_bytes().to_vec(),
    ]
    .concat();
    let (address, server) = hold_open(header).await;
    let runner =
        HttpScanRunner::new(address, SECRET, Instant::now() + TEST_TIME, |_, _| {}).unwrap();
    let result = timeout(Duration::from_secs(1), collect(&runner))
        .await
        .unwrap();
    assert_eq!(result.unwrap_err(), ScanError::Terminal);
    timeout(Duration::from_secs(1), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn closes_at_absolute_deadline_with_stalled_and_unpolled_streams() {
    for (poll, final_frame) in [(true, false), (false, false), (true, true)] {
        let mut prefix = [schema_frame(), batch_frame()].concat();
        if final_frame {
            prefix.extend(control(SUCCESS, &success()));
        }
        let (address, server) = hold_open(prefix).await;
        let runner = HttpScanRunner::new(
            address,
            SECRET,
            Instant::now() + Duration::from_millis(300),
            |_, _| {},
        )
        .unwrap();
        let mut stream = runner.scan(attempt(), task(), schema()).await.unwrap();
        assert_eq!(stream.try_next().await.unwrap().unwrap(), batch());
        if poll {
            assert_eq!(stream.try_next().await.unwrap_err(), ScanError::Terminal);
        }
        timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        if !poll {
            assert_eq!(stream.try_next().await.unwrap_err(), ScanError::Terminal);
        }
    }
}

#[tokio::test]
async fn socket_reset_after_a_batch_is_transient() {
    let listener = listener().await;
    let address = listener.local_addr().unwrap();
    let (reset, wait) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request(&mut socket).await;
        write_incomplete_http_body(&mut socket, &[schema_frame(), batch_frame()].concat()).await;
        wait.await.unwrap();
        socket.set_zero_linger().unwrap();
    });
    let runner =
        HttpScanRunner::new(address, SECRET, Instant::now() + TEST_TIME, |_, _| {}).unwrap();
    let mut stream = runner.scan(attempt(), task(), schema()).await.unwrap();
    assert_eq!(stream.try_next().await.unwrap().unwrap(), batch());
    reset.send(()).unwrap();
    assert_eq!(stream.try_next().await.unwrap_err(), ScanError::Transient);
    server.await.unwrap();
}

#[tokio::test]
async fn classifies_failures_after_provisional_rows_and_redacts_remote_text() {
    for (code, error) in [
        ("storage_unavailable", ScanError::Transient),
        ("stopped", ScanError::Terminal),
        ("deadline_exceeded", ScanError::Terminal),
        (REMOTE_TEXT, ScanError::Terminal),
    ] {
        let body = worker_output(code);
        let (address, server) = reply(200, stream_type(), body.clone(), body.len()).await;
        let observed = Arc::new(Mutex::new(Vec::new()));
        let receiver = observed.clone();
        let runner = HttpScanRunner::new(
            address,
            SECRET,
            Instant::now() + TEST_TIME,
            move |id, stats| {
                receiver.lock().unwrap().push((id.clone(), stats));
            },
        )
        .unwrap();
        let mut stream = runner.scan(attempt(), task(), schema()).await.unwrap();
        assert_eq!(stream.try_next().await.unwrap().unwrap(), batch());
        let actual = stream.try_next().await.unwrap_err();
        assert_eq!(actual, error);
        assert!(
            !DataFusionError::from(actual)
                .to_string()
                .contains(REMOTE_TEXT)
        );
        server.await.unwrap();
        let observed = observed.lock().unwrap();
        if code == REMOTE_TEXT {
            assert!(observed.is_empty());
        } else {
            let [(id, stats)] = observed.as_slice() else {
                panic!("expected one terminal receipt");
            };
            assert_eq!(serde_json::to_value(id).unwrap(), identity());
            assert_eq!(serde_json::to_value(stats).unwrap(), metrics());
        }
    }
}

#[tokio::test]
async fn http_status_busy_delay_and_no_redirect() {
    let second = listener().await;
    let redirect = format!(
        "Location: http://{}/v1/scan-stream\r\n",
        second.local_addr().unwrap()
    );
    for (status, headers, body, expected) in [
        (
            503,
            String::new(),
            br#"{"error":"busy"}"#.as_slice(),
            ScanError::Transient,
        ),
        (503, String::new(), b"busy", ScanError::Terminal),
        (
            503,
            String::new(),
            br#"{"error":"lease_expired"}"#,
            ScanError::Terminal,
        ),
        (
            408,
            String::new(),
            br#"{"error":"deadline_exceeded"}"#,
            ScanError::Terminal,
        ),
        (
            400,
            String::new(),
            REMOTE_TEXT.as_bytes(),
            ScanError::Terminal,
        ),
        (307, redirect, b"", ScanError::Terminal),
        (
            200,
            "Content-Type: text/plain\r\n".into(),
            b"",
            ScanError::Terminal,
        ),
    ] {
        let (address, server) = reply(status, headers, body.to_vec(), body.len()).await;
        let started = Instant::now();
        let runner = HttpScanRunner::new(address, SECRET, started + TEST_TIME, |_, _| {}).unwrap();
        assert_eq!(collect(&runner).await.unwrap_err(), expected);
        if expected == ScanError::Transient {
            assert!(started.elapsed() >= Duration::from_secs(1));
        }
        server.await.unwrap();
    }
    assert!(
        timeout(Duration::from_millis(25), second.accept())
            .await
            .is_err()
    );

    let busy = br#"{"error":"busy"}"#.to_vec();
    let (address, server) = reply(503, String::new(), busy.clone(), busy.len()).await;
    let deadline = Instant::now() + Duration::from_millis(200);
    let runner = HttpScanRunner::new(address, SECRET, deadline, |_, _| {}).unwrap();
    assert_eq!(collect(&runner).await.unwrap_err(), ScanError::Terminal);
    server.await.unwrap();

    // One failed physical connection is surfaced to Ballista.
    let closed = listener().await;
    let address = closed.local_addr().unwrap();
    drop(closed);
    let runner =
        HttpScanRunner::new(address, SECRET, Instant::now() + TEST_TIME, |_, _| {}).unwrap();
    assert_eq!(collect(&runner).await.unwrap_err(), ScanError::Transient);
}

#[tokio::test]
async fn preflight_rejects_oversize_before_connecting() {
    let server = listener().await;
    let runner = HttpScanRunner::new(
        server.local_addr().unwrap(),
        SECRET,
        Instant::now() + TEST_TIME,
        |_, _| {},
    )
    .unwrap();
    let mut oversize = task();
    let ScanTask::V1(value) = &mut oversize else {
        unreachable!()
    };
    value.logical_schema["padding"] = json!("x".repeat(1 << 20));
    oversize.validate().unwrap();
    assert_eq!(
        runner.scan(attempt(), oversize, schema()).await.err(),
        Some(ScanError::Terminal)
    );
    assert!(
        timeout(Duration::from_millis(25), server.accept())
            .await
            .is_err()
    );
}
